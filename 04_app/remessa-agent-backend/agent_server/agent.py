"""Remessa AI — Data-Ops Copilot, ported to a HEADLESS Databricks App.

This is the same LangGraph tool-calling agent that previously ran on Model
Serving (see ``03_agent/agent/agent.py``), re-shaped to the MLflow
``AgentServer`` module-level handler pattern from the databricks/app-templates
``agent-langgraph`` template. The agent itself is unchanged in behavior:
one Claude Sonnet "supervisor" reasons over Unity Catalog function tools, a
Vector Search knowledge-base retriever, and a Genie analytics tool, following a
fixed diagnostic playbook.

ON-BEHALF-OF-USER (OBO)
-----------------------
On Model Serving the agent ran with the endpoint's automatic auth passthrough.
Here, the app runs as a service principal, but every tool must execute as the
REQUESTING USER. So inside the ``@stream`` / ``@invoke`` handlers we call
``get_user_workspace_client()`` (which reads the per-request
``x-forwarded-access-token`` header) and build the tools + LLM with THAT client
on every request. Nothing that touches Databricks is constructed at import time.
The ``user_api_scopes`` in databricks.yml gate what the forwarded token may do.
"""
import logging
import os
from typing import AsyncGenerator, Optional

import mlflow
from databricks.sdk import WorkspaceClient
from databricks_langchain import (
    ChatDatabricks,
    VectorSearchRetrieverTool,
)
from langchain_core.tools import StructuredTool
from langchain_core.messages import AIMessage
from langgraph.graph import END, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode
from mlflow.genai.agent_server import invoke, stream
from mlflow.types.responses import (
    ResponsesAgentRequest,
    ResponsesAgentResponse,
    ResponsesAgentStreamEvent,
    to_chat_completions_input,
)
from typing import Annotated, Sequence, TypedDict

from agent_server.prompts import load_system_prompt
from agent_server.utils import (
    get_session_id,
    get_user_workspace_client,
    process_agent_astream_events,
)

logger = logging.getLogger(__name__)
mlflow.langchain.autolog()
logging.getLogger("mlflow.utils.autologging_utils").setLevel(logging.ERROR)

# --- MLflow tracing in the Databricks Apps sandbox ---------------------------
# Tracing stays ENABLED: every request's TraceInfo (latency, status, session id,
# request/response previews) IS persisted to the experiment via the control-plane
# API (`start_trace` over the workspace host, which the sandbox CAN reach), so the
# experiment's Traces tab still shows per-request monitoring.
#
# What the sandbox CANNOT do is upload the trace SPAN bodies. On a Databricks
# tracking URI, MLflow 3 logs spans for an experiment ONLY by uploading a
# `traces.json` artifact straight to cloud object storage
# (`*.storage.cloud.databricks.com`) via a presigned URL — there is no inline
# span->experiment path (the v3 exporter explicitly skips incremental span logging
# for Databricks URIs). Databricks Apps run with default-deny network egress and
# that storage host is not on the allowlist, so the upload is refused
# ([Errno 111] Connection refused) and `mlflow.tracing.export.mlflow_v3` logs a
# WARNING on EVERY request ("Failed to send trace to MLflow backend" + "Failed to
# upload trace attachments"). The failure is non-fatal and runs on MLflow's async
# background queue, so it never touches request latency — it is pure log noise.
#
# Persisting full spans here would require an account-level serverless egress
# network policy that allowlists the storage host (broad infra change, not app
# config), or migrating to the Unity Catalog trace store (a different destination,
# not this experiment). Neither is in scope, so we quiet the expected warning and
# keep the lightweight metadata traces. If egress to storage is ever opened, full
# spans resume automatically with no code change.
logging.getLogger("mlflow.tracing.export.mlflow_v3").setLevel(logging.ERROR)

# ----------------------------------------------------------------------------
# Configuration (unchanged from the source agent)
# ----------------------------------------------------------------------------
# Workspace-specific config is read from the environment so the same code can be
# retargeted to another workspace/catalog without editing source (inject via
# app.yaml `env`).
LLM_ENDPOINT = os.environ.get("DEMO_LLM_ENDPOINT", "databricks-claude-sonnet-4-6")  # supervisor + answers
CATALOG = os.environ.get("DEMO_CATALOG", "dataops_catalog")

# UC function tools (ops.* schema). drift_summary is optional until the
# governance team has created the monitoring.* tables; _safe_uc_toolkit simply
# skips any function that does not yet exist, so the same file works during setup.
OPS_FUNCTIONS = [
    f"{CATALOG}.ops.recent_failed_runs",
    f"{CATALOG}.ops.run_failure_detail",
    f"{CATALOG}.ops.pipeline_status",
    f"{CATALOG}.ops.table_lineage_upstream",
    f"{CATALOG}.ops.dashboard_source_tables",
    f"{CATALOG}.ops.job_cost",
    f"{CATALOG}.ops.table_glossary",
    f"{CATALOG}.ops.drift_summary",
]

VS_INDEX = f"{CATALOG}.docs.kb_index"
VS_EMBEDDING_ENDPOINT = "databricks-gte-large-en"

# Genie space over metrics.transactions_metrics (Analytics tool).
# The space is resolved by NAME so the app needs no deploy-time space id. It is
# resolved LAZILY, on the first request, using the REQUESTING USER's client (OBO) —
# NOT at import as the app SP. The setup job creates the space as the deploying USER,
# so the app SP usually can't see it when listing; resolving as the user does. The
# first success is cached for the process lifetime. The title "Remessa Corridor
# Metrics" is exactly what the setup job creates (see setup/genie.py). GENIE_SPACE_ID
# (env) still wins if explicitly injected.
GENIE_SPACE_NAME = "Remessa Corridor Metrics"
_GENIE_SPACE_ID_CACHE = os.environ.get("GENIE_SPACE_ID", "").strip()


def _resolve_genie_space_id(workspace_client: WorkspaceClient) -> str:
    """Return the Genie space id, resolving it by name via the USER's client (OBO)
    and caching the first success. Returns "" if it can't be found (the agent then
    degrades gracefully without the analytics tool)."""
    global _GENIE_SPACE_ID_CACHE
    if _GENIE_SPACE_ID_CACHE:
        return _GENIE_SPACE_ID_CACHE
    try:
        resp = workspace_client.api_client.do("GET", "/api/2.0/genie/spaces")
        for s in (resp.get("spaces") or []):
            if (s.get("title") or s.get("display_name")) == GENIE_SPACE_NAME:
                _GENIE_SPACE_ID_CACHE = s.get("space_id") or s.get("id") or ""
                if _GENIE_SPACE_ID_CACHE:
                    logger.info("[agent] resolved Genie space by name (OBO) -> %s", _GENIE_SPACE_ID_CACHE)
                    return _GENIE_SPACE_ID_CACHE
        logger.info("[agent] Genie space '%s' not visible to this user yet", GENIE_SPACE_NAME)
    except Exception as e:  # noqa: BLE001
        logger.warning("[agent] could not resolve Genie space by name (OBO): %s", e)
    return ""


GENIE_WAREHOUSE_ID = os.environ.get("GENIE_WAREHOUSE_ID", "")
GENIE_SOURCE_TABLES = [
    f"{CATALOG}.metrics.transactions_metrics",  # the metric view Genie queries
    f"{CATALOG}.gold.fact_transactions",          # metric view's source table
]

# Load the versioned system prompt ONCE, at import time — i.e. on app
# deploy/startup — and reuse it for every request (load-on-deploy). The prompt is
# resolved from the @production alias in the MLflow Prompt Registry at startup and
# cached for the app's lifetime; re-aliasing @production takes effect on the next
# redeploy/restart. The app's service principal has CREATE FUNCTION + EXECUTE +
# MANAGE on the prompt schema (required by the Prompt Registry); load_system_prompt
# falls back to the bundled default if the registry is unavailable.
_SYSTEM_PROMPT, _PROMPT_URI = load_system_prompt()


# ----------------------------------------------------------------------------
# Tool assembly — all tools now accept the USER's WorkspaceClient (OBO)
# ----------------------------------------------------------------------------
def _ops_param(name: str, value, sql_type: str):
    from databricks.sdk.service.sql import StatementParameterListItem

    return StatementParameterListItem(name=name, value=str(value), type=sql_type)


def _run_ops_sql(workspace_client: WorkspaceClient, label: str, statement: str, parameters):
    """Execute ``SELECT <catalog>.ops.<fn>(...)`` on the SQL warehouse
    as the requesting USER (OBO, `sql` scope) and return the function's STRING
    result.

    This replaces UCFunctionToolkit on purpose: the toolkit introspects each
    function via the UC REST API (``GET /unity-catalog/functions/...``), which
    requires a `unity-catalog` OBO scope, and would execute via serverless Spark
    Connect (`databricks-connect` scope). Databricks Apps cannot grant EITHER
    scope. Running the function as plain SQL on the warehouse needs only `sql`
    (which apps CAN grant) and runs as the user, so the function body's
    system-table reads honor the user's own permissions.
    """
    import time

    try:
        resp = workspace_client.statement_execution.execute_statement(
            warehouse_id=GENIE_WAREHOUSE_ID,
            statement=statement,
            parameters=parameters or None,
            wait_timeout="30s",
        )
        statement_id = resp.statement_id
        waited = 0
        while resp.status and resp.status.state and resp.status.state.value in ("PENDING", "RUNNING") and waited < 60:
            time.sleep(2)
            waited += 2
            resp = workspace_client.statement_execution.get_statement(statement_id)
        state = resp.status.state.value if resp.status and resp.status.state else "UNKNOWN"
        if state != "SUCCEEDED":
            err = getattr(resp.status, "error", None)
            logger.warning("[agent] %s failed: %s %s", label, state, err)
            return f"Não consegui executar {label} agora ({state})."
        if resp.result and resp.result.data_array and resp.result.data_array[0]:
            return resp.result.data_array[0][0]
        return f"{label} não retornou dados."
    except Exception as e:  # noqa: BLE001
        logger.warning("[agent] %s error: %s", label, e)
        return f"Erro ao executar {label} ({type(e).__name__}: {e})."


def _build_ops_tools(workspace_client: WorkspaceClient):
    """The ops.* tools as StructuredTools that run the UC functions via SQL on the
    warehouse, bound to the requesting user's client (OBO). See _run_ops_sql."""
    C = f"{CATALOG}.ops"

    def recent_failed_runs(hours: int) -> str:
        return _run_ops_sql(workspace_client, "recent_failed_runs",
                            f"SELECT {C}.recent_failed_runs(:hours)", [_ops_param("hours", hours, "INT")])

    def run_failure_detail(run_id: int) -> str:
        return _run_ops_sql(workspace_client, "run_failure_detail",
                            f"SELECT {C}.run_failure_detail(:run_id)", [_ops_param("run_id", run_id, "BIGINT")])

    def pipeline_status(name: str) -> str:
        return _run_ops_sql(workspace_client, "pipeline_status",
                            f"SELECT {C}.pipeline_status(:name)", [_ops_param("name", name, "STRING")])

    def table_lineage_upstream(table_name: str) -> str:
        return _run_ops_sql(workspace_client, "table_lineage_upstream",
                            f"SELECT {C}.table_lineage_upstream(:table_name)", [_ops_param("table_name", table_name, "STRING")])

    def dashboard_source_tables(dashboard_id: str) -> str:
        return _run_ops_sql(workspace_client, "dashboard_source_tables",
                            f"SELECT {C}.dashboard_source_tables(:dashboard_id)", [_ops_param("dashboard_id", dashboard_id, "STRING")])

    def job_cost(job_id: int, days: int) -> str:
        return _run_ops_sql(workspace_client, "job_cost",
                            f"SELECT {C}.job_cost(:job_id, :days)",
                            [_ops_param("job_id", job_id, "BIGINT"), _ops_param("days", days, "INT")])

    def table_glossary(table_name: str) -> str:
        return _run_ops_sql(workspace_client, "table_glossary",
                            f"SELECT {C}.table_glossary(:table_name)", [_ops_param("table_name", table_name, "STRING")])

    def drift_summary(table_name: str) -> str:
        return _run_ops_sql(workspace_client, "drift_summary",
                            f"SELECT {C}.drift_summary(:table_name)", [_ops_param("table_name", table_name, "STRING")])

    # (func, tool_name, description). tool_name uses catalog__ops__fn so the AppKit
    # timeline maps it to `ops.fn` (cleanToolName) and keeps the pt-BR labels.
    specs = [
        (recent_failed_runs, "Lista jobs da Remessa que FALHARAM/TIMED_OUT nas últimas N horas (param hours: int). Use PRIMEIRO para 'as cargas rodaram? algo falhou?'. Retorna JSON com job_id, run_id, result_state, termination_code, started_at, ended_at."),
        (run_failure_detail, "Dado um run_id (int), retorna o detalhe por task daquele run (task_key, result_state, termination_code/type, duração). Use para achar a causa-raiz após recent_failed_runs."),
        (pipeline_status, "Status e histórico recente (até 10 updates) de um pipeline Lakeflow/SDP por nome ou substring (param name, ex.: 'remessa_medallion')."),
        (table_lineage_upstream, "Traça recursivamente as tabelas de origem (upstream) que alimentam uma tabela (param table_name = catalog.schema.table). Retorna {upstream_table, depth}."),
        (dashboard_source_tables, "Tabelas que alimentam um dashboard (param dashboard_id). Use para descobrir quais tabelas dirigem um dashboard antes de checar cargas/lineage/drift."),
        (job_cost, "Estima o custo em USD de um job (params job_id: int, days: int) nos últimos N dias via system.billing."),
        (table_glossary, "Descrição de negócio/técnica de uma tabela e suas colunas (param table_name), do information_schema do catálogo."),
        (drift_summary, "Colunas com drift significativo no monitoramento de uma tabela (param table_name)."),
    ]
    tools = []
    for func, desc in specs:
        tools.append(
            StructuredTool.from_function(
                func=func,
                name=f"{CATALOG}__ops__{func.__name__}",
                description=desc,
            )
        )
    return tools


def _genie_query(question: str, workspace_client: WorkspaceClient) -> str:
    """Ask the Genie space (over metrics.transactions_metrics) a NL question and
    return its natural-language answer + the SQL it generated + a small data
    preview. Uses the passed-in USER workspace client so the conversation API
    call and the generated SQL both run as the requesting user (OBO)."""
    w = workspace_client
    space_id = _resolve_genie_space_id(w)
    if not space_id:
        return (
            "O Genie Space de analytics ('Remessa Corridor Metrics') não está "
            "disponível agora. Use as outras ferramentas (métricas via ops/SQL, "
            "base de conhecimento) para responder."
        )
    try:
        msg = w.genie.start_conversation_and_wait(space_id, question)
    except Exception as e:  # noqa: BLE001
        return (
            "Não foi possível consultar o Genie de analytics agora "
            f"({type(e).__name__}: {e}). Tente reformular ou use outra ferramenta."
        )

    parts, sql = [], None
    for att in (msg.attachments or []):
        text = getattr(att, "text", None)
        if text and getattr(text, "content", None):
            parts.append(text.content)
        query = getattr(att, "query", None)
        if query and getattr(query, "query", None):
            sql = query.query
            # Try to fetch a compact result preview for grounding.
            try:
                res = w.genie.get_message_attachment_query_result(
                    space_id, msg.conversation_id, msg.id, att.attachment_id
                )
                sr = getattr(res, "statement_response", None)
                cols = []
                if sr and sr.manifest and sr.manifest.schema and sr.manifest.schema.columns:
                    cols = [c.name for c in sr.manifest.schema.columns]
                rows = []
                if sr and sr.result and sr.result.data_array:
                    rows = sr.result.data_array[:20]
                if cols or rows:
                    parts.append(
                        "Resultado (colunas " + ", ".join(cols) + "): "
                        + "; ".join(", ".join(str(c) for c in r) for r in rows)
                    )
            except Exception:  # noqa: BLE001 - preview is best-effort
                pass

    out = "\n".join(p for p in parts if p) or "O Genie não retornou conteúdo textual."
    if sql:
        out += f"\n\n[SQL gerado pelo Genie]\n{sql}"
    return out


def _genie_tool(workspace_client: WorkspaceClient):
    # Bind the user's workspace client into the tool function so Genie runs OBO.
    def _run(question: str) -> str:
        return _genie_query(question, workspace_client)

    return StructuredTool.from_function(
        func=_run,
        name="query_analytics_metrics",
        description=(
            "Faz uma pergunta em linguagem natural sobre as MÉTRICAS de transações da "
            "Remessa (volume total, contagem de transações, taxa de aprovação, clientes "
            "ativos, spread médio de câmbio) por dimensões como data, mês, corredor, tipo "
            "de cliente e status. Use para RECONCILIAR/EXPLICAR números do dashboard de "
            "corridor economics (ex.: 'quantas transações falharam por corredor ontem?', "
            "'qual a taxa de aprovação por corredor em 2026-06-08?'). Roteado para um Genie "
            "Space sobre a metric view governada metrics.transactions_metrics; retorna a "
            "resposta, o SQL gerado e uma prévia dos dados. Para STATUS de pipelines/jobs "
            "use as ferramentas de saúde/falhas; este aqui é só para os NÚMEROS de negócio."
        ),
    )


def _build_tools(workspace_client: WorkspaceClient):
    """Build the full tool set for ONE request, all bound to the user's client."""
    tools = _build_ops_tools(workspace_client)
    try:
        vs_tool = VectorSearchRetrieverTool(
            index_name=VS_INDEX,
            num_results=5,
            columns=["id", "content", "source", "doc_type"],
            tool_name="search_knowledge_base",
            tool_description=(
                "Busca semântica na base de conhecimento operacional da Remessa "
                "(runbooks de pipeline, guia de plantão, SLAs de qualidade, definição "
                "do dashboard de corridor economics, glossário de tabelas, compliance/AML). "
                "Use para contexto de negócio e procedimentos, não para status ao vivo."
            ),
            workspace_client=workspace_client,
        )
        tools.append(vs_tool)
    except Exception as e:  # noqa: BLE001
        logger.warning("[agent] skipping Vector Search retriever tool: %s", e)
    # Always register the Genie analytics tool; the space id is resolved lazily as
    # the user (OBO) on first use. If it can't be resolved, the tool returns a
    # graceful message rather than being silently absent from the toolset.
    try:
        tools.append(_genie_tool(workspace_client))
    except Exception as e:  # noqa: BLE001
        logger.warning("[agent] skipping Genie analytics tool: %s", e)
    return tools


# ----------------------------------------------------------------------------
# LangGraph state + graph builder (compiled per-request with user tools)
# ----------------------------------------------------------------------------
class AgentState(TypedDict):
    messages: Annotated[Sequence, add_messages]


def _build_graph(workspace_client: WorkspaceClient):
    """Compile the ReAct tool-calling graph for ONE request.

    System prompt is the versioned MLflow Prompt Registry prompt (with local
    fallback); LLM + tools are constructed with the requesting user's client.
    """
    system_prompt = _SYSTEM_PROMPT  # loaded once at import (pure read, see above)
    llm = ChatDatabricks(endpoint=LLM_ENDPOINT, temperature=0.0)
    tools = _build_tools(workspace_client)
    llm_with_tools = llm.bind_tools(tools) if tools else llm

    def should_continue(state: AgentState) -> str:
        last = state["messages"][-1]
        if isinstance(last, AIMessage) and last.tool_calls:
            return "tools"
        return "end"

    def call_model(state: AgentState) -> dict:
        messages = [{"role": "system", "content": system_prompt}] + list(state["messages"])
        response = llm_with_tools.invoke(messages)
        return {"messages": [response]}

    graph = StateGraph(AgentState)
    graph.add_node("agent", call_model)
    graph.set_entry_point("agent")

    if tools:
        graph.add_node("tools", ToolNode(tools))
        graph.add_conditional_edges(
            "agent", should_continue, {"tools": "tools", "end": END}
        )
        graph.add_edge("tools", "agent")
    else:
        graph.add_edge("agent", END)
    return graph.compile()


# ----------------------------------------------------------------------------
# AgentServer handlers (module-level @invoke / @stream — the template pattern)
# ----------------------------------------------------------------------------
@invoke()
async def invoke_handler(request: ResponsesAgentRequest) -> ResponsesAgentResponse:
    # Non-streaming path: collect the completed output items from the stream,
    # exactly as the source agent's predict() did.
    outputs = [
        event.item
        async for event in stream_handler(request)
        if event.type == "response.output_item.done"
    ]
    return ResponsesAgentResponse(output=outputs)


@stream()
async def stream_handler(
    request: ResponsesAgentRequest,
) -> AsyncGenerator[ResponsesAgentStreamEvent, None]:
    if session_id := get_session_id(request):
        mlflow.update_current_trace(metadata={"mlflow.trace.session": session_id})

    # OBO: build the user's workspace client from x-forwarded-access-token, then
    # build LLM + tools + graph with it. Per-request, never at import/startup.
    user_ws = get_user_workspace_client()
    graph = _build_graph(user_ws)

    messages = {"messages": to_chat_completions_input([i.model_dump() for i in request.input])}

    # Dual stream-mode: "messages" -> token deltas; "updates" -> completed
    # message/tool items (tool timeline + final message). See utils.py.
    async for event in process_agent_astream_events(
        graph.astream(input=messages, stream_mode=["updates", "messages"])
    ):
        yield event
