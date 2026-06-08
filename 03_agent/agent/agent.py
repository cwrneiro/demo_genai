"""Remessa AI — Data-Ops Copilot.

A custom MLflow 3 ``ResponsesAgent`` built on a LangGraph tool-calling
supervisor. One Claude Sonnet "supervisor" reasons over a curated set of
Unity Catalog function tools + a Vector Search knowledge-base retriever,
organised into four operational domains, and follows a fixed diagnostic
playbook to answer questions about Remessa's own data platform.

Tool domains (the supervisor routes across these by selecting tools):
  1. Pipeline Health   -> ops.recent_failed_runs, ops.pipeline_status, ops.job_cost
  2. Failure Analysis  -> ops.run_failure_detail
  3. Lineage&Discovery -> ops.table_lineage_upstream, ops.dashboard_source_tables,
                          ops.table_glossary, + knowledge-base retriever (VS)
  4. Drift / Quality   -> ops.drift_summary (available once monitoring exists)
  5. Analytics/Metrics -> query_analytics_metrics (Genie space over metrics.transactions_metrics)

Design note: implemented as a single tool-calling ReAct graph (agent node +
ToolNode) rather than nested sub-agents. This keeps streaming/tracing clean
(each node returns only NEW messages) and deploys reliably, while the system
prompt + grouped tools preserve the multi-domain "supervisor" framing.
"""

import os
from typing import Annotated, Any, Generator, Optional, Sequence, TypedDict

import mlflow
from databricks_langchain import (
    ChatDatabricks,
    UCFunctionToolkit,
    VectorSearchRetrieverTool,
)
from langchain_core.messages import AIMessage, AIMessageChunk
from langchain_core.runnables import RunnableLambda
from langchain_core.tools import StructuredTool
from langgraph.graph import END, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt.tool_node import ToolNode
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import (
    ResponsesAgentRequest,
    ResponsesAgentResponse,
    ResponsesAgentStreamEvent,
)

from prompts import load_system_prompt

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------
# Workspace-specific config is read from the environment so the same code can be
# retargeted to another workspace/catalog without editing source.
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

# Genie space over metrics.transactions_metrics (Analytics tool, wired in #6).
# Created via the Genie Spaces REST API; resource declared at log_model time.
GENIE_SPACE_ID = os.environ.get("GENIE_SPACE_ID", "")
# Genie executes generated SQL on this warehouse against these tables. The Genie
# space resource only authorizes the Conversation API; the deployed agent's
# passthrough credential ALSO needs the warehouse + tables as resources or the
# SQL fails server-side (MessageStatus.FAILED). Declared at log_model time.
GENIE_WAREHOUSE_ID = os.environ.get("GENIE_WAREHOUSE_ID", "")
GENIE_SOURCE_TABLES = [
    f"{CATALOG}.metrics.transactions_metrics",  # the metric view Genie queries
    f"{CATALOG}.gold.fact_transactions",          # metric view's source table
]

# The system prompt is versioned in the MLflow Prompt Registry. Its
# canonical text and the registry-load helper live in prompts.py; the agent
# loads the @production alias at construction (with a local fallback).


# ----------------------------------------------------------------------------
# Tool assembly
# ----------------------------------------------------------------------------
def _safe_uc_toolkit(function_names):
    """Build UC tools, skipping any function that does not exist yet.

    Lets the same agent file run before and after drift_summary exists
    without edits.
    """
    tools = []
    for fn in function_names:
        try:
            tk = UCFunctionToolkit(function_names=[fn])
            tools.extend(tk.tools)
        except Exception as e:  # noqa: BLE001 - missing function / transient
            print(f"[agent] skipping UC function {fn}: {e}")
    return tools


def _genie_query(question: str) -> str:
    """Ask the Genie space (over metrics.transactions_metrics) a NL question and
    return its natural-language answer + the SQL it generated + a small data
    preview. Instantiates the SDK client lazily so it picks up serving-time auth."""
    from databricks.sdk import WorkspaceClient

    try:
        w = WorkspaceClient()
        msg = w.genie.start_conversation_and_wait(GENIE_SPACE_ID, question)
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
                    GENIE_SPACE_ID, msg.conversation_id, msg.id, att.attachment_id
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


def _genie_tool():
    return StructuredTool.from_function(
        func=_genie_query,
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


def _build_tools():
    tools = _safe_uc_toolkit(OPS_FUNCTIONS)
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
        )
        tools.append(vs_tool)
    except Exception as e:  # noqa: BLE001
        print(f"[agent] skipping Vector Search retriever tool: {e}")
    if GENIE_SPACE_ID:
        try:
            tools.append(_genie_tool())
        except Exception as e:  # noqa: BLE001
            print(f"[agent] skipping Genie analytics tool: {e}")
    return tools


# ----------------------------------------------------------------------------
# LangGraph state + agent
# ----------------------------------------------------------------------------
class AgentState(TypedDict):
    messages: Annotated[Sequence, add_messages]


class RemessaDataOpsAgent(ResponsesAgent):
    def __init__(self):
        # Versioned prompt from the MLflow Prompt Registry, with a
        # local fallback. prompt_uri is the resolved version (or None) — logged
        # at registration/eval time to tie a model/eval run to a prompt version.
        self.system_prompt, self.prompt_uri = load_system_prompt()
        self.llm = ChatDatabricks(endpoint=LLM_ENDPOINT, temperature=0.0)
        self.tools = _build_tools()
        self.llm_with_tools = self.llm.bind_tools(self.tools) if self.tools else self.llm
        self.graph = self._build_graph()

    def _build_graph(self):
        def should_continue(state: AgentState) -> str:
            last = state["messages"][-1]
            if isinstance(last, AIMessage) and last.tool_calls:
                return "tools"
            return "end"

        def call_model(state: AgentState) -> dict:
            messages = [{"role": "system", "content": self.system_prompt}] + list(state["messages"])
            response = self.llm_with_tools.invoke(messages)
            return {"messages": [response]}

        graph = StateGraph(AgentState)
        graph.add_node("agent", RunnableLambda(call_model))
        graph.set_entry_point("agent")

        if self.tools:
            graph.add_node("tools", ToolNode(self.tools))
            graph.add_conditional_edges(
                "agent", should_continue, {"tools": "tools", "end": END}
            )
            graph.add_edge("tools", "agent")
        else:
            graph.add_edge("agent", END)
        return graph.compile()

    # --- ResponsesAgent interface -------------------------------------------
    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        outputs = [
            event.item
            for event in self.predict_stream(request)
            if event.type == "response.output_item.done"
        ]
        return ResponsesAgentResponse(output=outputs)

    def predict_stream(
        self, request: ResponsesAgentRequest
    ) -> Generator[ResponsesAgentStreamEvent, None, None]:
        from mlflow.types.responses import (
            output_to_responses_items_stream,
            to_chat_completions_input,
        )

        messages = to_chat_completions_input([m.model_dump() for m in request.input])
        # Two stream modes so the UI streams the answer as it's generated:
        #  - "messages": token-level chunks from the LLM -> response.output_text.delta
        #    events, rendered incrementally by the app.
        #  - "updates": the completed message/tool items per graph node -> the
        #    response.output_item.{done} frames (tool-call timeline + the final
        #    recorded message, which predict() collects for the non-streaming path).
        # The app de-dupes: once it has seen text deltas for a turn it does NOT
        # re-render the matching `message` done item, so there's no duplication.
        for event in self.graph.stream(
            {"messages": messages}, stream_mode=["updates", "messages"]
        ):
            mode, payload = event[0], event[1]
            if mode == "messages":
                chunk = payload[0] if isinstance(payload, (list, tuple)) else payload
                if isinstance(chunk, AIMessageChunk):
                    text = chunk.content if isinstance(chunk.content, str) else ""
                    if text:
                        yield ResponsesAgentStreamEvent(
                            type="response.output_text.delta",
                            item_id=chunk.id,
                            delta=text,
                        )
            elif mode == "updates":
                for node_data in payload.values():
                    if node_data and node_data.get("messages"):
                        yield from output_to_responses_items_stream(
                            node_data["messages"]
                        )


# ----------------------------------------------------------------------------
# Export for MLflow
# ----------------------------------------------------------------------------
mlflow.langchain.autolog()
AGENT = RemessaDataOpsAgent()
mlflow.models.set_model(AGENT)
