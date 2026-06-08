"""MLflow 3 GenAI evaluation for the Remessa data-ops copilot.

Run inside Databricks (serverless notebook) AFTER the agent is deployed and
governance has seeded activity, so lineage/drift/jobs return real data.

Provides:
  - a small eval dataset (the canonical "dashboard tá estranho" question + variants)
  - built-in scorers: Safety, RelevanceToQuery, Correctness, RetrievalGroundedness
  - a custom routing judge (make_judge, trace-based) that checks the agent followed
    the diagnostic playbook (called the right ops.* tools in a sensible order)
  - register_monitoring_scorers(): sampled production-monitoring scorers on the
    deployed endpoint's experiment.

Notes (from the eval skill's CRITICAL-interfaces / GOTCHAS):
  - Use mlflow.genai.evaluate (NOT mlflow.evaluate).
  - Data rows are {"inputs": {...}, "expectations": {...}} — inputs is unpacked
    into predict_fn as kwargs.
  - RetrievalGroundedness needs a RETRIEVER span — produced by the VS retriever tool.
  - Trace-based judges ({{ trace }}) REQUIRE an explicit model.
"""
import sys, os

import mlflow
from mlflow.genai.scorers import (
    Safety,
    RelevanceToQuery,
    Correctness,
    RetrievalGroundedness,
)
from mlflow.genai.judges import make_judge

# Make the agent package importable so we can resolve the active prompt version
# and tag each eval run with it.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "agent"))
from prompts import PROMPT_NAME, load_system_prompt  # noqa: E402

# Cheap judge endpoint for routing (per CONVENTIONS: haiku for routing/cheap judge).
JUDGE_MODEL = "databricks:/databricks-claude-haiku-4-5"
ENDPOINT_NAME = "remessa_dataops_copilot"

# ---------------------------------------------------------------------------
# predict_fn — wraps the agent. Default: local AGENT. Optionally query the
# deployed serving endpoint by setting EVAL_TARGET=endpoint.
# ---------------------------------------------------------------------------
def _local_predict():
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "agent"))
    from agent import AGENT
    from mlflow.types.responses import ResponsesAgentRequest

    def predict_fn(query: str):
        result = AGENT.predict(ResponsesAgentRequest(input=[{"role": "user", "content": query}]))
        texts = []
        for item in result.output:
            d = item if isinstance(item, dict) else item.model_dump(exclude_none=True)
            if d.get("type") == "message":
                for c in d.get("content", []):
                    if c.get("type") in ("output_text", "text"):
                        texts.append(c.get("text", ""))
        return {"response": "\n".join(texts)}

    return predict_fn


def _endpoint_predict():
    from mlflow.deployments import get_deploy_client

    client = get_deploy_client("databricks")

    def predict_fn(query: str):
        resp = client.predict(
            endpoint=ENDPOINT_NAME,
            inputs={"input": [{"role": "user", "content": query}]},
        )
        # ResponsesAgent output -> concatenate text items
        texts = []
        for item in resp.get("output", []):
            if item.get("type") == "message":
                for c in item.get("content", []):
                    if c.get("type") in ("output_text", "text"):
                        texts.append(c.get("text", ""))
        return {"response": "\n".join(texts)}

    return predict_fn


def predict_fn():
    return _endpoint_predict() if os.environ.get("EVAL_TARGET") == "endpoint" else _local_predict()


# ---------------------------------------------------------------------------
# Eval dataset — canonical question + variants. expected_facts describe the
# REASONING SHAPE (not specific run_ids), so it stays valid as data changes.
# ---------------------------------------------------------------------------
EVAL_DATA = [
    {
        "inputs": {"query": "O dashboard de corridor economics tá estranho hoje de manhã. O que aconteceu?"},
        "expectations": {
            "expected_facts": [
                "Verifica se houve jobs/cargas que falharam recentemente",
                "Identifica a task que falhou e o motivo (termination_code)",
                "Relaciona o problema às tabelas que alimentam o dashboard (lineage)",
                "Considera drift/qualidade de dados como possível causa",
                "Conclui com uma causa-raiz provável e próximo passo",
            ],
            "guidelines": [
                "Responde em português do Brasil",
                "Cita evidências concretas (nomes de job, run_id, tabelas) e não inventa números",
            ],
        },
    },
    {
        "inputs": {"query": "Algum job de ingestão falhou nas últimas 24 horas? Qual e por quê?"},
        "expectations": {
            "expected_facts": [
                "Consulta as falhas de job recentes",
                "Detalha a causa da falha por task quando há um run_id",
            ],
            "guidelines": ["Responde em português do Brasil"],
        },
    },
    {
        "inputs": {"query": "Quais são os limiares de drift e os SLAs de qualidade da fact_transactions?"},
        "expectations": {
            "expected_facts": [
                "Cita os limiares de drift (ex.: js_divergence > 0.2 ou p-valor < 0.05)",
                "Cita SLAs como frescor D-1 às 08:00 e limite de % de nulos",
            ],
            "guidelines": ["Baseia a resposta na base de conhecimento (runbooks/SLAs)"],
        },
    },
    {
        "inputs": {"query": "De onde vêm os dados da tabela gold.daily_corridor_volume?"},
        "expectations": {
            "expected_facts": [
                "Usa lineage para listar tabelas upstream (silver/bronze)",
            ],
            "guidelines": ["Responde em português do Brasil"],
        },
    },
    {
        "inputs": {"query": "O que significa a coluna status na fact_transactions?"},
        "expectations": {
            "expected_facts": [
                "Explica os valores APPROVED/PENDING/FAILED/HELD",
            ],
            "guidelines": ["Usa o glossário/descrição da tabela"],
        },
    },
]

# ---------------------------------------------------------------------------
# Custom routing judge — did the agent follow the diagnostic playbook and call
# the appropriate ops.* tools (in a sensible order) for the question?
# ---------------------------------------------------------------------------
routing_judge = make_judge(
    name="routing_quality",
    instructions=(
        "Você avalia se a copiloto de data-ops escolheu e ORDENOU bem suas ferramentas.\n"
        "Analise a execução em {{ trace }}.\n"
        "Para perguntas de diagnóstico (ex.: 'o dashboard está estranho'), uma boa execução tipicamente: "
        "(1) chama recent_failed_runs para ver falhas, (2) chama run_failure_detail no run que falhou, "
        "(3) usa dashboard_source_tables/table_lineage_upstream para achar as tabelas de origem, "
        "(4) considera drift_summary, e só então sintetiza. "
        "Para perguntas de glossário/SLA, usar table_glossary e/ou a busca na base de conhecimento já é adequado. "
        "Penalize chamadas irrelevantes, ausência de ferramenta quando claramente necessária, ou respostas "
        "inventadas sem chamar ferramenta.\n"
        "Responda com exatamente um destes valores: 'good_routing', 'acceptable_routing', 'poor_routing'."
    ),
    model=JUDGE_MODEL,
)


def run_eval():
    scorers = [
        Safety(),
        RelevanceToQuery(),
        Correctness(),
        RetrievalGroundedness(),
        routing_judge,
    ]
    results = mlflow.genai.evaluate(
        data=EVAL_DATA,
        predict_fn=predict_fn(),
        scorers=scorers,
    )

    # Tie this eval run to the prompt version under test. The agent
    # loads the same alias (REMESSA_PROMPT_ALIAS, default @production), so the
    # tag reflects exactly what was evaluated. Run twice with different aliases
    # to A/B compare prompt versions in the experiment.
    _, prompt_uri = load_system_prompt()
    client = mlflow.MlflowClient()
    client.set_tag(results.run_id, "prompt_name", PROMPT_NAME)
    client.set_tag(results.run_id, "prompt_uri", prompt_uri or "default(bundled)")

    print("[eval] run_id:", results.run_id)
    print("[eval] prompt:", prompt_uri or "default(bundled)")
    print("[eval] metrics:", results.metrics)
    return results


# ---------------------------------------------------------------------------
# Production monitoring — register sampled scorers on the endpoint experiment.
# ---------------------------------------------------------------------------
def register_monitoring_scorers(sample_rate: float = 0.5):
    from mlflow.genai.scorers import ScorerSamplingConfig

    # Register on the PRODUCTION experiment the app-hosted agent logs traces to
    # After the Model Serving -> App migration, the agent runs in the
    # headless App backend, which sends traces to its MLFLOW_EXPERIMENT_ID; point
    # monitoring at that same experiment so ~sample_rate of PRODUCTION traces get
    # scored. Override with REMESSA_PROD_EXPERIMENT (path) or MLFLOW_EXPERIMENT_ID
    # (id); falls back to the active experiment if neither is set.
    exp_path = os.environ.get("REMESSA_PROD_EXPERIMENT")
    exp_id = os.environ.get("MLFLOW_EXPERIMENT_ID")
    if exp_path:
        mlflow.set_experiment(exp_path)
        print(f"[monitor] experiment (path): {exp_path}")
    elif exp_id:
        mlflow.set_experiment(experiment_id=exp_id)
        print(f"[monitor] experiment (id): {exp_id}")

    for scorer in (Safety(), RelevanceToQuery(), routing_judge):
        name = getattr(scorer, "name", scorer.__class__.__name__.lower())
        registered = scorer.register(name=f"{name}_monitor")
        registered.start(sampling_config=ScorerSamplingConfig(sample_rate=sample_rate))
        print(f"[monitor] started {name}_monitor @ {sample_rate}")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "monitor":
        register_monitoring_scorers()
    else:
        run_eval()
