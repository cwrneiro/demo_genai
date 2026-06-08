"""Log and register the Remessa data-ops agent to Unity Catalog.

Run inside Databricks (serverless notebook/job) AFTER:
  - governance has created monitoring.* and ops.drift_summary exists, and
  - the Genie space exists (set GENIE_SPACE_ID below or via agent.GENIE_SPACE_ID).

CRITICAL: resources= MUST list EVERY serving endpoint, UC function,
VS index AND the Genie space the agent touches, or the deployed endpoint 401s.
"""
import mlflow
from mlflow.models.resources import (
    DatabricksFunction,
    DatabricksServingEndpoint,
    DatabricksVectorSearchIndex,
    DatabricksGenieSpace,
    DatabricksSQLWarehouse,
    DatabricksTable,
)
from databricks_langchain import VectorSearchRetrieverTool
from unitycatalog.ai.langchain.toolkit import UnityCatalogTool

import agent as agent_mod
from agent import (
    AGENT,
    CATALOG,
    LLM_ENDPOINT,
    VS_EMBEDDING_ENDPOINT,
    GENIE_SPACE_ID,
    GENIE_WAREHOUSE_ID,
    GENIE_SOURCE_TABLES,
)
from prompts import PROMPT_NAME, load_system_prompt

mlflow.set_registry_uri("databricks-uc")

REGISTERED_MODEL = f"{CATALOG}.agents.dataops_copilot"

# --- Collect resources for automatic auth passthrough ----------------------
resources = [
    DatabricksServingEndpoint(endpoint_name=LLM_ENDPOINT),
    DatabricksServingEndpoint(endpoint_name=VS_EMBEDDING_ENDPOINT),  # VS managed embeddings
]

for tool in AGENT.tools:
    if isinstance(tool, UnityCatalogTool):
        resources.append(DatabricksFunction(function_name=tool.uc_function_name))
    elif isinstance(tool, VectorSearchRetrieverTool):
        resources.extend(tool.resources)  # VS index + embedding endpoint

# Genie space (Analytics tool node, wired in #6). The Genie space resource only
# authorizes the Conversation API; Genie then runs generated SQL on a warehouse
# against the metric view + its source table. The deployed agent's passthrough
# credential needs ALL THREE (space + warehouse + tables) or the SQL fails
# server-side with MessageStatus.FAILED (no auth error, the message just FAILs).
if GENIE_SPACE_ID:
    resources.append(DatabricksGenieSpace(genie_space_id=GENIE_SPACE_ID))
    resources.append(DatabricksSQLWarehouse(warehouse_id=GENIE_WAREHOUSE_ID))
    for tbl in GENIE_SOURCE_TABLES:
        resources.append(DatabricksTable(table_name=tbl))

# De-duplicate resources (defensive: VS index/embedding can appear twice).
seen, deduped = set(), []
for r in resources:
    key = (type(r).__name__, str(getattr(r, "to_dict", lambda: r.__dict__)()))
    if key not in seen:
        seen.add(key)
        deduped.append(r)
resources = deduped

print("[log_model] resources:")
for r in resources:
    print("   -", r)

input_example = {"input": [{"role": "user", "content": "Quais jobs falharam nas últimas 24h?"}]}

with mlflow.start_run(run_name="dataops_copilot"):
    # Record which versioned prompt this model build was logged with.
    # The agent loads the @production alias dynamically at serving time, so the
    # alias can be repointed without re-logging; this tag documents the version
    # current at log time, tying model version <-> prompt version.
    _, prompt_uri = load_system_prompt()
    mlflow.log_param("prompt_name", PROMPT_NAME)
    mlflow.set_tag("prompt_uri", prompt_uri or "default(bundled)")

    model_info = mlflow.pyfunc.log_model(
        name="agent",
        python_model="agent.py",
        # prompts.py holds the versioned-prompt loader agent.py imports; it MUST
        # ship with the model or the served endpoint fails on import.
        code_paths=["prompts.py"],
        input_example=input_example,
        resources=resources,
        pip_requirements=[
            "mlflow==3.6.0",
            "databricks-langchain",
            "langgraph==0.3.4",
            "databricks-vectorsearch",
            "unitycatalog-ai",
            "pydantic",
        ],
    )
    print("[log_model] model_uri:", model_info.model_uri)

uc = mlflow.register_model(model_uri=model_info.model_uri, name=REGISTERED_MODEL)
print(f"[log_model] registered {uc.name} version {uc.version}")
