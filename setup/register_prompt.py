# Databricks notebook source
# remessa_setup :: register_prompt — register the agent's system prompt (UC Prompt Registry)
# ---------------------------------------------------------------------------
# Two-app architecture: the agent itself is HOSTED BY THE `remessa-agent-backend`
# App (it loads this `@production` prompt at startup via load_system_prompt()).
# The setup job therefore only needs to REGISTER the prompt — it does NOT log or
# serve a model (no UC model, no Model Serving endpoint).
#
# The prompt text is sourced from `03_agent/agent/prompts.py`, which must stay in
# sync with the backend's `04_app/remessa-agent-backend/agent_server/prompts.py`
# (same SYSTEM_PROMPT_DEFAULT). The backend falls back to its bundled default if
# the registry is unavailable.
#
# Fast (seconds). Depends on: bootstrap (the `agents` schema).

# COMMAND ----------

# MAGIC %pip install -q "mlflow==3.6.0"
# MAGIC %restart_python

# COMMAND ----------

import os, sys

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

# Resolve repo root so we can import the agent's prompt source (the canonical text).
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = _nb.rsplit("/setup/", 1)[0]
if not REPO_ROOT.startswith("/Workspace"):
    REPO_ROOT = "/Workspace" + REPO_ROOT
AGENT_DIR = f"{REPO_ROOT}/03_agent/agent"
os.environ["DEMO_CATALOG"] = CATALOG     # so PROMPT_NAME resolves to this catalog
sys.path.insert(0, AGENT_DIR)
print(f"catalog = {CATALOG}; prompt source = {AGENT_DIR}/prompts.py")

import mlflow
mlflow.set_registry_uri("databricks-uc")

from prompts import PROMPT_NAME, SYSTEM_PROMPT_DEFAULT
pv = mlflow.genai.register_prompt(name=PROMPT_NAME, template=SYSTEM_PROMPT_DEFAULT,
                                  commit_message="Initial deployment",
                                  tags={"agent": "remessa_dataops_copilot", "lang": "pt-BR"})
mlflow.genai.set_prompt_alias(PROMPT_NAME, alias="production", version=pv.version)
print(f"✅ prompt registered: {PROMPT_NAME} v{pv.version} @production")
