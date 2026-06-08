"""Headless MLflow AgentServer entrypoint for the Remessa data-ops agent.

Based on databricks/app-templates → agent-langgraph/agent_server/start_server.py,
but HEADLESS: ``AgentServer("ResponsesAgent")`` is created WITHOUT
``enable_chat_proxy=True`` — this app exposes only the ``/invocations`` Responses
API contract, no bundled chat UI. The existing AppKit UI
(``04_app/remessa-dataops-copilot``) calls this backend as the end user.
"""
from pathlib import Path

from dotenv import load_dotenv
from mlflow.genai.agent_server import AgentServer, setup_mlflow_git_based_version_tracking

# Load env vars from .env before importing the agent for proper auth
load_dotenv(dotenv_path=Path(__file__).parent.parent / ".env", override=True)

# Need to import the agent to register the @invoke/@stream functions with the server
import agent_server.agent  # noqa: E402,F401

# HEADLESS: no enable_chat_proxy=True, so no chat UI proxy is started.
agent_server = AgentServer("ResponsesAgent")

# Define the app as a module level variable to enable multiple workers
app = agent_server.app  # noqa: F841
setup_mlflow_git_based_version_tracking()


def main():
    agent_server.run(app_import_string="agent_server.start_server:app")
