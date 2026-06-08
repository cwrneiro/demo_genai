"""Deploy the registered Remessa data-ops agent to Model Serving.

Deploys ${catalog}.agents.dataops_copilot to a serving endpoint.
databricks.agents.deploy() derives the endpoint name from the model; we pin the
contract name remessa_dataops_copilot via endpoint_name. Deployment is async
(~15 min) — poll with manage_serving_endpoint(action="get") or the SDK.
"""
import os
import sys

from databricks import agents
from mlflow import MlflowClient

# Catalog is read from the environment (DEMO_CATALOG) to match log_model.py;
# defaults to dataops_catalog.
CATALOG = os.environ.get("DEMO_CATALOG", "dataops_catalog")
REGISTERED_MODEL = f"{CATALOG}.agents.dataops_copilot"
ENDPOINT_NAME = "remessa_dataops_copilot"


def latest_version(name):
    c = MlflowClient(registry_uri="databricks-uc")
    versions = c.search_model_versions(f"name='{name}'")
    return max(int(v.version) for v in versions)


if __name__ == "__main__":
    version = sys.argv[1] if len(sys.argv) > 1 else str(latest_version(REGISTERED_MODEL))
    print(f"[deploy] deploying {REGISTERED_MODEL} v{version} -> endpoint {ENDPOINT_NAME}")
    deployment = agents.deploy(
        REGISTERED_MODEL,
        version,
        endpoint_name=ENDPOINT_NAME,
        scale_to_zero=True,
        tags={"project": "remessa-ai", "source": "wave2"},
    )
    print("[deploy] kicked off. endpoint:", getattr(deployment, "endpoint_name", ENDPOINT_NAME))
    print("[deploy] poll status: databricks.agents endpoint or manage_serving_endpoint(get).")
