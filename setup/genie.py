# Databricks notebook source
# remessa_setup :: genie — Genie space over the governed metric view (best-effort)
# ---------------------------------------------------------------------------
# The agent's analytics tool calls a Genie space over metrics.transactions_metrics.
# Genie is OPTIONAL: if creation fails the rest of the demo still works (the agent
# simply won't have the analytics tool). This task NEVER fails the job — it always
# exits green. It prints the space id (and publishes it as a task value); pass that
# id to the `remessa-agent-backend` bundle as `--var genie_space_id=<id>` so the
# app-hosted agent can bind the Genie analytics tool.
#
# Fast (seconds). Depends on: metric_view.

import json
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
dbutils.widgets.text("warehouse_name", "Serverless Starter Warehouse", "SQL warehouse (by name)")
CATALOG = dbutils.widgets.get("catalog").strip()
WAREHOUSE_NAME = dbutils.widgets.get("warehouse_name").strip()

w = WorkspaceClient()
WAREHOUSE_ID = next((x.id for x in w.warehouses.list() if x.name == WAREHOUSE_NAME), None)

TITLE = "Remessa Corridor Metrics"
GENIE_SPACE_ID = ""
try:
    assert WAREHOUSE_ID, f"No SQL warehouse named '{WAREHOUSE_NAME}'."
    # Idempotent: reuse an existing space with this title if one is already there.
    existing = w.api_client.do("GET", "/api/2.0/genie/spaces")
    for s in (existing.get("spaces") or []):
        if (s.get("title") or s.get("display_name")) == TITLE:
            GENIE_SPACE_ID = s.get("space_id", "") or s.get("id", "")
            break
    if GENIE_SPACE_ID:
        print(f"✅ Genie space already exists: {GENIE_SPACE_ID}")
    else:
        # serialized_space is a versioned export proto (v2): the data sources live
        # under data_sources.tables[].identifier. title/description/warehouse_id are
        # passed as top-level fields (NOT inside serialized_space).
        serialized = json.dumps({
            "version": 2,
            "data_sources": {"tables": [{"identifier": f"{CATALOG}.metrics.transactions_metrics"}]},
        })
        resp = w.api_client.do("POST", "/api/2.0/genie/spaces", body={
            "warehouse_id": WAREHOUSE_ID,
            "title": TITLE,
            "description": "Genie over the governed transactions metric view.",
            "serialized_space": serialized,
        })
        GENIE_SPACE_ID = resp.get("space_id", "") or resp.get("id", "")
        print(f"✅ Genie space created: {GENIE_SPACE_ID}")
except Exception as e:
    print(f"⚠️  Genie space not created automatically: {e}")
    print("   Create one in the UI over metrics.transactions_metrics; the agent works without it.")

# Surface the space id for downstream use (pass to the agent-backend bundle as
# --var genie_space_id). Also published as a task value for any in-job consumer.
print(f"GENIE_SPACE_ID={GENIE_SPACE_ID or '(none — agent will run without the Genie tool)'}")
dbutils.jobs.taskValues.set("genie_space_id", GENIE_SPACE_ID)
