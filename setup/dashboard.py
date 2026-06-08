# Databricks notebook source
# remessa_setup :: dashboard — the AI/BI dashboard with your catalog substituted
# ---------------------------------------------------------------------------
# The dashboard template ships with the bundle but pins the catalog literally.
# We author it here with YOUR catalog substituted, so it works for any catalog.
#
# Fast (seconds). Depends on: ingest (the gold tables it queries must exist).

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
dbutils.widgets.text("warehouse_name", "Serverless Starter Warehouse", "SQL warehouse (by name)")
CATALOG = dbutils.widgets.get("catalog").strip()
WAREHOUSE_NAME = dbutils.widgets.get("warehouse_name").strip()

w = WorkspaceClient()
WAREHOUSE_ID = next((x.id for x in w.warehouses.list() if x.name == WAREHOUSE_NAME), None)
assert WAREHOUSE_ID, f"No SQL warehouse named '{WAREHOUSE_NAME}'. Set the warehouse_name widget."

# Resolve the repo root from this notebook's own workspace path so we can read the
# dashboard template the bundle synced alongside it.
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = _nb.rsplit("/setup/", 1)[0]
if not REPO_ROOT.startswith("/Workspace"):
    REPO_ROOT = "/Workspace" + REPO_ROOT
DASHBOARD_TEMPLATE = f"{REPO_ROOT}/resources/remessa_ops.lvdash.json"
DISPLAY_NAME = "Remessa — Corridor Economics & Ops Health"

serialized_dashboard = open(DASHBOARD_TEMPLATE, encoding="utf-8").read().replace("dataops_catalog", CATALOG)
existing = next((d for d in w.lakeview.list() if d.display_name == DISPLAY_NAME), None)
if existing:
    dash = w.lakeview.update(dashboard_id=existing.dashboard_id,
                             dashboard=Dashboard(display_name=DISPLAY_NAME,
                                                 serialized_dashboard=serialized_dashboard, warehouse_id=WAREHOUSE_ID))
else:
    dash = w.lakeview.create(dashboard=Dashboard(display_name=DISPLAY_NAME,
                                                 serialized_dashboard=serialized_dashboard, warehouse_id=WAREHOUSE_ID))
w.lakeview.publish(dashboard_id=dash.dashboard_id, warehouse_id=WAREHOUSE_ID)
print(f"✅ dashboard published: {dash.dashboard_id}")
