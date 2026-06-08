# Databricks notebook source
# remessa_setup :: monitor — Lakehouse Monitor on gold.fact_transactions
# ---------------------------------------------------------------------------
# A TimeSeries monitor. Creation is asynchronous: it starts PENDING, becomes
# ACTIVE, then a refresh produces the drift/profile tables. We create it, wait for
# ACTIVE, trigger a refresh, and wait for the drift table to materialize — because
# the ops_drift_tool task validates its SQL against that table.
#
# LONG (~25-40 min, mostly waiting on the managed service). Depends on: ingest.
# Runs in parallel with vector_search.

# COMMAND ----------

# MAGIC %pip install -q "databricks-sdk>=0.91.0"
# MAGIC %restart_python
# MAGIC
# MAGIC # The serverless runtime ships an older databricks-sdk; we install a current one
# MAGIC # so the Lakehouse Monitoring `data_quality` API used below exists.

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dataquality import (
    Monitor, DataProfilingConfig, TimeSeriesConfig, AggregationGranularity, Refresh,
)

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

w = WorkspaceClient()
table_info = w.tables.get(full_name=f"{CATALOG}.gold.fact_transactions")
out_schema = w.schemas.get(full_name=f"{CATALOG}.monitoring")
MONITORED_TABLE_ID = table_info.table_id
USER = w.current_user.me().user_name
ASSETS_DIR = f"/Workspace/Users/{USER}/monitoring/fact_transactions"
print(f"monitored table_id = {MONITORED_TABLE_ID}")

try:
    mon = w.data_quality.get_monitor(object_type="table", object_id=MONITORED_TABLE_ID)
    print("monitor already exists")
except Exception:
    mon = w.data_quality.create_monitor(monitor=Monitor(
        object_type="table", object_id=MONITORED_TABLE_ID,
        data_profiling_config=DataProfilingConfig(
            assets_dir=ASSETS_DIR,
            output_schema_id=out_schema.schema_id,
            time_series=TimeSeriesConfig(
                timestamp_column="event_ts",
                granularities=[AggregationGranularity.AGGREGATION_GRANULARITY_1_DAY]),
        )))
    print("monitor created")

# Wait for ACTIVE.
for _ in range(60):
    status = str(w.data_quality.get_monitor(object_type="table", object_id=MONITORED_TABLE_ID).data_profiling_config.status)
    if "ACTIVE" in status:
        break
    print(f"   monitor {status} ...")
    time.sleep(20)

# Trigger a refresh and wait for the drift table to appear. The first refresh on a
# fresh monitor can take ~25-30 min to materialize the output tables, so we wait up
# to ~40 min. The ops_drift_tool task validates its SQL against this table.
w.data_quality.create_refresh(object_type="table", object_id=MONITORED_TABLE_ID,
                              refresh=Refresh(object_type="table", object_id=MONITORED_TABLE_ID))
print("refresh triggered; waiting for drift table (up to ~40 min) ...")
tabs = []
for _ in range(120):
    tabs = [t.name for t in w.tables.list(catalog_name=CATALOG, schema_name="monitoring")]
    if "fact_transactions_drift_metrics" in tabs:
        break
    time.sleep(20)
assert "fact_transactions_drift_metrics" in tabs, (
    "Monitor drift table did not materialize in time. Re-run this task once the "
    "monitor refresh completes (it is idempotent) to finish the remaining steps.")
print(f"✅ monitor output tables: {tabs}")
