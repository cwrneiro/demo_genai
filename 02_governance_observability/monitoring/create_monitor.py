#!/usr/bin/env python3
"""
Lakehouse Monitoring (Data Profiling) - TimeSeries monitor on
${catalog}.gold.fact_transactions.

Owned by: governance (schema `monitoring`).

Produces two output Delta tables in the `monitoring` schema:
  - ${catalog}.monitoring.fact_transactions_profile_metrics
  - ${catalog}.monitoring.fact_transactions_drift_metrics

Profile type : TimeSeries (timestamp col event_ts, daily granularity).
Why SDK not MCP: the manage_uc_monitors MCP tool only creates Snapshot
monitors. TimeSeries requires the Python SDK (w.data_quality).

Run locally:
    DATABRICKS_CONFIG_PROFILE=<your-profile> python create_monitor.py
"""
import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dataquality import (
    Monitor,
    DataProfilingConfig,
    TimeSeriesConfig,
    AggregationGranularity,
)

# Catalog + auth come from the environment so this retargets to any workspace.
# DEMO_CATALOG defaults to dataops_catalog; auth honors the standard
# DATABRICKS_CONFIG_PROFILE / DATABRICKS_HOST env (no hardcoded profile).
CATALOG = os.environ.get("DEMO_CATALOG", "dataops_catalog")
SCHEMA = "gold"
TABLE = "fact_transactions"
OUTPUT_SCHEMA = "monitoring"
TIMESTAMP_COL = "event_ts"

w = WorkspaceClient()
USER = w.current_user.me().user_name
ASSETS_DIR = f"/Workspace/Users/{USER}/monitoring/{TABLE}"

full_table = f"{CATALOG}.{SCHEMA}.{TABLE}"
table_info = w.tables.get(full_table)
output_schema_info = w.schemas.get(f"{CATALOG}.{OUTPUT_SCHEMA}")

print(f"Creating TimeSeries monitor on {full_table} ...")
print(f"  object_id (table_id)   = {table_info.table_id}")
print(f"  output_schema_id       = {output_schema_info.schema_id}")
print(f"  output schema          = {CATALOG}.{OUTPUT_SCHEMA}")

try:
    monitor = w.data_quality.get_monitor(
        object_type="table",
        object_id=table_info.table_id,
    )
    print(f"Monitor already exists: {monitor.data_profiling_config.status}")
except Exception as e:  # noqa: BLE001 - not found / older SDK error shape
    if "NOT_FOUND" not in str(e).upper() and "NOT FOUND" not in str(e).upper():
        print(f"Could not fetch existing monitor, attempting create: {type(e).__name__}: {e}")
    monitor = w.data_quality.create_monitor(
        monitor=Monitor(
            object_type="table",
            object_id=table_info.table_id,
            data_profiling_config=DataProfilingConfig(
                assets_dir=ASSETS_DIR,
                output_schema_id=output_schema_info.schema_id,
                time_series=TimeSeriesConfig(
                    timestamp_column=TIMESTAMP_COL,
                    granularities=[AggregationGranularity.AGGREGATION_GRANULARITY_1_DAY],
                ),
            ),
        ),
    )
print(f"Monitor status: {monitor.data_profiling_config.status}")

# Kick off the first refresh so the profile/drift tables populate.
from databricks.sdk.service.dataquality import Refresh

status = str(monitor.data_profiling_config.status)
if "PENDING" in status:
    print("Monitor is still PENDING; rerun this script after it becomes ACTIVE to trigger refresh.")
else:
    try:
        refresh = w.data_quality.create_refresh(
            object_type="table",
            object_id=table_info.table_id,
            refresh=Refresh(object_type="table", object_id=table_info.table_id),
        )
        print(f"Refresh triggered: {refresh}")
    except Exception as e:  # noqa: BLE001
        if "MONITOR_STATUS_PENDING" in str(e) or "PENDING" in str(e).upper():
            print("Monitor is still PENDING; rerun this script after it becomes ACTIVE to trigger refresh.")
        else:
            raise
print(
    "Output tables (once refresh completes):\n"
    f"  {CATALOG}.{OUTPUT_SCHEMA}.{TABLE}_profile_metrics\n"
    f"  {CATALOG}.{OUTPUT_SCHEMA}.{TABLE}_drift_metrics"
)
