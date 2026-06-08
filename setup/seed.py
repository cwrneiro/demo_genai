# Databricks notebook source
# remessa_setup :: seed — seed the demo anomaly (the "broken nightly load")
# ---------------------------------------------------------------------------
# Triggers the deployed remessa_seed_activity job: it injects a skewed batch of
# transactions, reruns the pipeline, refreshes the monitor, and then a second task
# FAILS ON PURPOSE to create a real failed run in system.lakeflow (that failed
# sub-run is the demo artifact `ops.recent_failed_runs` later finds).
#
# This task waits for the seed job but does NOT assert success: the forced_failure
# task ending in ERROR is expected and must not fail the setup run.
#
# ~5-10 min. Depends on: monitor (the seed refreshes the monitor it created).

import time
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

w = WorkspaceClient()

# Resolve the monitored table id (gold.fact_transactions) by lookup, so this task
# is self-contained — no value needs to be threaded from the monitor task.
MONITORED_TABLE_ID = w.tables.get(full_name=f"{CATALOG}.gold.fact_transactions").table_id
print(f"monitored table_id = {MONITORED_TABLE_ID}")


def find_job(name):
    job = next((j for j in w.jobs.list(name=name)), None)
    assert job, f"Job '{name}' not found — did the bundle deploy succeed?"
    return job.job_id


job_id = find_job("remessa_seed_activity")
print(f"[remessa_seed_activity] starting (job_id={job_id}) ...")
run = w.jobs.run_now(job_id=job_id, notebook_params={
    "catalog": CATALOG,
    "monitored_table_id": MONITORED_TABLE_ID,
})
while True:
    r = w.jobs.get_run(run_id=run.run_id)
    life = r.state.life_cycle_state.value if r.state and r.state.life_cycle_state else "?"
    result = r.state.result_state.value if r.state and r.state.result_state else ""
    print(f"   remessa_seed_activity: {life} {result}")
    if life in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
        break
    time.sleep(20)

# The forced_failure task ends in ERROR by design — that is the demo's failed run,
# not a setup error. We intentionally do NOT raise on it.
print("✅ seed complete (the forced_failure task ERROR is intentional).")
print("   The copilot can now diagnose: failed run → root-cause task → lineage → drift → metrics.")
