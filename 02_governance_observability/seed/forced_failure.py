# Databricks notebook source
# ============================================================================
# remessa_seed_activity :: forced_failure task (governance)
# ----------------------------------------------------------------------------
# Deliberately FAILS to simulate "last night's broken load" — this is the
# failed run the copilot root-causes for the canonical demo question:
#   "O dashboard de corridor economics ta estranho hoje de manha. O que aconteceu?"
#
# The failure message is human/LLM-legible: it names the table, the expectation
# that "failed", and the symptom (corridor economics), so ops.run_failure_detail()
# surfaces a meaningful root cause.
#
# We raise a Python exception (NOT spark.sql raise_error) so the descriptive
# message is the task's error verbatim — no SQL string-literal escaping issues.
#
# This task is the LAST task and is EXPECTED to fail (run_if = ALL_DONE). The job
# run shows FAILED — intentional demo content (lands in system.lakeflow as a
# FAILED task run).
# ============================================================================

dbutils.widgets.text("catalog", "dataops_catalog")
catalog = dbutils.widgets.get("catalog").strip()

ERROR_MESSAGE = (
    "DATA_QUALITY_EXPECTATION_FAILED: nightly load of "
    f"{catalog}.silver.transactions violated expectation "
    "valid_corridor -- 18.4 percent of rows had a malformed corridor "
    "(NULL / unexpected currency pair) after an upstream FX feed schema change. "
    "Downstream gold.fact_transactions and the Corridor Economics dashboard are "
    "stale/skewed. Action: re-run ingestion after the FX feed is corrected."
)

print("[forced_failure] Simulating failed nightly load of corridor economics tables...")
raise RuntimeError(ERROR_MESSAGE)
