# Databricks notebook source
# remessa_setup :: ops_drift_tool — the agent's drift SQL tool
# ---------------------------------------------------------------------------
# ops.drift_summary is created here (not with the other ops.* tools) because its
# body is validated against the monitor's drift table at CREATE time — so the
# Lakehouse Monitor must have produced monitoring.fact_transactions_drift_metrics
# first.
#
# Fast (seconds). Depends on: monitor.

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()
print(f"catalog = {CATALOG}")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.drift_summary(
  table_name STRING COMMENT 'Fully-qualified gold table that is monitored.'
)
RETURNS STRING
COMMENT 'Returns columns showing SIGNIFICANT distribution drift in the most recent monitoring window (js_distance > 0.2 or chi-squared p-value < 0.05, drift_type CONSECUTIVE). Returns JSON [{{column_name, js_distance, chi_squared_pvalue, window_start, window_end}}]. Use to confirm whether a "weird dashboard" is explained by data drift.'
RETURN (
  WITH d AS (
    SELECT m.column_name, m.window.start AS window_start, m.window.end AS window_end,
           m.js_distance AS js_distance, m.chi_squared_test.pvalue AS chi_squared_pvalue
    FROM {CATALOG}.monitoring.fact_transactions_drift_metrics m
    WHERE m.drift_type = 'CONSECUTIVE' AND m.column_name IS NOT NULL
      AND m.window.end = (SELECT MAX(m2.window.end) FROM {CATALOG}.monitoring.fact_transactions_drift_metrics m2 WHERE m2.drift_type = 'CONSECUTIVE')
      AND (m.js_distance > 0.2 OR m.chi_squared_test.pvalue < 0.05)
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No significant drift found for ', table_name, ' in the latest monitoring window.')
    ELSE to_json(collect_list(struct(column_name, js_distance, chi_squared_pvalue, window_start, window_end)))
  END FROM d
)""")
print("✅ ops.drift_summary created")
