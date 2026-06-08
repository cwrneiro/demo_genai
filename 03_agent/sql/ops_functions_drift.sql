-- =====================================================================
-- ops.drift_summary (run after governance creates monitoring.*)
-- Owner: agent.  Depends on monitoring.fact_transactions_drift_metrics
-- (Lakehouse Monitoring TimeSeries drift output).
--
-- NOTE: A SQL UDF body is validated against the catalog at CREATE time, so
-- this cannot be created until monitoring.fact_transactions_drift_metrics
-- exists. The column names below follow the standard Lakehouse Monitoring
-- drift_metrics schema; verify them against the real table in the target workspace
-- before running (DESCRIBE the table; common fields: window STRUCT<start,end>,
-- column_name, drift_type, js_distance, chi_squared_test STRUCT<statistic,pvalue>).
-- =====================================================================

CREATE OR REPLACE FUNCTION ${catalog}.ops.drift_summary(
  table_name STRING COMMENT 'Fully-qualified gold table that is monitored (e.g. ${catalog}.gold.fact_transactions).'
)
RETURNS STRING
COMMENT 'Returns the columns showing SIGNIFICANT distribution drift in the most recent monitoring window for a monitored table, from Lakehouse Monitoring drift output (monitoring.fact_transactions_drift_metrics). Flags a column when js_distance > 0.2 or the chi-squared test p-value < 0.05 versus the previous window (drift_type CONSECUTIVE). Returns JSON [{column_name, js_distance, chi_squared_pvalue, window_start, window_end}]. Use to confirm whether a "weird dashboard" is explained by data drift (e.g. a spike in FAILED status or missing corridor). Returns a message if no monitoring data or no significant drift is found.'
RETURN (
  WITH d AS (
    SELECT m.column_name,
           m.window.start AS window_start,
           m.window.end   AS window_end,
           m.js_distance  AS js_distance,
           m.chi_squared_test.pvalue AS chi_squared_pvalue
    FROM ${catalog}.monitoring.fact_transactions_drift_metrics m
    WHERE m.drift_type = 'CONSECUTIVE'
      AND m.column_name IS NOT NULL
      AND m.window.end = (
        SELECT MAX(m2.window.end)
        FROM ${catalog}.monitoring.fact_transactions_drift_metrics m2
        WHERE m2.drift_type = 'CONSECUTIVE'
      )
      AND (m.js_distance > 0.2 OR m.chi_squared_test.pvalue < 0.05)
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No significant drift found for ', table_name,
                ' in the latest monitoring window (or monitoring has not run yet).')
    ELSE to_json(collect_list(struct(
           column_name, js_distance, chi_squared_pvalue, window_start, window_end)))
  END
  FROM d
);
