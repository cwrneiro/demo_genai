# Databricks notebook source
# remessa_setup :: ops_tools — the agent's ops.* SQL tools (non-drift)
# ---------------------------------------------------------------------------
# Unity Catalog functions the agent calls. These read system / information_schema
# tables only, so they can be created as soon as the schemas exist.
# The drift tool (ops.drift_summary) is created separately (setup/ops_drift_tool.py)
# because its body validates against the monitor's drift table.
#
# Fast (seconds). Depends on: bootstrap.

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()
print(f"catalog = {CATALOG}")


def run_sql(label, statement):
    print(f"  • {label}")
    spark.sql(statement)


run_sql("ops.recent_failed_runs", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.recent_failed_runs(
  hours INT COMMENT 'Lookback window in hours (e.g. 24 for "last night").'
)
RETURNS STRING
COMMENT 'Returns Remessa Databricks Job runs that FAILED, TIMED_OUT, errored, or finished with failures in the last N hours. Use this FIRST to answer "did last night''s loads run / did anything fail?". Scoped to Remessa-owned jobs (job/run name starts with "remessa"). Returns a JSON array of {{job_id, job_name, run_id, run_name, result_state, termination_code, started_at, ended_at}}, or a "no failed runs" message. System tables can lag minutes-to-hours.'
RETURN (
  WITH runs AS (
    SELECT job_id, run_id,
           MAX_BY(result_state, period_end_time)     AS result_state,
           MAX_BY(termination_code, period_end_time) AS termination_code,
           MAX(run_name)                             AS run_name,
           MIN(period_start_time)                    AS started_at,
           MAX(period_end_time)                      AS ended_at
    FROM system.lakeflow.job_run_timeline
    WHERE period_end_time >= now() - make_interval(0, 0, 0, 0, hours, 0, 0)
    GROUP BY job_id, run_id
  ),
  named AS (
    SELECT job_id, MAX_BY(name, change_time) AS job_name
    FROM system.lakeflow.jobs GROUP BY job_id
  ),
  failed AS (
    SELECT r.job_id, n.job_name, r.run_id, r.run_name,
           r.result_state, r.termination_code, r.started_at, r.ended_at
    FROM runs r
    LEFT JOIN named n ON r.job_id = n.job_id
    WHERE r.result_state IN ('FAILED','TIMED_OUT','ERROR','INTERNAL_ERROR','SUCCEEDED_WITH_FAILURES')
      AND (lower(n.job_name) LIKE 'remessa%' OR lower(r.run_name) LIKE 'remessa%')
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No failed job runs found in the last ', CAST(hours AS STRING), ' hour(s).')
    ELSE to_json(named_struct(
           'failed_run_count', count(*), 'window_hours', hours,
           'runs', slice(array_sort(collect_list(struct(
                 job_id, job_name, run_id, run_name, result_state, termination_code, started_at, ended_at)),
               (l, r) -> CASE WHEN l.ended_at > r.ended_at THEN -1 WHEN l.ended_at < r.ended_at THEN 1 ELSE 0 END), 1, 50)))
  END FROM failed
)""")

run_sql("ops.run_failure_detail", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.run_failure_detail(
  run_id BIGINT COMMENT 'The job-level run_id to inspect (as returned by recent_failed_runs).'
)
RETURNS STRING
COMMENT 'Given a job run_id, returns the per-task breakdown (task_key, result_state, termination_code, termination_type, ended_at, execution_duration_seconds) as JSON. Use to ROOT-CAUSE which task failed after recent_failed_runs flags a run.'
RETURN (
  WITH params AS (SELECT CAST(run_id AS STRING) AS want),
  tasks AS (
    SELECT t.task_key,
           MAX_BY(t.result_state, t.period_end_time)      AS result_state,
           MAX_BY(t.termination_code, t.period_end_time)  AS termination_code,
           MAX_BY(t.termination_type, t.period_end_time)  AS termination_type,
           MAX(t.period_end_time)                         AS ended_at,
           SUM(t.execution_duration_seconds)              AS execution_duration_seconds
    FROM system.lakeflow.job_task_run_timeline t, params p
    WHERE t.job_run_id = p.want OR t.run_id = p.want
    GROUP BY t.task_key
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No task-level records found for run_id ', CAST(run_id AS STRING), '. System tables can lag minutes-to-hours.')
    ELSE to_json(collect_list(struct(task_key, result_state, termination_code, termination_type, ended_at, execution_duration_seconds)))
  END FROM tasks
)""")

run_sql("ops.pipeline_status", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.pipeline_status(
  name STRING COMMENT 'Lakeflow/SDP pipeline name or substring (e.g. "remessa_medallion").'
)
RETURNS STRING
COMMENT 'Returns the recent update history and latest status of a Lakeflow pipeline matched by name (case-insensitive substring): up to 10 most recent updates as JSON. Use to check whether the medallion/ingestion pipeline refreshed successfully.'
RETURN (
  WITH params AS (SELECT lower(name) AS want),
  p AS (
    SELECT pipeline_id, MAX_BY(pl.name, change_time) AS pipeline_name
    FROM system.lakeflow.pipelines pl, params
    WHERE pl.delete_time IS NULL AND lower(pl.name) LIKE concat('%', params.want, '%')
    GROUP BY pipeline_id
  ),
  upd AS (
    SELECT u.pipeline_id, u.update_id,
           MAX(u.update_type)                        AS update_type,
           MAX_BY(u.result_state, u.period_end_time) AS result_state,
           MIN(u.period_start_time)                  AS started_at,
           MAX(u.period_end_time)                    AS ended_at
    FROM system.lakeflow.pipeline_update_timeline u
    JOIN p ON u.pipeline_id = p.pipeline_id
    GROUP BY u.pipeline_id, u.update_id
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No pipeline matching "', name, '" with recorded updates was found.')
    ELSE to_json(slice(array_sort(collect_list(struct(ended_at, pipeline_id, update_id, update_type, result_state, started_at)),
             (l, r) -> CASE WHEN l.ended_at > r.ended_at THEN -1 WHEN l.ended_at < r.ended_at THEN 1 ELSE 0 END), 1, 10))
  END FROM upd
)""")

run_sql("ops.table_lineage_upstream", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.table_lineage_upstream(
  table_name STRING COMMENT 'Fully-qualified table name catalog.schema.table to trace upstream from.'
)
RETURNS STRING
COMMENT 'Traces upstream (source) tables that feed a given table recursively, from system.access.table_lineage. Returns JSON [{{upstream_table, depth}}] (depth 1 = direct parent). Use to answer "where does this table / dashboard data come from?". Lineage populates after queries run and can lag.'
RETURN (
  WITH edges AS (
    SELECT DISTINCT lower(target_table_full_name) AS tgt, lower(source_table_full_name) AS src
    FROM system.access.table_lineage
    WHERE source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
      AND source_table_full_name <> target_table_full_name
  ),
  d1 AS (SELECT src AS node, 1 AS depth FROM edges WHERE tgt = lower(table_name)),
  d2 AS (SELECT e.src AS node, 2 AS depth FROM edges e JOIN d1 ON e.tgt = d1.node),
  d3 AS (SELECT e.src AS node, 3 AS depth FROM edges e JOIN d2 ON e.tgt = d2.node),
  d4 AS (SELECT e.src AS node, 4 AS depth FROM edges e JOIN d3 ON e.tgt = d3.node),
  d5 AS (SELECT e.src AS node, 5 AS depth FROM edges e JOIN d4 ON e.tgt = d4.node),
  distinct_up AS (
    SELECT node, MIN(depth) AS depth FROM (
      SELECT * FROM d1 UNION ALL SELECT * FROM d2 UNION ALL SELECT * FROM d3
      UNION ALL SELECT * FROM d4 UNION ALL SELECT * FROM d5)
    WHERE node <> lower(table_name) GROUP BY node
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No upstream lineage found for ', table_name, '. Lineage populates after the table is read/written and can lag.')
    ELSE to_json(array_sort(collect_list(struct(node AS upstream_table, depth)),
           (l, r) -> CASE WHEN l.depth < r.depth THEN -1 WHEN l.depth > r.depth THEN 1 ELSE 0 END))
  END FROM distinct_up
)""")

run_sql("ops.dashboard_source_tables", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.dashboard_source_tables(
  dashboard_id STRING COMMENT 'The dashboard id (entity_id) whose source tables you want.'
)
RETURNS STRING
COMMENT 'Returns the tables that feed a given dashboard, from system.access.table_lineage filtered to dashboard entities. Returns JSON [{{source_table, last_seen}}]. Use to find which tables drive "the corridor economics dashboard". Lineage can lag.'
RETURN (
  SELECT CASE WHEN count(*) = 0
    THEN concat('No source tables recorded for dashboard_id "', dashboard_id, '". Verify the id; dashboard lineage can lag.')
    ELSE to_json(collect_list(struct(source_table, last_seen)))
  END FROM (
    SELECT lower(source_table_full_name) AS source_table, MAX(event_time) AS last_seen
    FROM system.access.table_lineage
    WHERE entity_id = dashboard_id
      AND entity_type IN ('DASHBOARD_V3','DASHBOARD','LEGACY_DASHBOARD','DBSQL_DASHBOARD')
      AND source_table_full_name IS NOT NULL
    GROUP BY lower(source_table_full_name))
)""")

run_sql("ops.job_cost", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.job_cost(
  job_id BIGINT COMMENT 'The job_id to estimate cost for.',
  days INT COMMENT 'Lookback window in days.'
)
RETURNS STRING
COMMENT 'Estimates USD cost of a Databricks Job over the last N days from system.billing.usage joined to list_prices. Returns JSON {{job_id, window_days, estimated_cost_usd, currency, by_sku}}. Billing can lag a few hours.'
RETURN (
  WITH u AS (
    SELECT us.sku_name, us.usage_quantity FROM system.billing.usage us
    WHERE us.usage_metadata.job_id = CAST(job_id AS STRING) AND us.usage_date >= current_date() - days
  ),
  agg AS (
    SELECT u.sku_name, SUM(u.usage_quantity) AS usage_quantity,
           SUM(u.usage_quantity * try_cast(lp.pricing.default AS DOUBLE)) AS cost_usd
    FROM u LEFT JOIN system.billing.list_prices lp ON u.sku_name = lp.sku_name AND lp.price_end_time IS NULL
    GROUP BY u.sku_name
  )
  SELECT CASE WHEN count(*) = 0
    THEN concat('No billing usage found for job_id ', CAST(job_id AS STRING), ' in the last ', CAST(days AS STRING), ' day(s).')
    ELSE to_json(named_struct('job_id', CAST(job_id AS STRING), 'window_days', days,
           'estimated_cost_usd', round(sum(cost_usd), 2), 'currency', 'USD',
           'by_sku', collect_list(struct(sku_name, round(cost_usd, 2) AS cost_usd, usage_quantity))))
  END FROM agg
)""")

run_sql("ops.table_glossary", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.ops.table_glossary(
  table_name STRING COMMENT 'Table name, either fully-qualified catalog.schema.table or just the table name.'
)
RETURNS STRING
COMMENT 'Returns the business/technical description of a table in {CATALOG}: the table COMMENT plus each column''s name, data_type and COMMENT. Returns JSON {{table, description, columns}}. Use to explain what a table or its columns mean.'
RETURN (
  WITH params AS (SELECT lower(table_name) AS want),
  info AS (
    SELECT c.column_name, c.data_type, c.comment AS col_comment
    FROM {CATALOG}.information_schema.columns c, params
    WHERE lower(concat_ws('.', c.table_catalog, c.table_schema, c.table_name)) = params.want
       OR lower(c.table_name) = params.want
  ),
  tbl AS (
    SELECT t.comment AS table_comment FROM {CATALOG}.information_schema.tables t, params
    WHERE lower(concat_ws('.', t.table_catalog, t.table_schema, t.table_name)) = params.want
       OR lower(t.table_name) = params.want LIMIT 1
  )
  SELECT CASE WHEN (SELECT count(*) FROM info) = 0
    THEN concat('No catalog metadata found for "', table_name, '".')
    ELSE to_json(named_struct('table', table_name, 'description', (SELECT table_comment FROM tbl),
           'columns', (SELECT collect_list(struct(column_name, data_type, col_comment)) FROM info)))
  END
)""")

print("✅ ops.* tools created (drift tool created separately, after the monitor)")
