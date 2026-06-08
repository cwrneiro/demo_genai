# Databricks notebook source
# remessa_setup :: metric_view — governed transaction metric view
# ---------------------------------------------------------------------------
# One semantic definition (MEASURE()) shared by Genie, AI/BI, SQL and the agent.
# Fast (seconds). Depends on: ingest (gold.fact_transactions must be populated).

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()
print(f"catalog = {CATALOG}")

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.metrics.transactions_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: {CATALOG}.gold.fact_transactions
comment: "Remessa AI — governed transaction KPIs (volume, approval rate, FX spread) for dashboards, Genie, and the data-ops copilot."

joins:
  - name: fx
    source: {CATALOG}.gold.fx_rates
    "on": >-
      source.event_date = fx.rate_date
      AND source.source_currency = fx.source_currency
      AND source.target_currency = fx.target_currency

dimensions:
  - name: Transaction Date
    expr: source.event_date
    comment: "Calendar day of the transaction (daily grain for 'today' analysis)."
  - name: Transaction Month
    expr: DATE_TRUNC('MONTH', source.event_ts)
    comment: "Calendar month of the transaction (from event_ts)."
  - name: Corridor
    expr: source.corridor
    comment: "Currency corridor, e.g. BRL->USD."
  - name: Customer Type
    expr: source.customer_type
    comment: "PF (pessoa física) or PJ (pessoa jurídica)."
  - name: Status
    expr: source.status
    comment: "Transaction status: APPROVED / PENDING / FAILED / HELD."

measures:
  - name: Total Volume
    expr: SUM(source.send_amount)
    comment: "Total amount sent in BRL."
  - name: Txn Count
    expr: COUNT(1)
    comment: "Number of transactions."
  - name: Approval Rate
    expr: COUNT(1) FILTER (WHERE source.status = 'APPROVED') * 1.0 / COUNT(1)
    comment: "Share of transactions in APPROVED status."
  - name: Active Customers
    expr: COUNT(DISTINCT source.customer_id)
    comment: "Distinct customers transacting."
  - name: Avg FX Spread
    expr: AVG(fx.spread)
    comment: "Average FX spread for the matched daily rate (from gold.fx_rates)."
$$
""")

_m = spark.sql(f"SELECT MEASURE(`Txn Count`) c, MEASURE(`Approval Rate`) a FROM {CATALOG}.metrics.transactions_metrics").collect()[0]
print(f"✅ metric view ready — Txn Count={_m['c']:,}, Approval Rate={_m['a']:.4f}")
