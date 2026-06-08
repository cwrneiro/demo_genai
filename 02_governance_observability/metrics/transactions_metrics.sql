-- ============================================================================
-- metrics.transactions_metrics  —  Unity Catalog Metric View (governance)
-- ----------------------------------------------------------------------------
-- Source: ${catalog}.gold.fact_transactions
-- Requires DBR 17.2+ (YAML version 1.1). Query measures via MEASURE().
-- Owned by: governance (schema `metrics`).
--
-- Measures: Total Volume, Txn Count, Approval Rate,
--   Active Customers, Avg FX Spread.
-- Dimensions: Transaction Month, Corridor, Customer Type, Status.
--
-- NOTE on "Avg FX Spread": gold.fact_transactions does NOT carry a spread
-- column. The authoritative spread lives in gold.fx_rates (daily, one row per
-- (rate_date, source_currency, target_currency)), so we LEFT JOIN it. That
-- grain is 1:1 with the fact's (event_date, currency pair), so it does not
-- fan out the additive measures. If at deploy time the join is not 1:1,
-- fall back to the fee-proxy definition documented below.
-- ============================================================================

CREATE OR REPLACE VIEW ${catalog}.metrics.transactions_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: ${catalog}.gold.fact_transactions
comment: "Remessa AI — governed transaction KPIs (volume, approval rate, FX spread) for dashboards, Genie, and the data-ops copilot."

joins:
  - name: fx
    source: ${catalog}.gold.fx_rates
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
$$;

-- ----------------------------------------------------------------------------
-- Fee-proxy fallback for Avg FX Spread (use ONLY if the fx_rates join fans out
-- or fx_rates is unavailable). Replace the measure above with:
--   - name: Avg FX Spread
--     expr: AVG(source.fees / NULLIF(source.send_amount, 0))
--     comment: "Avg effective spread proxied by fees / send_amount."
-- ----------------------------------------------------------------------------

-- Smoke-test query (run after create):
-- SELECT `Corridor`,
--        MEASURE(`Total Volume`)    AS total_volume,
--        MEASURE(`Txn Count`)       AS txn_count,
--        MEASURE(`Approval Rate`)   AS approval_rate,
--        MEASURE(`Active Customers`) AS active_customers,
--        MEASURE(`Avg FX Spread`)   AS avg_fx_spread
-- FROM ${catalog}.metrics.transactions_metrics
-- GROUP BY ALL
-- ORDER BY total_volume DESC;
