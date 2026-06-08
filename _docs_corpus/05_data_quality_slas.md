---
doc_type: policy
title: SLAs de Qualidade e Monitoramento de Dados
---

# SLAs de Qualidade de Dados

Monitoramento via **Lakehouse Monitoring** (perfil TimeSeries) sobre `gold.fact_transactions`, coluna de tempo `event_ts`, granularidade diária. Saídas em `${catalog}.monitoring.fact_transactions_profile_metrics` e `..._drift_metrics`.

## Limiares (thresholds)
- **% nulos** em colunas-chave (`customer_id`, `corridor`, `send_amount`): alerta se > 1%, SEV2 se > 5%.
- **Drift de distribuição** (`status`, `corridor`, `fraud_flag`): alerta se `js_divergence > 0.2` ou p-valor do qui-quadrado < 0.05 vs. janela anterior.
- **Frescor**: `fact_transactions` deve ter dados de até D-1 às 08:00 BRT.
- **Volume**: queda > 30% dia-a-dia no `txn_count` é anomalia (investigar carga).

## Como consultar drift
`ops.drift_summary('${catalog}.gold.fact_transactions')` retorna as colunas com drift significativo na última janela. Detecção de anomalia em nível de schema cobre o restante do `gold`.
