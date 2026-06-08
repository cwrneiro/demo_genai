---
doc_type: dashboard
title: Dashboard Corridor Economics — Definição e Fontes
---

# Dashboard: Corridor Economics

Mostra a economia por corredor de remessa (volume, margem de FX, ticket médio, taxa de aprovação) por mês e tipo de cliente.

## Métricas (governadas via metric view)
Todas as métricas resolvem para `${catalog}.metrics.transactions_metrics` (camada semântica única — garante que Genie, AI/BI e SQL retornem o MESMO número):
- **Total Volume** = `SUM(send_amount)`
- **Txn Count** = contagem de transações
- **Approval Rate** = aprovadas / total
- **Active Customers** = `COUNT(DISTINCT customer_id)`
- **Avg FX Spread** = spread médio de câmbio

## Fontes de dados (lineage)
`gold.daily_corridor_volume` (MV) ← `gold.fact_transactions` ← `silver.transactions` ← `bronze.transactions_raw`.
A dimensão de corredor vem de `source_currency`/`target_currency` em `fact_transactions`, enriquecida com `fx_rates`.

## Sintomas comuns de "dashboard estranho"
1. Volume cai a zero num dia → carga do dia falhou (ver runbook de pipelines).
2. Approval Rate distorcida → drift na coluna `status` (ver monitoramento).
3. Margem/FX inconsistente → join com `fx_rates` desatualizado.
4. Números divergem do Metabase → métrica não passou pela metric view (causa raiz histórica do Genie dando número errado).
