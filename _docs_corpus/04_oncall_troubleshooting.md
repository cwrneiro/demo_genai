---
doc_type: runbook
title: Guia de Plantão (On-Call) — Diagnóstico de Incidentes de Dados
---

# Guia de Plantão — Diagnóstico

Fluxo recomendado quando "um dashboard está estranho" ou "faltou dado":

1. **A carga rodou?** → `ops.recent_failed_runs(24)`. Se houve falha, anote o `run_id`.
2. **O que falhou e por quê?** → `ops.run_failure_detail(run_id)` (task + `termination_code` + detalhe do evento de pipeline).
3. **Quais tabelas alimentam o dashboard afetado?** → `ops.dashboard_source_tables(dashboard_id)` e `ops.table_lineage_upstream('${catalog}.gold.daily_corridor_volume')`.
4. **Tem drift / queda de qualidade?** → `ops.drift_summary('${catalog}.gold.fact_transactions')`.
5. **Reconciliar o número** → consultar a métrica via `metrics.transactions_metrics` (Genie/SQL).
6. **Custo do job** (se houver suspeita de regressão de custo) → `ops.job_cost(job_id, 7)`.

## Severidades
- **SEV1**: pipeline de produção parado > 2h ou dado financeiro incorreto exposto a cliente. Acionar líder de Dados.
- **SEV2**: atraso de carga sem impacto a cliente. Resolver no horário comercial.
- **SEV3**: drift/qualidade sem impacto imediato. Abrir tarefa.

## Latência de system tables
Tabelas de sistema (jobs/lineage/monitoring) têm atraso de minutos a horas. Para status ao vivo, a copilot pode cair para a REST API de Jobs/Pipelines.
