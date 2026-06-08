---
doc_type: reference
title: Lineage e System Tables — Onde a Copilot Busca Respostas
---

# Lineage e System Tables

A base de conhecimento operacional da copilot são as **system tables** do Unity Catalog (governadas, consultáveis em SQL).

## Jobs e pipelines — "rodou? falhou?"
- `system.lakeflow.job_run_timeline`, `system.lakeflow.job_task_run_timeline` (grão de task; `result_state`, `termination_code`). **Atenção:** uma execução longa gera várias linhas (fatiamento por hora) — agregue por `run_id`.
- `system.lakeflow.pipeline_events` (`details` traz o erro), `pipeline_update_timeline`.

## Lineage — "de onde vem essa tabela / esse dashboard?"
- `system.access.table_lineage` e `column_lineage`. Filtrar `entity_type IN ('DASHBOARD_V3','DBSQL_QUERY')` para achar tabelas que alimentam um dashboard. Use CTE recursiva para lineage multi-nível.

## Custo
- `system.billing.usage` × `system.billing.list_prices` para estimar $ por job (`usage_metadata.job_id`).

## Auditoria
- `system.access.audit` — quem alterou permissão/objeto, acessos negados.

## Inventário/metadados
- `system.information_schema.tables` / `columns` — descrições, busca de colunas tipo-PII, gaps de governança.
