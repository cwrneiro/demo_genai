---
doc_type: runbook
title: Runbook — Pipelines de Ingestão e Medalhão
---

# Runbook: Pipelines (Lakeflow Connect + SDP)

## Arquitetura "to-be"
1. **Lakeflow Connect** (Auto Loader / conector query-based) traz dados das fontes (Postgres, MySQL/MariaDB, APIs) para `bronze`.
2. **Lakeflow Spark Declarative Pipelines (SDP)** transforma bronze → silver → gold, com expectations de qualidade e SCD2 via `create_auto_cdc_flow`.
3. Orquestração e schedule por **Asset Bundles (DABs)**.

Substitui o stack atual (DMS + Airbyte em spot + dbt) por uma plataforma nativa, governada e serverless.

## Jobs principais
- `remessa_ingest` — ingestão bronze (contínuo/micro-batch).
- `remessa_medallion` — pipeline SDP bronze→silver→gold.
- `remessa_seed_activity` — job de demo que exercita os pipelines (gera histórico em system tables).

## "A carga rodou ontem à noite?"
Consultar `system.lakeflow.job_run_timeline` / `job_task_run_timeline`. A copilot expõe isso via `ops.recent_failed_runs(hours)` e `ops.run_failure_detail(run_id)`.

## Falha comum: task de transformação falhou
Causa típica: violação de expectation (`@dp.expect_or_fail`) quando chega registro sem corredor (`source_currency`/`target_currency` nulos), ou schema drift na fonte. `termination_code` indica a causa. Reprocessar após corrigir a fonte; o SDP é idempotente.
