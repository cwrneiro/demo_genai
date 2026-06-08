---
doc_type: glossary
title: Remessa AI — Glossário de Tabelas (Gold Layer)
---

# Glossário de Tabelas — Camada Gold

Catálogo: `${catalog}`. Todas as tabelas de negócio aprovadas para consumo ficam em `gold`.

## gold.fact_transactions
Fato transacional de remessas (envios internacionais). Grão: uma linha por transação.
- `transaction_id` — chave da transação.
- `customer_id`, `beneficiary_id` — FKs para `dim_customers` e `dim_beneficiaries`.
- `event_ts` / `event_date` — momento da transação.
- `source_currency`, `target_currency`, `corridor` — par de moedas (ex.: `BRL->USD`).
- `send_amount` — valor enviado em BRL (decimal 18,2).
- `fx_rate`, `fees` — taxa de câmbio aplicada e tarifas.
- `customer_type` — `PF` (pessoa física) ou `PJ` (pessoa jurídica).
- `status` — `APPROVED`, `PENDING`, `FAILED`, `HELD` (retido por compliance).
- `fraud_flag` — marcação de suspeita de fraude/AML.
**Owner:** time de Dados. **Atualização:** contínua (streaming) + consolidação diária.

## gold.dim_customers (SCD Tipo 2)
Dimensão de clientes com histórico. Linha vigente: `__END_AT IS NULL`.
Campos sensíveis (PII, mascarados por ABAC): `cpf` (PF), `cnpj` (PJ).

## gold.dim_beneficiaries (SCD Tipo 2)
Beneficiários (destinatários) por cliente. Inclui `country`, `bank`, `swift`.

## gold.fx_rates
Cotação diária por par de moedas: `rate_date`, `source_currency`, `target_currency`, `rate`, `spread`.

## gold.daily_corridor_volume
Materialized view de volume diário por corredor e tipo de cliente. Base do dashboard de Corridor Economics.
