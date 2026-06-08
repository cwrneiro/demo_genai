---
doc_type: policy
title: Compliance, KYC e AML (BCB / COAF)
---

# Compliance, KYC e AML

Remessa é regulada pelo **Banco Central do Brasil (BCB)**; câmbio reportado via SISBACEN. Marco legal: Lei 14.286/2021 e Resoluções BCB 277/278. AML/PLD-FT: Lei 9.613 e Circular BCB 3.978/2020 (reporte ao COAF).

## Dados e governança
- PII: `cpf` (PF) e `cnpj` (PJ) em `dim_customers` — mascarados por políticas **ABAC** com tags governadas (`pii:cpf`, `pii:cnpj`). Apenas o grupo `pii_readers` vê o valor cru.
- Retenção: documentos internos 5 anos; KYC + transação 10 anos.

## Sinais de risco (alimentam `fraud_flag` / `status='HELD'`)
- Transação alta para beneficiário novo em corredor de risco.
- Estruturação (vários envios logo abaixo de limites).
- Cliente PJ com padrão atípico de horário/volume.
Transações retidas (`HELD`) entram em fila de análise manual antes de aprovar/recusar.
