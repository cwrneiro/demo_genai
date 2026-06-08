---
doc_type: glossary
title: Câmbio (FX) e Corredores de Remessa
---

# FX e Corredores

## fx_rates
`gold.fx_rates` guarda a cotação diária comercial por par de moedas e o `spread` aplicado. Transações são unidas à taxa vigente na sua `event_date`. Se o join usa taxa desatualizada, a margem por corredor fica inconsistente no dashboard.

## Corredores principais (por volume)
- `BRL->USD` (EUA) — maior volume, freelancers e investimentos.
- `BRL->EUR` (Zona do Euro) e `BRL->PTE`/Portugal — família e estudos.
- `BRL->GBP`, `BRL->CAD`, `BRL->AUD` — caudais menores.
Inbound (recebimento) também existe (ex.: salários do exterior, payouts de plataformas).

## Margem
Receita ≈ `spread` × `send_amount`. "Corridor economics" mede volume, margem e taxa de aprovação por corredor. PJ tende a ticket maior; PF concentra volume em poucos corredores.
