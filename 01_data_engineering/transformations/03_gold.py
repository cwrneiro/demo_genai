# Remessa AI — Camada GOLD (contrato com governance / agente / dashboard)
# - dim_customers / dim_beneficiaries : SCD2 via dp.create_auto_cdc_flow (__START_AT / __END_AT)
# - fx_rates                          : materialized view (cotações limpas)
# - fact_transactions                 : streaming table; fx_rate enriquecido por join com fx_rates
#                                       (cria a linhagem fato -> câmbio que o copilot rastreia)
# - daily_corridor_volume             : materialized view (volume diário por corredor)
# Sintaxe MODERNA SDP.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col

# Catalog from the pipeline `configuration` (remessa.catalog = ${var.catalog});
# defaults to dataops_catalog when run standalone.
CATALOG = spark.conf.get("remessa.catalog", "dataops_catalog")

# ---------------------------------------------------------------------------
# Dimensões SCD Tipo 2
# ---------------------------------------------------------------------------
# cpf/cnpj recebem MASK de coluna IN-PIPELINE (padrão suportado em SDP — definido no
# schema da tabela, NÃO via ALTER/ABAC externo). A função metrics.mask_pii é group-aware:
# membros de `pii_readers` veem o valor cru; os demais veem ***<2 últimos dígitos>.
# O schema declarado precisa BATER EXATAMENTE com o schema inferido pelo fluxo SCD2:
# isto é, as colunas de dados MAIS as colunas de sistema __START_AT/__END_AT (TIMESTAMP).
# Declarar apenas as colunas de dados falha com "user-specified schema incompatible with
# inferred schema" (inferido = dados + __START_AT + __END_AT), mesmo em full refresh.
dp.create_streaming_table(
    name=f"{CATALOG}.gold.dim_customers",
    comment="Dimensão de clientes SCD2 (linha corrente: __END_AT IS NULL).",
    schema=f"""
        customer_id   STRING,
        customer_type STRING,
        cpf           STRING MASK {CATALOG}.metrics.mask_pii,
        cnpj          STRING MASK {CATALOG}.metrics.mask_pii,
        full_name     STRING,
        segment       STRING,
        home_region   STRING,
        __START_AT    TIMESTAMP,
        __END_AT      TIMESTAMP
    """,
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.gold.dim_customers",
    source=f"{CATALOG}.silver.customers",
    keys=["customer_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=2,
    except_column_list=["customer_idx", "updated_at"],
)

dp.create_streaming_table(
    name=f"{CATALOG}.gold.dim_beneficiaries",
    comment="Dimensão de beneficiários SCD2 (linha corrente: __END_AT IS NULL).",
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.gold.dim_beneficiaries",
    source=f"{CATALOG}.silver.beneficiaries",
    keys=["beneficiary_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=2,
    except_column_list=["updated_at"],
)


# ---------------------------------------------------------------------------
# fx_rates — materialized view (cotações diárias limpas)
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{CATALOG}.gold.fx_rates",
    comment="Cotação diária por par de moedas (rate, spread).",
    cluster_by=["rate_date"],
)
def gold_fx_rates():
    return spark.read.table(f"{CATALOG}.silver.fx_rates").select(
        "rate_date", "source_currency", "target_currency", "rate", "spread"
    )


# ---------------------------------------------------------------------------
# fact_transactions — streaming table; enriquece fx_rate via join estático com fx_rates
# ---------------------------------------------------------------------------
@dp.table(
    name=f"{CATALOG}.gold.fact_transactions",
    comment="Fato de transações de remessa com fx_rate do dia do corredor.",
    cluster_by=["event_date", "corridor"],
)
def gold_fact_transactions():
    tx = spark.readStream.table(f"{CATALOG}.silver.transactions")
    fx = spark.read.table(f"{CATALOG}.silver.fx_rates").select(
        col("rate_date").alias("_fx_date"),
        col("source_currency").alias("_fx_src"),
        col("target_currency").alias("_fx_tgt"),
        col("rate").alias("fx_rate"),
    )
    return (
        tx.join(
            fx,
            (tx.event_date == fx._fx_date)
            & (tx.source_currency == fx._fx_src)
            & (tx.target_currency == fx._fx_tgt),
            "left",
        ).select(
            tx.transaction_id,
            tx.customer_id,
            tx.beneficiary_id,
            tx.event_ts,
            tx.event_date,
            tx.source_currency,
            tx.target_currency,
            tx.corridor,
            tx.send_amount,
            F.col("fx_rate"),
            tx.fees,
            tx.customer_type,
            tx.status,
            tx.fraud_flag,
        )
    )


# ---------------------------------------------------------------------------
# daily_corridor_volume — materialized view (volume diário por corredor x tipo)
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{CATALOG}.gold.daily_corridor_volume",
    comment="Volume diário enviado e contagem de transações por corredor e tipo de cliente.",
    cluster_by=["send_date"],
)
def gold_daily_corridor_volume():
    return (
        spark.read.table(f"{CATALOG}.gold.fact_transactions")
        .groupBy(
            col("event_date").alias("send_date"),
            "source_currency",
            "target_currency",
            "customer_type",
        )
        .agg(
            F.sum("send_amount").alias("total_sent"),
            F.count("*").alias("txn_count"),
        )
    )
