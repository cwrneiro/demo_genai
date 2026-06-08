# Remessa AI — Camada SILVER
# Tabelas de streaming tipadas, com regras de qualidade (@dp.expect_*).
# Dinheiro como DECIMAL(18,2). Constrói chaves de negócio (corridor, event_date).
# Sintaxe MODERNA SDP.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Catalog from the pipeline `configuration` (remessa.catalog = ${var.catalog});
# defaults to dataops_catalog when run standalone.
CATALOG = spark.conf.get("remessa.catalog", "dataops_catalog")


@dp.table(name=f"{CATALOG}.silver.customers", comment="Clientes tipados e validados.", cluster_by=["customer_id"])
@dp.expect_or_drop("customer_id_nn", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_type", "customer_type IN ('PF','PJ')")
@dp.expect("doc_present", "(customer_type='PF' AND cpf IS NOT NULL) OR (customer_type='PJ' AND cnpj IS NOT NULL)")
def silver_customers():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.customers")
        .select(
            F.col("customer_idx").cast("long").alias("customer_idx"),
            F.col("customer_id").cast("string"),
            F.col("customer_type").cast("string"),
            F.col("cpf").cast("string"),
            F.col("cnpj").cast("string"),
            F.col("full_name").cast("string"),
            F.col("segment").cast("string"),
            F.col("home_region").cast("string"),
            F.to_timestamp("updated_at").alias("updated_at"),
        )
    )


@dp.table(name=f"{CATALOG}.silver.beneficiaries", comment="Beneficiários tipados e validados.", cluster_by=["customer_id"])
@dp.expect_or_drop("beneficiary_id_nn", "beneficiary_id IS NOT NULL")
@dp.expect_or_drop("customer_id_nn", "customer_id IS NOT NULL")
def silver_beneficiaries():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.beneficiaries")
        .select(
            F.col("beneficiary_id").cast("string"),
            F.col("customer_id").cast("string"),
            F.col("beneficiary_type").cast("string"),
            F.col("country").cast("string"),
            F.col("bank").cast("string"),
            F.col("swift").cast("string"),
            F.col("target_currency").cast("string"),
            F.to_timestamp("updated_at").alias("updated_at"),
        )
    )


@dp.table(name=f"{CATALOG}.silver.fx_rates", comment="Cotações diárias tipadas (rate/spread como double).", cluster_by=["rate_date"])
@dp.expect_or_fail("rate_positive", "rate > 0")
def silver_fx_rates():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.fx_rates")
        .select(
            F.to_date("rate_date").alias("rate_date"),
            F.col("source_currency").cast("string"),
            F.col("target_currency").cast("string"),
            F.col("rate").cast("double"),
            F.col("spread").cast("double"),
        )
    )


@dp.table(
    name=f"{CATALOG}.silver.transactions",
    comment="Transações tipadas: send_amount/fees como DECIMAL(18,2), corridor e event_date derivados.",
    cluster_by=["event_date"],
)
@dp.expect_or_drop("transaction_id_nn", "transaction_id IS NOT NULL")
@dp.expect_or_drop("amount_positive", "send_amount > 0")
@dp.expect_or_drop("valid_status", "status IN ('APPROVED','PENDING','FAILED','HELD')")
def silver_transactions():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.transactions")
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .select(
            F.col("transaction_id").cast("string"),
            F.col("customer_id").cast("string"),
            F.col("beneficiary_id").cast("string"),
            F.col("customer_type").cast("string"),
            F.col("event_ts"),
            F.to_date("event_ts").alias("event_date"),
            F.col("source_currency").cast("string"),
            F.col("target_currency").cast("string"),
            F.concat(F.col("source_currency"), F.lit("->"), F.col("target_currency")).alias("corridor"),
            F.col("send_amount").cast("decimal(18,2)").alias("send_amount"),
            F.col("fees").cast("decimal(18,2)").alias("fees"),
            F.col("status").cast("string"),
            F.col("fraud_flag").cast("boolean").alias("fraud_flag"),
        )
    )
