# Remessa AI — Camada BRONZE
# Ingestão dos arquivos JSON aterrissados em raw.landing via Auto Loader (cloudFiles).
# Tabelas de streaming append-only, tipagem mínima; adiciona metadados de ingestão.
# Sintaxe MODERNA SDP: `from pyspark import pipelines as dp`.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Catalog comes from the pipeline `configuration` (remessa.catalog, set in
# resources/pipeline.yml = ${var.catalog}), so the SDP writes to whatever catalog
# the bundle targets. Defaults to dataops_catalog when run standalone.
CATALOG = spark.conf.get("remessa.catalog", "dataops_catalog")
LANDING = f"/Volumes/{CATALOG}/raw/landing"


def _autoload(subpath: str):
    """Auto Loader em modo streaming sobre uma pasta JSON do Volume de landing."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")  # bronze = strings; tipagem na silver
        .load(f"{LANDING}/{subpath}")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dp.table(name=f"{CATALOG}.bronze.customers", comment="Clientes brutos (JSON via Auto Loader).")
def bronze_customers():
    return _autoload("customers")


@dp.table(name=f"{CATALOG}.bronze.beneficiaries", comment="Beneficiários brutos (JSON via Auto Loader).")
def bronze_beneficiaries():
    return _autoload("beneficiaries")


@dp.table(name=f"{CATALOG}.bronze.fx_rates", comment="Cotações de câmbio diárias brutas (JSON via Auto Loader).")
def bronze_fx_rates():
    return _autoload("fx_rates")


@dp.table(name=f"{CATALOG}.bronze.transactions", comment="Transações de remessa brutas (JSON via Auto Loader).")
def bronze_transactions():
    return _autoload("transactions")
