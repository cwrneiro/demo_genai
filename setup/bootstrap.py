# Databricks notebook source
# remessa_setup :: bootstrap — schemas + PII masking function
# ---------------------------------------------------------------------------
# Creates the medallion + supporting schemas and the group-aware mask_pii
# function. mask_pii MUST exist before the medallion pipeline runs, because
# gold.dim_customers declares column masks that reference it.
#
# Fast (seconds). Depends on: nothing — this is the fan-out root of the DAG.

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()
print(f"catalog = {CATALOG}")


def run_sql(label, statement):
    print(f"  • {label}")
    spark.sql(statement)


for schema in ["raw", "bronze", "silver", "gold", "metrics", "monitoring", "ops", "docs", "agents"]:
    run_sql(f"schema {schema}", f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

# Group-aware PII mask: members of `pii_readers` see raw cpf/cnpj; everyone else
# sees a masked value. The pipeline's gold.dim_customers applies this on cpf/cnpj.
run_sql("function metrics.mask_pii", f"""
CREATE OR REPLACE FUNCTION {CATALOG}.metrics.mask_pii(val STRING)
RETURNS STRING
COMMENT 'PII mask: pii_readers see raw; everyone else gets ***<last 2 chars>.'
RETURN CASE
         WHEN is_account_group_member('pii_readers') THEN val
         WHEN val IS NULL THEN NULL
         ELSE CONCAT('***', RIGHT(val, 2))
       END
""")
print("✅ schemas + masking ready")
