# Databricks notebook source
# MAGIC %md
# MAGIC # Remessa AI — Geração de dados sintéticos (camada `raw`)
# MAGIC
# MAGIC Este notebook gera o *data estate* da demo **Remessa AI** usando **Spark + Faker** em
# MAGIC **compute serverless**. Os dados contam uma história de negócio: uma fintech de remessas
# MAGIC internacionais (BRL → moedas estrangeiras) com uma **anomalia embutida no meio do período**
# MAGIC (cluster de fraude + pico de *spread* de câmbio no corredor `BRL->USD`) que serve de roteiro
# MAGIC para o copilot fazer *root-cause* no dashboard de *corridor economics*.
# MAGIC
# MAGIC **Saída** — arquivos JSON aterrissados no Volume `${catalog}.raw.landing`:
# MAGIC `customers/`, `beneficiaries/`, `fx_rates/`, `transactions/`. A pipeline SDP (medallion)
# MAGIC consome esses arquivos via Auto Loader.

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC %restart_python

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DoubleType
from pyspark.sql.window import Window
import pandas as pd

# Catalog comes from the `catalog` job parameter (resources/jobs.yml passes
# ${var.catalog}); defaults to dataops_catalog for ad-hoc runs.
dbutils.widgets.text("catalog", "dataops_catalog")
CATALOG = dbutils.widgets.get("catalog")
RAW = "raw"
VOL = f"/Volumes/{CATALOG}/{RAW}/landing"

# Janela de 6 meses terminando HOJE (relativa à data de execução), com a anomalia
# no meio do período. Datas relativas (não fixas) para que a demo nunca "envelheça":
# o dia mais recente é sempre hoje, então o seed (que injeta em current_date) cai
# contíguo aos dados orgânicos e a narrativa "o dashboard tá estranho HOJE" continua
# válida em qualquer data de deploy.
import datetime as _dt
_today = _dt.date.today()
START = (_today - _dt.timedelta(days=180)).isoformat()
END = _today.isoformat()
ANOM_START = (_today - _dt.timedelta(days=95)).isoformat()
ANOM_END = (_today - _dt.timedelta(days=83)).isoformat()
N_CUST = 8000
N_TXN = 150000

# Infra (idempotente)
for sch in ["raw", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{sch}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW}.landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Clientes (`customers`)
# MAGIC ~8.000 clientes: **85% PF** (com `cpf`) / **15% PJ** (com `cnpj`). ~6% recebem uma **segunda
# MAGIC versão** (upgrade de `segment`) com `updated_at` posterior — isso alimenta a dimensão **SCD2**
# MAGIC `gold.dim_customers` na pipeline.

# COMMAND ----------

@F.pandas_udf(StringType())
def fake_person(ids: pd.Series) -> pd.Series:
    from faker import Faker
    f = Faker("pt_BR")
    return pd.Series([f.name() for _ in range(len(ids))])

@F.pandas_udf(StringType())
def fake_company(ids: pd.Series) -> pd.Series:
    from faker import Faker
    f = Faker("pt_BR")
    return pd.Series([f.company() for _ in range(len(ids))])

@F.pandas_udf(StringType())
def fake_bank(ids: pd.Series) -> pd.Series:
    from faker import Faker
    f = Faker("en_US")
    return pd.Series([f.company().split(",")[0] + " Bank" for _ in range(len(ids))])

cust = spark.range(0, N_CUST, numPartitions=8).select(
    F.col("id").alias("customer_idx"),
    F.concat(F.lit("CUST-"), F.lpad(F.col("id").cast("string"), 6, "0")).alias("customer_id"),
    F.when(F.rand(11) < 0.85, F.lit("PF")).otherwise(F.lit("PJ")).alias("customer_type"),
    fake_person(F.col("id")).alias("_person"),
    fake_company(F.col("id")).alias("_company"),
)
cust = (cust
    .withColumn("full_name", F.when(F.col("customer_type") == "PF", F.col("_person")).otherwise(F.col("_company")))
    .withColumn("cpf", F.when(F.col("customer_type") == "PF",
        F.lpad((F.abs(F.hash(F.col("customer_id"))) % F.lit(100000000000)).cast("string"), 11, "0")).otherwise(F.lit(None)))
    .withColumn("cnpj", F.when(F.col("customer_type") == "PJ",
        F.lpad((F.abs(F.hash(F.col("customer_id"), F.lit(7))) % F.lit(100000000000000)).cast("string"), 14, "0")).otherwise(F.lit(None)))
    .withColumn("segment", F.when(F.col("customer_type") == "PF",
            F.when(F.rand(21) < 0.70, "Varejo").when(F.rand(22) < 0.74, "Premium").otherwise("Private"))
        .otherwise(
            F.when(F.rand(23) < 0.60, "SMB").when(F.rand(24) < 0.75, "Corporate").otherwise("Enterprise")))
    .withColumn("home_region", F.when(F.rand(31) < 0.45, "Sudeste").when(F.rand(32) < 0.65, "Sul")
        .when(F.rand(33) < 0.82, "Nordeste").when(F.rand(34) < 0.93, "Centro-Oeste").otherwise("Norte"))
    .withColumn("updated_at", F.expr(f"timestamp('{START}') - make_interval(0,0,0,cast(rand(41)*365 as int),0,0,0)"))
    .drop("_person", "_company"))

# ~6% dos clientes ganham uma 2a versão (mudança de segmento) -> história SCD2
updates = (cust.filter(F.rand(51) < 0.06)
    .withColumn("segment", F.when(F.col("customer_type") == "PF", "Premium").otherwise("Corporate"))
    .withColumn("updated_at", F.expr(f"timestamp('{START}') + make_interval(0,0,0,cast(rand(52)*150 as int),0,0,0)")))

(cust.unionByName(updates)
    .withColumn("updated_at", F.col("updated_at").cast("string"))
    .write.mode("overwrite").json(f"{VOL}/customers"))
print("customers escritos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Beneficiários (`beneficiaries`)
# MAGIC 1–3 beneficiários por cliente. A **moeda de destino** é sorteada com os mesmos pesos dos
# MAGIC corredores (USD dominante), de modo que a distribuição de corredores das transações fica
# MAGIC realista. País / banco / SWIFT derivam da moeda.

# COMMAND ----------

cust_keys = (spark.read.json(f"{VOL}/customers")
    .select("customer_idx", "customer_id", "customer_type").dropDuplicates(["customer_id"]))

ccountry = F.create_map(*sum([[F.lit(k), F.lit(v)] for k, v in {
    "USD": "United States", "EUR": "Portugal", "GBP": "United Kingdom",
    "JPY": "Japan", "CAD": "Canada", "AUD": "Australia"}.items()], []))

ben = (cust_keys.withColumn("nben", (F.floor(F.rand(61) * 3) + 1).cast("int"))
    .withColumn("b", F.explode(F.expr("sequence(1, nben)")))
    .withColumn("rk", F.rand(62))
    .withColumn("target_currency", F.when(F.col("rk") < 0.45, "USD").when(F.col("rk") < 0.65, "EUR")
        .when(F.col("rk") < 0.77, "GBP").when(F.col("rk") < 0.87, "JPY")
        .when(F.col("rk") < 0.95, "CAD").otherwise("AUD"))
    .withColumn("beneficiary_id", F.concat(F.lit("BEN-"), F.col("customer_id").substr(6, 6), F.lit("-"), F.col("b").cast("string")))
    .withColumn("beneficiary_type", F.when(F.rand(63) < 0.8, "PF").otherwise("PJ"))
    .withColumn("country", ccountry[F.col("target_currency")])
    .withColumn("bank", fake_bank(F.col("rk")))
    .withColumn("swift", F.upper(F.concat(F.substring(F.translate(F.col("bank"), " ", ""), 1, 4),
        F.lpad((F.abs(F.hash(F.col("beneficiary_id"))) % 10000).cast("string"), 4, "0"))))
    .withColumn("updated_at", F.expr(f"timestamp('{START}') - make_interval(0,0,0,cast(rand(64)*200 as int),0,0,0)").cast("string")))

(ben.select("beneficiary_id", "customer_id", "beneficiary_type", "country", "bank", "swift", "target_currency", "updated_at")
    .write.mode("overwrite").json(f"{VOL}/beneficiaries"))
print("beneficiaries escritos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Câmbio diário (`fx_rates`)
# MAGIC *Random walk* diário por par de moedas. O `spread` do corredor **`BRL->USD`** sofre um
# MAGIC **pico (~4–5x)** na janela de anomalia — esse é o sinal que o dashboard de *corridor economics*
# MAGIC vai exibir e que o copilot vai reconciliar.

# COMMAND ----------

dates = spark.sql(f"SELECT explode(sequence(to_date('{START}'), to_date('{END}'), interval 1 day)) AS rate_date")
base = {"USD": 0.190, "EUR": 0.170, "GBP": 0.150, "JPY": 27.0, "CAD": 0.260, "AUD": 0.290}
pairs = spark.createDataFrame([("BRL", c, float(r)) for c, r in base.items()],
                              ["source_currency", "target_currency", "base_rate"])
w = Window.partitionBy("target_currency").orderBy("rate_date")
fx = (dates.crossJoin(pairs)
    .withColumn("day_idx", F.row_number().over(w) - 1)
    .withColumn("noise", (F.rand(71) - 0.5) * 0.02)
    .withColumn("drift", F.sin(F.col("day_idx") / F.lit(20.0)) * 0.015)
    .withColumn("rate", F.round(F.col("base_rate") * (1 + F.col("drift") + F.col("noise") * F.sqrt(F.col("day_idx") + 1) / 10), 6))
    .withColumn("spread", F.round(F.lit(0.004) + F.rand(72) * 0.001, 6))
    .withColumn("spread", F.when((F.col("target_currency") == "USD") & (F.col("rate_date").between(ANOM_START, ANOM_END)),
        F.round(F.lit(0.018) + F.rand(73) * 0.006, 6)).otherwise(F.col("spread")))
    .select("rate_date", "source_currency", "target_currency", "rate", "spread"))
(fx.withColumn("rate_date", F.col("rate_date").cast("string"))
    .write.mode("overwrite").json(f"{VOL}/fx_rates"))
print("fx_rates escritos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Transações (`transactions`) — ~150K
# MAGIC `send_amount` **log-normal** (PJ >> PF), corredores ponderados (via beneficiário), `status`
# MAGIC enviesado, e **`fraud_flag` correlacionado** com `customer_type` (PJ), valor alto e horário
# MAGIC noturno. Na **janela de anomalia**, um **cluster de fraude** se concentra em **PJ + `BRL->USD`**
# MAGIC (com mais `HELD`/`FAILED`). `fx_rate` NÃO é gerado aqui — ele é enriquecido na camada gold
# MAGIC via join com `fx_rates` (cria a linhagem fato → câmbio que o copilot rastreia).

# COMMAND ----------

@F.pandas_udf(DoubleType())
def lognorm_amount(ctype: pd.Series) -> pd.Series:
    import numpy as np
    n = len(ctype)
    pf = np.random.lognormal(7.9, 0.70, n)   # PF  ~ R$2.7k mediana
    pj = np.random.lognormal(9.6, 0.85, n)   # PJ  ~ R$14.8k mediana
    out = np.where(ctype.values == "PJ", pj, pf)
    return pd.Series(np.round(np.clip(out, 50, 5_000_000), 2))

# Clientes mais "ativos" concentram volume: viés para índices baixos (rand^2)
trans = (spark.range(0, N_TXN, numPartitions=16)
    .withColumn("transaction_id", F.concat(F.lit("TXN-"), F.lpad(F.col("id").cast("string"), 8, "0")))
    .withColumn("customer_idx", F.floor(F.pow(F.rand(80), F.lit(2.0)) * N_CUST).cast("long"))
    .withColumn("day_offset", F.floor(F.rand(82) * 181).cast("int"))
    .withColumn("hour", F.when(F.rand(83) < 0.70, F.floor(F.rand(84) * 12) + 8)
        .when(F.rand(83) < 0.90, F.floor(F.rand(85) * 16) + 6)
        .otherwise(F.floor(F.rand(86) * 6))))

cust_keys = spark.read.json(f"{VOL}/customers").select("customer_idx", "customer_id", "customer_type").dropDuplicates(["customer_idx"])
ben_lookup = spark.read.json(f"{VOL}/beneficiaries").select("customer_id", "beneficiary_id", "target_currency")

trans = trans.join(cust_keys, "customer_idx")
# escolhe 1 beneficiário aleatório por transação
trans = trans.join(ben_lookup, "customer_id")
wpick = Window.partitionBy("transaction_id").orderBy("pick")
trans = (trans.withColumn("pick", F.rand(89))
    .withColumn("rn", F.row_number().over(wpick)).filter("rn = 1").drop("rn", "pick"))

trans = (trans
    .withColumn("source_currency", F.lit("BRL"))
    .withColumn("event_date", F.expr(f"date_add(to_date('{START}'), day_offset)"))
    .withColumn("event_ts", (F.col("event_date").cast("timestamp")
        + F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.col("hour"),
                          F.floor(F.rand(87) * 60), F.floor(F.rand(88) * 60))))
    .withColumn("send_amount", lognorm_amount(F.col("customer_type")))
    .withColumn("fees", F.round(F.col("send_amount") * (F.lit(0.008) + F.rand(90) * 0.012), 2)))

# probabilidade de fraude correlacionada
in_anom = F.col("event_date").between(ANOM_START, ANOM_END)
p = (F.lit(0.006)
    + F.when(F.col("customer_type") == "PJ", 0.012).otherwise(0.0)
    + F.when(F.col("send_amount") > 20000, 0.015).otherwise(0.0)
    + F.when(F.col("hour") < 6, 0.020).otherwise(0.0)
    + F.when(in_anom & (F.col("target_currency") == "USD") & (F.col("customer_type") == "PJ"), 0.55).otherwise(0.0)
    + F.when(in_anom & (F.col("target_currency") == "USD") & (F.col("customer_type") == "PF"), 0.10).otherwise(0.0))
trans = trans.withColumn("fraud_flag", F.rand(91) < F.least(p, F.lit(0.95)))

# status enviesado; fraude -> mais HELD/FAILED
rs = F.rand(92)
trans = trans.withColumn("status", F.when(F.col("fraud_flag"),
        F.when(rs < 0.45, "HELD").when(rs < 0.75, "FAILED").when(rs < 0.88, "PENDING").otherwise("APPROVED"))
    .otherwise(
        F.when(rs < 0.90, "APPROVED").when(rs < 0.945, "PENDING").when(rs < 0.975, "FAILED").otherwise("HELD")))

out = (trans.select(
        "transaction_id", "customer_id", "customer_type", "beneficiary_id",
        F.col("event_ts").cast("string").alias("event_ts"),
        "source_currency", "target_currency", "send_amount", "fees", "status", "fraud_flag")
    .repartition(16))
out.write.mode("overwrite").json(f"{VOL}/transactions")
print("transactions escritas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validação rápida
# MAGIC Contagens por dataset e amostra das distribuições principais (corredores, fraude por período).

# COMMAND ----------

for t in ["customers", "beneficiaries", "fx_rates", "transactions"]:
    print(t, spark.read.json(f"{VOL}/{t}").count())

tx = spark.read.json(f"{VOL}/transactions")
print("\nFraude por janela (anomalia vs normal):")
tx.withColumn("in_anom", F.col("event_ts").substr(1, 10).between(ANOM_START, ANOM_END)) \
  .groupBy("in_anom").agg(F.avg(F.col("fraud_flag").cast("double")).alias("fraud_rate"),
                          F.count("*").alias("n")).show()
print("Top corredores:")
tx.groupBy("target_currency").count().orderBy(F.desc("count")).show()
