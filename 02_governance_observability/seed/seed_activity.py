# Databricks notebook source
# ============================================================================
# remessa_seed_activity :: seed_pipeline_and_drift task (governance)
# ----------------------------------------------------------------------------
# Generates operational history for the data-ops copilot:
#   1. Injects a DRIFT batch of skewed transactions into the raw landing volume
#      (gold is an SDP STREAMING_TABLE — cannot be appended externally, so we
#      inject at source and let the pipeline propagate to gold).
#      Skew: status -> mostly FAILED/HELD, corridor -> mostly BRL->USD.
#   2. Runs the SDP pipeline (propagates drift to gold; builds lineage + lakeflow).
#   3. Refreshes the Lakehouse monitor -> monitoring.*_drift_metrics populate.
#
# A SEPARATE task (forced_failure.py) creates the one deliberate failed run.
#
# ⚠️ system.lakeflow & lineage lag minutes->hours. RUN THIS EARLY.
#
# Params (job/widget):
#   pipeline_id        : SDP pipeline id. REQUIRED.
#   landing_dir        : /Volumes/<cat>/raw/landing/transactions
#   drift_rows         : skewed rows to inject (default 3000)
#   monitored_table_id : table_id of gold.fact_transactions (for monitor refresh)
# ============================================================================
import json, os, time, random, datetime as dt
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "dataops_catalog")
dbutils.widgets.text("pipeline_id", "<remessa-medallion-pipeline-id>")
dbutils.widgets.text("landing_dir", "")
dbutils.widgets.text("drift_rows", "3000")
dbutils.widgets.text("monitored_table_id", "<gold-fact-transactions-table-id>")

catalog = dbutils.widgets.get("catalog").strip()
pipeline_id = dbutils.widgets.get("pipeline_id").strip()
landing_dir = dbutils.widgets.get("landing_dir").strip()
if not landing_dir:
    landing_dir = f"/Volumes/{catalog}/raw/landing/transactions"
drift_rows = int(dbutils.widgets.get("drift_rows"))
monitored_table_id = dbutils.widgets.get("monitored_table_id").strip()

w = WorkspaceClient()
random.seed(20260608)

# ----------------------------------------------------------------------------
# STEP 1 — build a skewed NDJSON batch dated TODAY and drop it in the landing dir.
# Use real customer/beneficiary ids so the rows look authentic.
# ----------------------------------------------------------------------------
sample = (spark.table(f"{catalog}.gold.dim_customers")
          .where("__END_AT IS NULL")
          .select("customer_id", "customer_type")
          .limit(4000).collect())
custs = [(r["customer_id"], r["customer_type"]) for r in sample] or [("CUST-000000", "PF")]

today = dt.date.today()
def _ts():
    h, m, s = random.randint(0, 23), random.randint(0, 59), random.randint(0, 59)
    return f"{today} {h:02d}:{m:02d}:{s:02d}"

# skew: corridor -> 85% USD; status -> 45% FAILED, 25% HELD, 30% other
other_ccy = ["EUR", "GBP", "JPY", "CAD", "AUD"]
lines = []
for i in range(drift_rows):
    cid, ctype = random.choice(custs)
    tgt = "USD" if random.random() < 0.85 else random.choice(other_ccy)
    r = random.random()
    status = "FAILED" if r < 0.45 else ("HELD" if r < 0.70 else random.choice(["APPROVED", "PENDING"]))
    amt = round(random.uniform(500, 20000), 2)
    lines.append(json.dumps({
        "transaction_id": f"TXN-DRIFT-{i:06d}",
        "customer_id": cid,
        "customer_type": ctype,
        "beneficiary_id": f"{cid.replace('CUST', 'BEN')}-1",
        "event_ts": _ts(),
        "source_currency": "BRL",
        "target_currency": tgt,
        "send_amount": amt,
        "fees": round(amt * random.uniform(0.01, 0.03), 2),
        "status": status,
        "fraud_flag": (status == "FAILED" and random.random() < 0.3),
    }))

# Unique filename per run: Auto Loader ingests each file PATH exactly once, so a
# reused name is skipped on re-runs. A unique suffix guarantees fresh ingestion.
uniq = str(int(time.time()))
out_path = f"{landing_dir}/drift_{today.isoformat().replace('-', '')}_{uniq}.json"
with open(out_path, "w") as fh:
    fh.write("\n".join(lines) + "\n")
    fh.flush()
    os.fsync(fh.fileno())
print(f"[seed] wrote {len(lines)} skewed rows -> {out_path}")

# Auto Loader lists cloud storage; the just-written file can lag the FUSE flush.
# Poll until the file is visible to the workspace FS before starting the pipeline,
# so the incremental update actually ingests it (avoids a write->run race).
for attempt in range(12):
    try:
        names = [fi.name for fi in dbutils.fs.ls(landing_dir)]
        if any(n.startswith(f"drift_{today.isoformat().replace('-', '')}") for n in names):
            print(f"[seed] drift file visible to FS after {attempt * 5}s")
            break
    except Exception:  # noqa: BLE001
        pass
    time.sleep(5)
time.sleep(10)  # extra settle margin for cloud-storage listing consistency

# ----------------------------------------------------------------------------
# STEP 2 — run the SDP pipeline so the drift propagates bronze->silver->gold.
# ----------------------------------------------------------------------------
print(f"[seed] starting pipeline update {pipeline_id} ...")
upd = w.pipelines.start_update(pipeline_id=pipeline_id)
state = "UNKNOWN"
while True:
    ev = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=upd.update_id)
    state = ev.update.state.value if ev.update and ev.update.state else "UNKNOWN"
    print(f"   update {upd.update_id} state={state}")
    if state in ("COMPLETED", "FAILED", "CANCELED"):
        break
    time.sleep(20)
# Fail loudly if the pipeline update did not complete — otherwise the drift never
# lands and the task would falsely report success (root-caused 2026-06-08).
if state != "COMPLETED":
    raise RuntimeError(f"Pipeline update {upd.update_id} ended in state={state}; "
                       f"drift NOT propagated. Check the pipeline event log.")

# ----------------------------------------------------------------------------
# STEP 3 — refresh the Lakehouse monitor so drift/profile tables populate.
# ----------------------------------------------------------------------------
try:
    from databricks.sdk.service.dataquality import Refresh
    r = w.data_quality.create_refresh(
        object_type="table", object_id=monitored_table_id,
        refresh=Refresh(object_type="table", object_id=monitored_table_id))
    print(f"[seed] monitor refresh triggered: {r.refresh_id} ({r.state})")
except Exception as e:  # noqa: BLE001
    print(f"[seed] monitor refresh skipped: {e}")

print("[seed] Complete. Note: system.lakeflow & lineage lag minutes->hours.")
