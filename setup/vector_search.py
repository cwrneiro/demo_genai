# Databricks notebook source
# remessa_setup :: vector_search — knowledge base + Vector Search index
# ---------------------------------------------------------------------------
# Chunks the markdown runbooks in _docs_corpus/ into a Delta table, then indexes
# them with Vector Search. Endpoint provisioning + the first index sync are
# asynchronous (typically 20-40 min); we poll until the index is ready.
#
# LONG (~20-40 min). Depends ONLY on bootstrap (the docs schema + the corpus) —
# NOT on the data pipeline — so it runs fully in parallel with ingest + monitor.
# This parallelism is the single biggest deploy-time win.

# COMMAND ----------

# MAGIC %pip install -q "databricks-sdk>=0.91.0" databricks-vectorsearch
# MAGIC %restart_python

# COMMAND ----------

import os, re, glob, time
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "dataops_catalog", "Target Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()
VS_ENDPOINT = "remessa_vs"
VS_INDEX = f"{CATALOG}.docs.kb_index"

w = WorkspaceClient()

# Resolve the repo root from this notebook's own workspace path so we can read the
# docs corpus the bundle synced alongside it.
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = _nb.rsplit("/setup/", 1)[0]
if not REPO_ROOT.startswith("/Workspace"):
    REPO_ROOT = "/Workspace" + REPO_ROOT
CORPUS_DIR = f"{REPO_ROOT}/_docs_corpus"
print(f"catalog = {CATALOG}; corpus = {CORPUS_DIR}")

# COMMAND ----------

def parse_frontmatter(text):
    meta, body = {}, text
    m = re.match(r"^---\s*\n(.*?)\n---\s*\n(.*)$", text, re.S)
    if m:
        fm, body = m.group(1), m.group(2)
        for line in fm.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                meta[k.strip()] = v.strip()
    return meta, body

def chunk_doc(path):
    fname = os.path.basename(path)
    text = open(path, encoding="utf-8").read().replace("${catalog}", CATALOG)
    meta, body = parse_frontmatter(text)
    doc_type, title = meta.get("doc_type", "doc"), meta.get("title", fname)
    parts = re.split(r"(?m)^(##\s+.*)$", body)
    sections = ([("", parts[0].strip())] if parts[0].strip() else [])
    for i in range(1, len(parts), 2):
        sections.append((parts[i].strip(), parts[i + 1].strip() if i + 1 < len(parts) else ""))
    rows, idx = [], 0
    for heading, content in sections:
        block = "\n".join(x for x in [heading, content] if x).strip()
        if not block:
            continue
        rows.append({"id": f"{fname}::{idx}", "content": f"# {title}\n\n{block}", "source": fname, "doc_type": doc_type})
        idx += 1
    return rows

rows = [r for p in sorted(glob.glob(f"{CORPUS_DIR}/*.md")) for r in chunk_doc(p)]
spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(f"{CATALOG}.docs.kb_chunks_tmp")
spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.docs.kb_chunks")
spark.sql(f"""
  CREATE TABLE {CATALOG}.docs.kb_chunks (
    id STRING NOT NULL, content STRING, source STRING, doc_type STRING,
    CONSTRAINT kb_chunks_pk PRIMARY KEY (id)
  ) TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql(f"INSERT INTO {CATALOG}.docs.kb_chunks SELECT id, content, source, doc_type FROM {CATALOG}.docs.kb_chunks_tmp")
spark.sql(f"DROP TABLE {CATALOG}.docs.kb_chunks_tmp")
print(f"✅ docs.kb_chunks = {spark.table(f'{CATALOG}.docs.kb_chunks').count()} chunks")

# COMMAND ----------

from databricks.sdk.service.vectorsearch import (
    EndpointType, DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn,
    VectorIndexType, PipelineType,
)

# Endpoint (idempotent).
if not any(e.name == VS_ENDPOINT for e in w.vector_search_endpoints.list_endpoints()):
    w.vector_search_endpoints.create_endpoint(name=VS_ENDPOINT, endpoint_type=EndpointType.STANDARD)
print("waiting for Vector Search endpoint to come online ...")
w.vector_search_endpoints.wait_get_endpoint_vector_search_endpoint_online(endpoint_name=VS_ENDPOINT)

# Index (idempotent).
try:
    w.vector_search_indexes.get_index(index_name=VS_INDEX)
    print("index already exists")
except Exception:
    w.vector_search_indexes.create_index(
        name=VS_INDEX, endpoint_name=VS_ENDPOINT, primary_key="id",
        index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=f"{CATALOG}.docs.kb_chunks", pipeline_type=PipelineType.TRIGGERED,
            embedding_source_columns=[EmbeddingSourceColumn(
                name="content", embedding_model_endpoint_name="databricks-gte-large-en")],
            columns_to_sync=["id", "content", "source", "doc_type"]))

print("waiting for index to be ready (can take 20-40 min) ...")
for _ in range(120):
    idx = w.vector_search_indexes.get_index(index_name=VS_INDEX)
    if idx.status and idx.status.ready:
        break
    time.sleep(30)
print(f"✅ Vector Search index ready: {VS_INDEX}")
