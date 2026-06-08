#!/usr/bin/env python3
"""Chunk _docs_corpus/*.md into rows for dataops_catalog.docs.kb_chunks.

Strategy: parse YAML-ish frontmatter (doc_type, title), then split the body on
level-2 (`## `) headings into coherent sections. Each section becomes one chunk
with the document title + section heading prepended so the embedding has context.
Tiny corpus (8 docs) -> a handful of chunks per doc, well under the 8192-token
window of databricks-gte-large-en.

Emits: id, content, source (filename), doc_type.
Run modes:
  python build_kb_chunks.py            # print a summary of chunks
  python build_kb_chunks.py --sql OUT  # write a CREATE TABLE + INSERT script to OUT
"""
import os
import re
import sys
import glob

CORPUS = os.path.join(os.path.dirname(__file__), "..", "..", "_docs_corpus")
# Catalog from the environment (DEMO_CATALOG); defaults to dataops_catalog.
CATALOG = os.environ.get("DEMO_CATALOG", "dataops_catalog")
TABLE = f"{CATALOG}.docs.kb_chunks"


def parse_frontmatter(text):
    meta = {}
    body = text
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
    # Corpus docs use the ${catalog} placeholder so cited table names match the
    # target workspace; substitute before chunking/embedding.
    text = open(path, encoding="utf-8").read().replace("${catalog}", CATALOG)
    meta, body = parse_frontmatter(text)
    doc_type = meta.get("doc_type", "doc")
    title = meta.get("title", fname)

    # Split on level-2 headings, keeping the heading with its section.
    parts = re.split(r"(?m)^(##\s+.*)$", body)
    chunks = []
    # parts[0] is any preamble before the first ## (often a # H1 + intro)
    preamble = parts[0].strip()
    sections = []
    if preamble:
        sections.append(("", preamble))
    for i in range(1, len(parts), 2):
        heading = parts[i].strip()
        content = parts[i + 1].strip() if i + 1 < len(parts) else ""
        sections.append((heading, content))

    idx = 0
    for heading, content in sections:
        block = "\n".join(x for x in [heading, content] if x).strip()
        if not block:
            continue
        # Prepend document title for retrieval context.
        full = f"# {title}\n\n{block}"
        cid = f"{fname}::{idx}"
        chunks.append({"id": cid, "content": full, "source": fname, "doc_type": doc_type})
        idx += 1
    return chunks


def all_chunks():
    rows = []
    for path in sorted(glob.glob(os.path.join(CORPUS, "*.md"))):
        rows.extend(chunk_doc(path))
    return rows


def sql_escape(s):
    return s.replace("\\", "\\\\").replace("'", "''")


def emit_sql(rows):
    out = []
    out.append(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.docs;")
    out.append(f"DROP TABLE IF EXISTS {TABLE};")
    out.append(
        f"CREATE TABLE {TABLE} (\n"
        "  id STRING NOT NULL,\n"
        "  content STRING,\n"
        "  source STRING,\n"
        "  doc_type STRING,\n"
        "  CONSTRAINT kb_chunks_pk PRIMARY KEY (id)\n"
        ") TBLPROPERTIES (delta.enableChangeDataFeed = true);"
    )
    # Single multi-row INSERT.
    vals = []
    for r in rows:
        vals.append(
            "('{id}', '{content}', '{source}', '{doc_type}')".format(
                id=sql_escape(r["id"]),
                content=sql_escape(r["content"]),
                source=sql_escape(r["source"]),
                doc_type=sql_escape(r["doc_type"]),
            )
        )
    out.append(
        f"INSERT INTO {TABLE} (id, content, source, doc_type) VALUES\n"
        + ",\n".join(vals)
        + ";"
    )
    return "\n".join(out)


if __name__ == "__main__":
    rows = all_chunks()
    if len(sys.argv) >= 3 and sys.argv[1] == "--sql":
        open(sys.argv[2], "w", encoding="utf-8").write(emit_sql(rows))
        print(f"Wrote SQL for {len(rows)} chunks to {sys.argv[2]}")
    else:
        by_doc = {}
        for r in rows:
            by_doc.setdefault(r["source"], 0)
            by_doc[r["source"]] += 1
        print(f"Total chunks: {len(rows)}")
        for k, v in sorted(by_doc.items()):
            print(f"  {k}: {v} chunks (doc_type={next(x['doc_type'] for x in rows if x['source']==k)})")
