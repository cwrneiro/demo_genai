# Remessa AI - DataOps Copilot

Remessa AI is a Databricks reference implementation for a governed data-ops copilot.
It combines Lakeflow Declarative Pipelines, Unity Catalog governance, Lakehouse
Monitoring, AI/BI Genie, Vector Search, MLflow Agents and the MLflow Prompt Registry,
served as **two Databricks Apps** — a chat UI and a headless agent backend.

The scenario: an operator asks why a corridor economics dashboard looks wrong, and the
copilot checks failed jobs, pipeline status, lineage, drift, business metrics and
runbooks before returning a grounded root-cause summary.

## Architecture

```mermaid
flowchart TD
  SRC["Synthetic transaction sources"] --> RAW["UC volume raw.landing"]
  RAW --> LDP["Lakeflow Declarative Pipeline"]
  LDP --> BRONZE["bronze tables"]
  BRONZE --> SILVER["silver tables"]
  SILVER --> GOLD["gold facts and dimensions"]
  GOLD --> MV["metrics.transactions_metrics"]
  GOLD --> MON["Lakehouse Monitor"]
  MON --> MONT["monitoring profile and drift tables"]
  GOLD --> UC["Unity Catalog"]
  MV --> GENIE["AI/BI Genie Space"]
  UC --> OPS["ops.* SQL functions"]
  DOCS["_docs_corpus markdown"] --> KB["docs.kb_chunks"]
  KB --> VS["Vector Search docs.kb_index"]
  USER["Operator"] --> UI["Chat UI App (remessa-dataops-copilot)"]
  UI -->|"/invocations — relays user token (OBO)"| AGENT["Agent backend App (remessa-agent-backend, MLflow AgentServer)"]
  OPS --> AGENT
  VS --> AGENT
  GENIE --> AGENT
  CHAT["Lakebase remessa-chat (chat history)"] --- UI
```

The agent runs **in its own Databricks App** (`remessa-agent-backend`); the chat **UI**
(`remessa-dataops-copilot`) calls its `/invocations` and relays the logged-in user's
token, so every tool call (Genie, `ops.*` functions, table reads, Vector Search) runs
**on behalf of that user**. Unity Catalog is the control plane throughout. See
[How it works](#how-it-works) for the details.

## Repository Layout

| Path | Purpose |
| --- | --- |
| `01_data_engineering/` | Synthetic data generator and Lakeflow transformation code. |
| `02_governance_observability/` | Governance SQL, metric view, monitor creation and demo seed job. |
| `03_agent/` | Agent UC functions, prompt source, eval, and the alternative Model-Serving packaging (`log_model.py`/`deploy.py`). |
| `04_app/remessa-agent-backend/` | **Headless App that hosts the agent** (MLflow `AgentServer`, `/invocations`). |
| `04_app/remessa-dataops-copilot/` | React/Express chat **UI** (calls the backend). |
| `_docs_corpus/` | Runtime markdown corpus used to build the Vector Search knowledge base. |
| `resources/` and `databricks.yml` | Databricks Asset Bundle resources. |
| `notebooks/` | Walkthrough notebooks for demos and validation. |

Only the root `README.md` is project documentation. The markdown in `_docs_corpus/` is
application data and stays in the repo.

## Deploy

You need only the Databricks CLI, authenticated to your workspace (the apps build in the
workspace; `python3` is used only by the Step 3c grant helper). The flow:

> **Step 0** create Lakebase → **Step 1** `bundle deploy` → **Step 2** `bundle run remessa_setup`
> → **Step 3** wire backend URL, start both apps, grant Prompt Registry.

Throughout, `<your-catalog>` is an existing Unity Catalog you can create schemas in
(examples use `dataops_catalog`).

### Step 0 — Create the chat-history database (one-time)

The UI stores chat history in a Lakebase project the bundle can't create, so make it
first:

```bash
databricks postgres create-project remessa-chat \
  --json '{"spec":{"display_name":"Remessa Chat","pg_version":"17"}}' \
  -p <your-profile>
```

Re-deploying into the same workspace? Skip this — it errors harmlessly on an existing
name. The id `remessa-chat` / branch `production` are referenced by the UI's `postgres`
binding and `LAKEBASE_ENDPOINT`; change them together if you use a different id.

### Step 1 — Deploy the bundle

```bash
databricks bundle deploy -t dev -p <your-profile> --var catalog=<your-catalog>
```

Creates the pipeline, the jobs (including the setup job), the MLflow experiment, and
**both apps**. The apps deploy before the platform exists — that's intentional; they
bind nothing the setup job hasn't created yet (see [How it works](#how-it-works)).

### Step 2 — Run the setup job

```bash
databricks bundle run remessa_setup -t dev -p <your-profile> --var catalog=<your-catalog>
```

Builds the platform — data, governance, tools, Vector Search, Genie, and the
`@production` prompt — as a **parallel task DAG**. First run ≈ **30 min**, gated by
Vector Search provisioning, which runs concurrently with the data→monitor branch. Tasks
are idempotent: re-run the whole job or a single task safely (full refresh, no duplicate
data). Tasks fan out from `bootstrap`:

1. `bootstrap` — schemas + PII masking function.
2. `ingest_land` → `ingest_pipeline` — synthetic data, then the medallion pipeline (full refresh).
3. `metric_view` — the governed metric view.
4. `monitor` — Lakehouse Monitor: create, wait, refresh (~12–40 min).
5. `ops_tools` / `ops_drift_tool` — the agent's `ops.*` SQL tools.
6. `vector_search` — knowledge base + index (~20–40 min; runs in parallel — the main time win).
7. `genie` — Genie space **"Remessa Corridor Metrics"** (resolved by name at runtime; best-effort).
8. `register_prompt` — the `@production` system prompt (no model logged, no serving endpoint).
9. `dashboard` — the AI/BI dashboard.
10. `seed` — the demo anomaly (a forced failed run, the "broken nightly load").

### Step 3 — Wire the UI, start the apps, grant the Prompt Registry

**3a — point the UI at the backend.** There's no bundle substitution for an app URL, so
it's a one-time manual value:

```bash
databricks apps get remessa-agent-backend   # copy the `url`
# set AGENT_BACKEND_URL in 04_app/remessa-dataops-copilot/app.yaml to that url, then:
databricks bundle deploy -t dev -p <your-profile> --var catalog=<your-catalog>
```

**3b — start both apps.** `bundle deploy` registers the apps but doesn't start them;
`bundle run` installs, builds, and starts each (re-run after any app source change):

```bash
databricks bundle run remessa-agent-backend   -t dev -p <your-profile> --var catalog=<your-catalog>
databricks bundle run remessa-dataops-copilot -t dev -p <your-profile> --var catalog=<your-catalog>
```

**3c — grant the backend SP the Prompt Registry, then restart** so it loads the
registered prompt (without this it silently uses the bundled fallback):

```bash
./04_app/remessa-agent-backend/scripts/grant_prompt_registry.sh \
  <your-profile> remessa-agent-backend <your-catalog>.agents.remessa_system_prompt
databricks bundle run remessa-agent-backend -t dev -p <your-profile> --var catalog=<your-catalog>
```

The script grants the app SP `USE_CATALOG` on the catalog and `USE_SCHEMA, MANAGE,
CREATE_FUNCTION, CREATE_MODEL, EXECUTE` on the `agents` schema. Re-run it after any app
**recreate** (a recreate mints a new SP that loses non-bundle grants).

> **Restart apps with `bundle run`, never `apps stop`/`start`.** The backend's
> `DEMO_CATALOG` and `GENIE_WAREHOUSE_ID` come from the bundle config
> (`resources/app.yml`), not its `app.yaml`; a plain stop/start drops them, reverting the
> catalog to its default and breaking the prompt load and the `ops.*` tools.

## Configuration

| Setting | Where | Default |
| --- | --- | --- |
| `catalog` | bundle `--var` (also a job parameter; injected to the backend as `DEMO_CATALOG`) | `dataops_catalog` |
| `llm_endpoint` | bundle `--var` (also a job parameter) | `databricks-claude-sonnet-4-6` |
| `warehouse_name` | bundle `--var` (also a job parameter) | `Serverless Starter Warehouse` |
| `warehouse_id` | bundle lookup in `databricks.yml` (resolves `warehouse_name`; injected to the backend as `GENIE_WAREHOUSE_ID`) | resolved at deploy |
| Lakebase project | created in **Step 0**; bound by the UI's `postgres` resource + `LAKEBASE_ENDPOINT` | `remessa-chat` |

If your serverless warehouse has a different name, pass `--var warehouse_name=<name>`
(and adjust the `warehouse_id` lookup in `databricks.yml`). The end user running the
agent must have `CAN_USE` on that warehouse — the `ops.*` tools execute as the user (OBO).

## How it works

**Two apps, one bundle.** Both apps are `resources.apps` in the root bundle
(`resources/app.yml`) and deploy together; each keeps only its source + `app.yaml`
(command/env) under `04_app/`.

| App | Role |
| --- | --- |
| `remessa-agent-backend` | **Headless agent host.** Python/FastAPI MLflow `AgentServer` exposing `/invocations` (Responses API). Hosts the LangGraph agent; loads the `@production` prompt at startup and resolves its Genie space by name (as the user, OBO) on first use. |
| `remessa-dataops-copilot` | **Chat UI.** AppKit (React + Express). Streams the tool-timeline, persists chat history in Lakebase (`remessa-chat`), proxies the backend. No agent logic. |

**OBO token relay.** The UI calls the backend's `/invocations`, relaying the user's
token on a custom `X-Remessa-User-Token` header (the Apps proxy strips reserved
`x-forwarded-*` headers on app→app calls). The backend builds the user's client, so all
tools run **as the user** — which requires the UI's `user_api_scopes` to be a superset of
the backend's (they are, by construction).

**Minimal SP bindings.** The backend binds only what it touches as its own SP: the MLflow
experiment and two serving endpoints (Claude LLM, GTE embeddings). It binds **no** UC
tables/functions and **no** Genie space — they don't exist until the setup job runs, and
OBO covers them at call time. This is what lets the apps deploy before the platform
exists. Two values come as env vars instead of bindings:

- `GENIE_WAREHOUSE_ID` — the `ops.*` tools run as `SELECT <catalog>.ops.fn()` via the SQL
  Statement Execution API (the only OBO-compatible way to call a UC function from an App),
  which needs a warehouse id; resolved from the bundle's `warehouse_id` lookup.
- `DEMO_CATALOG` — the target catalog, so tool names and SQL are built for your catalog.

The Genie **space id** is never passed: the backend resolves "Remessa Corridor Metrics"
by name, as the user, on first use, and caches it.

**The one grant.** Loading a registered prompt writes lineage, which needs schema-level
grants the Apps resource model can't express — hence the Step 3c grant. Without it the app
still runs on the bundled fallback prompt.

**Rebuilding the UI.** The build artifact is committed, so deploying needs no local Node;
to rebuild after changing UI source (Node 20+):
`cd 04_app/remessa-dataops-copilot && npm install && npm run build`.

**Model-Serving alternative.** The agent in `03_agent/agent/` still logs and registers as
a UC model if you prefer serving it on a Model Serving endpoint; the default two-app setup
doesn't use or deploy it.

## Requirements

On your machine:

- **Databricks CLI**, authenticated to the target workspace — all the deploy itself needs
  (no Python or Node; the apps build in the workspace sandbox).
- `python3`, only for the Step 3c grant helper (it parses CLI JSON). The grant can also be
  applied by hand with `databricks api patch`.

In the workspace:

- A Unity Catalog catalog you can create schemas in (examples use `dataops_catalog`).
- A serverless SQL warehouse, plus serverless jobs/notebooks and Lakeflow Declarative
  Pipelines enabled.
- Permission to create schemas, tables, functions, metric views, monitors, Vector Search
  resources, Genie spaces, registered models and Apps.

`DEPLOYMENT_VALUES.example.env` lists values worth recording for your own reference. It is
documentation only — the deploy does not read it. Do not commit a filled-in copy.

## Advanced: manual / scripted path

The two-step deploy above is the supported path. To run individual stages by hand
(debugging, partial redeploys), the underlying scripts are catalog-parametrized via the
`DEMO_CATALOG` / `DEMO_WAREHOUSE_ID` environment variables:

| Stage | Script |
| --- | --- |
| Apply SQL DDL (masking, metric view, `ops.*`) | `03_agent/sql/apply_sql.py <file.sql>` |
| Create the Lakehouse Monitor | `02_governance_observability/monitoring/create_monitor.py` |
| Build the knowledge-base chunks | `03_agent/vector_search/build_kb_chunks.py` |
| Register the prompt | `03_agent/agent/register_prompt.py` |
| Log + register the agent model *(Model-Serving path only)* | `03_agent/agent/log_model.py` |
| Deploy the serving endpoint *(Model-Serving path only)* | `03_agent/agent/deploy.py` |

The last two are only for the alternative Model-Serving path. Running these locally needs
Python 3.11+ plus `databricks-sdk`, and for the agent model scripts also `mlflow`,
`databricks-langchain`, `langgraph`, `databricks-vectorsearch`, `unitycatalog-ai` and
`databricks-agents`.

## New-Workspace Notes

- **Catalog:** creating a brand-new catalog can fail without `CREATE CATALOG` or a
  metastore storage root. Use an existing catalog and pass `--var catalog=<name>`.
- **Stale bundle state:** if the bundle carries binding state from another workspace,
  unbind stale resources before deploying.
- **Async steps:** the Lakehouse Monitor starts `PENDING` and Vector Search takes
  ~20–40 min to provision. The setup tasks poll these — a "stuck" task is usually just
  provisioning.
- **Genie:** if automatic creation fails, the platform still builds; add a space titled
  exactly **"Remessa Corridor Metrics"** later and re-run the `genie` task — the backend
  resolves it by name, so there's no id to wire.

## Validation Checklist

After the setup job, confirm the platform:

- `gold.fact_transactions` row count is non-zero (clean run = 153K: 150K + 3K seed).
- Metric view returns `MEASURE(\`Txn Count\`)`.
- The `monitoring.*` output tables have rows.
- `ops.*` functions execute from a SQL warehouse.
- `docs.kb_chunks` exists and the Vector Search index is ready.
- The `@production` prompt `agents.remessa_system_prompt` and a Genie space
  **"Remessa Corridor Metrics"** exist.
- The dashboard renders.

After deploying (Steps 1 & 3):

- Both apps are RUNNING (`databricks apps list`).
- The backend's `/invocations` answers, and its logs do **not** show
  `[prompts] usando prompt default empacotado` (if they do, the Step 3c grant didn't
  apply, or the app was restarted with `apps stop/start`).
- A chat message streams a **cited** answer with the tool-timeline filling, exercising all
  three OBO tools: `ops.*`, `search_knowledge_base` (Vector Search), and
  `query_analytics_metrics` (Genie). This confirms the UI→backend OBO path end-to-end.

## Teardown

The setup job's runtime assets are **not** bundle-managed — remove them first (consumers
before producers), then destroy the bundle:

1. The Vector Search index, then the endpoint (`remessa_vs`).
2. The Genie space ("Remessa Corridor Metrics").
3. The Lakehouse Monitor on `gold.fact_transactions`.
4. Everything in the bundle — both apps, jobs, pipeline, experiment:

```bash
databricks bundle destroy -t dev -p <your-profile> --var catalog=<your-catalog> --auto-approve
```

5. Drop the generated schemas (`raw, bronze, silver, gold, metrics, monitoring, ops, docs, agents`) `CASCADE` if the workspace is disposable.
6. Delete the chat-history Lakebase project from Step 0:

```bash
databricks postgres delete-project projects/remessa-chat -p <your-profile>
```
