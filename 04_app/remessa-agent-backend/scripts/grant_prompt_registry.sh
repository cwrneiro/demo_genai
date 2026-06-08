#!/usr/bin/env bash
# Grant the backend app's service principal the privileges it needs to load the
# versioned system prompt from the MLflow Prompt Registry (UC backend).
#
# WHY THIS IS A SCRIPT AND NOT IN databricks.yml
# ----------------------------------------------
# The Databricks Apps resource model (`resources: - uc_securable`) only supports
# securable types VOLUME/TABLE/FUNCTION/CONNECTION with permissions
# SELECT/EXECUTE/MODIFY/READ_VOLUME/WRITE_VOLUME/USE_CONNECTION. It cannot express
# a SCHEMA-level grant, nor the CREATE_FUNCTION/CREATE_MODEL/MANAGE/USE_SCHEMA
# privileges that `mlflow.genai.load_prompt()` requires (it writes usage/lineage
# on every load — there is no read-only path). DABs also has no generic "grant on a
# pre-existing securable" resource, and the bundle does not own the `agents` schema.
# So this grant lives here, applied AFTER deploy. It is idempotent (PATCH add).
#
# Re-run this after ANY app recreate (`apps delete` + `bundle deploy/run`): recreate
# mints a NEW service principal that loses all non-bundle grants. The script resolves
# the current SP from the deployed app, so no hard-coded SP id.
#
# Usage:  ./scripts/grant_prompt_registry.sh [PROFILE] [APP_NAME] [PROMPT_FULL_NAME]
set -euo pipefail

PROFILE="${1:-<your-profile>}"
APP_NAME="${2:-remessa-agent-backend}"
# catalog.schema.name of the registered prompt (see agent_server/prompts.py PROMPT_NAME)
PROMPT_FULL_NAME="${3:-dataops_catalog.agents.remessa_system_prompt}"

CATALOG="${PROMPT_FULL_NAME%%.*}"
REST="${PROMPT_FULL_NAME#*.}"
SCHEMA="${CATALOG}.${REST%%.*}"

echo "Profile=${PROFILE}  App=${APP_NAME}  Catalog=${CATALOG}  Schema=${SCHEMA}"

SP="$(databricks apps get "${APP_NAME}" -p "${PROFILE}" -o json \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["service_principal_client_id"])')"
echo "Resolved app service principal: ${SP}"

echo "Granting USE_CATALOG on ${CATALOG} ..."
databricks api patch "/api/2.1/unity-catalog/permissions/catalog/${CATALOG}" -p "${PROFILE}" \
  --json "{\"changes\":[{\"principal\":\"${SP}\",\"add\":[\"USE_CATALOG\"]}]}" >/dev/null

# load_prompt writes lineage entities into the schema, so the SP needs the full
# create+manage set, not just USE_SCHEMA. MODIFY is NOT sufficient.
echo "Granting USE_SCHEMA, MANAGE, CREATE_FUNCTION, CREATE_MODEL, EXECUTE on ${SCHEMA} ..."
databricks api patch "/api/2.1/unity-catalog/permissions/schema/${SCHEMA}" -p "${PROFILE}" \
  --json "{\"changes\":[{\"principal\":\"${SP}\",\"add\":[\"USE_SCHEMA\",\"MANAGE\",\"CREATE_FUNCTION\",\"CREATE_MODEL\",\"EXECUTE\"]}]}" >/dev/null

echo "Done. Restart the app so it reloads the prompt at startup."
echo "Use 'bundle run' (NOT apps stop/start): the app's DEMO_CATALOG / GENIE_WAREHOUSE_ID"
echo "env come from the bundle config (resources/app.yml), and a plain stop/start restarts"
echo "with the app.yaml env only — reverting the catalog to its default and breaking the load."
echo "  databricks bundle run ${APP_NAME} -t dev -p ${PROFILE} --var catalog=${CATALOG}"
