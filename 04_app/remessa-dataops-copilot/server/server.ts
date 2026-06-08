/**
 * Remessa AI — Copiloto de Data-Ops · AppKit server entrypoint.
 *
 * Proxies the deployed `remessa_dataops_copilot` ResponsesAgent serving endpoint
 * (On-Behalf-Of the signed-in user) and persists chat history to the Lakebase
 * `chat` schema. The whole chat UX (streaming, tool timeline, citations, sidebar
 * history) is driven by the single `StreamEvent` SSE contract in chat/types.ts.
 *
 * Gotchas honored:
 *  - Port: the server plugin binds DATABRICKS_APP_PORT automatically (never 8080).
 *  - Streaming: /api/chat/stream uses SSE; serving timeout 110s < 120s proxy limit.
 *  - OBO: serving.serving-endpoints is in the app's user_api_scopes (databricks.yml);
 *    real-agent.ts forwards x-forwarded-access-token so the endpoint runs as the user.
 *  - Lakebase deploy-first: the app service principal owns the `chat` schema;
 *    LakebaseChatStore.ensureSchema() creates the tables idempotently on boot.
 */
import { createApp, server, serving, lakebase } from '@databricks/appkit';
import { registerChatRoutes } from './chat/routes.js';
import { InMemoryChatStore, LakebaseChatStore, type ChatStore } from './chat/store.js';

const SERVING_ENDPOINT = process.env.DATABRICKS_SERVING_ENDPOINT_NAME || 'remessa_dataops_copilot';
const HOST = process.env.DATABRICKS_HOST || '';

// Lakebase is wired once its connection env is present — injected at deploy time
// (PGHOST/PGDATABASE/PGUSER by the `postgres` app resource; LAKEBASE_ENDPOINT via
// app.yaml `valueFrom: postgres`). Absent locally → in-memory history fallback.
const HAS_LAKEBASE = Boolean(process.env.LAKEBASE_ENDPOINT || process.env.PGHOST);

type AnyPlugin = ReturnType<typeof server> | ReturnType<typeof serving> | ReturnType<typeof lakebase>;
const plugins: AnyPlugin[] = [
  server(),
  serving({
    // Alias `copilot` → endpoint name from env. Streamed via the chat routes.
    endpoints: { copilot: { env: 'DATABRICKS_SERVING_ENDPOINT_NAME' } },
    // Stay safely under the 120s Databricks Apps proxy timeout.
    timeout: 110_000,
  }),
];

if (HAS_LAKEBASE) {
  plugins.push(lakebase());
}

createApp({
  plugins,
  async onPluginsReady(appkit) {
    // Pick the history store: Lakebase when available, else in-memory.
    const lakebaseApi = (appkit as Record<string, unknown>).lakebase as
      | { query: (text: string, values?: unknown[]) => Promise<{ rows: Record<string, unknown>[] }> }
      | undefined;

    let store: ChatStore;
    if (HAS_LAKEBASE && lakebaseApi) {
      const lbStore = new LakebaseChatStore(lakebaseApi);
      // Deploy-first ensures the SP owns the schema; this DDL is idempotent.
      await lbStore.ensureSchema().catch((err) => console.error('Lakebase ensureSchema failed:', err));
      store = lbStore;
    } else {
      store = new InMemoryChatStore();
    }

    appkit.server.extend((app) => {
      registerChatRoutes(app, {
        store,
        realConfig: { endpoint: SERVING_ENDPOINT, host: HOST },
      });
    });

    console.log(
      `[remessa] ready — endpoint=${SERVING_ENDPOINT} ` +
        `lakebase=${HAS_LAKEBASE ? 'on' : 'off (in-memory history)'}`,
    );
  },
}).catch(console.error);
