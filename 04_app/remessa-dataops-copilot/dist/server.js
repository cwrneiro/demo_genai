import { registerChatRoutes } from "./chat/routes.js";
import { InMemoryChatStore, LakebaseChatStore } from "./chat/store.js";
import { createApp, lakebase, server, serving } from "@databricks/appkit";

//#region server/server.ts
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
const SERVING_ENDPOINT = process.env.DATABRICKS_SERVING_ENDPOINT_NAME || "remessa_dataops_copilot";
const HOST = process.env.DATABRICKS_HOST || "";
const HAS_LAKEBASE = Boolean(process.env.LAKEBASE_ENDPOINT || process.env.PGHOST);
const plugins = [server(), serving({
	endpoints: { copilot: { env: "DATABRICKS_SERVING_ENDPOINT_NAME" } },
	timeout: 11e4
})];
if (HAS_LAKEBASE) plugins.push(lakebase());
createApp({
	plugins,
	async onPluginsReady(appkit) {
		const lakebaseApi = appkit.lakebase;
		let store;
		if (HAS_LAKEBASE && lakebaseApi) {
			const lbStore = new LakebaseChatStore(lakebaseApi);
			await lbStore.ensureSchema().catch((err) => console.error("Lakebase ensureSchema failed:", err));
			store = lbStore;
		} else store = new InMemoryChatStore();
		appkit.server.extend((app) => {
			registerChatRoutes(app, {
				store,
				realConfig: {
					endpoint: SERVING_ENDPOINT,
					host: HOST
				}
			});
		});
		console.log(`[remessa] ready — endpoint=${SERVING_ENDPOINT} lakebase=${HAS_LAKEBASE ? "on" : "off (in-memory history)"}`);
	}
}).catch(console.error);

//#endregion
export {  };