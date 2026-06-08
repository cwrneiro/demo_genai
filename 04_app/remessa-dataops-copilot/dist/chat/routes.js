import { foldPart } from "./types.js";
import { streamRealAgent } from "./real-agent.js";
import { generateTitle } from "./title.js";
import { hub } from "./hub.js";

//#region server/chat/routes.ts
const DEV_EMAIL = process.env.DEV_USER_EMAIL || "local-dev@remessa.ai";
function userEmail(req) {
	return req.header("x-forwarded-email") || req.header("x-forwarded-user") || DEV_EMAIL;
}
function openSSE(res) {
	res.status(200);
	res.setHeader("Content-Type", "text/event-stream");
	res.setHeader("Cache-Control", "no-cache, no-transform");
	res.setHeader("Connection", "keep-alive");
	res.setHeader("X-Accel-Buffering", "no");
	res.flushHeaders?.();
}
function send(res, event) {
	if (res.writableEnded || res.destroyed) return;
	try {
		res.write(`data: ${JSON.stringify(event)}\n\n`);
	} catch {}
}
/** Safety ceiling for the agent run, kept under the 120s Databricks Apps proxy limit. */
const AGENT_TIMEOUT_MS = 11e4;
/**
* Stream a Turn to one SSE response: replay everything buffered so far, then
* follow it live until the turn finishes (or the client disconnects). Used by
* both the originating POST and a reopened tab's GET re-subscribe.
*/
function attachToTurn(res, turn) {
	openSSE(res);
	for (const event of turn.events) send(res, event);
	if (turn.done) {
		if (!res.writableEnded) res.end();
		return;
	}
	const unsubscribe = hub.subscribe(turn, (event) => send(res, event), () => {
		if (!res.writableEnded) res.end();
	});
	res.on("close", unsubscribe);
}
/**
* Run one assistant turn end-to-end, detached from any request. Emits every
* StreamEvent through the hub (buffered + fanned out to subscribers) and persists
* the assistant row incrementally, with an authoritative final write.
*/
async function runTurn(deps, turn, opts) {
	const { store } = deps;
	const { email, chatId, message, token, newChat } = opts;
	const controller = new AbortController();
	const timeout = setTimeout(() => controller.abort(), AGENT_TIMEOUT_MS);
	const titlePromise = newChat ? generateTitle(deps.realConfig.host, token, message, controller.signal).catch(() => null) : Promise.resolve(null);
	let answer = "";
	const parts = [];
	const tools = [];
	const citations = [];
	let assistantId = null;
	let writing = false;
	let lastWrite = 0;
	let inflight = null;
	const FLUSH_MS = 600;
	const snapshot = () => ({
		content: answer,
		parts: parts.length ? parts : void 0,
		tools: tools.length ? tools : void 0,
		citations: citations.length ? citations : void 0
	});
	const flushPartial = () => {
		if (writing || Date.now() - lastWrite < FLUSH_MS) return;
		if (!answer && tools.length === 0) return;
		writing = true;
		inflight = (async () => {
			try {
				if (!assistantId) assistantId = (await store.addMessage(email, {
					chatId,
					role: "assistant",
					...snapshot()
				})).id;
				else await store.updateMessage(email, assistantId, snapshot());
			} catch {} finally {
				lastWrite = Date.now();
				writing = false;
			}
		})();
	};
	const emit = (event) => {
		if (event.type === "delta") answer += event.text;
		else if (event.type === "tool") {
			const i = tools.findIndex((t) => t.id === event.step.id);
			if (i >= 0) tools[i] = event.step;
			else tools.push(event.step);
		} else if (event.type === "citation") citations.push(event.citation);
		foldPart(parts, event);
		hub.emit(turn, event);
		if (event.type === "delta" || event.type === "tool" || event.type === "citation") flushPartial();
	};
	try {
		const history = await store.getMessages(email, chatId);
		await streamRealAgent({
			endpoint: deps.realConfig.endpoint,
			host: deps.realConfig.host,
			token,
			messages: history.map((m) => ({
				role: m.role,
				content: m.content
			}))
		}, emit, controller.signal);
		await (inflight ?? Promise.resolve()).catch(() => {});
		if (answer || tools.length) if (assistantId) await store.updateMessage(email, assistantId, snapshot());
		else await store.addMessage(email, {
			chatId,
			role: "assistant",
			...snapshot()
		});
		const generatedTitle = await titlePromise;
		if (generatedTitle) {
			await store.renameChat(email, chatId, generatedTitle);
			hub.emit(turn, {
				type: "title",
				text: generatedTitle
			});
		}
	} catch (err) {
		if (!controller.signal.aborted) hub.emit(turn, {
			type: "error",
			message: String(err)
		});
	} finally {
		clearTimeout(timeout);
		hub.finish(turn);
	}
}
function registerChatRoutes(app, deps) {
	const { store } = deps;
	app.get("/api/me", (req, res) => {
		res.json({
			email: userEmail(req),
			mock: false
		});
	});
	app.get("/api/chats", async (req, res) => {
		try {
			res.json(await store.listChats(userEmail(req)));
		} catch (err) {
			res.status(500).json({ error: String(err) });
		}
	});
	app.post("/api/chats", async (req, res) => {
		try {
			const body = req.body ?? {};
			res.json(await store.createChat(userEmail(req), body.title || "Nova conversa"));
		} catch (err) {
			res.status(500).json({ error: String(err) });
		}
	});
	app.get("/api/chats/:id/messages", async (req, res) => {
		try {
			res.json(await store.getMessages(userEmail(req), req.params.id));
		} catch (err) {
			res.status(500).json({ error: String(err) });
		}
	});
	app.delete("/api/chats/:id", async (req, res) => {
		try {
			await store.deleteChat(userEmail(req), req.params.id);
			res.json({ ok: true });
		} catch (err) {
			res.status(500).json({ error: String(err) });
		}
	});
	app.post("/api/chat/stream", async (req, res) => {
		const email = userEmail(req);
		const body = req.body ?? {};
		const message = String(body.message ?? "").trim();
		if (!message) {
			res.status(400).json({ error: "Mensagem vazia." });
			return;
		}
		const token = req.header("x-forwarded-access-token") || process.env.DATABRICKS_TOKEN || "";
		let chatId = body.chatId;
		let newChat = false;
		let title = "";
		try {
			if (!chatId) {
				const clean = message.replace(/\s+/g, " ").trim();
				const provisional = clean.length > 120 ? clean.slice(0, 120) : clean;
				const chat = await store.createChat(email, provisional);
				chatId = chat.id;
				newChat = true;
				title = chat.title;
			}
			await store.addMessage(email, {
				chatId,
				role: "user",
				content: message
			});
		} catch (err) {
			res.status(500).json({ error: String(err) });
			return;
		}
		const cid = chatId;
		const turn = hub.start(cid, email);
		hub.emit(turn, {
			type: "meta",
			chatId: cid,
			title
		});
		runTurn(deps, turn, {
			email,
			chatId: cid,
			message,
			token,
			newChat
		});
		attachToTurn(res, turn);
	});
	app.get("/api/chats/:id/stream", (req, res) => {
		const turn = hub.active(req.params.id, userEmail(req));
		if (!turn) {
			res.status(204).end();
			return;
		}
		attachToTurn(res, turn);
	});
}

//#endregion
export { registerChatRoutes };