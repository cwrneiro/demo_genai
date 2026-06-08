//#region server/chat/store.ts
let counter = 0;
function id(prefix) {
	counter += 1;
	return `${prefix}_${Date.now().toString(36)}${counter.toString(36)}`;
}
/** In-memory store. Resets on server restart — fine for the mock dev loop. */
var InMemoryChatStore = class {
	constructor() {
		this.chats = /* @__PURE__ */ new Map();
		this.messages = /* @__PURE__ */ new Map();
	}
	chatsFor(userEmail) {
		if (!this.chats.has(userEmail)) this.chats.set(userEmail, []);
		return this.chats.get(userEmail);
	}
	listChats(userEmail) {
		return Promise.resolve([...this.chatsFor(userEmail)].sort((a, b) => b.updatedAt.localeCompare(a.updatedAt)));
	}
	createChat(userEmail, title) {
		const now = (/* @__PURE__ */ new Date()).toISOString();
		const chat = {
			id: id("chat"),
			title: title || "Nova conversa",
			createdAt: now,
			updatedAt: now
		};
		this.chatsFor(userEmail).push(chat);
		this.messages.set(chat.id, []);
		return Promise.resolve(chat);
	}
	getMessages(_userEmail, chatId) {
		return Promise.resolve(this.messages.get(chatId) ?? []);
	}
	addMessage(userEmail, msg) {
		const record = {
			...msg,
			id: id("msg"),
			createdAt: (/* @__PURE__ */ new Date()).toISOString()
		};
		const list = this.messages.get(msg.chatId) ?? [];
		list.push(record);
		this.messages.set(msg.chatId, list);
		const chat = this.chatsFor(userEmail).find((c) => c.id === msg.chatId);
		if (chat) chat.updatedAt = record.createdAt;
		return Promise.resolve(record);
	}
	updateMessage(_userEmail, msgId, fields) {
		for (const list of this.messages.values()) {
			const m = list.find((x) => x.id === msgId);
			if (m) {
				if (fields.content !== void 0) m.content = fields.content;
				if (fields.parts !== void 0) m.parts = fields.parts;
				if (fields.tools !== void 0) m.tools = fields.tools;
				if (fields.citations !== void 0) m.citations = fields.citations;
				break;
			}
		}
		return Promise.resolve();
	}
	renameChat(userEmail, chatId, title) {
		const chat = this.chatsFor(userEmail).find((c) => c.id === chatId);
		if (chat) {
			chat.title = title;
			chat.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
		}
		return Promise.resolve();
	}
	deleteChat(userEmail, chatId) {
		this.chats.set(userEmail, this.chatsFor(userEmail).filter((c) => c.id !== chatId));
		this.messages.delete(chatId);
		return Promise.resolve();
	}
};
var LakebaseChatStore = class {
	constructor(lake) {
		this.lake = lake;
	}
	/** Idempotent DDL. Called during app startup. */
	async ensureSchema() {
		await this.lake.query(`CREATE SCHEMA IF NOT EXISTS chat`);
		await this.lake.query(`
      CREATE TABLE IF NOT EXISTS chat.chats (
        id          TEXT PRIMARY KEY,
        user_email  TEXT NOT NULL,
        title       TEXT NOT NULL,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
      )`);
		await this.lake.query(`CREATE INDEX IF NOT EXISTS chats_user_idx ON chat.chats (user_email, updated_at DESC)`);
		await this.lake.query(`
      CREATE TABLE IF NOT EXISTS chat.messages (
        id          TEXT PRIMARY KEY,
        chat_id     TEXT NOT NULL REFERENCES chat.chats(id) ON DELETE CASCADE,
        role        TEXT NOT NULL,
        content     TEXT NOT NULL,
        tools       JSONB,
        citations   JSONB,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
      )`);
		await this.lake.query(`ALTER TABLE chat.messages ADD COLUMN IF NOT EXISTS parts JSONB`);
		await this.lake.query(`CREATE INDEX IF NOT EXISTS messages_chat_idx ON chat.messages (chat_id, created_at)`);
	}
	async listChats(userEmail) {
		const { rows } = await this.lake.query(`SELECT id, title, created_at, updated_at FROM chat.chats WHERE user_email = $1 ORDER BY updated_at DESC`, [userEmail]);
		return rows.map((r) => ({
			id: String(r.id),
			title: String(r.title),
			createdAt: new Date(r.created_at).toISOString(),
			updatedAt: new Date(r.updated_at).toISOString()
		}));
	}
	async createChat(userEmail, title) {
		const { rows } = await this.lake.query(`INSERT INTO chat.chats (id, user_email, title) VALUES ($1, $2, $3)
       RETURNING id, title, created_at, updated_at`, [
			id("chat"),
			userEmail,
			title || "Nova conversa"
		]);
		const r = rows[0];
		return {
			id: String(r.id),
			title: String(r.title),
			createdAt: new Date(r.created_at).toISOString(),
			updatedAt: new Date(r.updated_at).toISOString()
		};
	}
	async getMessages(userEmail, chatId) {
		const { rows } = await this.lake.query(`SELECT m.id, m.chat_id, m.role, m.content, m.parts, m.tools, m.citations, m.created_at
       FROM chat.messages m JOIN chat.chats c ON c.id = m.chat_id
       WHERE m.chat_id = $1 AND c.user_email = $2 ORDER BY m.created_at`, [chatId, userEmail]);
		return rows.map((r) => ({
			id: String(r.id),
			chatId: String(r.chat_id),
			role: r.role,
			content: String(r.content),
			parts: r.parts ?? void 0,
			tools: r.tools ?? void 0,
			citations: r.citations ?? void 0,
			createdAt: new Date(r.created_at).toISOString()
		}));
	}
	async addMessage(_userEmail, msg) {
		const { rows } = await this.lake.query(`INSERT INTO chat.messages (id, chat_id, role, content, parts, tools, citations)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       RETURNING id, created_at`, [
			id("msg"),
			msg.chatId,
			msg.role,
			msg.content,
			msg.parts ? JSON.stringify(msg.parts) : null,
			msg.tools ? JSON.stringify(msg.tools) : null,
			msg.citations ? JSON.stringify(msg.citations) : null
		]);
		await this.lake.query(`UPDATE chat.chats SET updated_at = now() WHERE id = $1`, [msg.chatId]);
		return {
			...msg,
			id: String(rows[0].id),
			createdAt: new Date(rows[0].created_at).toISOString()
		};
	}
	async updateMessage(userEmail, msgId, fields) {
		await this.lake.query(`UPDATE chat.messages m
       SET content = $1, parts = $2, tools = $3, citations = $4
       FROM chat.chats c
       WHERE m.id = $5 AND c.id = m.chat_id AND c.user_email = $6`, [
			fields.content ?? "",
			fields.parts ? JSON.stringify(fields.parts) : null,
			fields.tools ? JSON.stringify(fields.tools) : null,
			fields.citations ? JSON.stringify(fields.citations) : null,
			msgId,
			userEmail
		]);
	}
	async renameChat(userEmail, chatId, title) {
		await this.lake.query(`UPDATE chat.chats SET title = $1, updated_at = now() WHERE id = $2 AND user_email = $3`, [
			title,
			chatId,
			userEmail
		]);
	}
	async deleteChat(userEmail, chatId) {
		await this.lake.query(`DELETE FROM chat.chats WHERE id = $1 AND user_email = $2`, [chatId, userEmail]);
	}
};

//#endregion
export { InMemoryChatStore, LakebaseChatStore };