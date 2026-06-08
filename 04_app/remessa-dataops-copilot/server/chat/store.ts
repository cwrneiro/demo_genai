/**
 * Chat-history storage.
 *
 * Local/mock:       InMemoryChatStore - zero infra, lets us verify the UX.
 * Deployed app:     LakebaseChatStore - Postgres `chat` schema, rows keyed by the
 *                  authenticated user's `x-forwarded-email`.
 *
 * `getStore()` picks the implementation from the runtime env so the routes never
 * branch on it. Deployment provisions Lakebase and flips USE_MOCK_SERVING.
 */
import type { Chat, ChatMessage } from './types.js';

export interface ChatStore {
  listChats(userEmail: string): Promise<Chat[]>;
  createChat(userEmail: string, title: string): Promise<Chat>;
  getMessages(userEmail: string, chatId: string): Promise<ChatMessage[]>;
  addMessage(userEmail: string, msg: Omit<ChatMessage, 'id' | 'createdAt'>): Promise<ChatMessage>;
  /**
   * Overwrite a message's mutable render fields in place (used to persist an
   * assistant turn incrementally as it streams, so a reload mid-turn shows the
   * partial answer). Leaves id/role/created_at untouched so ordering is stable.
   */
  updateMessage(
    userEmail: string,
    msgId: string,
    fields: Partial<Pick<ChatMessage, 'content' | 'parts' | 'tools' | 'citations'>>,
  ): Promise<void>;
  renameChat(userEmail: string, chatId: string, title: string): Promise<void>;
  deleteChat(userEmail: string, chatId: string): Promise<void>;
}

let counter = 0;
function id(prefix: string): string {
  counter += 1;
  return `${prefix}_${Date.now().toString(36)}${counter.toString(36)}`;
}

/** In-memory store. Resets on server restart — fine for the mock dev loop. */
export class InMemoryChatStore implements ChatStore {
  private chats = new Map<string, Chat[]>();
  private messages = new Map<string, ChatMessage[]>();

  private chatsFor(userEmail: string): Chat[] {
    if (!this.chats.has(userEmail)) this.chats.set(userEmail, []);
    return this.chats.get(userEmail)!;
  }

  listChats(userEmail: string): Promise<Chat[]> {
    return Promise.resolve(
      [...this.chatsFor(userEmail)].sort((a, b) => b.updatedAt.localeCompare(a.updatedAt)),
    );
  }

  createChat(userEmail: string, title: string): Promise<Chat> {
    const now = new Date().toISOString();
    const chat: Chat = { id: id('chat'), title: title || 'Nova conversa', createdAt: now, updatedAt: now };
    this.chatsFor(userEmail).push(chat);
    this.messages.set(chat.id, []);
    return Promise.resolve(chat);
  }

  getMessages(_userEmail: string, chatId: string): Promise<ChatMessage[]> {
    return Promise.resolve(this.messages.get(chatId) ?? []);
  }

  addMessage(userEmail: string, msg: Omit<ChatMessage, 'id' | 'createdAt'>): Promise<ChatMessage> {
    const record: ChatMessage = { ...msg, id: id('msg'), createdAt: new Date().toISOString() };
    const list = this.messages.get(msg.chatId) ?? [];
    list.push(record);
    this.messages.set(msg.chatId, list);
    const chat = this.chatsFor(userEmail).find((c) => c.id === msg.chatId);
    if (chat) chat.updatedAt = record.createdAt;
    return Promise.resolve(record);
  }

  updateMessage(
    _userEmail: string,
    msgId: string,
    fields: Partial<Pick<ChatMessage, 'content' | 'parts' | 'tools' | 'citations'>>,
  ): Promise<void> {
    for (const list of this.messages.values()) {
      const m = list.find((x) => x.id === msgId);
      if (m) {
        if (fields.content !== undefined) m.content = fields.content;
        if (fields.parts !== undefined) m.parts = fields.parts;
        if (fields.tools !== undefined) m.tools = fields.tools;
        if (fields.citations !== undefined) m.citations = fields.citations;
        break;
      }
    }
    return Promise.resolve();
  }

  renameChat(userEmail: string, chatId: string, title: string): Promise<void> {
    const chat = this.chatsFor(userEmail).find((c) => c.id === chatId);
    if (chat) {
      chat.title = title;
      chat.updatedAt = new Date().toISOString();
    }
    return Promise.resolve();
  }

  deleteChat(userEmail: string, chatId: string): Promise<void> {
    this.chats.set(userEmail, this.chatsFor(userEmail).filter((c) => c.id !== chatId));
    this.messages.delete(chatId);
    return Promise.resolve();
  }
}

/**
 * Lakebase-backed store. Activated when the lakebase plugin is wired.
 * `lake` is `AppKit.lakebase` (its `query` method routes through the per-user
 * pool when wrapped in `asUser(req)`). Tables live in the `chat` schema owned by
 * the app service principal.
 */
type LakebaseLike = {
  query(text: string, values?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
};

export class LakebaseChatStore implements ChatStore {
  constructor(private lake: LakebaseLike) {}

  /** Idempotent DDL. Called during app startup. */
  async ensureSchema(): Promise<void> {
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
    // Added after launch: ordered render model. Rows written before this column
    // existed have parts = NULL and fall back to legacy content+tools rendering.
    await this.lake.query(`ALTER TABLE chat.messages ADD COLUMN IF NOT EXISTS parts JSONB`);
    await this.lake.query(`CREATE INDEX IF NOT EXISTS messages_chat_idx ON chat.messages (chat_id, created_at)`);
  }

  async listChats(userEmail: string): Promise<Chat[]> {
    const { rows } = await this.lake.query(
      `SELECT id, title, created_at, updated_at FROM chat.chats WHERE user_email = $1 ORDER BY updated_at DESC`,
      [userEmail],
    );
    return rows.map((r) => ({
      id: String(r.id),
      title: String(r.title),
      createdAt: new Date(r.created_at as string).toISOString(),
      updatedAt: new Date(r.updated_at as string).toISOString(),
    }));
  }

  async createChat(userEmail: string, title: string): Promise<Chat> {
    const { rows } = await this.lake.query(
      `INSERT INTO chat.chats (id, user_email, title) VALUES ($1, $2, $3)
       RETURNING id, title, created_at, updated_at`,
      [id('chat'), userEmail, title || 'Nova conversa'],
    );
    const r = rows[0];
    return {
      id: String(r.id),
      title: String(r.title),
      createdAt: new Date(r.created_at as string).toISOString(),
      updatedAt: new Date(r.updated_at as string).toISOString(),
    };
  }

  async getMessages(userEmail: string, chatId: string): Promise<ChatMessage[]> {
    const { rows } = await this.lake.query(
      `SELECT m.id, m.chat_id, m.role, m.content, m.parts, m.tools, m.citations, m.created_at
       FROM chat.messages m JOIN chat.chats c ON c.id = m.chat_id
       WHERE m.chat_id = $1 AND c.user_email = $2 ORDER BY m.created_at`,
      [chatId, userEmail],
    );
    return rows.map((r) => ({
      id: String(r.id),
      chatId: String(r.chat_id),
      role: r.role as ChatMessage['role'],
      content: String(r.content),
      parts: (r.parts as ChatMessage['parts']) ?? undefined,
      tools: (r.tools as ChatMessage['tools']) ?? undefined,
      citations: (r.citations as ChatMessage['citations']) ?? undefined,
      createdAt: new Date(r.created_at as string).toISOString(),
    }));
  }

  async addMessage(_userEmail: string, msg: Omit<ChatMessage, 'id' | 'createdAt'>): Promise<ChatMessage> {
    const { rows } = await this.lake.query(
      `INSERT INTO chat.messages (id, chat_id, role, content, parts, tools, citations)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       RETURNING id, created_at`,
      [
        id('msg'),
        msg.chatId,
        msg.role,
        msg.content,
        msg.parts ? JSON.stringify(msg.parts) : null,
        msg.tools ? JSON.stringify(msg.tools) : null,
        msg.citations ? JSON.stringify(msg.citations) : null,
      ],
    );
    await this.lake.query(`UPDATE chat.chats SET updated_at = now() WHERE id = $1`, [msg.chatId]);
    return { ...msg, id: String(rows[0].id), createdAt: new Date(rows[0].created_at as string).toISOString() };
  }

  async updateMessage(
    userEmail: string,
    msgId: string,
    fields: Partial<Pick<ChatMessage, 'content' | 'parts' | 'tools' | 'citations'>>,
  ): Promise<void> {
    // Scoped to the owning user via the chats join, so one user can't edit
    // another's rows. We always pass the full accumulated state, so set columns
    // directly (undefined render fields -> NULL).
    await this.lake.query(
      `UPDATE chat.messages m
       SET content = $1, parts = $2, tools = $3, citations = $4
       FROM chat.chats c
       WHERE m.id = $5 AND c.id = m.chat_id AND c.user_email = $6`,
      [
        fields.content ?? '',
        fields.parts ? JSON.stringify(fields.parts) : null,
        fields.tools ? JSON.stringify(fields.tools) : null,
        fields.citations ? JSON.stringify(fields.citations) : null,
        msgId,
        userEmail,
      ],
    );
  }

  async renameChat(userEmail: string, chatId: string, title: string): Promise<void> {
    await this.lake.query(
      `UPDATE chat.chats SET title = $1, updated_at = now() WHERE id = $2 AND user_email = $3`,
      [title, chatId, userEmail],
    );
  }

  async deleteChat(userEmail: string, chatId: string): Promise<void> {
    await this.lake.query(`DELETE FROM chat.chats WHERE id = $1 AND user_email = $2`, [chatId, userEmail]);
  }
}
