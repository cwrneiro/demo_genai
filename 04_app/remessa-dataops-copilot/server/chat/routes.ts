/**
 * Chat REST + streaming routes, registered onto the AppKit Express app via
 * `appkit.server.extend(...)`.
 *
 *   POST   /api/chat/stream          — SSE: run a turn (mock or real), persist both messages
 *   GET    /api/chats/:id/stream     — SSE: re-attach to an in-flight turn (reopened tab)
 *   GET    /api/me                   — current user identity (for the header)
 *   GET    /api/chats                — list this user's conversations (sidebar)
 *   POST   /api/chats                — create an empty conversation
 *   GET    /api/chats/:id/messages   — load a conversation's messages
 *   DELETE /api/chats/:id            — delete a conversation
 *
 * Identity comes from the `x-forwarded-email` header injected by Databricks Apps.
 * Locally that header is absent, so we fall back to DEV_USER_EMAIL.
 *
 * Turns run detached from the request (see hub.ts): the POST attaches as the first
 * subscriber, but the agent run is owned by the Turn, so it survives a disconnect
 * and a reopened tab can re-subscribe to watch the rest live.
 */
import type { Application, Request, Response } from 'express';
import type { ChatStore } from './store.js';
import type { Citation, MessagePart, StreamEvent, ToolStep } from './types.js';
import { foldPart } from './types.js';
import { streamRealAgent } from './real-agent.js';
import { generateTitle } from './title.js';
import { hub, type Turn } from './hub.js';

export interface ChatRoutesDeps {
  store: ChatStore;
  /** Real `remessa_dataops_copilot` serving endpoint, called OBO. */
  realConfig: { endpoint: string; host: string };
}

const DEV_EMAIL = process.env.DEV_USER_EMAIL || 'local-dev@remessa.ai';

function userEmail(req: Request): string {
  const fwd = req.header('x-forwarded-email') || req.header('x-forwarded-user');
  return fwd || DEV_EMAIL;
}

function openSSE(res: Response): void {
  res.status(200);
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  // Disable proxy buffering so chunks reach the client immediately (Apps proxy).
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders?.();
}

function send(res: Response, event: StreamEvent): void {
  // The client may have disconnected (tab closed) while the agent keeps running
  // server-side. Writing to a dead socket throws ERR_STREAM_WRITE_AFTER_END /
  // EPIPE — guard so the turn finishes and persists instead of crashing.
  if (res.writableEnded || res.destroyed) return;
  try {
    res.write(`data: ${JSON.stringify(event)}\n\n`);
  } catch {
    /* client gone — keep running to persist the full answer */
  }
}

/** Safety ceiling for the agent run, kept under the 120s Databricks Apps proxy limit. */
const AGENT_TIMEOUT_MS = 110_000;

/**
 * Stream a Turn to one SSE response: replay everything buffered so far, then
 * follow it live until the turn finishes (or the client disconnects). Used by
 * both the originating POST and a reopened tab's GET re-subscribe.
 */
function attachToTurn(res: Response, turn: Turn): void {
  openSSE(res);
  for (const event of turn.events) send(res, event);
  if (turn.done) {
    if (!res.writableEnded) res.end();
    return;
  }
  const unsubscribe = hub.subscribe(
    turn,
    (event) => send(res, event),
    () => {
      if (!res.writableEnded) res.end();
    },
  );
  // Client gone: stop writing to it, but DON'T touch the turn — it keeps running
  // for other subscribers and to persist the full answer.
  res.on('close', unsubscribe);
}

/**
 * Run one assistant turn end-to-end, detached from any request. Emits every
 * StreamEvent through the hub (buffered + fanned out to subscribers) and persists
 * the assistant row incrementally, with an authoritative final write.
 */
async function runTurn(
  deps: ChatRoutesDeps,
  turn: Turn,
  opts: { email: string; chatId: string; message: string; token: string; newChat: boolean },
): Promise<void> {
  const { store } = deps;
  const { email, chatId, message, token, newChat } = opts;

  // Do NOT abort on client disconnect (the turn outlives the request); the only
  // abort is a safety timeout under the Apps proxy limit so a hung endpoint can't
  // run forever.
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), AGENT_TIMEOUT_MS);

  // New chats get an LLM-generated title in parallel with the stream.
  const titlePromise: Promise<string | null> = newChat
    ? generateTitle(deps.realConfig.host, token, message, controller.signal).catch(() => null)
    : Promise.resolve(null);

  let answer = '';
  const parts: MessagePart[] = [];
  const tools: ToolStep[] = [];
  const citations: Citation[] = [];

  // Incremental persistence: write the assistant row as it streams (throttled),
  // so a reload mid-turn shows the partial answer. Lazy create on first content,
  // then update in place; a final authoritative write reconciles after the stream.
  let assistantId: string | null = null;
  let writing = false;
  let lastWrite = 0;
  let inflight: Promise<void> | null = null;
  const FLUSH_MS = 600;

  const snapshot = () => ({
    content: answer,
    parts: parts.length ? parts : undefined,
    tools: tools.length ? tools : undefined,
    citations: citations.length ? citations : undefined,
  });

  const flushPartial = () => {
    if (writing || Date.now() - lastWrite < FLUSH_MS) return;
    if (!answer && tools.length === 0) return;
    writing = true;
    inflight = (async () => {
      try {
        if (!assistantId) {
          const rec = await store.addMessage(email, { chatId, role: 'assistant', ...snapshot() });
          assistantId = rec.id;
        } else {
          await store.updateMessage(email, assistantId, snapshot());
        }
      } catch {
        /* best-effort: the final write reconciles */
      } finally {
        lastWrite = Date.now();
        writing = false;
      }
    })();
  };

  const emit = (event: StreamEvent) => {
    if (event.type === 'delta') answer += event.text;
    else if (event.type === 'tool') {
      const i = tools.findIndex((t) => t.id === event.step.id);
      if (i >= 0) tools[i] = event.step;
      else tools.push(event.step);
    } else if (event.type === 'citation') citations.push(event.citation);
    foldPart(parts, event);
    hub.emit(turn, event);
    if (event.type === 'delta' || event.type === 'tool' || event.type === 'citation') {
      void flushPartial();
    }
  };

  try {
    const history = await store.getMessages(email, chatId);
    await streamRealAgent(
      {
        endpoint: deps.realConfig.endpoint,
        host: deps.realConfig.host,
        token,
        messages: history.map((m) => ({ role: m.role, content: m.content })),
      },
      emit,
      controller.signal,
    );

    // Wait for any in-flight throttled flush, then do the authoritative write.
    await (inflight ?? Promise.resolve()).catch(() => {});
    if (answer || tools.length) {
      if (assistantId) await store.updateMessage(email, assistantId, snapshot());
      else await store.addMessage(email, { chatId, role: 'assistant', ...snapshot() });
    }

    const generatedTitle = await titlePromise;
    if (generatedTitle) {
      await store.renameChat(email, chatId, generatedTitle);
      hub.emit(turn, { type: 'title', text: generatedTitle });
    }
  } catch (err) {
    if (!controller.signal.aborted) hub.emit(turn, { type: 'error', message: String(err) });
  } finally {
    clearTimeout(timeout);
    hub.finish(turn);
  }
}

export function registerChatRoutes(app: Application, deps: ChatRoutesDeps): void {
  const { store } = deps;

  app.get('/api/me', (req, res) => {
    res.json({ email: userEmail(req), mock: false });
  });

  app.get('/api/chats', async (req, res) => {
    try {
      res.json(await store.listChats(userEmail(req)));
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.post('/api/chats', async (req, res) => {
    try {
      const body = (req.body ?? {}) as { title?: string };
      res.json(await store.createChat(userEmail(req), body.title || 'Nova conversa'));
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.get('/api/chats/:id/messages', async (req, res) => {
    try {
      res.json(await store.getMessages(userEmail(req), req.params.id));
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.delete('/api/chats/:id', async (req, res) => {
    try {
      await store.deleteChat(userEmail(req), req.params.id);
      res.json({ ok: true });
    } catch (err) {
      res.status(500).json({ error: String(err) });
    }
  });

  app.post('/api/chat/stream', async (req, res) => {
    const email = userEmail(req);
    const body = (req.body ?? {}) as { message?: string; chatId?: string };
    const message = String(body.message ?? '').trim();

    if (!message) {
      res.status(400).json({ error: 'Mensagem vazia.' });
      return;
    }

    // OBO token: the user's forwarded token (falls back to a PAT in local dev).
    const token = req.header('x-forwarded-access-token') || process.env.DATABRICKS_TOKEN || '';

    // Resolve the chat (create on first message) and persist the user turn BEFORE
    // streaming, so history is correct and a reload already shows the question.
    let chatId = body.chatId;
    let newChat = false;
    let title = '';
    try {
      if (!chatId) {
        const clean = message.replace(/\s+/g, ' ').trim();
        const provisional = clean.length > 120 ? clean.slice(0, 120) : clean;
        const chat = await store.createChat(email, provisional);
        chatId = chat.id;
        newChat = true;
        title = chat.title;
      }
      await store.addMessage(email, { chatId, role: 'user', content: message });
    } catch (err) {
      res.status(500).json({ error: String(err) });
      return;
    }

    const cid: string = chatId;
    // Register the turn, seed the meta event, then run the agent DETACHED so it
    // survives this request. This POST response is just the first subscriber.
    const turn = hub.start(cid, email);
    hub.emit(turn, { type: 'meta', chatId: cid, title });
    void runTurn(deps, turn, { email, chatId: cid, message, token, newChat });
    attachToTurn(res, turn);
  });

  // Re-attach to an in-flight turn for a chat (e.g. a tab reopened mid-answer).
  // 204 when there's no live turn the caller owns → the client just renders the
  // persisted messages it already loaded.
  app.get('/api/chats/:id/stream', (req, res) => {
    const turn = hub.active(req.params.id, userEmail(req));
    if (!turn) {
      res.status(204).end();
      return;
    }
    attachToTurn(res, turn);
  });
}
