/**
 * In-flight turn registry — decouples an assistant turn's generation from the
 * HTTP request that started it.
 *
 * A `POST /api/chat/stream` registers a `Turn`, kicks the agent run off detached,
 * and attaches its own response as the first subscriber. Because the run is owned
 * by the Turn (not the request), it keeps going after the client disconnects, and
 * a reopened tab can re-attach via `GET /api/chats/:id/stream` to watch the rest
 * live: the Turn buffers every `StreamEvent`, so a late subscriber gets the whole
 * answer-so-far replayed and then streams the remainder.
 *
 * Single-process, in-memory: fine for Databricks Apps (one app container). The
 * persisted Lakebase row remains the durable source of truth; this is purely the
 * live-streaming fan-out.
 */
import type { StreamEvent } from './types.js';

export interface Turn {
  chatId: string;
  /** Owning user (x-forwarded-email) — only the owner may subscribe. */
  owner: string;
  /** Every event emitted so far, for replay to late subscribers. */
  events: StreamEvent[];
  done: boolean;
  /** Live listeners (one per attached SSE response). */
  subscribers: Set<(e: StreamEvent) => void>;
  /** Called once when the turn finishes, so subscribers can close their stream. */
  finishers: Set<() => void>;
}

class TurnHub {
  private turns = new Map<string, Turn>();

  /** The live turn for a chat, only if it exists, isn't done, and the user owns it. */
  active(chatId: string, owner: string): Turn | undefined {
    const t = this.turns.get(chatId);
    return t && !t.done && t.owner === owner ? t : undefined;
  }

  start(chatId: string, owner: string): Turn {
    const turn: Turn = {
      chatId,
      owner,
      events: [],
      done: false,
      subscribers: new Set(),
      finishers: new Set(),
    };
    this.turns.set(chatId, turn);
    return turn;
  }

  /** Buffer an event and fan it out to all current subscribers. */
  emit(turn: Turn, event: StreamEvent): void {
    turn.events.push(event);
    for (const fn of [...turn.subscribers]) {
      try {
        fn(event);
      } catch {
        /* a dead subscriber must not break the others or the run */
      }
    }
  }

  /** Mark the turn done, close every subscriber, and drop it from the registry. */
  finish(turn: Turn): void {
    if (turn.done) return;
    turn.done = true;
    for (const fn of [...turn.finishers]) {
      try {
        fn();
      } catch {
        /* ignore */
      }
    }
    turn.subscribers.clear();
    turn.finishers.clear();
    if (this.turns.get(turn.chatId) === turn) this.turns.delete(turn.chatId);
  }

  subscribe(turn: Turn, onEvent: (e: StreamEvent) => void, onFinish: () => void): () => void {
    turn.subscribers.add(onEvent);
    turn.finishers.add(onFinish);
    return () => {
      turn.subscribers.delete(onEvent);
      turn.finishers.delete(onFinish);
    };
  }
}

/** Process-wide singleton. */
export const hub = new TurnHub();
