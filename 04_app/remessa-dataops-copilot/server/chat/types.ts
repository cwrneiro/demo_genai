/**
 * Wire contract between the streaming chat backend and the React client.
 *
 * The `StreamEvent` union is produced by the real `remessa_dataops_copilot`
 * serving endpoint adapter (`real-agent.ts`) and consumed unchanged by the
 * React client.
 */

export type Role = 'user' | 'assistant';

export type ToolState = 'running' | 'done' | 'error';

/** A single tool-agent step surfaced in the UI timeline. */
export interface ToolStep {
  id: string;
  /** Underlying UC function / tool name, e.g. `ops.recent_failed_runs`. */
  name: string;
  /** Human label shown in the timeline (pt-BR). */
  label: string;
  state: ToolState;
  /** Short result/detail line shown under the step. */
  detail?: string;
}

export interface Citation {
  label: string;
  href?: string;
}

/**
 * One ordered slice of an assistant turn: either a run of text or a single tool
 * step. Built by folding the in-order `delta`/`tool` stream events (see
 * `foldPart`), so the persisted timeline interleaves with the text exactly as
 * the agent produced it. Mirrored by hand in `client/src/lib/types.ts`.
 */
export type MessagePart =
  | { type: 'text'; text: string }
  | { type: 'tool'; step: ToolStep };

/** Server-Sent-Events payloads streamed over `POST /api/chat/stream`. */
export type StreamEvent =
  | { type: 'meta'; chatId: string; title: string }
  | { type: 'status'; text: string }
  | { type: 'tool'; step: ToolStep }
  | { type: 'delta'; text: string }
  | { type: 'citation'; citation: Citation }
  | { type: 'title'; text: string }
  | { type: 'done' }
  | { type: 'error'; message: string };

/** Sink the agent adapter calls to push `StreamEvent`s to the SSE response. */
export type Emit = (event: StreamEvent) => void;

/** Persisted message record. */
export interface ChatMessage {
  id: string;
  chatId: string;
  role: Role;
  content: string;
  /** Ordered render model for assistant turns (text + tool steps interleaved). */
  parts?: MessagePart[];
  /** Tool timeline + citations captured for assistant turns. */
  tools?: ToolStep[];
  citations?: Citation[];
  createdAt: string;
}

/**
 * Fold an in-order stream event into the ordered `parts` array (mutates).
 * `delta` appends to the trailing text run (or starts one); `tool` updates the
 * matching step in place (running→done) or appends a new one. Other event types
 * are ignored. Kept in sync by hand with the client copy in `client/src/lib/types.ts`.
 */
export function foldPart(parts: MessagePart[], event: StreamEvent): void {
  if (event.type === 'delta') {
    const last = parts[parts.length - 1];
    if (last && last.type === 'text') last.text += event.text;
    else parts.push({ type: 'text', text: event.text });
  } else if (event.type === 'tool') {
    const i = parts.findIndex((p) => p.type === 'tool' && p.step.id === event.step.id);
    if (i >= 0) parts[i] = { type: 'tool', step: event.step };
    else parts.push({ type: 'tool', step: event.step });
  }
}

/** Persisted conversation record (sidebar history). */
export interface Chat {
  id: string;
  title: string;
  createdAt: string;
  updatedAt: string;
}
