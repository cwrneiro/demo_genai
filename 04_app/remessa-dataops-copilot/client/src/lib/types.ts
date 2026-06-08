// Client mirror of the server's chat wire types (server/chat/types.ts).
// Kept in sync by hand — the contract is small and stable across waves.

export type Role = 'user' | 'assistant';
export type ToolState = 'running' | 'done' | 'error';

export interface ToolStep {
  id: string;
  name: string;
  label: string;
  state: ToolState;
  detail?: string;
}

export interface Citation {
  label: string;
  href?: string;
}

/**
 * One ordered slice of an assistant turn: either a run of text or a single tool
 * step. Built by folding the in-order `delta`/`tool` stream events (see
 * `foldPart`), so the timeline interleaves with the text exactly as the agent
 * produced it.
 */
export type MessagePart =
  | { type: 'text'; text: string }
  | { type: 'tool'; step: ToolStep };

export type StreamEvent =
  | { type: 'meta'; chatId: string; title: string }
  | { type: 'status'; text: string }
  | { type: 'tool'; step: ToolStep }
  | { type: 'delta'; text: string }
  | { type: 'citation'; citation: Citation }
  | { type: 'title'; text: string }
  | { type: 'done' }
  | { type: 'error'; message: string };

export interface ChatMessage {
  id: string;
  chatId: string;
  role: Role;
  content: string;
  /** Ordered render model for assistant turns (text + tool steps interleaved). */
  parts?: MessagePart[];
  tools?: ToolStep[];
  citations?: Citation[];
  createdAt: string;
}

/**
 * Fold an in-order stream event into the ordered `parts` array (mutates).
 * `delta` appends to the trailing text run (or starts one); `tool` updates the
 * matching step in place (running→done) or appends a new one. Other event types
 * are ignored. Kept in sync by hand with the server copy in `server/chat/types.ts`.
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

export interface Chat {
  id: string;
  title: string;
  createdAt: string;
  updatedAt: string;
}

export interface Me {
  email: string;
  mock: boolean;
}
