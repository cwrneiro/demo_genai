import type { Chat, ChatMessage, Me, StreamEvent } from './types';

async function json<T>(res: Response): Promise<T> {
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return (await res.json()) as T;
}

export const api = {
  me: () => fetch('/api/me').then((r) => json<Me>(r)),
  listChats: () => fetch('/api/chats').then((r) => json<Chat[]>(r)),
  getMessages: (chatId: string) =>
    fetch(`/api/chats/${encodeURIComponent(chatId)}/messages`).then((r) => json<ChatMessage[]>(r)),
  deleteChat: (chatId: string) =>
    fetch(`/api/chats/${encodeURIComponent(chatId)}`, { method: 'DELETE' }).then((r) => json<{ ok: true }>(r)),
};

/** Read an SSE body to completion, invoking `onEvent` for each parsed frame. */
async function readSSE(res: Response, onEvent: (event: StreamEvent) => void): Promise<void> {
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  let buffer = '';

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });

    const frames = buffer.split('\n\n');
    buffer = frames.pop() ?? '';

    for (const frame of frames) {
      const line = frame.split('\n').find((l) => l.startsWith('data:'));
      if (!line) continue;
      const payload = line.slice('data:'.length).trim();
      if (!payload) continue;
      try {
        onEvent(JSON.parse(payload) as StreamEvent);
      } catch {
        // ignore malformed frame
      }
    }
  }
}

/**
 * POST a turn and consume the SSE stream, invoking `onEvent` for each parsed
 * StreamEvent. Resolves when the stream ends. Pass an AbortSignal to cancel.
 */
export async function streamChat(
  body: { chatId?: string; message: string },
  onEvent: (event: StreamEvent) => void,
  signal?: AbortSignal,
): Promise<void> {
  const res = await fetch('/api/chat/stream', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  });

  if (!res.ok || !res.body) {
    throw new Error(`Falha ao iniciar o stream (${res.status}).`);
  }
  await readSSE(res, onEvent);
}

/**
 * Re-attach to an in-flight turn for a chat (e.g. a tab reopened mid-answer).
 * Resolves `true` once the live stream ends (there was an active turn we watched
 * to completion), or `false` immediately if no live turn exists (HTTP 204).
 */
export async function subscribeChat(
  chatId: string,
  onEvent: (event: StreamEvent) => void,
  signal?: AbortSignal,
): Promise<boolean> {
  const res = await fetch(`/api/chats/${encodeURIComponent(chatId)}/stream`, { signal });
  if (res.status === 204 || !res.ok || !res.body) return false;
  await readSSE(res, onEvent);
  return true;
}
