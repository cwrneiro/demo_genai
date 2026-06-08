/**
 * Conversation-title generation.
 *
 * The sidebar title should be a short *summary* of the first user prompt, not
 * the raw prompt. We ask a small, fast foundation model (Claude Haiku) over the
 * OpenAI-compatible chat-completions surface of Databricks Model Serving. It runs
 * OBO the user (same token as the agent), in parallel with the agent stream, so
 * it adds no perceptible latency. Best-effort: callers fall back to the raw
 * prompt if this returns null.
 */

/** Small, fast model used only for titling. Overridable via env. */
const TITLE_MODEL = process.env.TITLE_MODEL_ENDPOINT || 'databricks-claude-haiku-4-5';

const SYSTEM_PROMPT =
  'Você gera títulos curtos para conversas de um copiloto de dados. ' +
  'Responda APENAS com o título: no máximo 6 palavras, em português, ' +
  'sem aspas e sem pontuação final, resumindo o tema da mensagem do usuário.';

export async function generateTitle(
  host: string,
  token: string,
  firstMessage: string,
  signal?: AbortSignal,
): Promise<string | null> {
  if (!token) return null;
  const origin = (/^https?:\/\//.test(host) ? host : `https://${host}`).replace(/\/$/, '');
  const url = `${origin}/serving-endpoints/${TITLE_MODEL}/invocations`;

  const resp = await fetch(url, {
    method: 'POST',
    signal,
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      messages: [
        { role: 'system', content: SYSTEM_PROMPT },
        { role: 'user', content: firstMessage.slice(0, 2000) },
      ],
      max_tokens: 24,
      temperature: 0.2,
    }),
  });
  if (!resp.ok) return null;

  const data = (await resp.json()) as { choices?: { message?: { content?: unknown } }[] };
  const raw = data?.choices?.[0]?.message?.content;
  if (typeof raw !== 'string') return null;

  // Strip wrapping quotes / trailing punctuation and collapse whitespace.
  const title = raw
    .replace(/\s+/g, ' ')
    .replace(/^["'“”\s]+|["'“”.\s]+$/g, '')
    .trim();
  return title ? title.slice(0, 80) : null;
}
