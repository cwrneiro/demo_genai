/**
 * REAL agent adapter — proxies the deployed `remessa_dataops_copilot`
 * ResponsesAgent serving endpoint and translates its SSE into our StreamEvent
 * union, so the React client renders the same streaming + tool-timeline UX it
 * was built against.
 *
 * On-Behalf-Of (OBO): we forward the caller's `x-forwarded-access-token` so the
 * endpoint runs as the end user (so the agent's UC-function / Genie resources
 * honor per-user permissions). `serving.serving-endpoints` is in the app's
 * user_api_scopes (declared in databricks.yml).
 *
 * Wire shape (verified live against the deployed endpoint): the agent streams
 * MLflow ResponsesAgent `response.output_item.done` frames, each wrapping an
 * `item` whose `item.type` is one of:
 *   - `message`               → assistant text (content[].text, type output_text)
 *   - `function_call`         → a tool call (name + arguments + call_id)
 *   - `function_call_output`  → that tool's result (call_id + output)
 * We map message→delta and the function_call/output pair→a running→done timeline
 * step, keyed by call_id. Tolerant fallbacks (output_text.delta, chat-completions
 * delta) are kept in case the agent's emit shape changes.
 */
import type { Emit } from './types.js';

export interface RealAgentRequest {
  /** Endpoint name, e.g. `remessa_dataops_copilot`. */
  endpoint: string;
  /** Workspace host, e.g. https://<your-workspace>.cloud.databricks.com */
  host: string;
  /** Bearer token: the user's OBO token (x-forwarded-access-token) when present. */
  token: string;
  /** Conversation so far, mapped to the agent's `input` messages. */
  messages: { role: string; content: string }[];
}

function safeParse(data: string): unknown {
  try {
    return JSON.parse(data);
  } catch {
    return null;
  }
}

/**
 * POST to the serving endpoint with `stream: true` and relay SSE chunks,
 * translating ResponsesAgent items into StreamEvents.
 */
export async function streamRealAgent(req: RealAgentRequest, emit: Emit, signal: AbortSignal): Promise<void> {
  // Databricks Apps injects DATABRICKS_HOST WITHOUT a scheme (e.g.
  // `<your-workspace>.cloud.databricks.com`), which `fetch` can't parse —
  // normalize to an absolute https:// origin before building the URL.
  const origin = (/^https?:\/\//.test(req.host) ? req.host : `https://${req.host}`).replace(/\/$/, '');

  // When AGENT_BACKEND_URL is set, target the headless agent
  // App backend's /invocations directly instead of the Model Serving endpoint.
  // The wire shape is the same Responses API, so all SSE parsing below is
  // unchanged. Inert by default; without the env var, behavior is identical.
  const backendUrl = process.env.AGENT_BACKEND_URL?.replace(/\/$/, '');
  const url = backendUrl
    ? `${backendUrl}/invocations`
    : `${origin}/serving-endpoints/${req.endpoint}/invocations`;
  emit({ type: 'status', text: 'Consultando o copiloto…' });

  const resp = await fetch(url, {
    method: 'POST',
    signal,
    headers: {
      // App-to-app OBO: the Databricks Apps proxy does NOT inject
      // x-forwarded-access-token for an app->app call and STRIPS reserved
      // x-forwarded-*/Authorization headers, so we relay the user's token (the
      // x-forwarded-access-token THIS frontend received) on a CUSTOM header the
      // proxy forwards untouched. The backend's get_user_workspace_client()
      // reads it and builds the user's client directly. Requires this frontend's
      // user_api_scopes ⊇ the backend's (the relayed token is downscoped to THIS
      // app's scopes) — see databricks.yml. Authorization Bearer is still sent so
      // the backend's proxy authorizes the call.
      Authorization: `Bearer ${req.token}`,
      ...(backendUrl ? { 'X-Remessa-User-Token': req.token } : {}),
      'Content-Type': 'application/json',
      Accept: 'text/event-stream',
    },
    body: JSON.stringify({ input: req.messages, stream: true }),
  });

  if (!resp.ok || !resp.body) {
    const text = await resp.text().catch(() => '');
    emit({ type: 'error', message: `Endpoint ${req.endpoint} retornou ${resp.status}. ${text.slice(0, 300)}` });
    emit({ type: 'done' });
    return;
  }

  // App-to-app diagnostic: a 200 that is NOT an event-stream/json is almost
  // always the Databricks Apps auth proxy serving a login/redirect HTML page —
  // i.e. the forwarded token didn't authenticate to the target app. Surface it
  // instead of silently ending with an empty answer.
  const ctype = resp.headers.get('content-type') || '';
  if (!/event-stream|json/i.test(ctype)) {
    const text = await resp.text().catch(() => '');
    emit({ type: 'error', message: `Backend respondeu ${resp.status} com content-type "${ctype}" (esperado event-stream). Provável auth app-to-app. Trecho: ${text.slice(0, 200)}` });
    emit({ type: 'done' });
    return;
  }

  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';

  // call_id → cleaned tool name, so the function_call_output can re-label the step.
  const calls = new Map<string, string>();
  // Separate consecutive assistant message items with a blank line.
  let wroteText = false;
  // True once we've streamed token-level `output_text.delta`s. When the endpoint
  // streams tokens it ALSO emits the completed `message` item at the end; without
  // this guard we'd re-render the whole answer on top of the streamed text.
  // Endpoints that don't stream tokens leave this false → the done item renders.
  let streamedDelta = false;

  for (;;) {
    if (signal.aborted) return;
    const { value, done } = (await reader.read()) as { value?: Uint8Array; done: boolean };
    if (done) break;
    buffer += decoder.decode(value, { stream: true });

    // SSE frames are separated by a blank line.
    const frames = buffer.split('\n\n');
    buffer = frames.pop() ?? '';

    for (const frame of frames) {
      const dataLine = frame.split('\n').find((l) => l.startsWith('data:'));
      if (!dataLine) continue;
      const payload = dataLine.slice('data:'.length).trim();
      if (!payload || payload === '[DONE]') continue;

      const parsed = safeParse(payload);
      if (!parsed || typeof parsed !== 'object') continue;
      const evt = parsed as Record<string, unknown>;
      const type = str(evt.type);

      // Incremental text deltas (OpenAI/MLflow Responses delta style).
      if (type.endsWith('output_text.delta') && typeof evt.delta === 'string') {
        emit({ type: 'delta', text: evt.delta });
        wroteText = true;
        streamedDelta = true;
        continue;
      }

      // MLflow ResponsesAgent streams completed items as response.output_item.{added,done}.
      const item = isRecord(evt.item) ? evt.item : undefined;
      if (item && (type === 'response.output_item.done' || type === 'response.output_item.added')) {
        const itemType = str(item.type);

        // A tool call: surface as a running timeline step keyed by call_id.
        if (itemType === 'function_call') {
          const id = str(item.call_id) || str(item.id);
          const name = cleanToolName(str(item.name));
          if (id) {
            calls.set(id, name);
            emit({ type: 'tool', step: { id, name, label: toolLabel(name), state: 'running', detail: compactArgs(item.arguments) } });
          }
          continue;
        }

        // That tool's result: flip the same step to done with a short result line.
        if (itemType === 'function_call_output') {
          const id = str(item.call_id);
          const name = calls.get(id) ?? 'tool';
          if (id) {
            emit({ type: 'tool', step: { id, name, label: toolLabel(name), state: 'done', detail: compactOutput(item.output) } });
          }
          continue;
        }

        // Assistant text — only on `done` (avoid double-emitting an `added`+`done` pair).
        // Skip it entirely once we've streamed token deltas: the endpoint emits the
        // completed `message` item too, and re-emitting it would duplicate the answer.
        if (type === 'response.output_item.done' && !streamedDelta) {
          const txt = extractText({ content: item.content });
          if (txt) {
            emit({ type: 'delta', text: wroteText ? `\n\n${txt}` : txt });
            wroteText = true;
          }
        }
        continue;
      }

      // Last-resort: a plain {choices:[{delta:{content}}]} (chat-completions style).
      const chatDelta = extractChatDelta(evt);
      if (chatDelta) {
        emit({ type: 'delta', text: chatDelta });
        wroteText = true;
      }
    }
  }

  emit({ type: 'done' });
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null;
}

/** Coerce only genuine strings; anything else becomes ''. Avoids `[object Object]`. */
function str(v: unknown): string {
  return typeof v === 'string' ? v : '';
}

function extractText(evt: Record<string, unknown>): string | null {
  const item = isRecord(evt.item) ? evt.item : undefined;
  const content = item?.content ?? evt.content;
  if (typeof content === 'string') return content;
  if (Array.isArray(content)) {
    return content.map((c) => (typeof c === 'string' ? c : str(isRecord(c) ? c.text : ''))).join('');
  }
  return null;
}

function extractChatDelta(evt: Record<string, unknown>): string | null {
  const choices = Array.isArray(evt.choices) ? evt.choices : undefined;
  const first = choices && isRecord(choices[0]) ? choices[0] : undefined;
  const delta = first && isRecord(first.delta) ? first.delta : undefined;
  return typeof delta?.content === 'string' ? delta.content : null;
}

/**
 * `dataops_catalog__ops__recent_failed_runs` → `ops.recent_failed_runs`.
 * UC-function tools are exposed with `catalog__schema__fn` names; built-in tools
 * (search_knowledge_base, query_analytics_metrics) have no `__` and pass through.
 */
function cleanToolName(raw: string): string {
  const parts = raw.split('__').filter(Boolean);
  if (parts.length >= 2) return parts.slice(-2).join('.');
  return raw || 'tool';
}

/** Human pt-BR labels for the timeline. Falls back to the cleaned tool name. */
function toolLabel(name: string): string {
  const labels: Record<string, string> = {
    'ops.recent_failed_runs': 'Verificando execuções que falharam',
    'ops.run_failure_detail': 'Investigando a causa raiz da execução',
    'ops.pipeline_status': 'Checando o status do pipeline',
    'ops.table_lineage_upstream': 'Traçando a linhagem a montante',
    'ops.dashboard_source_tables': 'Mapeando as tabelas do dashboard',
    'ops.drift_summary': 'Confirmando o drift no monitoramento',
    'ops.job_cost': 'Estimando o custo do job',
    'ops.table_glossary': 'Consultando o glossário da tabela',
    search_knowledge_base: 'Buscando na base de conhecimento',
    query_analytics_metrics: 'Reconciliando métricas (Genie)',
  };
  return labels[name] ?? name;
}

/** Compact a tool's JSON arguments into a one-line detail (e.g. `hours: 24`). */
function compactArgs(args: unknown): string | undefined {
  const raw = typeof args === 'string' ? args : args == null ? '' : JSON.stringify(args);
  if (!raw) return undefined;
  const parsed = safeParse(raw);
  if (isRecord(parsed)) {
    const pairs = Object.entries(parsed).map(([k, v]) => `${k}: ${typeof v === 'string' ? v : JSON.stringify(v)}`);
    return truncate(pairs.join(', '), 160) || undefined;
  }
  return truncate(raw, 160) || undefined;
}

/**
 * Summarize a tool result for the timeline. UC functions return
 * `{"format":"SCALAR","value":"<json-or-text>"}`; unwrap to the value when present.
 */
function compactOutput(output: unknown): string | undefined {
  let text = typeof output === 'string' ? output : output == null ? '' : JSON.stringify(output);
  const parsed = safeParse(text);
  if (isRecord(parsed) && typeof parsed.value === 'string') text = parsed.value;
  text = text.replace(/\s+/g, ' ').trim();
  return truncate(text, 180) || undefined;
}

function truncate(s: string, n: number): string {
  return s.length > n ? `${s.slice(0, n - 1)}…` : s;
}
