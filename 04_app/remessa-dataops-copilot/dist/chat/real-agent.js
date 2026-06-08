//#region server/chat/real-agent.ts
function safeParse(data) {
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
async function streamRealAgent(req, emit, signal) {
	const origin = (/^https?:\/\//.test(req.host) ? req.host : `https://${req.host}`).replace(/\/$/, "");
	const backendUrl = process.env.AGENT_BACKEND_URL?.replace(/\/$/, "");
	const url = backendUrl ? `${backendUrl}/invocations` : `${origin}/serving-endpoints/${req.endpoint}/invocations`;
	emit({
		type: "status",
		text: "Consultando o copiloto…"
	});
	const resp = await fetch(url, {
		method: "POST",
		signal,
		headers: {
			Authorization: `Bearer ${req.token}`,
			...backendUrl ? { "X-Remessa-User-Token": req.token } : {},
			"Content-Type": "application/json",
			Accept: "text/event-stream"
		},
		body: JSON.stringify({
			input: req.messages,
			stream: true
		})
	});
	if (!resp.ok || !resp.body) {
		const text = await resp.text().catch(() => "");
		emit({
			type: "error",
			message: `Endpoint ${req.endpoint} retornou ${resp.status}. ${text.slice(0, 300)}`
		});
		emit({ type: "done" });
		return;
	}
	const ctype = resp.headers.get("content-type") || "";
	if (!/event-stream|json/i.test(ctype)) {
		const text = await resp.text().catch(() => "");
		emit({
			type: "error",
			message: `Backend respondeu ${resp.status} com content-type "${ctype}" (esperado event-stream). Provável auth app-to-app. Trecho: ${text.slice(0, 200)}`
		});
		emit({ type: "done" });
		return;
	}
	const reader = resp.body.getReader();
	const decoder = new TextDecoder();
	let buffer = "";
	const calls = /* @__PURE__ */ new Map();
	let wroteText = false;
	let streamedDelta = false;
	for (;;) {
		if (signal.aborted) return;
		const { value, done } = await reader.read();
		if (done) break;
		buffer += decoder.decode(value, { stream: true });
		const frames = buffer.split("\n\n");
		buffer = frames.pop() ?? "";
		for (const frame of frames) {
			const dataLine = frame.split("\n").find((l) => l.startsWith("data:"));
			if (!dataLine) continue;
			const payload = dataLine.slice(5).trim();
			if (!payload || payload === "[DONE]") continue;
			const parsed = safeParse(payload);
			if (!parsed || typeof parsed !== "object") continue;
			const evt = parsed;
			const type = str(evt.type);
			if (type.endsWith("output_text.delta") && typeof evt.delta === "string") {
				emit({
					type: "delta",
					text: evt.delta
				});
				wroteText = true;
				streamedDelta = true;
				continue;
			}
			const item = isRecord(evt.item) ? evt.item : void 0;
			if (item && (type === "response.output_item.done" || type === "response.output_item.added")) {
				const itemType = str(item.type);
				if (itemType === "function_call") {
					const id = str(item.call_id) || str(item.id);
					const name = cleanToolName(str(item.name));
					if (id) {
						calls.set(id, name);
						emit({
							type: "tool",
							step: {
								id,
								name,
								label: toolLabel(name),
								state: "running",
								detail: compactArgs(item.arguments)
							}
						});
					}
					continue;
				}
				if (itemType === "function_call_output") {
					const id = str(item.call_id);
					const name = calls.get(id) ?? "tool";
					if (id) emit({
						type: "tool",
						step: {
							id,
							name,
							label: toolLabel(name),
							state: "done",
							detail: compactOutput(item.output)
						}
					});
					continue;
				}
				if (type === "response.output_item.done" && !streamedDelta) {
					const txt = extractText({ content: item.content });
					if (txt) {
						emit({
							type: "delta",
							text: wroteText ? `\n\n${txt}` : txt
						});
						wroteText = true;
					}
				}
				continue;
			}
			const chatDelta = extractChatDelta(evt);
			if (chatDelta) {
				emit({
					type: "delta",
					text: chatDelta
				});
				wroteText = true;
			}
		}
	}
	emit({ type: "done" });
}
function isRecord(v) {
	return typeof v === "object" && v !== null;
}
/** Coerce only genuine strings; anything else becomes ''. Avoids `[object Object]`. */
function str(v) {
	return typeof v === "string" ? v : "";
}
function extractText(evt) {
	const content = (isRecord(evt.item) ? evt.item : void 0)?.content ?? evt.content;
	if (typeof content === "string") return content;
	if (Array.isArray(content)) return content.map((c) => typeof c === "string" ? c : str(isRecord(c) ? c.text : "")).join("");
	return null;
}
function extractChatDelta(evt) {
	const choices = Array.isArray(evt.choices) ? evt.choices : void 0;
	const first = choices && isRecord(choices[0]) ? choices[0] : void 0;
	const delta = first && isRecord(first.delta) ? first.delta : void 0;
	return typeof delta?.content === "string" ? delta.content : null;
}
/**
* `dataops_catalog__ops__recent_failed_runs` → `ops.recent_failed_runs`.
* UC-function tools are exposed with `catalog__schema__fn` names; built-in tools
* (search_knowledge_base, query_analytics_metrics) have no `__` and pass through.
*/
function cleanToolName(raw) {
	const parts = raw.split("__").filter(Boolean);
	if (parts.length >= 2) return parts.slice(-2).join(".");
	return raw || "tool";
}
/** Human pt-BR labels for the timeline. Falls back to the cleaned tool name. */
function toolLabel(name) {
	return {
		"ops.recent_failed_runs": "Verificando execuções que falharam",
		"ops.run_failure_detail": "Investigando a causa raiz da execução",
		"ops.pipeline_status": "Checando o status do pipeline",
		"ops.table_lineage_upstream": "Traçando a linhagem a montante",
		"ops.dashboard_source_tables": "Mapeando as tabelas do dashboard",
		"ops.drift_summary": "Confirmando o drift no monitoramento",
		"ops.job_cost": "Estimando o custo do job",
		"ops.table_glossary": "Consultando o glossário da tabela",
		search_knowledge_base: "Buscando na base de conhecimento",
		query_analytics_metrics: "Reconciliando métricas (Genie)"
	}[name] ?? name;
}
/** Compact a tool's JSON arguments into a one-line detail (e.g. `hours: 24`). */
function compactArgs(args) {
	const raw = typeof args === "string" ? args : args == null ? "" : JSON.stringify(args);
	if (!raw) return void 0;
	const parsed = safeParse(raw);
	if (isRecord(parsed)) return truncate(Object.entries(parsed).map(([k, v]) => `${k}: ${typeof v === "string" ? v : JSON.stringify(v)}`).join(", "), 160) || void 0;
	return truncate(raw, 160) || void 0;
}
/**
* Summarize a tool result for the timeline. UC functions return
* `{"format":"SCALAR","value":"<json-or-text>"}`; unwrap to the value when present.
*/
function compactOutput(output) {
	let text = typeof output === "string" ? output : output == null ? "" : JSON.stringify(output);
	const parsed = safeParse(text);
	if (isRecord(parsed) && typeof parsed.value === "string") text = parsed.value;
	text = text.replace(/\s+/g, " ").trim();
	return truncate(text, 180) || void 0;
}
function truncate(s, n) {
	return s.length > n ? `${s.slice(0, n - 1)}…` : s;
}

//#endregion
export { streamRealAgent };