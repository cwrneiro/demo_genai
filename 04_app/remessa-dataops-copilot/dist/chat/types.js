//#region server/chat/types.ts
/**
* Fold an in-order stream event into the ordered `parts` array (mutates).
* `delta` appends to the trailing text run (or starts one); `tool` updates the
* matching step in place (running→done) or appends a new one. Other event types
* are ignored. Kept in sync by hand with the client copy in `client/src/lib/types.ts`.
*/
function foldPart(parts, event) {
	if (event.type === "delta") {
		const last = parts[parts.length - 1];
		if (last && last.type === "text") last.text += event.text;
		else parts.push({
			type: "text",
			text: event.text
		});
	} else if (event.type === "tool") {
		const i = parts.findIndex((p) => p.type === "tool" && p.step.id === event.step.id);
		if (i >= 0) parts[i] = {
			type: "tool",
			step: event.step
		};
		else parts.push({
			type: "tool",
			step: event.step
		});
	}
}

//#endregion
export { foldPart };