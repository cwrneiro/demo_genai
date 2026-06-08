//#region server/chat/hub.ts
var TurnHub = class {
	constructor() {
		this.turns = /* @__PURE__ */ new Map();
	}
	/** The live turn for a chat, only if it exists, isn't done, and the user owns it. */
	active(chatId, owner) {
		const t = this.turns.get(chatId);
		return t && !t.done && t.owner === owner ? t : void 0;
	}
	start(chatId, owner) {
		const turn = {
			chatId,
			owner,
			events: [],
			done: false,
			subscribers: /* @__PURE__ */ new Set(),
			finishers: /* @__PURE__ */ new Set()
		};
		this.turns.set(chatId, turn);
		return turn;
	}
	/** Buffer an event and fan it out to all current subscribers. */
	emit(turn, event) {
		turn.events.push(event);
		for (const fn of [...turn.subscribers]) try {
			fn(event);
		} catch {}
	}
	/** Mark the turn done, close every subscriber, and drop it from the registry. */
	finish(turn) {
		if (turn.done) return;
		turn.done = true;
		for (const fn of [...turn.finishers]) try {
			fn();
		} catch {}
		turn.subscribers.clear();
		turn.finishers.clear();
		if (this.turns.get(turn.chatId) === turn) this.turns.delete(turn.chatId);
	}
	subscribe(turn, onEvent, onFinish) {
		turn.subscribers.add(onEvent);
		turn.finishers.add(onFinish);
		return () => {
			turn.subscribers.delete(onEvent);
			turn.finishers.delete(onFinish);
		};
	}
};
/** Process-wide singleton. */
const hub = new TurnHub();

//#endregion
export { hub };