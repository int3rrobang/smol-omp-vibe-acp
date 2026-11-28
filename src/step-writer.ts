/**
 * Emits one omp assistant message (a "step") from Mistral Vibe's ACP events:
 * thinking and text deltas, one or more parallel bridge tool calls, then a
 * terminal `done` or `error`. Vibe's own internal tools stay out of the step.
 */
import type { Api, AssistantMessage, Model, ToolCall } from "@oh-my-pi/pi-ai";
import type { FinalizeResult } from "@oh-my-pi/pi-ai/error/finalize";
import type { AssistantMessageEventStream } from "@oh-my-pi/pi-ai/utils/event-stream";
import type { PromptResponse } from "@oh-my-pi/pi-utils/acp";
import type { VibeAcpPayload } from "./types.ts";

/** Per-million-token rates of the model a step is billed as. */
export type StepRates = Model<Api>["cost"];

/** How a step is priced and attributed: Vibe's session decides both, not the request. */
export interface StepBilling {
	/** Model Vibe reports as active; attributes the step when it refused the requested switch. */
	modelId?: string;
	/** Rate card of that model, used for the estimate. */
	rates?: StepRates;
	/** Billed amount Vibe reported for this turn, in USD. */
	billed?: number;
}

export class VibeStepWriter {
	readonly output: AssistantMessage;
	readonly #model: Model<Api>;
	#stream: AssistantMessageEventStream;
	#textIndex: number | undefined;
	#thinkingIndex: number | undefined;
	#thinkingBreakPending = false;
	/** Last visible delta, so a re-delivered chunk is not appended twice. */
	#lastTextDelta: string | undefined;
	#lastThinkingDelta: string | undefined;

	/** Start one assistant stream; subsequent methods are inert after its terminal event. */
	constructor(model: Model<Api>, stream: AssistantMessageEventStream) {
		this.#model = model;
		this.#stream = stream;
		this.output = {
			role: "assistant",
			content: [],
			api: model.api,
			provider: model.provider,
			model: model.id,
			usage: {
				input: 0,
				output: 0,
				cacheRead: 0,
				cacheWrite: 0,
				totalTokens: 0,
				cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
			},
			stopReason: "stop",
			timestamp: Date.now(),
		};
		stream.push({ type: "start", partial: this.output });
	}

	/** True once `done` or `error` was emitted. */
	get done(): boolean {
		return this.#stream.done;
	}

	/** Append a visible text delta, ending any open thinking block first. */
	text(delta: string): void {
		if (!delta || this.done) return;
		this.#endThinking();
		if (this.#textIndex === undefined) {
			this.output.content.push({ type: "text", text: "" });
			this.#textIndex = this.output.content.length - 1;
			this.#stream.push({ type: "text_start", contentIndex: this.#textIndex, partial: this.output });
		}
		const block = this.output.content[this.#textIndex];
		if (block?.type !== "text") return;
		// Vibe hands each chunk to every live event forwarder, so a re-delivered delta repeats the
		// previous one verbatim; appending it would duplicate the sentence in the stored message.
		if (delta === this.#lastTextDelta) return;
		this.#lastTextDelta = delta;
		block.text += delta;
		this.#stream.push({ type: "text_delta", contentIndex: this.#textIndex, delta, partial: this.output });
	}

	/** Mark that the next thinking delta belongs to a new internal turn and should start on a new paragraph. */
	breakThinking(): void {
		if (this.#thinkingIndex !== undefined) this.#thinkingBreakPending = true;
	}

	/** Append a thinking delta, ending any open text block first. */
	thinking(delta: string): void {
		if (!delta || this.done) return;
		this.#endText();
		if (this.#thinkingIndex === undefined) {
			this.#thinkingBreakPending = false;
			this.output.content.push({ type: "thinking", thinking: "" });
			this.#thinkingIndex = this.output.content.length - 1;
			this.#stream.push({ type: "thinking_start", contentIndex: this.#thinkingIndex, partial: this.output });
		}
		const block = this.output.content[this.#thinkingIndex];
		if (block?.type !== "thinking") return;
		let chunk = delta;
		if (this.#thinkingBreakPending) {
			this.#thinkingBreakPending = false;
			if (block.thinking.length > 0 && !block.thinking.endsWith("\n\n") && !delta.startsWith("\n")) {
				chunk = `${block.thinking.endsWith("\n") ? "\n" : "\n\n"}${delta}`;
			}
		}
		if (chunk !== this.#lastThinkingDelta) {
			this.#lastThinkingDelta = chunk;
			block.thinking += chunk;
			this.#stream.push({
				type: "thinking_delta",
				contentIndex: this.#thinkingIndex,
				delta: chunk,
				partial: this.output,
			});
		}
	}

	/** Emit a host-validated bridge tool call with a complete argument object. */
	toolCall(call: ToolCall): void {
		if (this.done) return;
		this.#endText();
		this.#endThinking();
		this.output.content.push(call);
		const contentIndex = this.output.content.length - 1;
		this.#stream.push({ type: "toolcall_start", contentIndex, partial: this.output });
		this.#stream.push({
			type: "toolcall_delta",
			contentIndex,
			delta: JSON.stringify(call.arguments),
			partial: this.output,
		});
		this.#stream.push({ type: "toolcall_end", contentIndex, toolCall: call, partial: this.output });
	}

	/** Record the context occupancy Vibe reports for the session. */
	usage(contextTokens: number): void {
		if (this.done) return;
		this.output.usage.contextTokens = contextTokens;
	}

	/**
	 * Adopt the turn's token totals and price it; ACP reports usage once per prompt.
	 *
	 * Pricing follows the session, not the request. A rate card for the model Vibe
	 * actually ran produces the component breakdown omp's stats chart reads; a model
	 * with no card falls back to the amount Vibe billed, recorded as a single total
	 * because ACP reports no per-component split.
	 */
	finish(
		reason: "stop" | "length" | "toolUse",
		payload: VibeAcpPayload,
		turn?: PromptResponse["usage"],
		billing?: StepBilling,
	): void {
		if (this.done) return;
		this.#endText();
		this.#endThinking();
		if (billing?.modelId) this.output.model = billing.modelId;
		const usage = this.output.usage;
		if (turn) {
			usage.cacheRead = turn.cachedReadTokens ?? 0;
			usage.cacheWrite = turn.cachedWriteTokens ?? 0;
			// Mistral Vibe ACP reports inputTokens inclusive of cached tokens; omp's usage.input is uncached input.
			usage.input = Math.max(0, turn.inputTokens - usage.cacheRead - usage.cacheWrite);
			usage.output = turn.outputTokens;
			if (turn.thoughtTokens != null) usage.reasoningTokens = turn.thoughtTokens;
		}
		usage.totalTokens = usage.input + usage.output + usage.cacheRead + usage.cacheWrite;
		const rates = billing?.rates ?? this.#model.cost;
		const carded = rates.input > 0 || rates.output > 0 || rates.cacheRead > 0 || rates.cacheWrite > 0;
		const billed = billing?.billed;
		if (carded) {
			usage.cost.input = (rates.input / 1_000_000) * usage.input;
			usage.cost.output = (rates.output / 1_000_000) * usage.output;
			usage.cost.cacheRead = (rates.cacheRead / 1_000_000) * usage.cacheRead;
			usage.cost.cacheWrite = (rates.cacheWrite / 1_000_000) * usage.cacheWrite;
			usage.cost.total = usage.cost.input + usage.cost.output + usage.cost.cacheRead + usage.cost.cacheWrite;
		} else {
			// No card for this lane: keep Vibe's own billed figure rather than reporting free usage.
			usage.cost.total = billed !== undefined && billed > 0 ? billed : 0;
		}
		this.output.stopReason = reason;
		// Extension builds against stock pi-ai where ProviderPayload is a closed union of built-in providers.
		(this.output as { providerPayload?: unknown }).providerPayload = payload;
		this.#stream.push({ type: "done", reason, message: this.output });
	}

	/** Fail once without allowing later ACP events to mutate the published result. */
	fail(result: FinalizeResult): void {
		if (this.done) return;
		this.#endText();
		this.#endThinking();
		this.output.stopReason = result.stopReason;
		this.output.errorMessage = result.message;
		this.output.errorStatus = result.status;
		this.output.errorId = result.id;
		this.#stream.push({ type: "error", reason: result.stopReason, error: this.output });
	}

	#endText(): void {
		if (this.#textIndex === undefined) return;
		const block = this.output.content[this.#textIndex];
		if (block?.type === "text") {
			this.#stream.push({
				type: "text_end",
				contentIndex: this.#textIndex,
				content: block.text,
				partial: this.output,
			});
		}
		this.#textIndex = undefined;
		// A new block may legitimately open with the same text this one closed with.
		this.#lastTextDelta = undefined;
	}

	#endThinking(): void {
		this.#thinkingBreakPending = false;
		if (this.#thinkingIndex === undefined) return;
		const block = this.output.content[this.#thinkingIndex];
		if (block?.type === "thinking") {
			this.#stream.push({
				type: "thinking_end",
				contentIndex: this.#thinkingIndex,
				content: block.thinking,
				partial: this.output,
			});
		}
		this.#thinkingIndex = undefined;
		this.#lastThinkingDelta = undefined;
	}
}
