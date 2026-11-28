/**
 * One stateful Mistral Vibe ACP conversation across omp's per-step stream calls.
 * omp's tools are exposed to Vibe through a loopback MCP bridge; tool calls
 * park the ACP turn, end the step (coalescing parallel calls), and resume when
 * omp supplies the results on the next step.
 */
import type { Api, Context, Message, Model, Tool, ToolResultMessage } from "@oh-my-pi/pi-ai";
import { normalizeSchemaForMCP } from "@oh-my-pi/pi-ai/utils/schema";
import {
	type JsonSchemaValidationResult,
	validateJsonSchemaValue,
} from "@oh-my-pi/pi-ai/utils/schema/json-schema-validator";
import { toolWireSchema } from "@oh-my-pi/pi-ai/utils/schema/wire";
import { stableStringifyJson } from "@oh-my-pi/pi-utils";
import {
	type ContentBlock,
	type PromptResponse,
	RequestError,
	type SessionConfigOption,
	type SessionNotification,
} from "@oh-my-pi/pi-utils/acp";
import {
	defaultVibeDaemonPool,
	type VibeConnection,
	type VibeTransport,
	type VibeTransportOptions,
} from "./daemon.ts";
import type { McpContent, McpToolDefinition, McpToolOutput } from "./mcp-bridge.ts";
import ompPrompt from "./omp-prompt.md" with { type: "text" };
import { extractSelectOptions } from "./profile.ts";
import { timing } from "./timing.ts";
import {
	inputBlocks,
	isInputMessage,
	lateToolResultPrompt,
	replayPrompt,
	restorePoint,
	transcriptDigest,
} from "./reconcile.ts";
import type { VibeStepWriter } from "./step-writer.ts";

export * from "./daemon.ts";

const STARTUP_TIMEOUT_MS = 60_000;
const CANCEL_TIMEOUT_MS = 5_000;
/** Stay inside Vibe 3.1.5's 60s `programmatic.max_elapsed_ms` and MCP tool timeout while leaving headroom to cancel and preserve KV cache. */
const HOLD_LIMIT_MS = 50_000;
/** Sliding window to coalesce concurrent parallel MCP tool calls (covers Vibe's ~100ms per-effect journal gap). */
const DEFAULT_COALESCE_MS = 150;
/** Maximum total time a coalescing batch may wait before flushing, even if calls keep arriving. */
const DEFAULT_MAX_COALESCE_MS = 500;
const MAX_DIAGNOSTIC_TOOL_NAME = 128;

/** Per-step request settings. */
export interface VibeAcpStepOptions {
	cwd?: string;
	/** Effort level requested through the session's `thinking` config option. */
	reasoning?: string;
	signal?: AbortSignal;
	/** Resolved API key forwarded as MISTRAL_API_KEY for a not-yet-signed-in install. */
	apiKey?: string;
}

/** A scheduled deadline; cancellation must be idempotent. */
export interface VibeTimer {
	cancel(): void;
}


/** Clock seam keeps lifecycle tests isolated from global timers. */
export type VibeScheduler = (delayMs: number, callback: () => void) => VibeTimer;

/** Dependency seam for deterministic ACP lifecycle tests, not an alternative inference API. */
export interface VibeHostOptions {
	startTransport?: (options: VibeTransportOptions) => Promise<VibeTransport>;
	startupTimeoutMs?: number;
	cancelTimeoutMs?: number;
	holdLimitMs?: number;
	coalesceMs?: number;
	maxCoalesceMs?: number;
	schedule?: VibeScheduler;
	onSessionCreated?: (configOptions: readonly SessionConfigOption[]) => void;
	/** Rate card of an advertised model id, for pricing the model Vibe reports as active. */
	ratesFor?: (modelId: string) => Model<Api>["cost"] | undefined;
}

/** Least to most intensive, with Vibe's `off` ahead of omp's own tiers. */
const THINKING_LEVEL_ORDER = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const;

interface SessionState {
	id: string;
	configOptions: SessionConfigOption[];
	cwd: string;
	system: string;
}

interface Ledger {
	count: number;
	digest: string;
	pendingToolCallIds?: string[];
}

interface ActiveStep {
	writer: VibeStepWriter;
	messages: readonly Message[];
	done: PromiseWithResolvers<void>;
	interrupted: PromiseWithResolvers<never>;
	controller: AbortController;
	aborted: boolean;
	/** Model the session actually runs; the request's id only when Vibe accepted it. */
	modelId?: string;
}

interface ParkedCall {
	id: string;
	settle(output: McpToolOutput): void;
}

interface ParkedBatch {
	calls: Map<string, ParkedCall>;
	state: "collecting" | "parked" | "cancelling" | "detached";
	flushTimer?: VibeTimer;
	maxFlushTimer?: VibeTimer;
	expiry?: VibeTimer;
	drain?: Promise<void>;
}

interface QueuedToolCall {
	name: string;
	args: Record<string, unknown>;
	resolve(output: McpToolOutput): void;
}

interface Turn {
	conversationId: string;
	response: PromiseWithResolvers<PromptResponse>;
	cancelled: boolean;
	cancellation?: Promise<void>;
	/** Prompt dispatch time; the first chunk reports time-to-first-token against it. */
	promptedAt: number;
	firstChunk: boolean;
	/** Cumulative billed amount before this turn started; the step owns the difference. */
	costBaseline: number | undefined;
}

interface TransportState {
	transport: VibeTransport;
	token: object;
	toolsKey: string;
	cwd: string;
	tools: Map<string, McpToolDefinition>;
}

type StepPlan =
	| { kind: "fresh" }
	| { kind: "input"; blocks: ContentBlock[] }
	| { kind: "continue"; results: ToolResultMessage[] }
	| { kind: "late"; results: ToolResultMessage[] }
	| { kind: "cancelling"; results: ToolResultMessage[] }
	/** Resume a persisted conversation whose digest still matches the transcript. */
	| { kind: "restore"; conversationId: string; blocks: ContentBlock[] };

/** One stateful `vibe-acp` conversation; the stream entry owns its lifetime. */
export class VibeAcpHost {
	readonly #options: Required<Omit<VibeHostOptions, "startTransport" | "onSessionCreated" | "ratesFor">> &
		Pick<VibeHostOptions, "startTransport" | "onSessionCreated" | "ratesFor">;
	#transport: TransportState | undefined;
	#session: SessionState | undefined;
	#ledger: Ledger | undefined;
	#parked: ParkedBatch | undefined;
	#queuedCalls: QueuedToolCall[] = [];
	#step: ActiveStep | undefined;
	#turn: Turn | undefined;
	#contextTokens = 0;
	/** Latest cumulative amount Vibe billed, per conversation, in USD. */
	#billed = new Map<string, number>();

	constructor(options: VibeHostOptions = {}) {
		const coalesceMs = options.coalesceMs ?? DEFAULT_COALESCE_MS;
		const maxCoalesceMs = options.maxCoalesceMs ?? Math.max(coalesceMs, DEFAULT_MAX_COALESCE_MS);
		this.#options = {
			startTransport: options.startTransport,
			startupTimeoutMs: options.startupTimeoutMs ?? STARTUP_TIMEOUT_MS,
			cancelTimeoutMs: options.cancelTimeoutMs ?? CANCEL_TIMEOUT_MS,
			holdLimitMs: options.holdLimitMs ?? HOLD_LIMIT_MS,
			coalesceMs,
			maxCoalesceMs,
			schedule: options.schedule ?? scheduleTimer,
			onSessionCreated: options.onSessionCreated,
			ratesFor: options.ratesFor,
		};
	}

	/** ACP session the retained host is driving, when a session exists. */
	get conversationId(): string | undefined {
		return this.#session?.id;
	}

	/** True while inference or an unresolved tool result still belongs to this host. */
	get hasPendingTurn(): boolean {
		return (
			this.#turn !== undefined ||
			this.#parked !== undefined ||
			this.#queuedCalls.length > 0 ||
			this.#step !== undefined
		);
	}

	/** Streams one assistant step; parks at bridge tool calls or finishes at the ACP turn end. */
	async step(
		model: Model<Api>,
		context: Context,
		options: VibeAcpStepOptions,
		writer: VibeStepWriter,
	): Promise<void> {
		if (this.#step) throw new Error("Mistral Vibe is already running a request for this session");
		const step: ActiveStep = {
			writer,
			messages: context.messages,
			done: Promise.withResolvers<void>(),
			interrupted: Promise.withResolvers<never>(),
			controller: new AbortController(),
			aborted: false,
		};
		step.done.promise.catch(() => undefined);
		step.interrupted.promise.catch(() => undefined);
		this.#step = step;
		const onAbort = () => {
			step.aborted = true;
			this.#fail(new Error("Request was aborted"));
		};
		options.signal?.addEventListener("abort", onAbort, { once: true });
		try {
			if (options.signal?.aborted) onAbort();
			step.controller.signal.throwIfAborted();
			const cwd = options.cwd ?? process.cwd();
			const tools = (context.tools ?? []).map(toMcpTool);
			const toolsKey = stableStringifyJson(tools);
			const system = normalizeSystemPrompt(context.systemPrompt);
			let plan = this.#plan(context.messages);
			// Plans that drive the *live* conversation need it; a restore plan needs a session to load into.
			if (isLivePlan(plan) && (!this.#transport || !this.#session)) plan = { kind: "fresh" };
			if (
				isLivePlan(plan) &&
				this.#transport &&
				(this.#transport.toolsKey !== toolsKey || this.#transport.cwd !== cwd || this.#session?.system !== system)
			) {
				// A different tool roster, working directory, or system prompt needs a fresh session.
				plan = { kind: "fresh" };
			}
			if (plan.kind === "cancelling") {
				const drain = this.#parked?.drain;
				let drained = false;
				if (drain) {
					try {
						await this.#setup(drain, step);
						drained = this.#parked?.state === "detached";
					} catch {
						drained = false;
					}
				}
				plan = drained ? { kind: "late", results: plan.results } : { kind: "fresh" };
			}
			if (plan.kind === "fresh" || plan.kind === "restore") await this.#setup(this.#abandonTurn(), step);
			const staleSession = plan.kind === "fresh" || plan.kind === "restore" ? this.#session : undefined;
			await this.#ensureTransport(cwd, tools, toolsKey, options.apiKey, step);
			if (staleSession && this.#session === staleSession) {
				this.#session = undefined;
				void this.#transport?.transport.connection
					.closeSession?.({ sessionId: staleSession.id })
					.catch(() => undefined);
			}
			if (plan.kind === "restore") {
				const restored = await this.#loadSession(plan.conversationId, cwd, system, step);
				if (!restored) plan = { kind: "fresh" };
			}
			if (!this.#session && plan.kind !== "restore") await this.#newSession(cwd, system, step);
			step.modelId = await this.#configure(model, options.reasoning, step);
			step.controller.signal.throwIfAborted();
			switch (plan.kind) {
				case "restore": {
					// Vibe already holds the history; send only what came after the restored step.
					this.#startTurn(plan.blocks);
					await this.#awaitStep(step);
					break;
				}
				case "continue": {
					// Parked bridge responses resume the still-pending ACP turn.
					const parked = this.#releaseParked();
					if (parked) {
						for (const result of plan.results) {
							parked.calls.get(result.toolCallId)?.settle(toMcpOutput(result));
						}
					}
					if (this.#queuedCalls.length > 0) {
						this.#drainQueuedCalls(step);
					}
					await this.#awaitStep(step);
					break;
				}
				case "late":
					// The detached calls already answered with late-result notices; results ride this new turn.
					this.#releaseParked();
					this.#startTurn(lateToolResultPrompt(plan.results));
					await this.#awaitStep(step);
					break;
				case "input":
					this.#startTurn(plan.blocks);
					await this.#awaitStep(step);
					break;
				case "fresh": {
					const toolNames = tools.map(tool => tool.name);
					const group = `mcp_${this.#transport?.transport.mcpServer?.name ?? "omp"}`;
					const preamble =
						system.length > 0 || toolNames.length > 0 ? [systemBlock(system, toolNames, group)] : [];
					const blocks = [...preamble, ...replayPrompt(context.messages)];
					if (blocks.length === 0) throw new Error("Mistral Vibe has nothing new to send for this request");
					this.#startTurn(blocks);
					await this.#awaitStep(step);
					break;
				}
			}
		} catch (error) {
			// A failed step cannot be trusted to represent the transcript: reseed next time.
			this.#ledger = undefined;
			throw step.controller.signal.aborted ? new Error("Request was aborted") : mapVibeError(error);
		} finally {
			options.signal?.removeEventListener("abort", onAbort);
			if (this.#step === step) this.#step = undefined;
		}
	}

	/** Immediately stop all work and settle promises/timers; Vibe keeps its own disk history. */
	close(): void {
		this.#fail(new Error("Mistral Vibe session closed"));
	}

	/** Stop first (attempting graceful shutdown when supported), then await process exit. */
	async dispose(): Promise<void> {
		const transport = this.#transport?.transport;
		this.#fail(new Error("Mistral Vibe session closed"), { deferClose: Boolean(transport?.shutdown) });
		if (!transport) return;
		try {
			if (transport.shutdown) {
				await withTimeout(
					transport.shutdown(),
					this.#options.cancelTimeoutMs,
					"Mistral Vibe shutdown timed out",
					this.#options.schedule,
				).catch(() => undefined);
			}
			await withTimeout(
				transport.exited.then(
					() => undefined,
					() => undefined,
				),
				this.#options.cancelTimeoutMs,
				"Mistral Vibe did not exit",
				this.#options.schedule,
			).catch(() => undefined);
		} finally {
			transport.close();
		}
	}

	#plan(messages: readonly Message[]): StepPlan {
		const ledger = this.#ledger;
		if (!ledger || messages.length <= ledger.count) return this.#resumeFromDisk(messages);
		if (transcriptDigest(messages.slice(0, ledger.count)) !== ledger.digest) return this.#resumeFromDisk(messages);
		const tail = messages.slice(ledger.count);
		if (ledger.pendingToolCallIds && ledger.pendingToolCallIds.length > 0) {
			if (tail.length !== ledger.pendingToolCallIds.length) return this.#resumeFromDisk(messages);
			const expected = new Set(ledger.pendingToolCallIds);
			const seen = new Set<string>();
			for (const message of tail) {
				if (message.role !== "toolResult" || !expected.has(message.toolCallId) || seen.has(message.toolCallId)) {
					return this.#resumeFromDisk(messages);
				}
				seen.add(message.toolCallId);
			}
			const results = tail as ToolResultMessage[];
			const parked = this.#parked;
			if (parked?.state === "parked") return { kind: "continue", results };
			if (parked?.state === "detached") return { kind: "late", results };
			if (parked?.state === "cancelling") return { kind: "cancelling", results };
			return this.#resumeFromDisk(messages);
		}
		if (!tail.every(isInputMessage)) return this.#resumeFromDisk(messages);
		const blocks = tail.flatMap(inputBlocks);
		return blocks.length > 0 ? { kind: "input", blocks } : this.#resumeFromDisk(messages);
	}

	/**
	 * Pick up a conversation this process never held.
	 *
	 * Without a live ledger the old behaviour replayed the whole transcript as text. If the last
	 * assistant step still carries a digest of its transcript prefix, the persisted Vibe session
	 * holds exactly that history and can be resumed instead: only the tail after it is sent.
	 */
	#resumeFromDisk(messages: readonly Message[]): StepPlan {
		const point = restorePoint(messages);
		if (!point) return { kind: "fresh" };
		const blocks = replayPrompt(messages.slice(point.index + 1));
		return blocks.length > 0
			? { kind: "restore", conversationId: point.conversationId, blocks }
			: { kind: "fresh" };
	}

	async #ensureTransport(
		cwd: string,
		tools: readonly McpToolDefinition[],
		toolsKey: string,
		apiKey: string | undefined,
		step: ActiveStep,
	): Promise<void> {
		if (this.#transport && this.#transport.toolsKey === toolsKey && this.#transport.cwd === cwd) return;
		const reused = Boolean(this.#transport);
		if (this.#transport) {
			// Why the rebuild: a roster or cwd change drops the bridge *and* Vibe's session,
			// which costs a fresh `newSession` and the conversation it had accumulated.
			const previous = this.#transport;
			const current = new Map(tools.map(tool => [tool.name, stableStringifyJson(tool)]));
			timing("vibe transport replaced", {
				cwdChanged: previous.cwd !== cwd,
				added: [...current.keys()].filter(name => !previous.tools.has(name)),
				removed: [...previous.tools.keys()].filter(name => !current.has(name)),
				changed: [...current.keys()].filter(
					name => previous.tools.has(name) && stableStringifyJson(previous.tools.get(name)) !== current.get(name),
				),
			});
			this.#stopTransport();
		}
		const acquireStarted = performance.now();
		const start = this.#options.startTransport ?? ((opts: VibeTransportOptions) => defaultVibeDaemonPool.acquire(opts));
		const token = {};
		const starting = start({
			cwd,
			apiKey,
			tools,
			signal: step.controller.signal,
			onCall: async (name, args) => {
				try {
					return await this.#onToolCall(token, name, args);
				} catch (error) {
					this.#fail(error);
					return errorOutput("Tool transport failed; the turn was stopped.");
				}
			},
			onUpdate: notification => {
				if (this.#transport?.token !== token) return;
				this.#onUpdate(notification);
			},
		});
		void starting.then(
			transport => {
				if (step.controller.signal.aborted) transport.close();
			},
			() => undefined,
		);
		const transport = await this.#setup(starting, step);
		timing("vibe transport acquired", {
			ms: Math.round(performance.now() - acquireStarted),
			replaced: reused,
		});
		this.#transport = {
			transport,
			token,
			toolsKey,
			cwd,
			tools: new Map(tools.map(tool => [tool.name, tool])),
		};
		// No interactive approver and no client-side file/terminal services: advertise none of them.
		await this.#setup(
			transport.connection.initialize({
				protocolVersion: 1,
				clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
				clientInfo: { name: "omp", title: "omp host", version: "1" },
			}),
			step,
		);
		void transport.exited.then(
			code => {
				if (this.#transport?.token !== token) return;
				const tail = transport.stderrTail?.().trim();
				const detail = tail ? `: ${tail}` : "";
				this.#fail(new Error(`Mistral Vibe exited with code ${code}${detail}`));
			},
			error => {
				if (this.#transport?.token === token) {
					this.#fail(new Error(`Mistral Vibe transport closed: ${String(error)}`));
				}
			},
		);
		transport.connection.signal.addEventListener(
			"abort",
			() => {
				if (this.#transport?.token === token) this.#fail(new Error("Mistral Vibe ACP connection closed"));
			},
			{ once: true },
		);
	}

	async #newSession(cwd: string, system: string, step: ActiveStep): Promise<void> {
		const started = performance.now();
		const transport = this.#requireTransport().transport;
		const connection = transport.connection;
		const server = transport.mcpServer;
		const response = await this.#setup(connection.newSession({ cwd, mcpServers: server ? [server] : [] }), step);
		this.#session = { id: response.sessionId, configOptions: response.configOptions ?? [], cwd, system };
		this.#contextTokens = 0;
		timing("vibe newSession", { ms: Math.round(performance.now() - started) });
		this.#options.onSessionCreated?.(this.#session.configOptions);
	}

	/**
	 * Resume a persisted conversation instead of replaying the transcript.
	 *
	 * Vibe keeps the session on disk, so a process that starts later can attach to it with the
	 * bridge this lease owns. A failed load leaves nothing usable: the transport is dropped so the
	 * caller replays into a fresh session rather than trusting a half-built one.
	 *
	 * The daemon refuses a conversation its process already loaded (see `VibeDaemon`): Vibe leaks
	 * one event forwarder per repeat load, and every forwarder re-delivers each `session/update`,
	 * which a reader cannot tell from a real stream. A refusal lands in the catch below, so the
	 * caller replays into a fresh session instead.
	 */
	async #loadSession(conversationId: string, cwd: string, system: string, step: ActiveStep): Promise<boolean> {
		const transport = this.#requireTransport().transport;
		const loadSession = transport.connection.loadSession;
		if (!loadSession) return false;
		const started = performance.now();
		const server = transport.mcpServer;
		try {
			const response = await this.#setup(
				loadSession.call(transport.connection, {
					sessionId: conversationId,
					cwd,
					mcpServers: server ? [server] : [],
				}),
				step,
			);
			this.#session = {
				id: conversationId,
				configOptions: response?.configOptions ?? [],
				cwd,
				system,
			};
			this.#contextTokens = 0;
			timing("vibe loadSession", { ms: Math.round(performance.now() - started) });
			this.#options.onSessionCreated?.(this.#session.configOptions);
			return true;
		} catch {
			// The conversation is gone or unreadable. Keep the transport: the caller replays into a
			// fresh session on it, and a session this host cannot name stays Vibe's to reap.
			return false;
		}
	}

	/**
	 * Align the session with this step and return the model it will actually run.
	 *
	 * Both settings belong to the session, not the request: Vibe may keep its own model,
	 * and its thinking ladder is the only set of values it accepts. A requested effort
	 * the ladder does not spell is therefore mapped onto the nearest supported tier
	 * instead of being dropped, and a requested model Vibe will not switch to is
	 * reported back so the step is attributed and priced as the model that ran.
	 */
	async #configure(model: Model<Api>, reasoning: string | undefined, step: ActiveStep): Promise<string> {
		const started = performance.now();
		const session = this.#requireSession();
		const connection = this.#requireTransport().transport.connection;
		const advertisedModel = selectValues(session.configOptions, "model");
		if (advertisedModel && !advertisedModel.values.includes(model.id)) {
			throw new Error(
				`Mistral Vibe does not advertise model "${model.id}". Available models: ${advertisedModel.values.join(", ")}`,
			);
		}
		if (advertisedModel && advertisedModel.current !== model.id) {
			await this.#setConfig(connection, session, "model", model.id, step);
			this.#options.onSessionCreated?.(session.configOptions);
		}
		const thinking = selectValues(session.configOptions, "thinking");
		if (thinking) {
			const target = mapThinkingLevel(reasoning, thinking.values);
			if (target && thinking.current !== target) {
				await this.#setConfig(connection, session, "thinking", target, step);
			}
		}
		timing("vibe configure", { ms: Math.round(performance.now() - started) });
		return selectValues(session.configOptions, "model")?.current ?? model.id;
	}

	async #setConfig(
		connection: VibeConnection,
		session: SessionState,
		configId: string,
		value: string,
		step: ActiveStep,
	): Promise<void> {
		const response = await this.#setup(
			connection.setSessionConfigOption({ sessionId: session.id, configId, value }),
			step,
		);
		session.configOptions = response.configOptions;
	}

	#startTurn(blocks: ContentBlock[]): void {
		const session = this.#requireSession();
		const turn: Turn = {
			conversationId: session.id,
			response: Promise.withResolvers<PromptResponse>(),
			cancelled: false,
			promptedAt: performance.now(),
			firstChunk: false,
			costBaseline: this.#billed.get(session.id),
		};
		turn.response.promise.catch(() => undefined);
		this.#turn = turn;
		void this.#requireTransport()
			.transport.connection.prompt({ sessionId: session.id, prompt: blocks })
			.then(turn.response.resolve, turn.response.reject);
		turn.response.promise.then(
			response => this.#turnEnded(turn, response),
			error => {
				if (this.#turn === turn) this.#fail(error);
			},
		);
	}

	async #awaitStep(step: ActiveStep): Promise<void> {
		await Promise.race([step.done.promise, step.interrupted.promise]);
	}

	async #onToolCall(token: object, name: string, args: unknown): Promise<McpToolOutput> {
		const transport = this.#transport;
		if (!transport || transport.token !== token) return errorOutput("Tool call belongs to a stopped process.");
		const tool = transport.tools.get(name);
		if (!tool) {
			const shownName = name.slice(0, MAX_DIAGNOSTIC_TOOL_NAME);
			this.#fail(new Error(`Mistral Vibe requested an unknown tool: ${shownName}`));
			return errorOutput(`Unknown tool: ${shownName}; no execution occurred.`);
		}
		const session = this.#session;
		const turn = this.#turn;
		if (!session || !turn || turn.cancelled) {
			if (this.#transport === transport) {
				this.#fail(new Error("Mistral Vibe requested a tool outside an active turn"));
			}
			return errorOutput("Tool call rejected; no execution occurred.");
		}
		const validation = validateJsonSchemaValue(tool.inputSchema, args);
		if (!validation.success) return errorOutput(describeToolArguments(tool, args, validation));
		if (!isRecord(args)) return errorOutput(describeToolArguments(tool, args));

		const existingParked = this.#parked;
		if (existingParked && existingParked.state !== "collecting") {
			if (existingParked.state !== "parked") {
				return errorOutput("Tool call rejected; turn is cancelling.");
			}
			// Straggler parallel tool call arrived after the coalescing window closed the current step.
			const queued = Promise.withResolvers<McpToolOutput>();
			this.#queuedCalls.push({ name, args, resolve: queued.resolve });
			return queued.promise;
		}

		const step = this.#step;
		if (!step || step.writer.done || step.aborted) {
			if (this.#transport === transport) {
				this.#fail(new Error("Mistral Vibe requested a tool outside the active step"));
			}
			return errorOutput("Tool call rejected; no execution occurred.");
		}

		const result = Promise.withResolvers<McpToolOutput>();
		this.#enqueueStepToolCall(step, name, args, result.resolve);
		return result.promise;
	}

	#enqueueStepToolCall(
		step: ActiveStep,
		name: string,
		args: Record<string, unknown>,
		resolve: (output: McpToolOutput) => void,
	): void {
		const id = `vibe_${crypto.randomUUID().replaceAll("-", "")}`;
		let parked = this.#parked;
		if (!parked) {
			parked = { calls: new Map(), state: "collecting" };
			this.#parked = parked;
			parked.maxFlushTimer = this.#options.schedule(this.#options.maxCoalesceMs, () => this.#flushParked(step));
		}
		parked.calls.set(id, { id, settle: resolve });
		step.writer.toolCall({ type: "toolCall", id, name, arguments: args });
		parked.flushTimer?.cancel();
		parked.flushTimer = this.#options.schedule(this.#options.coalesceMs, () => this.#flushParked(step));
	}

	#drainQueuedCalls(step: ActiveStep): void {
		const queued = this.#queuedCalls.splice(0);
		for (const item of queued) {
			this.#enqueueStepToolCall(step, item.name, item.args, item.resolve);
		}
	}

	#flushParked(step: ActiveStep): void {
		const parked = this.#parked;
		const session = this.#session;
		if (!parked || parked.state !== "collecting" || !session || this.#step !== step || step.writer.done || step.aborted) {
			return;
		}
		parked.flushTimer?.cancel();
		parked.flushTimer = undefined;
		parked.maxFlushTimer?.cancel();
		parked.maxFlushTimer = undefined;
		parked.state = "parked";
		parked.expiry = this.#options.schedule(this.#options.holdLimitMs, () => this.#detach(parked));
		if (this.#contextTokens > 0) step.writer.usage(this.#contextTokens);
		const digest = transcriptDigest([...step.messages, step.writer.output]);
		step.writer.finish("toolUse", { type: "vibeAcp", conversationId: session.id, digest });
		this.#ledger = {
			count: step.messages.length + 1,
			digest,
			pendingToolCallIds: [...parked.calls.keys()],
		};
		step.done.resolve();
	}

	#detach(parked: ParkedBatch): void {
		if (this.#parked !== parked || parked.state !== "parked") return;
		parked.state = "cancelling";
		parked.drain = this.#cancelTurn().then(() => {
			if (this.#parked !== parked) throw new Error("Mistral Vibe tool call was interrupted during cancellation");
			parked.state = "detached";
			const notice = errorOutput(
				"Tool transport cancelled while the host continues execution; the actual result will follow in a new turn.",
			);
			for (const call of parked.calls.values()) call.settle(notice);
			for (const queued of this.#queuedCalls.splice(0)) queued.resolve(notice);
		});
		void parked.drain.catch(error => {
			if (this.#parked === parked) this.#fail(error);
		});
	}

	/** cancel() writes a notification; only the outstanding prompt's cancelled response acknowledges it. */
	#cancelTurn(): Promise<void> {
		const turn = this.#turn;
		if (!turn) return Promise.resolve();
		if (turn.cancellation) return turn.cancellation;
		turn.cancelled = true;
		turn.cancellation = (async () => {
			const connection = this.#requireTransport().transport.connection;
			const [, response] = await withTimeout(
				Promise.all([connection.cancel({ sessionId: turn.conversationId }), turn.response.promise]),
				this.#options.cancelTimeoutMs,
				"Mistral Vibe did not confirm cancellation",
				this.#options.schedule,
			);
			if (response.stopReason !== "cancelled" || this.#turn !== turn) {
				throw new Error("Mistral Vibe cancellation was not acknowledged");
			}
			this.#turn = undefined;
		})();
		return turn.cancellation;
	}

	async #abandonTurn(): Promise<void> {
		this.#ledger = undefined;
		const parked = this.#parked;
		if (parked) {
			parked.flushTimer?.cancel();
			parked.flushTimer = undefined;
			parked.maxFlushTimer?.cancel();
			parked.maxFlushTimer = undefined;
			parked.expiry?.cancel();
			parked.expiry = undefined;
		}
		try {
			if (parked?.drain) {
				await parked.drain;
			} else if (this.#turn) {
				const turn = this.#turn;
				const connection = this.#transport?.transport.connection;
				if (connection && !turn.cancellation) {
					turn.cancelled = true;
					const cancelReq = connection.cancel({ sessionId: turn.conversationId });
					// Unblock any HTTP MCP calls held by the agent so prompt cancellation can unwind promptly.
					this.#releaseParked("Tool call cancelled: the supplied conversation changed.");
					const [, response] = await withTimeout(
						Promise.all([cancelReq, turn.response.promise]),
						this.#options.cancelTimeoutMs,
						"Mistral Vibe did not confirm cancellation",
						this.#options.schedule,
					);
					if (response.stopReason !== "cancelled" || this.#turn !== turn) {
						throw new Error("Mistral Vibe cancellation was not acknowledged");
					}
					this.#turn = undefined;
				} else {
					await this.#cancelTurn();
				}
			}
		} catch {
			// A dead or unresponsive process cannot safely continue; the supplied transcript can.
			this.#stopTransport();
		} finally {
			this.#releaseParked("Tool call cancelled: the supplied conversation changed.");
			this.#turn = undefined;
		}
	}

	#releaseParked(cancelReason?: string): ParkedBatch | undefined {
		const parked = this.#parked;
		this.#parked = undefined;
		if (parked) {
			parked.flushTimer?.cancel();
			parked.flushTimer = undefined;
			parked.maxFlushTimer?.cancel();
			parked.maxFlushTimer = undefined;
			parked.expiry?.cancel();
			parked.expiry = undefined;
		}
		if (cancelReason !== undefined) {
			const notice = errorOutput(cancelReason);
			if (parked) {
				for (const call of parked.calls.values()) call.settle(notice);
			}
			for (const queued of this.#queuedCalls.splice(0)) queued.resolve(notice);
		}
		return parked;
	}

	#onUpdate(notification: SessionNotification): void {
		if (!this.#turn || notification.sessionId !== this.#session?.id) return;
		const step = this.#step;
		if (!step || step.aborted) return;
		const update = notification.update;
		switch (update.sessionUpdate) {
			case "agent_message_chunk":
				this.#markFirstChunk(update.content.type === "text" ? "text" : undefined);
				if (update.content.type === "text") step.writer.text(update.content.text);
				return;
			case "agent_thought_chunk":
				this.#markFirstChunk(update.content.type === "text" ? "thinking" : undefined);
				if (update.content.type === "text") step.writer.thinking(update.content.text);
				return;
			case "usage_update":
				this.#contextTokens = update.used;
				this.#recordBilledCost(update.cost);
				return;
			case "tool_call":
			case "tool_call_update":
				step.writer.breakThinking();
				return;
			default:
				// Vibe's own tool calls, plans, and config updates stay internal to the
				// session; a step publishes only the text and bridge tool calls it returns.
				return;
		}
	}

	/** Track the conversation's cumulative billed amount; a step owns the increase its turn caused. */
	#recordBilledCost(cost: { amount: number; currency: string } | null | undefined): void {
		if (!cost) return;
		if (cost.currency !== "USD" && cost.currency !== undefined) return;
		if (!Number.isFinite(cost.amount) || cost.amount < 0) return;
		const conversationId = this.#session?.id;
		if (conversationId) this.#billed.set(conversationId, cost.amount);
	}

	/** Log the first streamed chunk of a turn once: the prompt→token latency users feel. */
	#markFirstChunk(kind: "text" | "thinking" | undefined): void {
		const turn = this.#turn;
		if (!turn || turn.firstChunk || !kind) return;
		turn.firstChunk = true;
		timing("vibe turn first chunk", {
			kind,
			ms: Math.round(performance.now() - turn.promptedAt),
		});
	}

	#turnEnded(turn: Turn, response: PromptResponse): void {
		// A cancelled turn belongs to #cancelTurn, which clears it once acknowledged.
		if (this.#turn !== turn || turn.cancelled) return;
		this.#turn = undefined;
		const step = this.#step;
		if (!step || step.writer.done) return;
		if (this.#parked || this.#queuedCalls.length > 0) {
			this.#fail(new Error("Mistral Vibe ended a turn while its tool was still parked"));
			return;
		}
		if (response.stopReason === "cancelled") {
			this.#fail(new Error("Mistral Vibe cancelled the request"));
			return;
		}
		const writer = step.writer;
		if (
			!writer.output.content.some(
				block => (block.type === "text" && block.text.trim().length > 0) || block.type === "toolCall",
			)
		) {
			this.#fail(new Error("Mistral Vibe ended the request without a usable response"));
			return;
		}
		const reason =
			response.stopReason === "max_tokens" || response.stopReason === "max_turn_requests" ? "length" : "stop";
		if (this.#contextTokens > 0) writer.usage(this.#contextTokens);
		const digest = transcriptDigest([...step.messages, writer.output]);
		this.#ledger = { count: step.messages.length + 1, digest };
		writer.finish(reason, { type: "vibeAcp", conversationId: turn.conversationId, digest }, response.usage, {
			modelId: step.modelId,
			rates: step.modelId ? this.#options.ratesFor?.(step.modelId) : undefined,
			billed: billedDelta(this.#billed.get(turn.conversationId), turn.costBaseline),
		});
		step.done.resolve();
	}

	#fail(error: unknown, options: { deferClose?: boolean } = {}): void {
		this.#ledger = undefined;
		const step = this.#step;
		if (step) {
			step.controller.abort(error as Error);
			step.interrupted.reject(error as Error);
			step.done.reject(error as Error);
		}
		this.#releaseParked("Tool call cancelled: the host stopped this turn.");
		const turn = this.#turn;
		this.#turn = undefined;
		if (turn) {
			turn.cancelled = true;
			// Best effort: let the agent stop its turn before the process is killed.
			void this.#transport?.transport.connection.cancel({ sessionId: turn.conversationId }).catch(() => undefined);
		}
		this.#stopTransport(options);
	}

	async #setup<T>(operation: Promise<T>, step: ActiveStep): Promise<T> {
		return withTimeout(
			Promise.race([operation, step.interrupted.promise]),
			this.#options.startupTimeoutMs,
			"Mistral Vibe setup timed out",
			this.#options.schedule,
		);
	}

	#stopTransport(options: { deferClose?: boolean } = {}): void {
		const transport = this.#transport;
		this.#transport = undefined;
		this.#session = undefined;
		this.#contextTokens = 0;
		if (!options.deferClose) transport?.transport.close();
	}

	#requireTransport(): TransportState {
		if (!this.#transport) throw new Error("Mistral Vibe process is unavailable");
		return this.#transport;
	}

	#requireSession(): SessionState {
		if (!this.#session) throw new Error("Mistral Vibe session is unavailable");
		return this.#session;
	}
}

function normalizeSystemPrompt(systemPrompt: Context["systemPrompt"]): string {
	if (typeof systemPrompt === "string") return systemPrompt;
	return (systemPrompt ?? []).join("\n\n");
}

/** Project a tool onto MCP `tools/list`; the official client owns provider-specific schema conversion. */
function toMcpTool(tool: Tool): McpToolDefinition {
	const schema: unknown = normalizeSchemaForMCP(toolWireSchema(tool));
	if (!isRecord(schema)) throw new Error(`Invalid schema for Mistral Vibe tool ${tool.name}`);
	return { name: tool.name, description: tool.description, inputSchema: schema };
}

function toMcpOutput(result: ToolResultMessage): McpToolOutput {
	const content: McpContent[] = [];
	for (const part of result.content) {
		if (part.type === "text") content.push({ type: "text", text: part.text });
		else if (part.type === "image") content.push({ type: "image", data: part.data, mimeType: part.mimeType });
	}
	if (content.length === 0) {
		content.push({
			type: "text",
			text: result.isError ? "Tool failed with no output." : "Tool completed with no output.",
		});
	}
	return result.isError ? { content, isError: true } : { content };
}

/**
 * Bridge instructions for this session.
 *
 * The MCP group is `mcp_<server>` and the server name is per lease, so a process can
 * host several sessions without their sources colliding; the prompt therefore names
 * the group this lease registered rather than a fixed `mcp_omp`.
 */
function systemBlock(system: string, toolNames: readonly string[], group: string): ContentBlock {
	const sections: string[] = [];
	if (toolNames.length > 0) {
		sections.push(ompPrompt.trim().replaceAll("{{mcpServer}}", group));
		sections.push(`Available omp tools: ${toolNames.map(name => `${group}.${name}`).join(", ")}`);
	}
	if (system.length > 0) sections.push(system);
	return {
		type: "text",
		text: `<system-instructions>\n${sections.join("\n\n")}\n</system-instructions>\nThe following user input continues this session.`,
	};
}

function errorOutput(text: string): McpToolOutput {
	return { content: [{ type: "text", text }], isError: true };
}

/**
 * Map a requested effort onto the tiers Vibe advertises for the running model.
 *
 * The ladder is Vibe's, so an exact match wins; otherwise the nearest supported tier at
 * or below the request is used, falling back to the lowest real tier rather than `off`,
 * which would silently disable reasoning the caller asked for.
 */
function mapThinkingLevel(requested: string | undefined, advertised: readonly string[]): string | undefined {
	if (advertised.length === 0) return undefined;
	const index = (level: string) => THINKING_LEVEL_ORDER.indexOf(level as (typeof THINKING_LEVEL_ORDER)[number]);
	if (!requested) return advertised.includes("off") ? "off" : undefined;
	if (advertised.includes(requested)) return requested;
	const requestedIndex = index(requested);
	if (requestedIndex === -1) return undefined;
	let nearest: string | undefined;
	for (const level of advertised) {
		const levelIndex = index(level);
		if (levelIndex === -1 || level === "off" || levelIndex > requestedIndex) continue;
		if (nearest === undefined || levelIndex > index(nearest)) nearest = level;
	}
	if (nearest !== undefined) return nearest;
	return advertised
		.filter(level => level !== "off" && index(level) !== -1)
		.sort((left, right) => index(left) - index(right))[0];
}

/**
 * Billed increase one turn caused, from Vibe's cumulative session amount.
 *
 * A counter that went backwards belongs to a reset (a reloaded or replaced session), so
 * the current amount is that turn's own charge instead of a negative difference.
 */
function billedDelta(current: number | undefined, baseline: number | undefined): number | undefined {
	if (current === undefined) return undefined;
	if (baseline === undefined) return current > 0 ? current : undefined;
	const delta = current - baseline;
	if (delta > 0) return delta;
	return current > 0 && current < baseline ? current : undefined;
}

function selectValues(
	options: readonly SessionConfigOption[],
	id: string,
): { current: string; values: string[] } | undefined {
	const extracted = extractSelectOptions(options, id);
	return extracted ? { current: extracted.current, values: extracted.items.map(item => item.value) } : undefined;
}

const MAX_DIAGNOSTIC_ISSUES = 8;
const MAX_DIAGNOSTIC_SCHEMA = 8_192;

/** Explains rejected arguments with the failing paths and the tool's expected schema. */
function describeToolArguments(
	tool: McpToolDefinition,
	args: unknown,
	validation?: JsonSchemaValidationResult,
): string {
	const name = tool.name.slice(0, MAX_DIAGNOSTIC_TOOL_NAME);
	const schema = JSON.stringify(tool.inputSchema);
	const boundedSchema =
		schema.length > MAX_DIAGNOSTIC_SCHEMA ? `${schema.slice(0, MAX_DIAGNOSTIC_SCHEMA)}...` : schema;
	let problem: string;
	if (!isRecord(args)) problem = "expected an object";
	else {
		const result = validation ?? validateJsonSchemaValue(tool.inputSchema, args);
		if (result.success) problem = "arguments are valid";
		else {
			const shown = result.issues.slice(0, MAX_DIAGNOSTIC_ISSUES);
			const issues = shown
				.map(issue => `${issue.path.length === 0 ? "(root)" : issue.path.join(".")}: ${issue.message}`)
				.join("; ");
			const remaining = result.issues.length - shown.length;
			problem = remaining > 0 ? `${issues}; and ${remaining} more` : issues;
		}
	}
	return `Invalid arguments for tool ${name}: ${problem}. Expected schema: ${boundedSchema}`;
}

/** Whether a plan drives the conversation this host already holds, rather than one it must resume. */
function isLivePlan(plan: StepPlan): boolean {
	return plan.kind === "input" || plan.kind === "continue" || plan.kind === "late" || plan.kind === "cancelling";
}

function mapVibeError(error: unknown): Error {
	if (
		error instanceof RequestError &&
		/not logged in|unauthenticated|authentication required|missing api key|api key/i.test(error.message)
	) {
		return new Error("Mistral Vibe is not signed in. Set MISTRAL_API_KEY or sign in with the `vibe` CLI.");
	}
	return error instanceof Error ? error : new Error(String(error));
}

function scheduleTimer(delayMs: number, callback: () => void): VibeTimer {
	const timer = setTimeout(callback, delayMs);
	return { cancel: () => clearTimeout(timer) };
}

async function withTimeout<T>(operation: Promise<T>, ms: number, message: string, schedule: VibeScheduler): Promise<T> {
	const timeout = Promise.withResolvers<never>();
	const timer = schedule(ms, () => timeout.reject(new Error(message)));
	try {
		return await Promise.race([operation, timeout.promise]);
	} finally {
		timer.cancel();
	}
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === "object" && !Array.isArray(value);
}
