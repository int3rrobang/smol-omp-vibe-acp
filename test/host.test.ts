import { describe, expect, it, mock } from "bun:test";
import type { Api, Message, Model, Tool, ToolResultMessage } from "@oh-my-pi/pi-ai";
import type { SessionConfigOption, SessionNotification } from "@oh-my-pi/pi-utils/acp";
import type { McpToolOutput } from "../src/mcp-bridge.ts";
import type { VibeConnection, VibeScheduler, VibeTimer, VibeTransport, VibeTransportOptions } from "../src/host.ts";
import { transcriptDigest } from "../src/reconcile.ts";

class MockRequestError extends Error {}

class MockEventStream {
	readonly events: unknown[] = [];
	done = false;
	push(event: { type: string }): void {
		this.events.push(event);
		if (event.type === "done" || event.type === "error") this.done = true;
	}
}

mock.module("@oh-my-pi/pi-utils", () => ({
	$env: {},
	$which: () => undefined,
	isEnoent: (err: unknown) => Boolean(err && typeof err === "object" && (err as { code?: unknown }).code === "ENOENT"),
	logger: { debug: () => {}, warn: () => {}, error: () => {} },
	stableStringifyJson: (value: unknown) => JSON.stringify(value),
}));

mock.module("@oh-my-pi/pi-utils/acp", () => ({
	ClientSideConnection: class {},
	ndJsonStream: () => ({}),
	RequestError: MockRequestError,
}));

mock.module("@oh-my-pi/pi-ai/utils/schema", () => ({
	normalizeSchemaForMCP: (schema: unknown) => schema,
}));

mock.module("@oh-my-pi/pi-ai/utils/schema/json-schema-validator", () => ({
	validateJsonSchemaValue: () => ({ success: true, issues: [] }),
}));

mock.module("@oh-my-pi/pi-ai/utils/schema/wire", () => ({
	toolWireSchema: (tool: Tool) => tool.parameters,
}));

const { VibeAcpHost, buildVibeClient } = await import("../src/host.ts");
const { VibeStepWriter } = await import("../src/step-writer.ts");

function createManualClock(): {
	schedule: VibeScheduler;
	advance(ms: number): void;
	flushAll(): void;
} {
	let now = 0;
	const pending: Array<{ at: number; cb: () => void; cancelled: boolean }> = [];
	const schedule: VibeScheduler = (delayMs: number, callback: () => void): VibeTimer => {
		const entry = { at: now + delayMs, cb: callback, cancelled: false };
		pending.push(entry);
		return {
			cancel: () => {
				entry.cancelled = true;
			},
		};
	};
	const advance = (ms: number) => {
		now += ms;
		while (true) {
			pending.sort((a, b) => a.at - b.at);
			const next = pending.find(entry => !entry.cancelled && entry.at <= now);
			if (!next) break;
			next.cancelled = true;
			next.cb();
		}
	};
	const flushAll = () => {
		const active = pending.filter(entry => !entry.cancelled);
		if (active.length === 0) return;
		const maxAt = Math.max(...active.map(entry => entry.at));
		if (maxAt > now) advance(maxAt - now);
	};
	return { schedule, advance, flushAll };
}

const TEST_MODEL: Model<Api> = {
	id: "mistral-large-4-0",
	name: "Mistral Large 4",
	api: "vibe-acp-agent" as Api,
	provider: "vibe",
	baseUrl: "https://api.mistral.ai/v1",
	reasoning: true,
	input: ["text"],
	cost: { input: 1, output: 2, cacheRead: 0.5, cacheWrite: 0 },
	contextWindow: 1_000_000,
	maxTokens: 32_768,
};

const TEST_TOOLS: Tool[] = [
	{ name: "read", description: "Read", parameters: { type: "object", properties: { path: { type: "string" } } } as never },
	{ name: "grep", description: "Grep", parameters: { type: "object", properties: { q: { type: "string" } } } as never },
];

interface Harness {
	transportOpts: VibeTransportOptions[];
	connections: Array<{
		sessionId: string;
		setConfigCalls: Array<{ configId: string; value: string | boolean }>;
		promptCalls: Array<{ prompt: unknown[] }>;
		loadSessionCalls: Array<{ sessionId: string }>;
		cancelCalls: number;
		resolvePrompt(stopReason?: "end_turn" | "cancelled", usage?: Record<string, number>): void;
		rejectPrompt(err: Error): void;
		close(): void;
	}>;
	startTransport: (opts: VibeTransportOptions) => Promise<VibeTransport>;
}

function createHarness(options: {
	configOptions?: SessionConfigOption[];
	hangCancel?: boolean;
	loadSessionFails?: boolean;
	/** Keep the session's own model even when the host asks it to switch. */
	pinModel?: boolean;
} = {}): Harness {
	let seq = 0;
	const transportOpts: VibeTransportOptions[] = [];
	const connections: Harness["connections"] = [];

	const startTransport = async (opts: VibeTransportOptions): Promise<VibeTransport> => {
		transportOpts.push(opts);
		seq += 1;
		const sessionId = `sess-${seq}`;
		const exited = Promise.withResolvers<number>();
		const connController = new AbortController();
		let currentPrompt: PromiseWithResolvers<{ stopReason: string; usage?: unknown }> | undefined;
		const setConfigCalls: Array<{ configId: string; value: string | boolean }> = [];
		const promptCalls: Array<{ prompt: unknown[] }> = [];
		const loadSessionCalls: Array<{ sessionId: string }> = [];
		let cancelCalls = 0;

		const defaultConfig: SessionConfigOption[] = options.configOptions ?? [
			{
				id: "model",
				name: "Model",
				type: "select",
				currentValue: "mistral-large-4-0",
				options: [
					{ value: "mistral-large-4-0", name: "Mistral Large 4" },
					{ value: "mistral-medium-3.5", name: "Mistral Medium 3.5" },
				],
			},
			{
				id: "thinking",
				name: "Thinking",
				type: "select",
				currentValue: "medium",
				options: [
					{ value: "off", name: "Off" },
					{ value: "low", name: "Low" },
					{ value: "medium", name: "Medium" },
					{ value: "high", name: "High" },
				],
			},
		];

		let activeConfig = structuredClone(defaultConfig);

		const connection: VibeConnection = {
			signal: connController.signal,
			initialize: async () => ({ protocolVersion: 1 }),
			newSession: async () => ({ sessionId, configOptions: activeConfig }),
			loadSession: async params => {
				loadSessionCalls.push({ sessionId: params.sessionId });
				if (options.loadSessionFails) throw new Error("conversation is gone");
				return { configOptions: activeConfig };
			},
			setSessionConfigOption: async ({ configId, value }) => {
				setConfigCalls.push({ configId, value });
				const pinned = options.pinModel && configId === "model";
				if (!pinned) {
					activeConfig = activeConfig.map(opt =>
						opt.id === configId && opt.type === "select" ? { ...opt, currentValue: String(value) } : opt,
					);
				}
				return { configOptions: activeConfig };
			},
			prompt: async ({ prompt }) => {
				promptCalls.push({ prompt });
				currentPrompt = Promise.withResolvers();
				return currentPrompt.promise as never;
			},
			cancel: async () => {
				cancelCalls += 1;
				if (!options.hangCancel) {
					currentPrompt?.resolve({ stopReason: "cancelled" });
				}
			},
		};

		const close = () => {
			connController.abort();
			exited.resolve(0);
		};

		const handle = {
			sessionId,
			setConfigCalls,
			promptCalls,
			loadSessionCalls,
			get cancelCalls() {
				return cancelCalls;
			},
			resolvePrompt(stopReason: "end_turn" | "cancelled" = "end_turn", usage?: Record<string, number>) {
				currentPrompt?.resolve({ stopReason, ...(usage ? { usage } : {}) });
			},
			rejectPrompt(err: Error) {
				currentPrompt?.reject(err);
			},
			close,
		};
		connections.push(handle);

		return {
			connection,
			exited: exited.promise,
			close,
		};
	};

	return { transportOpts, connections, startTransport };
}

function makeWriter(model: Model<Api> = TEST_MODEL): {
	writer: InstanceType<typeof VibeStepWriter>;
	stream: MockEventStream;
} {
	const stream = new MockEventStream();
	const writer = new VibeStepWriter(model, stream as never);
	return { writer, stream };
}

describe("VibeAcpHost", () => {
	it("coalesces concurrent parallel tool calls into one step and resumes all of them together", async () => {
		const clock = createManualClock();
		const harness = createHarness();
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 20,
		});

		const userMsg: Message = { role: "user", content: "read both files", timestamp: 1 };
		const { writer: w1 } = makeWriter();
		const step1 = host.step(TEST_MODEL, { messages: [userMsg], tools: TEST_TOOLS }, { cwd: "/repo" }, w1);

		await Bun.sleep(0);
		const opts = harness.transportOpts[0]!;
		const call1 = opts.onCall("read", { path: "a.ts" });
		const call2 = opts.onCall("grep", { q: "foo" });

		clock.advance(20);
		await step1;

		const toolCalls = w1.output.content.filter(b => b.type === "toolCall");
		expect(w1.output.stopReason).toBe("toolUse");
		expect(toolCalls).toHaveLength(2);
		expect(toolCalls.map(c => c.name)).toEqual(["read", "grep"]);
		const freshPrompt = JSON.stringify(harness.connections[0]!.promptCalls[0]!.prompt);
		expect(freshPrompt).toContain("mcp_omp.read, mcp_omp.grep");
		expect(freshPrompt).toContain("Promise.all");

		const result1: ToolResultMessage = {
			role: "toolResult",
			toolCallId: toolCalls[0]!.id,
			toolName: "read",
			content: [{ type: "text", text: "contents of a.ts" }],
			isError: false,
			timestamp: 2,
		};
		const result2: ToolResultMessage = {
			role: "toolResult",
			toolCallId: toolCalls[1]!.id,
			toolName: "grep",
			content: [{ type: "text", text: "match in b.ts" }],
			isError: false,
			timestamp: 3,
		};

		const { writer: w2 } = makeWriter();
		const step2 = host.step(
			TEST_MODEL,
			{ messages: [userMsg, w1.output, result1, result2], tools: TEST_TOOLS },
			{ cwd: "/repo" },
			w2,
		);

		const [out1, out2] = await Promise.all([call1, call2]);
		expect(out1).toEqual({ content: [{ type: "text", text: "contents of a.ts" }] });
		expect(out2).toEqual({ content: [{ type: "text", text: "match in b.ts" }] });

		opts.onUpdate({
			sessionId: harness.connections[0]!.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Done." } },
		} as SessionNotification);
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 100, outputTokens: 50 });
		await step2;
		expect(w2.output.stopReason).toBe("stop");
		expect(w2.output.content).toEqual([{ type: "text", text: "Done." }]);
	});

	it("queues straggler parallel tool calls arriving after step flush without failing the session", async () => {
		const clock = createManualClock();
		const harness = createHarness();
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 20,
		});

		const userMsg: Message = { role: "user", content: "parallel straggler", timestamp: 1 };
		const { writer: w1 } = makeWriter();
		const step1 = host.step(TEST_MODEL, { messages: [userMsg], tools: TEST_TOOLS }, { cwd: "/repo" }, w1);
		await Bun.sleep(0);

		const opts = harness.transportOpts[0]!;
		const call1 = opts.onCall("read", { path: "a.ts" });
		clock.advance(20);
		await step1;

		// Second tool call arrives AFTER step 1 already flushed as toolUse
		const call2 = opts.onCall("grep", { q: "late" });
		const tc1 = w1.output.content.find(b => b.type === "toolCall")!;
		const res1: ToolResultMessage = {
			role: "toolResult",
			toolCallId: tc1.id,
			toolName: "read",
			content: [{ type: "text", text: "a-ok" }],
			isError: false,
			timestamp: 2,
		};

		const { writer: w2 } = makeWriter();
		const step2 = host.step(TEST_MODEL, { messages: [userMsg, w1.output, res1], tools: TEST_TOOLS }, { cwd: "/repo" }, w2);

		expect(await call1).toEqual({ content: [{ type: "text", text: "a-ok" }] });
		clock.advance(20);
		await step2;

		const tc2 = w2.output.content.find(b => b.type === "toolCall")!;
		expect(tc2.name).toBe("grep");
		expect(tc2.arguments).toEqual({ q: "late" });

		const res2: ToolResultMessage = {
			role: "toolResult",
			toolCallId: tc2.id,
			toolName: "grep",
			content: [{ type: "text", text: "grep-ok" }],
			isError: false,
			timestamp: 3,
		};
		const { writer: w3 } = makeWriter();
		const step3 = host.step(
			TEST_MODEL,
			{ messages: [userMsg, w1.output, res1, w2.output, res2], tools: TEST_TOOLS },
			{ cwd: "/repo" },
			w3,
		);
		expect(await call2).toEqual({ content: [{ type: "text", text: "grep-ok" }] });
		opts.onUpdate({
			sessionId: harness.connections[0]!.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "All done." } },
		} as SessionNotification);
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 10, outputTokens: 10 });
		await step3;
		expect(w3.output.stopReason).toBe("stop");
	});

	it("recovers cleanly when #abandonTurn times out cancelling a parked call before a fresh turn", async () => {
		const clock = createManualClock();
		const harness = createHarness({ hangCancel: true });
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 0,
			cancelTimeoutMs: 50,
		});

		const user1: Message = { role: "user", content: "first", timestamp: 1 };
		const { writer: w1 } = makeWriter();
		const step1 = host.step(TEST_MODEL, { messages: [user1], tools: TEST_TOOLS }, { cwd: "/repo" }, w1);
		await Bun.sleep(0);
		const parkedCall = harness.transportOpts[0]!.onCall("read", { path: "x.ts" });
		clock.advance(0);
		await step1;

		// New unrelated fresh transcript forces #abandonTurn while old agent hangs on cancel
		const user2: Message = { role: "user", content: "fresh replacement", timestamp: 2 };
		const { writer: w2 } = makeWriter();
		const step2 = host.step(TEST_MODEL, { messages: [user2], tools: TEST_TOOLS }, { cwd: "/repo" }, w2);
		await Bun.sleep(0);

		const cancelledNotice = await parkedCall;
		expect(cancelledNotice.isError).toBe(true);

		// Trigger cancelTimeoutMs so #abandonTurn hits catch -> #stopTransport(), then continues onto new transport
		clock.advance(50);
		await Bun.sleep(0);
		const conn2 = harness.connections[1]!;
		harness.transportOpts[1]!.onUpdate({
			sessionId: conn2.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Recovered." } },
		} as SessionNotification);
		conn2.resolvePrompt("end_turn", { inputTokens: 20, outputTokens: 5 });
		await step2;

		expect(w2.output.stopReason).toBe("stop");
		expect(w2.output.content).toEqual([{ type: "text", text: "Recovered." }]);
	});

	it("promotes cancelling parked calls to lateToolResultPrompt on the same session when drain completes", async () => {
		const clock = createManualClock();
		const harness = createHarness({ hangCancel: true });
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 0,
			holdLimitMs: 100,
			cancelTimeoutMs: 500,
		});

		const user1: Message = { role: "user", content: "run tool", timestamp: 1 };
		const { writer: w1 } = makeWriter();
		const step1 = host.step(TEST_MODEL, { messages: [user1], tools: TEST_TOOLS }, { cwd: "/repo" }, w1);
		await Bun.sleep(0);
		const call1 = harness.transportOpts[0]!.onCall("read", { path: "slow.ts" });
		clock.advance(0);
		await step1;

		// Exceed holdLimitMs -> parked enters "cancelling"
		clock.advance(100);
		const tc1 = w1.output.content.find(b => b.type === "toolCall")!;
		const res1: ToolResultMessage = {
			role: "toolResult",
			toolCallId: tc1.id,
			toolName: "read",
			content: [{ type: "text", text: "late output" }],
			isError: false,
			timestamp: 2,
		};

		const { writer: w2 } = makeWriter();
		const step2 = host.step(TEST_MODEL, { messages: [user1, w1.output, res1], tools: TEST_TOOLS }, { cwd: "/repo" }, w2);
		await Bun.sleep(0);

		// Old prompt finally acknowledges cancellation -> drain completes -> lateToolResultPrompt runs on same session
		harness.connections[0]!.resolvePrompt("cancelled");
		const notice: McpToolOutput = await call1;
		expect(notice.isError).toBe(true);
		await Bun.sleep(0);

		expect(harness.connections).toHaveLength(1);
		expect(harness.connections[0]!.promptCalls).toHaveLength(2);
		const secondPromptText = JSON.stringify(harness.connections[0]!.promptCalls[1]!.prompt);
		expect(secondPromptText).toContain("late output");

		harness.transportOpts[0]!.onUpdate({
			sessionId: harness.connections[0]!.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Handled late." } },
		} as SessionNotification);
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 10, outputTokens: 5 });
		await step2;
		expect(w2.output.stopReason).toBe("stop");
	});

	it("fails loudly on unadvertised model id, handles grouped options, resets thinking to off, and records usage/cost", async () => {
		const clock = createManualClock();
		const harness = createHarness({
			configOptions: [
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "mistral-large-4-0",
					options: [
						{
							group: "vibe",
							name: "Vibe",
							options: [{ value: "mistral-large-4-0", name: "Mistral Large 4" }],
						},
					] as unknown as Array<{ value: string; name: string }>,
				},
				{
					id: "thinking",
					name: "Thinking",
					type: "select",
					currentValue: "medium",
					options: [
						{ value: "off", name: "Off" },
						{ value: "high", name: "High" },
					],
				},
			],
		});
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 0,
		});

		// Unadvertised model fails explicitly
		const { writer: badWriter } = makeWriter();
		await expect(
			host.step(
				{ ...TEST_MODEL, id: "nonexistent-model" },
				{ messages: [{ role: "user", content: "hi", timestamp: 1 }], systemPrompt: "Be concise." as never },
				{ cwd: "/repo" },
				badWriter,
			),
		).rejects.toThrow(/does not advertise model "nonexistent-model"/);

		// Plain string systemPrompt + reasoning="high" -> then reasoning=undefined resets thinking to "off"
		const user1: Message = { role: "user", content: "hi", timestamp: 1 };
		const { writer: w1 } = makeWriter();
		const step1 = host.step(
			TEST_MODEL,
			{ messages: [user1], systemPrompt: "System string prompt" as never },
			{ cwd: "/repo", reasoning: "high" },
			w1,
		);
		await Bun.sleep(0);
		const conn = harness.connections[0]!;
		expect(harness.connections).toHaveLength(1);
		harness.transportOpts[0]!.onUpdate({
			sessionId: conn.sessionId,
			update: { sessionUpdate: "usage_update", size: 1000, used: 420 },
		} as SessionNotification);
		harness.transportOpts[0]!.onUpdate({
			sessionId: conn.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Hello" } },
		} as SessionNotification);
		conn.resolvePrompt("end_turn", { inputTokens: 1000, outputTokens: 500, cachedReadTokens: 200 });
		await step1;

		expect(w1.output.usage.contextTokens).toBe(420);
		expect(w1.output.usage.input).toBe(800);
		expect(w1.output.usage.cacheRead).toBe(200);
		expect(w1.output.usage.output).toBe(500);
		expect(w1.output.usage.totalTokens).toBe(1500);
		expect(w1.output.usage.cost.total).toBeCloseTo(0.0019, 8);

		const user2: Message = { role: "user", content: "no reasoning now", timestamp: 2 };
		const { writer: w2 } = makeWriter();
		const step2 = host.step(
			TEST_MODEL,
			{ messages: [user1, w1.output, user2], systemPrompt: "System string prompt" as never },
			{ cwd: "/repo", reasoning: undefined },
			w2,
		);
		await Bun.sleep(0);
		harness.transportOpts[0]!.onUpdate({
			sessionId: conn.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Plain" } },
		} as SessionNotification);
		conn.resolvePrompt("end_turn", { inputTokens: 100, outputTokens: 50 });
		await step2;

		expect(conn.setConfigCalls).toEqual([
			{ configId: "thinking", value: "high" },
			{ configId: "thinking", value: "off" },
		]);
	});

	it("slides the coalesce window on staggered calls up to maxCoalesceMs", async () => {
		const clock = createManualClock();
		const harness = createHarness();
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 150,
			maxCoalesceMs: 350,
		});

		const userMsg: Message = { role: "user", content: "staggered", timestamp: 1 };
		const { writer: w1 } = makeWriter();
		let step1Done = false;
		const step1 = host
			.step(TEST_MODEL, { messages: [userMsg], tools: TEST_TOOLS }, { cwd: "/repo" }, w1)
			.then(() => {
				step1Done = true;
			});
		await Bun.sleep(0);

		const opts = harness.transportOpts[0]!;
		const c1 = opts.onCall("read", { path: "1.ts" });
		clock.advance(100);
		expect(step1Done).toBe(false);

		const c2 = opts.onCall("read", { path: "2.ts" });
		// Advances past t=150 (original coalesce deadline) to t=200; sliding timer should not flush yet.
		clock.advance(100);
		await Bun.sleep(0);
		expect(step1Done).toBe(false);

		const c3 = opts.onCall("read", { path: "3.ts" });
		// Advances to t=250 (second call's coalesce deadline would have been 250); third call pushed it to 350.
		clock.advance(50);
		await Bun.sleep(0);
		expect(step1Done).toBe(false);

		// A fourth call at t=300 pushes flushTimer to 450, so maxCoalesceMs (350) caps the wait.
		clock.advance(50);
		const c4 = opts.onCall("read", { path: "4.ts" });
		clock.advance(49);
		await Bun.sleep(0);
		expect(step1Done).toBe(false);

		clock.advance(1);
		await step1;
		expect(step1Done).toBe(true);
		const toolCalls = w1.output.content.filter(b => b.type === "toolCall");
		expect(toolCalls).toHaveLength(4);
		expect(toolCalls.map(c => (c.arguments as { path: string }).path)).toEqual(["1.ts", "2.ts", "3.ts", "4.ts"]);

		const results: ToolResultMessage[] = toolCalls.map((tc, index) => ({
			role: "toolResult",
			toolCallId: tc.id,
			toolName: "read",
			content: [{ type: "text", text: `ok-${index}` }],
			isError: false,
			timestamp: 2 + index,
		}));
		const { writer: w2 } = makeWriter();
		const step2 = host.step(TEST_MODEL, { messages: [userMsg, w1.output, ...results], tools: TEST_TOOLS }, { cwd: "/repo" }, w2);
		await Promise.all([c1, c2, c3, c4]);
		opts.onUpdate({
			sessionId: harness.connections[0]!.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Done." } },
		} as SessionNotification);
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 20, outputTokens: 5 });
		await step2;
		expect(w2.output.stopReason).toBe("stop");
	});

	it("separates consecutive internal thinking blocks with paragraph breaks when Vibe tool_call updates intervene", async () => {
		const clock = createManualClock();
		const harness = createHarness();
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 0,
		});

		const userMsg: Message = { role: "user", content: "hi", timestamp: 1 };
		const { writer } = makeWriter();
		const step = host.step(TEST_MODEL, { messages: [userMsg] }, { cwd: "/repo" }, writer);
		await Bun.sleep(0);

		const opts = harness.transportOpts[0]!;
		const sessionId = harness.connections[0]!.sessionId;
		opts.onUpdate({
			sessionId,
			update: { sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "Turn one thought." } },
		} as SessionNotification);
		opts.onUpdate({
			sessionId,
			update: { sessionUpdate: "tool_call", toolCallId: "internal-1", title: "run_typescript" },
		} as SessionNotification);
		opts.onUpdate({
			sessionId,
			update: { sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "Turn two thought." } },
		} as SessionNotification);
		opts.onUpdate({
			sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Done." } },
		} as SessionNotification);
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 20, outputTokens: 10 });
		await step;

		const thinking = writer.output.content.find(block => block.type === "thinking");
		expect(thinking).toEqual({
			type: "thinking",
			thinking: "Turn one thought.\n\nTurn two thought.",
		});
	});

	it("maps a requested effort onto Vibe's nearest tier instead of dropping it", async () => {
		const clock = createManualClock();
		// DeepSeek V4.1 Flash and GLM 5.3 are two-tier lanes; omp offers six levels.
		const harness = createHarness({
			configOptions: [
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "deepseek-v4-1-flash-1017",
					options: [{ value: "deepseek-v4-1-flash-1017", name: "DeepSeek V4.1 Flash" }],
				},
				{
					id: "thinking",
					name: "Thinking",
					type: "select",
					currentValue: "off",
					options: [
						{ value: "off", name: "Off" },
						{ value: "high", name: "High" },
					],
				},
			],
		});
		const host = new VibeAcpHost({ startTransport: harness.startTransport, schedule: clock.schedule, coalesceMs: 0 });
		const flash: Model<Api> = { ...TEST_MODEL, id: "deepseek-v4-1-flash-1017" };
		const user: Message = { role: "user", content: "hi", timestamp: 1 };

		const { writer: w1 } = makeWriter(flash);
		const step1 = host.step(flash, { messages: [user] }, { cwd: "/repo", reasoning: "medium" }, w1);
		await Bun.sleep(0);
		const conn = harness.connections[0]!;
		harness.transportOpts[0]!.onUpdate({
			sessionId: conn.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "one" } },
		} as SessionNotification);
		conn.resolvePrompt("end_turn", { inputTokens: 10, outputTokens: 5 });
		await step1;

		const { writer: w2 } = makeWriter(flash);
		const step2 = host.step(flash, { messages: [user, w1.output] }, { cwd: "/repo", reasoning: "minimal" }, w2);
		await Bun.sleep(0);
		harness.transportOpts[0]!.onUpdate({
			sessionId: conn.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "two" } },
		} as SessionNotification);
		conn.resolvePrompt("end_turn", { inputTokens: 10, outputTokens: 5 });
		await step2;

		// Neither request is spelled by Vibe, and neither is dropped: both land on the only real tier.
		expect(conn.setConfigCalls).toEqual([{ configId: "thinking", value: "high" }]);
	});

	it("attributes and prices the step as the model Vibe reports when it refuses the switch", async () => {
		const clock = createManualClock();
		const harness = createHarness({
			pinModel: true,
			configOptions: [
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "deepseek-v4-1-flash-1017",
					options: [
						{ value: "mistral-large-4-0", name: "Mistral Large 4" },
						{ value: "deepseek-v4-1-flash-1017", name: "DeepSeek V4.1 Flash" },
					],
				},
			],
		});
		const host = new VibeAcpHost({
			startTransport: harness.startTransport,
			schedule: clock.schedule,
			coalesceMs: 0,
			ratesFor: id =>
				id === "deepseek-v4-1-flash-1017" ? { input: 0.3, output: 1.2, cacheRead: 0.006, cacheWrite: 0 } : undefined,
		});

		const { writer } = makeWriter();
		const step = host.step(
			TEST_MODEL,
			{ messages: [{ role: "user", content: "hi", timestamp: 1 }] },
			{ cwd: "/repo" },
			writer,
		);
		await Bun.sleep(0);
		const conn = harness.connections[0]!;
		harness.transportOpts[0]!.onUpdate({
			sessionId: conn.sessionId,
			update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "hi" } },
		} as SessionNotification);
		conn.resolvePrompt("end_turn", { inputTokens: 1_000_000, outputTokens: 0 });
		await step;

		// Requested row was mistral-large-4-0 (1.0/Mtok); the step ran DeepSeek's 0.3/Mtok.
		expect(writer.output.model).toBe("deepseek-v4-1-flash-1017");
		expect(writer.output.usage.cost.input).toBeCloseTo(0.3, 8);
		expect(writer.output.usage.cost.total).toBeCloseTo(0.3, 8);
	});

	it("bills each turn's increase in Vibe's reported cost when the lane has no rate card", async () => {
		const clock = createManualClock();
		const harness = createHarness({
			configOptions: [
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "mistral-vibe-cli-latest",
					options: [
						{ value: "mistral-large-4-0", name: "Mistral Large 4" },
						{ value: "mistral-vibe-cli-latest", name: "Mistral Vibe CLI" },
					],
				},
			],
		});
		const host = new VibeAcpHost({ startTransport: harness.startTransport, schedule: clock.schedule, coalesceMs: 0 });
		// A Vibe lane omp has no card for: without the billed amount it would report free usage.
		const uncarded: Model<Api> = {
			...TEST_MODEL,
			id: "mistral-vibe-cli-latest",
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
		};
		const user: Message = { role: "user", content: "hi", timestamp: 1 };
		const usageUpdate = (used: number, amount: number) =>
			({
				sessionId: harness.connections[0]!.sessionId,
				update: { sessionUpdate: "usage_update", size: 1000, used, cost: { amount, currency: "USD" } },
			}) as SessionNotification;
		const say = (text: string) =>
			({
				sessionId: harness.connections[0]!.sessionId,
				update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
			}) as SessionNotification;

		const { writer: w1 } = makeWriter(uncarded);
		const step1 = host.step(uncarded, { messages: [user] }, { cwd: "/repo" }, w1);
		await Bun.sleep(0);
		harness.transportOpts[0]!.onUpdate(usageUpdate(100, 0.25));
		harness.transportOpts[0]!.onUpdate(say("one"));
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 10, outputTokens: 5 });
		await step1;

		const { writer: w2 } = makeWriter(uncarded);
		const step2 = host.step(uncarded, { messages: [user, w1.output] }, { cwd: "/repo" }, w2);
		await Bun.sleep(0);
		// Cumulative session amount: only the increase belongs to this turn.
		harness.transportOpts[0]!.onUpdate(usageUpdate(200, 0.4));
		harness.transportOpts[0]!.onUpdate(say("two"));
		harness.connections[0]!.resolvePrompt("end_turn", { inputTokens: 10, outputTokens: 5 });
		await step2;

		expect(w1.output.usage.cost.total).toBeCloseTo(0.25, 8);
		expect(w2.output.usage.cost.total).toBeCloseTo(0.15, 8);
	});

	it("buildVibeClient rejects non-omp tools when tool metadata identifies them and allows bridged omp tools", () => {
		const client = buildVibeClient(() => {});
		const options = [
			{ optionId: "allow", kind: "allow_once" as const, name: "Allow" },
			{ optionId: "reject", kind: "reject_once" as const, name: "Reject" },
		];

		expect(
			client.requestPermission({
				sessionId: "s1",
				options,
				toolCall: { toolCallId: "t1", _meta: { toolName: "file_system.bash" } },
			} as never),
		).toEqual({ outcome: { outcome: "selected", optionId: "reject" } });

		for (const allowedName of ["omp_read", "mcp_omp.read", "mcp_omp_read", "mcp_omp2.read", "mcp_omp2_read"]) {
			expect(
				client.requestPermission({
					sessionId: "s1",
					options,
					toolCall: { toolCallId: "t2", _meta: { toolName: allowedName } },
				} as never),
			).toEqual({ outcome: { outcome: "selected", optionId: "allow" } });
		}
	});
});

	describe("resume after restart", () => {
		const zeroUsage = {
			input: 0,
			output: 0,
			cacheRead: 0,
			cacheWrite: 0,
			totalTokens: 0,
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
		};

		/** History whose last assistant step recorded `digest` for the prefix ending at it. */
		const history = (digest: string | undefined) => {
			const question: Message = { role: "user", content: "earlier question", timestamp: 1 };
			const answer = {
				role: "assistant" as const,
				content: [{ type: "text" as const, text: "earlier answer" }],
				api: TEST_MODEL.api,
				provider: TEST_MODEL.provider,
				model: TEST_MODEL.id,
				usage: zeroUsage,
				stopReason: "stop" as const,
				timestamp: 2,
			};
			const recorded = digest ?? transcriptDigest([question, answer]);
			return [
				question,
				{ ...answer, providerPayload: { type: "vibeAcp" as const, conversationId: "conv-earlier", digest: recorded } },
				{ role: "user" as const, content: "follow-up", timestamp: 3 },
			];
		};

		it("resumes the persisted conversation and sends only the tail when the digest matches", async () => {
			const clock = createManualClock();
			const harness = createHarness();
			const host = new VibeAcpHost({ startTransport: harness.startTransport, schedule: clock.schedule, coalesceMs: 20 });
			const { writer } = makeWriter();

			const step = host.step(TEST_MODEL, { messages: history(undefined), tools: TEST_TOOLS }, { cwd: "/repo" }, writer);
			await Bun.sleep(0);

			expect(harness.connections[0]!.loadSessionCalls).toEqual([{ sessionId: "conv-earlier" }]);
			const sent = JSON.stringify(harness.connections[0]!.promptCalls[0]!.prompt);
			// Vibe already holds the history: no replay, and the follow-up goes out on its own.
			expect(sent).toContain("follow-up");
			expect(sent).not.toContain("earlier question");
			expect(sent).not.toContain("conversation-checkpoint");

			const opts = harness.transportOpts[0]!;
			opts.onUpdate({
				sessionId: "conv-earlier",
				update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "resumed" } },
			} as SessionNotification);
			harness.connections[0]!.resolvePrompt("end_turn");
			await step;
			expect(writer.output.content).toEqual([{ type: "text", text: "resumed" }]);
			expect(writer.output.providerPayload).toMatchObject({ conversationId: "conv-earlier" });
		});

		it("replays the transcript when the recorded digest no longer matches", async () => {
			const clock = createManualClock();
			const harness = createHarness();
			const host = new VibeAcpHost({ startTransport: harness.startTransport, schedule: clock.schedule, coalesceMs: 20 });
			const { writer } = makeWriter();

			const step = host.step(TEST_MODEL, { messages: history("0".repeat(64)), tools: TEST_TOOLS }, { cwd: "/repo" }, writer);
			await Bun.sleep(0);

			expect(harness.connections[0]!.loadSessionCalls).toEqual([]);
			const sent = JSON.stringify(harness.connections[0]!.promptCalls[0]!.prompt);
			expect(sent).toContain("conversation-checkpoint");
			expect(sent).toContain("earlier question");

			harness.transportOpts[0]!.onUpdate({
				sessionId: harness.connections[0]!.sessionId,
				update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "replayed" } },
			} as SessionNotification);
			harness.connections[0]!.resolvePrompt("end_turn");
			await step;
		});

		it("replays into a fresh session when the conversation cannot be loaded", async () => {
			const clock = createManualClock();
			const harness = createHarness({ loadSessionFails: true });
			const host = new VibeAcpHost({ startTransport: harness.startTransport, schedule: clock.schedule, coalesceMs: 20 });
			const { writer } = makeWriter();

			const step = host.step(TEST_MODEL, { messages: history(undefined), tools: TEST_TOOLS }, { cwd: "/repo" }, writer);
			await Bun.sleep(0);

			// The load is attempted, then the same transport carries a replay into a new session.
			expect(harness.connections[0]!.loadSessionCalls).toEqual([{ sessionId: "conv-earlier" }]);
			expect(harness.connections).toHaveLength(1);
			const sent = JSON.stringify(harness.connections[0]!.promptCalls[0]!.prompt);
			expect(sent).toContain("conversation-checkpoint");
			expect(sent).toContain("earlier question");

			harness.transportOpts[0]!.onUpdate({
				sessionId: harness.connections[0]!.sessionId,
				update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "fallback" } },
			} as SessionNotification);
			harness.connections[0]!.resolvePrompt("end_turn");
			await step;
			// The replay session's digest is recorded, so the next call can resume it.
			expect(writer.output.providerPayload).toMatchObject({ conversationId: harness.connections[0]!.sessionId });
		});
	});

	describe("duplicate stream deliveries", () => {
		it("appends a re-delivered chunk once, and keeps a later genuine repeat", async () => {
			const clock = createManualClock();
			const harness = createHarness();
			const host = new VibeAcpHost({ startTransport: harness.startTransport, schedule: clock.schedule, coalesceMs: 20 });
			const { writer } = makeWriter();

			const step = host.step(TEST_MODEL, { messages: [{ role: "user", content: "hi", timestamp: 1 }], tools: TEST_TOOLS }, { cwd: "/repo" }, writer);
			await Bun.sleep(0);
			const opts = harness.transportOpts[0]!;
			const sessionId = harness.connections[0]!.sessionId;
			const chunk = (text: string) =>
				opts.onUpdate({
					sessionId,
					update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
				} as SessionNotification);

			// Two forwarders on one conversation deliver every chunk twice: the stored message
			// must read as one answer, not two (observed tripled answers in a live session).
			chunk("You're welcome");
			chunk("You're welcome");
			chunk(". Nothing else pending.");
			chunk(". Nothing else pending.");
			// Only an adjacent duplicate is a re-delivery: the same text after a different
			// chunk is the model repeating itself and stays.
			chunk(" You're welcome");

			harness.connections[0]!.resolvePrompt("end_turn");
			await step;

			expect(writer.output.content).toEqual([
				{ type: "text", text: "You're welcome. Nothing else pending. You're welcome" },
			]);
		});
	});

