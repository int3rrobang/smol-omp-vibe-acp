import { describe, expect, it, mock } from "bun:test";
import type { SessionNotification } from "@oh-my-pi/pi-utils/acp";

mock.module("@oh-my-pi/pi-utils", () => ({
	$env: {},
	$which: () => undefined,
	isEnoent: (err: unknown) => Boolean(err && typeof err === "object" && (err as { code?: unknown }).code === "ENOENT"),
	logger: { debug: () => {}, warn: () => {}, error: () => {} },
	stableStringifyJson: (value: unknown) => JSON.stringify(value),
}));

class MockRequestError extends Error {}

mock.module("@oh-my-pi/pi-utils/acp", () => ({
	ClientSideConnection: class {},
	ndJsonStream: () => ({}),
	RequestError: MockRequestError,
}));

const { VibeDaemonPool } = await import("../src/daemon.ts");

interface FakeSpawn {
	initCount: number;
	closedSessions: string[];
	loadSessionCalls: Array<{ sessionId: string }>;
	killed: boolean;
	holdPrompt?: PromiseWithResolvers<void>;
	emitUpdate(notification: SessionNotification): void;
	crash(code?: number): void;
}

function createFake() {
	const spawns: FakeSpawn[] = [];

	const spawnProcess = async (options: { apiKey?: string; onUpdate: (notification: SessionNotification) => void }) => {
		const controller = new AbortController();
		const exited = Promise.withResolvers<number>();
		let sessionSeq = 0;
		const record: FakeSpawn = {
			initCount: 0,
			closedSessions: [],
			loadSessionCalls: [],
			killed: false,
			emitUpdate: notification => options.onUpdate(notification),
			crash: (code = 1) => {
				exited.resolve(code);
				queueMicrotask(() => controller.abort());
			},
		};
		spawns.push(record);
		const index = spawns.length;
		return {
			connection: {
				signal: controller.signal,
				initialize: async () => {
					record.initCount += 1;
					return { protocolVersion: 1 };
				},
				newSession: async () => {
					sessionSeq += 1;
					return { sessionId: `sess-${index}-${sessionSeq}`, configOptions: [] };
				},
				setSessionConfigOption: async () => ({ configOptions: [] }),
				prompt: async () => {
					if (record.holdPrompt) await record.holdPrompt.promise;
					return { stopReason: "end_turn" as const };
				},
				cancel: async () => undefined,
				loadSession: async (params: { sessionId: string }) => {
					record.loadSessionCalls.push({ sessionId: params.sessionId });
					return { configOptions: [] };
				},
				closeSession: async ({ sessionId }: { sessionId: string }) => {
					record.closedSessions.push(sessionId);
				},
			},
			exited: exited.promise,
			stderrTail: () => "stderr-tail",
			close: () => {
				record.killed = true;
				controller.abort();
				exited.resolve(0);
			},
		};
	};

	const bridges: Array<{ closed: boolean; token: string; url: string }> = [];
	const createBridge = () => {
		const bridge = {
			url: `http://127.0.0.1:${40000 + bridges.length}/mcp`,
			token: `tok-${bridges.length}`,
			closed: false,
			close: () => {
				bridge.closed = true;
			},
		};
		bridges.push(bridge);
		return bridge;
	};

	return { spawns, bridges, spawnProcess, createBridge };
}

function leaseOptions(onUpdate: (n: SessionNotification) => void = () => {}, signal = new AbortController().signal) {
	return {
		cwd: "/repo",
		signal,
		tools: [],
		onCall: async () => ({ content: [] }),
		onUpdate,
	};
}

function chunk(sessionId: string, text: string): SessionNotification {
	return {
		sessionId,
		update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
	} as SessionNotification;
}

describe("VibeDaemonPool", () => {
	it("gives each lease in an opted-in shared process its own MCP server name", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({
			spawnProcess: fake.spawnProcess,
			createBridge: fake.createBridge,
			maxLeasesPerProcess: 2,
		});
		const updates1: string[] = [];
		const updates2: string[] = [];
		const [lease1, lease2] = await Promise.all([
			pool.acquire(leaseOptions(n => updates1.push(n.sessionId))),
			pool.acquire(leaseOptions(n => updates2.push(n.sessionId))),
		]);
		// One boot serves both lanes, and Vibe fingerprints a source on name+url: distinct
		// names keep each lease its own entry, so neither can withdraw the other's routes.
		expect(fake.spawns).toHaveLength(1);
		expect(fake.bridges).toHaveLength(2);
		expect(lease1.mcpServer?.url).not.toBe(lease2.mcpServer?.url);
		expect(lease1.mcpServer?.name).toBe("omp");
		expect(lease2.mcpServer?.name).toBe("omp2");

		const s1 = await lease1.connection.newSession({ cwd: "/repo", mcpServers: [] });
		const s2 = await lease2.connection.newSession({ cwd: "/repo", mcpServers: [] });
		fake.spawns[0]!.emitUpdate(chunk(s1.sessionId, "one"));
		fake.spawns[0]!.emitUpdate(chunk(s2.sessionId, "two"));
		// Every lease sees every frame; a lane keeps only its own session's traffic.
		expect(updates1).toEqual([s1.sessionId, s2.sessionId]);
		expect(updates2).toEqual([s1.sessionId, s2.sessionId]);
		await pool.shutdownAll();
	});

	it("boots one process per concurrent lease by default", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		// Vibe resolves MCP servers from a host-wide catalog, so a second live session in
		// one process would inherit the first session's tool groups: lanes get their own.
		await Promise.all([pool.acquire(leaseOptions()), pool.acquire(leaseOptions())]);
		expect(fake.spawns).toHaveLength(2);
		await pool.shutdownAll();
	});

	it("resumes a conversation once per process so Vibe cannot leak a second event forwarder", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({
			spawnProcess: fake.spawnProcess,
			createBridge: fake.createBridge,
			maxLeasesPerProcess: 2,
		});
		const [lease1, lease2] = await Promise.all([pool.acquire(leaseOptions()), pool.acquire(leaseOptions())]);

		await lease1.connection.loadSession?.({ sessionId: "conv-shared" });
		// A second load keeps Vibe's first AcpSession forwarding the same session, so every
		// `session/update` would reach the client twice; the process refuses instead.
		await expect(lease2.connection.loadSession?.({ sessionId: "conv-shared" })).rejects.toThrow(/already resumed/);
		// Another conversation in the same process is still a first load.
		await lease2.connection.loadSession?.({ sessionId: "conv-other" });
		expect(fake.spawns[0]!.loadSessionCalls).toEqual([{ sessionId: "conv-shared" }, { sessionId: "conv-other" }]);

		await pool.shutdownAll();
		// A new process owns fresh forwarders, so the conversation is loadable again.
		const next = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		const lease3 = await next.acquire(leaseOptions());
		await lease3.connection.loadSession?.({ sessionId: "conv-shared" });
		expect(fake.spawns[1]!.loadSessionCalls).toEqual([{ sessionId: "conv-shared" }]);
		await next.shutdownAll();
	});

	it("keeps a shared process alive while other leases still use it", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({
			spawnProcess: fake.spawnProcess,
			createBridge: fake.createBridge,
			maxLeasesPerProcess: 2,
		});
		const lease1 = await pool.acquire(leaseOptions());
		const lease2 = await pool.acquire(leaseOptions());
		const s2 = await lease2.connection.newSession({ cwd: "/repo", mcpServers: [] });
		await lease1.shutdown?.();
		await Bun.sleep(0);
		// Lane 1 leaving must not take the process away from lane 2.
		expect(fake.spawns[0]!.killed).toBe(false);
		expect(lease2.connection.signal.aborted).toBe(false);
		expect(fake.bridges[0]!.closed).toBe(true);

		await lease2.shutdown?.();
		expect(fake.spawns[0]!.closedSessions).toEqual([s2.sessionId]);
		await pool.shutdownAll();
	});

	it("reuses a clean warm process for the next lease without a second initialize", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		const lease1 = await pool.acquire(leaseOptions());
		const s1 = await lease1.connection.newSession({ cwd: "/repo", mcpServers: [] });
		await lease1.shutdown?.();
		expect(fake.spawns[0]!.closedSessions).toEqual([s1.sessionId]);
		expect(fake.spawns[0]!.killed).toBe(false);
		expect(fake.bridges[0]!.closed).toBe(true);

		const lease2 = await pool.acquire(leaseOptions());
		expect(fake.spawns).toHaveLength(1);
		expect(fake.spawns[0]!.initCount).toBe(1);
		expect(lease2.mcpServer?.url).not.toBe(lease1.mcpServer?.url);
		expect(lease2.connection.signal.aborted).toBe(false);
		await pool.shutdownAll();
	});

	it("prewarm standby survives an aborted caller and serves the next one", async () => {
		const fake = createFake();
		const gate = Promise.withResolvers<void>();
		const pool = new VibeDaemonPool({
			spawnProcess: async opts => {
				await gate.promise;
				return fake.spawnProcess(opts);
			},
			createBridge: fake.createBridge,
		});
		pool.prewarm(undefined, 1);
		const ac = new AbortController();
		const p1 = pool.acquire(leaseOptions(() => {}, ac.signal));
		ac.abort();
		await expect(p1).rejects.toThrow(/aborted/i);

		gate.resolve();
		const lease2 = await pool.acquire(leaseOptions());
		expect(fake.spawns).toHaveLength(1);
		expect(fake.spawns[0]!.killed).toBe(false);
		expect(lease2.connection.signal.aborted).toBe(false);
		await pool.shutdownAll();
	});

	it("discards a process whose lease ended with a prompt in flight", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		const lease1 = await pool.acquire(leaseOptions());
		const s1 = await lease1.connection.newSession({ cwd: "/repo", mcpServers: [] });
		fake.spawns[0]!.holdPrompt = Promise.withResolvers<void>();
		void lease1.connection.prompt({ sessionId: s1.sessionId, prompt: [] }).catch(() => undefined);
		lease1.close();
		await Bun.sleep(0);
		expect(fake.spawns[0]!.killed).toBe(true);

		await pool.acquire(leaseOptions());
		expect(fake.spawns).toHaveLength(2);
		await pool.shutdownAll();
	});

	it("propagates a daemon crash to the active lease and respawns on next acquire", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		const lease1 = await pool.acquire(leaseOptions());
		fake.spawns[0]!.crash(137);
		expect(await lease1.exited).toBe(137);
		expect(lease1.connection.signal.aborted).toBe(true);
		expect(fake.bridges[0]!.closed).toBe(true);

		const lease2 = await pool.acquire(leaseOptions());
		expect(fake.spawns).toHaveLength(2);
		expect(lease2.connection.signal.aborted).toBe(false);
		await pool.shutdownAll();
	});

	it("does not condemn a shared process when one lane aborts while another still runs", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({
			spawnProcess: fake.spawnProcess,
			createBridge: fake.createBridge,
			maxLeasesPerProcess: 2,
		});
		const lease1 = await pool.acquire(leaseOptions());
		const lease2 = await pool.acquire(leaseOptions());
		const s1 = await lease1.connection.newSession({ cwd: "/repo", mcpServers: [] });
		await lease2.connection.newSession({ cwd: "/repo", mcpServers: [] });

		// Lane 1 is cancelled (e.g. an aux call omp gave up on) while lane 2 keeps running.
		await lease1.connection.cancel({ sessionId: s1.sessionId });
		lease1.close();
		await Bun.sleep(0);
		expect(fake.spawns[0]!.killed).toBe(false);
		expect(lease2.connection.signal.aborted).toBe(false);

		// Lane 2 drains cleanly, so the process stays warm for the next caller.
		await lease2.shutdown?.();
		await Bun.sleep(0);
		const lease3 = await pool.acquire(leaseOptions());
		expect(fake.spawns).toHaveLength(1);
		expect(fake.spawns[0]!.initCount).toBe(1);
		expect(lease3.mcpServer?.url).not.toBe(lease1.mcpServer?.url);
		await pool.shutdownAll();
	});

	it("primes a prewarmed process with a session it keeps open, and never primes for a waiting caller", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		pool.prewarm(undefined, 1);
		await Bun.sleep(10);
		// The priming session stays open: closing it would release the harness it just built.
		expect(fake.spawns[0]!.closedSessions).toEqual([]);

		const lease = await pool.acquire(leaseOptions());
		const session = await lease.connection.newSession({ cwd: "/repo", mcpServers: [] });
		expect(session.sessionId).toBe("sess-1-2");
		await pool.shutdownAll();
		// Shutdown releases the priming session rather than leaving it to the killed process.
		expect(fake.spawns[0]!.closedSessions).toEqual(["sess-1-1"]);

		// On demand: booting for this caller, so a throwaway session would only add work.
		const onDemand = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		const direct = await onDemand.acquire(leaseOptions());
		const directSession = await direct.connection.newSession({ cwd: "/repo", mcpServers: [] });
		expect(directSession.sessionId).toBe("sess-2-1");
		await onDemand.shutdownAll();
	});

	it("keeps a drained process warm for the next lease, and shutdownAll kills everything", async () => {
		const fake = createFake();
		const pool = new VibeDaemonPool({ spawnProcess: fake.spawnProcess, createBridge: fake.createBridge });
		const lease1 = await pool.acquire(leaseOptions());
		await lease1.shutdown?.();
		await Bun.sleep(0);
		// A lane that drained cleanly leaves the process warm for whoever is next.
		expect(fake.spawns.filter(spawn => spawn.killed)).toHaveLength(0);

		const boots = fake.spawns.length;
		const lease3 = await pool.acquire(leaseOptions());
		expect(fake.spawns).toHaveLength(boots);
		expect(fake.spawns[0]!.initCount).toBe(1);
		await lease3.shutdown?.();

		await pool.shutdownAll();
		expect(fake.spawns.every(spawn => spawn.killed)).toBe(true);
	});
});
