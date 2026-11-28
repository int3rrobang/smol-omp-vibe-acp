/**
 * Warm `vibe-acp` process pool with one live session per process.
 *
 * A cold `vibe-acp` start costs ~6-10 s: the bundle loads a ~67 MB native harness
 * and builds its orchestrator before answering `initialize`. A warmed process is
 * therefore recycled rather than re-booted, so subagents and one-shot calls skip
 * that cost.
 *
 * One process serves one live session by default. Vibe's MCP support cannot do
 * better than that: the catalog of MCP servers is a single slot on the shared
 * Harness host, not per session. `UnifiedHarnessSessionBackendHost.configure_mcp`
 * stores it with the promise that it is "the MCP catalog every session opened
 * from now on resolves" (`harness/runtimes/python/python/mistralai_vibe_local_harness/
 * vibe/_host.py`, `self._mcp_catalog`), and `_initialize_integrations` hands that
 * same host slot to `session.reconfigure_mcp`. ACP's per-session `mcp_servers`
 * (`vibe/acp/agent.py` → `SessionOptions.mcp_servers` → `_session_config_overrides`
 * in `vibe/app_server/_runtime.py`) only reach the slot when that session's start
 * publishes its catalog through `_publish_mcp_catalog`
 * (`vibe/app_server/_unified_harness_backend_adapter.py`), so a second session in
 * the process initializes from the first session's catalog: it sees the first
 * lease's tool group and its tool calls dispatch to the first lease's bridge
 * (verified live — an `omp2` session called `mcp_omp.bash` and it ran on lease 1).
 *
 * Sharing is still supported for callers that opt in, and a shared process gives
 * each lease its own MCP server *name* (`omp`, `omp2`, …) as well as its own
 * bridge. Vibe's source registry is per process and `_server_fingerprint` hashes
 * name/transport/url: two bridges under one name bump that source's
 * authorization-descriptor revision, which withdraws the routes the live session
 * already discovered — its next call fails `mcp_authorization_required` and every
 * later call `mcp_unknown_route` (observed live: a title-fork on the same process
 * bricked a running turn). Unique names keep every source its own entry, so no
 * lease can invalidate another's tools even though tools still route to whichever
 * catalog the host published first.
 */
import { $env, $which, logger } from "@oh-my-pi/pi-utils";
import {
	type Client,
	ClientSideConnection,
	type InitializeResponse,
	ndJsonStream,
	type SessionNotification,
} from "@oh-my-pi/pi-utils/acp";
import { McpBridge, type McpToolDefinition, type McpToolOutput } from "./mcp-bridge.ts";
import { ensureManagedVibeHome, expandHome } from "./profile.ts";
import { timing } from "./timing.ts";

const DAEMON_INIT_TIMEOUT_MS = 60_000;
const DAEMON_IDLE_MS = 10 * 60_000;
/**
 * Concurrent sessions per process. One by default: Vibe resolves MCP servers
 * from a host-wide catalog, so a second session in the same process inherits the
 * first one's tool groups and routes its calls to the first one's bridge (see the
 * module comment). Boot is still paid once per process — it is just never shared
 * by two live sessions, which is the only configuration Vibe actually supports.
 * Raise it only for a workload that tolerates one shared tool catalog.
 */
const DEFAULT_MAX_LEASES_PER_PROCESS = 1;
const DEFAULT_MAX_WARM_PROCESSES = 4;
const GRACEFUL_SHUTDOWN_MS = 1_500;
const MAX_STDERR_TAIL = 4_096;
const OMP_MCP_SERVER = "omp";

/**
 * One throwaway tool for the priming session. Registering *an* MCP server is what the
 * first real session would otherwise pay ~1.1 s for; the catalogue itself is free.
 */
const PRIMING_TOOLS: readonly McpToolDefinition[] = [
	{ name: "omp_prime", description: "Reserved for host warm-up.", inputSchema: { type: "object", properties: {} } },
];

/** ACP operations required by the host; injectable without module or environment mutation. */
export type VibeConnection = Pick<
	ClientSideConnection,
	"initialize" | "newSession" | "setSessionConfigOption" | "prompt" | "cancel" | "signal"
> & {
	/** Release a session the transcript no longer matches; absence only leaves it to the agent. */
	closeSession?(params: { sessionId: string }): Promise<unknown>;
	/** Resume a persisted conversation; absence forces a full transcript replay. */
	loadSession?(params: {
		sessionId: string;
		cwd: string;
		mcpServers: VibeMcpServer[];
	}): Promise<{ configOptions?: SessionConfigOption[] | null } | undefined | null>;
};

/** An MCP server handed to the agent session; the host owns its lifetime. */
export interface VibeMcpServer {
	type: "http";
	name: string;
	url: string;
	headers: Array<{ name: string; value: string }>;
}

/** Owned session lease resources. `close` releases the lease; a clean process returns to the warm pool. */
export interface VibeTransport {
	connection: VibeConnection;
	exited: Promise<number>;
	close(): void;
	/** Optional graceful teardown invoked by `dispose()` before releasing the lease. */
	shutdown?(): Promise<void>;
	/** Tools exposed to the agent, normally backed by {@link McpBridge}. */
	mcpServer?: VibeMcpServer;
	/** Optional recent stderr diagnostic tail captured from the process. */
	stderrTail?(): string;
}

/** Arguments for acquiring a session lease or starting an isolated test transport. */
export interface VibeTransportOptions {
	cwd: string;
	apiKey?: string;
	signal: AbortSignal;
	tools: readonly McpToolDefinition[];
	onCall(name: string, args: unknown): Promise<McpToolOutput>;
	onUpdate(notification: SessionNotification): void;
}

/** Underlying ACP subprocess. */
export interface VibeDaemonProcess {
	connection: VibeConnection;
	exited: Promise<number>;
	stderrTail?(): string;
	close(): void;
	shutdown?(): Promise<void>;
}

/** Bridge instance seam for daemon pool unit tests. */
export interface VibeBridgeHandle {
	url: string;
	token: string;
	close(): void;
}

type SpawnProcess = (options: {
	apiKey?: string;
	onUpdate: (notification: SessionNotification) => void;
}) => Promise<VibeDaemonProcess>;

type CreateBridge = (
	tools: readonly McpToolDefinition[],
	onCall: (name: string, args: unknown) => Promise<McpToolOutput>,
) => VibeBridgeHandle;

/** Injectable seams for deterministic daemon pool tests. */
export interface VibeDaemonPoolOptions {
	idleMs?: number;
	initTimeoutMs?: number;
	/**
	 * Concurrent leases one process serves before the pool boots another.
	 *
	 * Defaults to 1 because Vibe's MCP catalog is host-wide: a second lease in the
	 * process is configured from the catalog the first one published, so it sees
	 * that lease's tool groups and dispatches into its bridge. Raising this trades
	 * correct tool routing for fewer boots; each lease still gets a distinct MCP
	 * server name so no lease can revoke another's routes. See
	 * {@link VibeDaemonPool}.
	 */
	maxLeasesPerProcess?: number;
	/** Ceiling for {@link VibeDaemonPool.prewarm}. */
	maxWarmProcesses?: number;
	spawnProcess?: SpawnProcess;
	createBridge?: CreateBridge;
}

interface LeaseHandle {
	/** This lease's notification sink; sessions are told apart by `notification.sessionId`. */
	onUpdate(notification: SessionNotification): void;
	onDaemonDied(code: number): void;
}

interface LeaseHooks {
	/** Called exactly once when the lease ends; `reusable` means the lease left the process clean. */
	onRelease(reusable: boolean): void;
}

class VibeDaemon {
	readonly #idleMs: number;
	readonly #initTimeoutMs: number;
	readonly #createBridge: CreateBridge;
	readonly #onDead: () => void;
	#proc: VibeDaemonProcess | undefined;
	#initResponse: InitializeResponse | undefined;
	/** Live leases sharing this process; one active session each, one bridge each. */
	readonly #leases = new Set<LeaseHandle>();
	/** Leases still waiting for the boot; counted so eviction cannot race a caller. */
	#waiting = 0;
	#idleTimer: NodeJS.Timeout | undefined;
	#shutdownPromise: Promise<void> | undefined;
	/** A cancelled or failed lease makes the process unfit for reuse once it drains. */
	#tainted = false;
	/** Priming keeps one idle session open so the first real `newSession` is the cheap kind. */
	readonly #primeHarness: boolean;
	#primedSession: string | undefined;
	/** Stub bridge the priming session is registered against; closed with it at shutdown. */
	#primeBridge: VibeBridgeHandle | undefined;
	/** Server names handed out in this process; each lease needs its own MCP source entry. */
	#serverSeq = 1;
	/** Conversations this process already resumed; a second load would leak an event forwarder. */
	readonly #loadedConversations = new Set<string>();
	#ready = false;
	#dead = false;
	readonly ready: Promise<void>;

	constructor(
		apiKey: string | undefined,
		options: {
			idleMs: number;
			initTimeoutMs: number;
			spawnProcess: SpawnProcess;
			createBridge: CreateBridge;
			primeHarness?: boolean;
			onDead: () => void;
		},
	) {
		this.#idleMs = options.idleMs;
		this.#initTimeoutMs = options.initTimeoutMs;
		this.#createBridge = options.createBridge;
		this.#primeHarness = options.primeHarness ?? false;
		this.#onDead = options.onDead;
		this.ready = this.#start(apiKey, options.spawnProcess);
		// Standby daemons are not awaited; suppress unhandled rejection if boot fails.
		this.ready.catch(() => undefined);
	}

	get closed(): boolean {
		return this.#dead;
	}

	get isReady(): boolean {
		return this.#ready && !this.#dead;
	}

	/** Whether a new lease may be handed to this process. */
	get servesLeases(): boolean {
		return !this.#dead && !this.#tainted;
	}

	/** Leases using the process, including callers still waiting on its boot. */
	get use(): number {
		return this.#leases.size + this.#waiting;
	}

	get tainted(): boolean {
		return this.#tainted;
	}

	/** Mark the process unfit for reuse; it is recycled once its last lease drains. */
	markTainted(): void {
		this.#tainted = true;
	}

	/** Start the idle-eviction countdown for a process with no lease. */
	armIdleTimer(): void {
		this.cancelIdleTimer();
		if (this.#dead) return;
		this.#idleTimer = setTimeout(() => {
			if (this.use > 0) return;
			void this.shutdown();
		}, this.#idleMs);
		this.#idleTimer.unref?.();
	}

	cancelIdleTimer(): void {
		if (!this.#idleTimer) return;
		clearTimeout(this.#idleTimer);
		this.#idleTimer = undefined;
	}

	async lease(options: VibeTransportOptions, hooks: LeaseHooks): Promise<VibeTransport> {
		this.#waiting += 1;
		this.cancelIdleTimer();
		try {
			await awaitReady(this.ready, options.signal);
		} catch (error) {
			// An aborted caller must not cost the next caller the warm boot.
			this.#waiting -= 1;
			hooks.onRelease(!this.#dead);
			throw error;
		}
		if (this.#dead || !this.#proc || !this.#initResponse) {
			this.#waiting -= 1;
			hooks.onRelease(false);
			throw new Error("Mistral Vibe daemon is unavailable");
		}
		const proc = this.#proc;
		const initResponse = this.#initResponse;
		const serverName = this.#nextServerName();
		const bridge = this.#createBridge(options.tools, options.onCall);
		const leaseController = new AbortController();
		const leaseExited = Promise.withResolvers<number>();
		const ownedSessions = new Set<string>();
		let leaseClosed = false;
		let released = false;
		let tainted = false;
		let inFlightPrompts = 0;

		const isReusable = () => !tainted && inFlightPrompts === 0 && !this.#dead;
		const finish = (reusable: boolean) => {
			if (released) return;
			released = true;
			this.#leases.delete(handle);
			hooks.onRelease(reusable && !this.#dead);
		};

		const close = () => {
			if (leaseClosed) return;
			leaseClosed = true;
			options.signal.removeEventListener("abort", onAbort);
			bridge.close();
			leaseController.abort();
			leaseExited.resolve(0);
			const ids = [...ownedSessions];
			ownedSessions.clear();
			const reusable = isReusable();
			if (ids.length === 0) {
				finish(reusable);
				return;
			}
			const closeSession = proc.connection.closeSession;
			if (reusable && closeSession) {
				// Keep the process out of the idle pool until Vibe has dropped the sessions.
				void Promise.all(ids.map(sessionId => closeSession.call(proc.connection, { sessionId }))).then(
					() => finish(true),
					() => finish(false),
				);
				return;
			}
			for (const sessionId of ids) {
				void closeSession?.call(proc.connection, { sessionId }).catch(() => undefined);
			}
			finish(false);
		};
		const onAbort = () => {
			tainted = true;
			close();
		};

		const shutdown = async () => {
			if (leaseClosed) return;
			const ids = [...ownedSessions];
			ownedSessions.clear();
			if (ids.length > 0) {
				const closeSession = proc.connection.closeSession;
				if (!closeSession) {
					tainted = true;
				} else {
					await Promise.all(
						ids.map(sessionId =>
							closeSession.call(proc.connection, { sessionId }).catch(() => {
								tainted = true;
							}),
						),
					);
				}
			}
			close();
		};

		const handle: LeaseHandle = {
			onUpdate: options.onUpdate,
			onDaemonDied: (code: number) => {
				if (leaseClosed) {
					finish(false);
					return;
				}
				leaseClosed = true;
				options.signal.removeEventListener("abort", onAbort);
				bridge.close();
				ownedSessions.clear();
				leaseController.abort();
				leaseExited.resolve(code);
				finish(false);
			},
		};
		this.#leases.add(handle);
		this.#waiting -= 1;
		options.signal.addEventListener("abort", onAbort, { once: true });

		const connection: VibeConnection = {
			signal: leaseController.signal,
			initialize: async () => initResponse,
			newSession: async params => {
				const response = await proc.connection.newSession(params);
				if (leaseClosed || this.#dead) {
					void proc.connection.closeSession?.({ sessionId: response.sessionId }).catch(() => undefined);
					throw new Error("Mistral Vibe session closed");
				}
				ownedSessions.add(response.sessionId);
				return response;
			},
			setSessionConfigOption: params => proc.connection.setSessionConfigOption(params),
			prompt: async params => {
				inFlightPrompts += 1;
				try {
					return await proc.connection.prompt(params);
				} finally {
					inFlightPrompts -= 1;
				}
			},
			cancel: params => {
				tainted = true;
				return proc.connection.cancel(params);
			},
			...(proc.connection.loadSession
				? {
						loadSession: async params => {
							// Vibe's `_create_session` installs the new `AcpSession` and spawns its
							// event forwarder without stopping the previous one for the same id, so a
							// repeat load leaves both forwarding every `session/update`. Its
							// `_text_delta` then re-emits whole chunks per forwarder and a reader
							// appends each copy — the observed doubled/tripled answers. One load per
							// process keeps one forwarder per conversation; the caller replays the
							// transcript instead when this refuses.
							if (this.#loadedConversations.has(params.sessionId)) {
								throw new Error(
									`Mistral Vibe conversation ${params.sessionId} was already resumed in this process`,
								);
							}
							const response = await proc.connection.loadSession!(params);
							if (leaseClosed || this.#dead) throw new Error("Mistral Vibe session closed");
							this.#loadedConversations.add(params.sessionId);
							// The loaded conversation is this lease's to release like any other.
							ownedSessions.add(params.sessionId);
							return response;
						},
					}
				: {}),
			...(proc.connection.closeSession
				? {
						closeSession: async params => {
							ownedSessions.delete(params.sessionId);
							try {
								return await proc.connection.closeSession!(params);
							} catch (error) {
								tainted = true;
								throw error;
							}
						},
					}
				: {}),
		};

		return {
			connection,
			exited: leaseExited.promise,
			close,
			shutdown,
			mcpServer: {
				type: "http",
				name: serverName,
				url: bridge.url,
				headers: [{ name: "Authorization", value: `Bearer ${bridge.token}` }],
			},
			stderrTail: proc.stderrTail,
		};
	}

	/** Terminate the process; idempotent. */
	shutdown(): Promise<void> {
		this.#shutdownPromise ??= this.#doShutdown();
		return this.#shutdownPromise;
	}

	async #doShutdown(): Promise<void> {
		this.cancelIdleTimer();
		const proc = this.#proc;
		const primed = this.#primedSession;
		const primeBridge = this.#primeBridge;
		this.#primedSession = undefined;
		this.#primeBridge = undefined;
		this.#markDead(0, { deferProcessClose: true });
		if (!proc) {
			primeBridge?.close();
			return;
		}
		try {
			if (primed) {
				await withDaemonTimeout(
					proc.connection.closeSession?.({ sessionId: primed }) ?? Promise.resolve(undefined),
					GRACEFUL_SHUTDOWN_MS,
					"Mistral Vibe priming session did not close",
				).catch(() => undefined);
			}
			primeBridge?.close();
			if (proc.shutdown) {
				await withDaemonTimeout(proc.shutdown(), GRACEFUL_SHUTDOWN_MS, "Mistral Vibe shutdown timed out").catch(
					() => undefined,
				);
			}
		} finally {
			proc.close();
		}
	}

	async #start(apiKey: string | undefined, spawnProcess: SpawnProcess): Promise<void> {
		const started = performance.now();
		let proc: VibeDaemonProcess;
		try {
			proc = await spawnProcess({
				apiKey,
				onUpdate: notification => {
					// Every lease sees every frame; each host keeps only its own session's.
					for (const lease of this.#leases) lease.onUpdate(notification);
				},
			});
		} catch (error) {
			this.#markDead(1);
			throw error;
		}
		if (this.#dead) {
			proc.close();
			throw new Error("Mistral Vibe daemon was shut down");
		}
		this.#proc = proc;
		void proc.exited.then(
			code => this.#markDead(code),
			() => this.#markDead(1),
		);
		proc.connection.signal.addEventListener("abort", () => this.#markDead(1), { once: true });
		try {
			this.#initResponse = await withDaemonTimeout(
				proc.connection.initialize({
					protocolVersion: 1,
					clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
					clientInfo: { name: "omp", title: "omp host", version: "1" },
				}),
				this.#initTimeoutMs,
				"Mistral Vibe setup timed out",
			);
		} catch (error) {
			this.#markDead(1);
			throw error;
		}
		if (this.#dead) {
			throw new Error("Mistral Vibe daemon was shut down");
		}
		this.#ready = true;
		timing("vibe-acp daemon ready", { ms: Math.round(performance.now() - started) });
		if (this.#primeHarness) void this.#prime();
	}

	/**
	 * Prime the harness by opening one throwaway session and leaving it open.
	 *
	 * The first ACP session on a process builds the harness (~2.3 s); a session opened
	 * while another is live costs ~0.6 s. Closing the priming session releases that
	 * state again, so it stays open for the process's lifetime and is closed only at
	 * shutdown. It carries no MCP servers and receives no lease traffic. Best effort:
	 * a failed prime only forgoes the saving.
	 */
	async #prime(): Promise<void> {
		const proc = this.#proc;
		// A caller already blocked on this process gets its session first: priming now would
		// only add a throwaway session competing for the same harness.
		if (!proc || this.use > 0) return;
		const started = performance.now();
		// The expensive first session is the first one that registers an MCP server (~1.6 s vs
		// ~0.5 s once the MCP path is warm), so the stub bridge matters more than the session.
		const bridge = this.#createBridge(PRIMING_TOOLS, async () => ({ content: [] }));
		try {
			const session = await this.#primeSessionFor(proc, bridge);
			this.#primedSession = session;
			this.#primeBridge = bridge;
			timing("vibe-acp harness primed", { ms: Math.round(performance.now() - started) });
		} catch {
			// Priming is an optimization; a real turn still works from a cold harness.
			bridge.close();
		}
	}

	/**
	 * Next unused MCP server name for this process (`omp`, then `omp2`, …).
	 *
	 * Defence in depth for a shared process: with the default one lease per process
	 * nothing ever asks for a second name, but when `maxLeasesPerProcess` is raised
	 * (or a priming session is already registered) a repeat of one name makes Vibe
	 * bump that source's descriptor revision and withdraw a live session's routes.
	 */
	#nextServerName(): string {
		const index = this.#serverSeq;
		this.#serverSeq += 1;
		return index === 1 ? OMP_MCP_SERVER : `${OMP_MCP_SERVER}${index}`;
	}

	async #primeSessionFor(proc: VibeDaemonProcess, bridge: VibeBridgeHandle): Promise<string> {
		const response = await proc.connection.newSession({
			cwd: process.cwd(),
			mcpServers: [
				{
					type: "http",
					name: this.#nextServerName(),
					url: bridge.url,
					headers: [{ name: "Authorization", value: `Bearer ${bridge.token}` }],
				},
			],
		});
		return response.sessionId;
	}

	#markDead(code: number, options: { deferProcessClose?: boolean } = {}): void {
		if (this.#dead) return;
		this.#dead = true;
		this.cancelIdleTimer();
		const leases = [...this.#leases];
		this.#leases.clear();
		this.#onDead();
		for (const lease of leases) lease.onDaemonDied(code);
		if (!options.deferProcessClose) {
			this.#proc?.close();
		}
	}
}

interface PoolSlot {
	/** Every live process for this key; a process serves many sessions at once. */
	daemons: VibeDaemon[];
}

/**
 * Pool of warm `vibe-acp` processes keyed by resolved API key.
 *
 * Boot (~6-10 s) is paid once per process instead of once per session: a lease
 * that reuses a warm process only costs `newSession` (~0.6 s in a primed process).
 * A process serves one live session at a time by default, because Vibe's MCP
 * catalog is host-wide (`_host.py` `configure_mcp`) and a second session would be
 * initialized from the first one's tool catalog — see the module comment.
 * `maxLeasesPerProcess` opts into sharing anyway; each lease then gets its own
 * bridge *and* its own MCP server name, so no lease can withdraw another's routes.
 * A process is only recycled once every lease using it has drained.
 */
export class VibeDaemonPool {
	readonly #slots = new Map<string, PoolSlot>();
	readonly #idleMs: number;
	readonly #initTimeoutMs: number;
	readonly #maxLeases: number;
	readonly #maxWarmProcesses: number;
	readonly #spawnProcess: SpawnProcess;
	readonly #createBridge: CreateBridge;

	constructor(options: VibeDaemonPoolOptions = {}) {
		this.#idleMs = options.idleMs ?? DAEMON_IDLE_MS;
		this.#initTimeoutMs = options.initTimeoutMs ?? DAEMON_INIT_TIMEOUT_MS;
		this.#maxLeases = options.maxLeasesPerProcess ?? DEFAULT_MAX_LEASES_PER_PROCESS;
		this.#maxWarmProcesses = options.maxWarmProcesses ?? DEFAULT_MAX_WARM_PROCESSES;
		this.#spawnProcess = options.spawnProcess ?? spawnVibeDaemonProcess;
		this.#createBridge = options.createBridge ?? ((tools, onCall) => new McpBridge(tools, onCall));
	}

	/** Lease a session on a process that can take one, booting a new process only when none can. */
	acquire(options: VibeTransportOptions): Promise<VibeTransport> {
		options.signal.throwIfAborted();
		const key = options.apiKey ?? "";
		const slot = this.#slot(key);
		slot.daemons = slot.daemons.filter(daemon => !daemon.closed);
		const usable = slot.daemons.filter(daemon => daemon.servesLeases && daemon.use < this.#maxLeases);
		let daemon = usable.find(candidate => candidate.isReady) ?? usable[0];
		if (!daemon) {
			timing("vibe-acp pool miss: cold boot", { processes: slot.daemons.length });
			daemon = this.#spawn(key, options.apiKey);
			slot.daemons.push(daemon);
		} else {
			timing("vibe-acp shared process", { use: daemon.use, ready: daemon.isReady });
		}
		daemon.cancelIdleTimer();
		return daemon.lease(options, { onRelease: reusable => this.#release(key, daemon, reusable) });
	}

	/**
	 * Keep `count` processes booting/ready so later sessions skip the cold startup.
	 *
	 * These are primed (one throwaway session) because nothing is waiting on them yet;
	 * a process booted for a caller that is already blocked skips priming and goes
	 * straight to that caller's session.
	 */
	prewarm(apiKey?: string, count = 1): void {
		const key = apiKey ?? "";
		const slot = this.#slot(key);
		slot.daemons = slot.daemons.filter(daemon => !daemon.closed);
		const target = Math.min(count, this.#maxWarmProcesses);
		if (slot.daemons.length < target) timing("vibe-acp prewarm", { processes: slot.daemons.length, target });
		while (slot.daemons.length < target) {
			const daemon = this.#spawn(key, apiKey, true);
			slot.daemons.push(daemon);
			daemon.armIdleTimer();
		}
	}

	/** Gracefully shut down every pooled process on extension teardown. */
	async shutdownAll(): Promise<void> {
		const all: VibeDaemon[] = [];
		for (const slot of this.#slots.values()) all.push(...slot.daemons);
		this.#slots.clear();
		await Promise.allSettled(all.map(daemon => daemon.shutdown()));
	}

	#slot(key: string): PoolSlot {
		let slot = this.#slots.get(key);
		if (!slot) {
			slot = { daemons: [] };
			this.#slots.set(key, slot);
		}
		return slot;
	}

	#spawn(key: string, apiKey: string | undefined, priming = false): VibeDaemon {
		const daemon: VibeDaemon = new VibeDaemon(apiKey, {
			idleMs: this.#idleMs,
			initTimeoutMs: this.#initTimeoutMs,
			spawnProcess: this.#spawnProcess,
			createBridge: this.#createBridge,
			primeHarness: priming,
			onDead: () => {
				const slot = this.#slots.get(key);
				if (!slot) return;
				slot.daemons = slot.daemons.filter(candidate => candidate !== daemon);
			},
		});
		return daemon;
	}

	/**
	 * One lease drained: recycle the process when it is unfit or has no other user.
	 *
	 * A lease that ends uncleanly (cancel, prompt still in flight) only condemns the
	 * process once it fully drains — its own sessions are closed either way, and the
	 * lanes still running on it are independent sessions that must not be punished
	 * for someone else's abort.
	 */
	#release(key: string, daemon: VibeDaemon, reusable: boolean): void {
		if (daemon.use > 0) return;
		if (!reusable) daemon.markTainted();
		const slot = this.#slots.get(key);
		if (daemon.closed || daemon.tainted) {
			if (slot) slot.daemons = slot.daemons.filter(candidate => candidate !== daemon);
			timing("vibe-acp release: shutting down", { reusable, tainted: daemon.tainted });
			void daemon.shutdown();
			return;
		}
		timing("vibe-acp release: idle", { processes: slot?.daemons.length ?? 0 });
		daemon.armIdleTimer();
	}
}

/** Shared default pool used by {@link VibeAcpHost} and extension pre-warming hooks. */
export const defaultVibeDaemonPool = new VibeDaemonPool();

/** Resolve the user's installed ACP entrypoint; a provider never installs one silently. */
export function resolveVibeAcpBinary(): string {
	const override = $env.VIBE_ACP_PATH;
	if (override) return expandHome(override);
	const found = $which("vibe-acp");
	if (!found) {
		throw new Error("Mistral Vibe's vibe-acp was not found on PATH. Install Mistral Vibe or set VIBE_ACP_PATH.");
	}
	return found;
}

/**
 * Client handlers for a `vibe-acp` connection. omp exposes its tools through
 * the MCP bridge (`omp_*`) and blocks Vibe's built-in tools in the managed
 * profile; as defense in depth, reject any permission request whose metadata
 * names a non-omp tool.
 */
export function buildVibeClient(onUpdate: (notification: SessionNotification) => void): Client {
	return {
		requestPermission: params => {
			const toolName = readPermissionToolName(params.toolCall);
			if (toolName !== undefined && !isBridgedToolName(toolName)) {
				const rejectOption =
					params.options.find(candidate => candidate.kind === "reject_once") ??
					params.options.find(candidate => candidate.kind === "reject_always");
				return rejectOption
					? { outcome: { outcome: "selected", optionId: rejectOption.optionId } }
					: { outcome: { outcome: "cancelled" } };
			}
			const option =
				params.options.find(candidate => candidate.kind === "allow_once") ??
				params.options.find(candidate => candidate.kind === "allow_always");
			return option
				? { outcome: { outcome: "selected", optionId: option.optionId } }
				: { outcome: { outcome: "cancelled" } };
		},
		sessionUpdate: onUpdate,
	};
}

async function spawnVibeDaemonProcess(options: {
	apiKey?: string;
	onUpdate: (notification: SessionNotification) => void;
}): Promise<VibeDaemonProcess> {
	const binary = resolveVibeAcpBinary();
	const vibeHome = await ensureManagedVibeHome();
	const child = Bun.spawn([binary], {
		cwd: process.cwd(),
		stdin: "pipe",
		stdout: "pipe",
		stderr: "pipe",
		env: childEnv(options.apiKey, vibeHome),
	});

	let stderrBuffer = "";
	void drainStderr(child.stderr, chunk => {
		stderrBuffer = (stderrBuffer + chunk).slice(-MAX_STDERR_TAIL);
		logger.debug("vibe-acp stderr", { chunk });
	});

	let closed = false;
	const close = () => {
		if (closed) return;
		closed = true;
		child.kill("SIGKILL");
	};
	const shutdown = async () => {
		if (closed) return;
		try {
			await child.stdin.end();
		} catch {
			// Ignore broken pipe during teardown.
		}
		try {
			child.kill("SIGTERM");
		} catch {
			// Ignore if already exited.
		}
		const timer = Promise.withResolvers<void>();
		const handle = setTimeout(timer.resolve, GRACEFUL_SHUTDOWN_MS);
		try {
			await Promise.race([child.exited.then(() => undefined, () => undefined), timer.promise]);
		} finally {
			clearTimeout(handle);
		}
		close();
	};

	try {
		const input = new WritableStream<Uint8Array>({
			write: async chunk => {
				child.stdin.write(chunk);
				await child.stdin.flush();
			},
			close: async () => {
				await child.stdin.end();
			},
		});
		const connection = new ClientSideConnection(
			() => buildVibeClient(options.onUpdate),
			ndJsonStream(input, child.stdout),
		);
		return {
			connection,
			exited: child.exited,
			close,
			shutdown,
			stderrTail: () => stderrBuffer,
		};
	} catch (error) {
		close();
		throw error;
	}
}

async function awaitReady(ready: Promise<void>, signal: AbortSignal): Promise<void> {
	signal.throwIfAborted();
	const aborted = Promise.withResolvers<never>();
	const onAbort = () => aborted.reject(new Error("Request was aborted"));
	signal.addEventListener("abort", onAbort, { once: true });
	try {
		await Promise.race([ready, aborted.promise]);
	} finally {
		signal.removeEventListener("abort", onAbort);
	}
}

async function withDaemonTimeout<T>(operation: Promise<T>, ms: number, message: string): Promise<T> {
	const timeout = Promise.withResolvers<never>();
	const handle = setTimeout(() => timeout.reject(new Error(message)), ms);
	try {
		return await Promise.race([operation, timeout.promise]);
	} finally {
		clearTimeout(handle);
	}
}

/**
 * Whether a Vibe tool name belongs to a bridge this extension registered.
 *
 * Each lease gets its own server name (`omp`, `omp2`, …), so the test is a prefix
 * on the shared base rather than an exact match; a name from any other MCP server
 * still falls through to rejection.
 */
function isBridgedToolName(name: string): boolean {
	const group = `mcp_${OMP_MCP_SERVER}`;
	const candidate = name.toLowerCase();
	return (
		name.startsWith(`${OMP_MCP_SERVER}_`) ||
		candidate.startsWith(`${group}.`) ||
		candidate.startsWith(`${group}_`) ||
		// `mcp_omp2.read` / `mcp_omp2_read` for the second lease in a process.
		/^mcp_omp\d+[._]/.test(candidate)
	);
}

function readPermissionToolName(toolCall: unknown): string | undefined {
	if (!isRecord(toolCall)) return undefined;
	const meta = isRecord(toolCall._meta) ? toolCall._meta : undefined;
	const candidate = meta?.toolName ?? meta?.tool_name ?? toolCall.toolName ?? toolCall.tool_name;
	return typeof candidate === "string" && candidate.length > 0 ? candidate : undefined;
}

async function drainStderr(stream: ReadableStream<Uint8Array>, onChunk: (text: string) => void): Promise<void> {
	const reader = stream.getReader();
	const decoder = new TextDecoder();
	try {
		while (true) {
			const { value, done } = await reader.read();
			if (done) break;
			if (value && value.byteLength > 0) {
				const text = decoder.decode(value, { stream: true });
				if (text) onChunk(text);
			}
		}
		const tail = decoder.decode();
		if (tail) onChunk(tail);
	} catch {
		// Stream closed on kill.
	} finally {
		reader.releaseLock();
	}
}

function childEnv(apiKey: string | undefined, vibeHome: string): Record<string, string | undefined> {
	const env: Record<string, string | undefined> = { ...Bun.env };
	if (apiKey) env.MISTRAL_API_KEY = apiKey;
	env.VIBE_HOME = vibeHome;
	return env;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === "object" && !Array.isArray(value);
}
