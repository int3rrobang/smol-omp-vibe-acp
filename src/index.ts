/**
 * omp extension: Mistral Vibe (`vibe-acp`) as a first-class provider on stock
 * oh-my-pi.
 *
 * The provider speaks ACP to a `vibe-acp` subprocess instead of HTTP, so it
 * registers its own custom API id ("vibe-acp-agent") — built-in API names are
 * reserved by `registerCustomApi`. omp's tools reach Vibe through an
 * authenticated loopback MCP bridge, so tool calls park the ACP turn and
 * resume on the next stream call. Authentication is Vibe's own.
 */
import type { Api, Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import * as AIError from "@oh-my-pi/pi-ai/error";
import { AssistantMessageEventStream } from "@oh-my-pi/pi-ai/utils/event-stream";
import type { ExtensionAPI, ProviderModelConfig } from "@oh-my-pi/pi-coding-agent";
import { defaultVibeDaemonPool } from "./daemon.ts";
import { VibeAcpHost } from "./host.ts";
import { loadDiscoveredModels, saveDiscoveredModelsCache } from "./profile.ts";
import { timing } from "./timing.ts";
import { VibeStepWriter } from "./step-writer.ts";
import { isVibeAcpPayload } from "./types.ts";

/** Provider id shown in model selectors: `vibe/<model>`. */
const PROVIDER = "vibe";
/** Custom API id; `"vibe-acp"` itself is a reserved built-in API name. */
const API = "vibe-acp-agent" as Api;
/** Vibe's HTTP base URL, unused by the ACP transport but required by the config. */
const BASE_URL = "https://api.mistral.ai/v1";
/** Marks the provider available without forcing a key: the transport ignores it unless set. */
const API_KEY_ENV = "MISTRAL_API_KEY";
const IDLE_MS = 5 * 60_000;

interface RetainedHost {
	host: VibeAcpHost;
	idle?: NodeJS.Timeout;
}

/** One ACP session per omp session id (or unkeyed conversation), retired once idle. */
const sessions = new Map<string, RetainedHost>();

/** Roster registered with omp; also the price book for the model Vibe reports as active. */
let discoveredModels: ProviderModelConfig[] | undefined;

/** Streams one assistant step while retaining Vibe's ACP session across steps. */
function streamVibe(
	model: Model<Api>,
	context: Context,
	options: SimpleStreamOptions = {},
): AssistantMessageEventStream {
	const stream = new AssistantMessageEventStream();
	const writer = new VibeStepWriter(model, stream);
	void runStep(model, context, options, writer).catch(async error => {
		writer.fail(
			await AIError.finalize(error, {
				api: model.api,
				provider: model.provider,
				model: model.id,
				signal: options.signal,
			}),
		);
	});
	return stream;
}

async function runStep(
	model: Model<Api>,
	context: Context,
	options: SimpleStreamOptions,
	writer: VibeStepWriter,
): Promise<void> {
	options.signal?.throwIfAborted();
	// Vibe signs in with its own credentials (keyring, ~/.vibe/.env, or MISTRAL_API_KEY);
	// forward a resolved key only when it isn't the config env-var placeholder itself.
	const stepOptions = {
		cwd: options.cwd,
		reasoning: options.reasoning,
		signal: options.signal,
		apiKey: resolveApiKey(options.apiKey),
	};
	const key = resolveSessionKey(context, options.sessionId);
	const retained = sessions.get(key);
	clearTimeout(retained?.idle);
	const host =
		retained?.host ??
		new VibeAcpHost({
			onSessionCreated: configOptions => {
				void saveDiscoveredModelsCache(configOptions);
			},
			// Vibe decides which model runs, so its roster — not the requested row — prices the step.
			ratesFor: modelId => discoveredModels?.find(model => model.id === modelId)?.cost,
		});
	const entry = retained ?? { host };
	sessions.set(key, entry);
	try {
		await host.step(model, context, stepOptions, writer);
	} finally {
		// Unkeyed callers find a parked turn on follow-up steps via the recorded conversationId.
		if (!options.sessionId && host.hasPendingTurn && host.conversationId) {
			const convKey = `${PROVIDER}:conv:${host.conversationId}`;
			if (key !== convKey && sessions.get(key) === entry) sessions.delete(key);
			sessions.set(convKey, entry);
			retireWhenIdle(convKey, entry);
		} else if (host.hasPendingTurn || options.sessionId) {
			retireWhenIdle(key, entry);
		} else {
			if (sessions.get(key) === entry) sessions.delete(key);
			await host.dispose();
		}
	}
}

function resolveSessionKey(context: Context, sessionId: string | undefined): string {
	if (sessionId) return `${PROVIDER}:session:${sessionId}`;
	const latest = context.messages.findLast(message => message.role === "assistant");
	const payload =
		latest?.role === "assistant" ? (latest as { providerPayload?: unknown }).providerPayload : undefined;
	if (isVibeAcpPayload(payload)) {
		const convKey = `${PROVIDER}:conv:${payload.conversationId}`;
		if (sessions.has(convKey)) return convKey;
	}
	return `${PROVIDER}:ephemeral:${crypto.randomUUID()}`;
}

function retireWhenIdle(key: string, entry: RetainedHost): void {
	clearTimeout(entry.idle);
	entry.idle = setTimeout(() => {
		if (sessions.get(key) !== entry) return;
		if (entry.host.hasPendingTurn) {
			retireWhenIdle(key, entry);
			return;
		}
		entry.host.close();
		sessions.delete(key);
	}, IDLE_MS);
	entry.idle.unref?.();
}

function resolveApiKey(explicit?: string): string | undefined {
	return explicit && explicit !== API_KEY_ENV ? explicit : process.env[API_KEY_ENV];
}

/** Extension entry point: discovers Vibe models, registers `vibe`, and cleans up on shutdown. */
export default async function vibeAcpExtension(pi: ExtensionAPI): Promise<void> {
	const models = await loadDiscoveredModels({ api: API });
	discoveredModels = models;
	pi.registerProvider(PROVIDER, {
		api: API,
		baseUrl: BASE_URL,
		apiKey: API_KEY_ENV,
		models,
		streamSimple: streamVibe,
	});
	pi.on("session_start", (_event, ctx) => {
		// A subagent session leases a session on the parent's already-running process,
		// so prewarming here would only boot a process nobody asked for.
		const subagent = ctx.agent?.kind === "sub";
		const wanted = ctx.model?.provider === PROVIDER && !subagent;
		timing("vibe prewarm: session_start", { provider: ctx.model?.provider, subagent, wanted });
		if (wanted) {
			defaultVibeDaemonPool.prewarm(resolveApiKey());
		}
	});
	pi.on("before_subagent_spawn", (event, ctx) => {
		if (
			ctx.model?.provider === PROVIDER ||
			event.patterns.some(pattern => pattern.startsWith(`${PROVIDER}/`))
		) {
			defaultVibeDaemonPool.prewarm(resolveApiKey());
		}
	});
	pi.on("agent_end", (_event, ctx) => {
		if (ctx.agent?.kind !== "sub" && ctx.model?.provider === PROVIDER) {
			defaultVibeDaemonPool.prewarm(resolveApiKey(), 1);
		}
	});
	pi.on("session_shutdown", async (_event, ctx) => {
		if (ctx.agent?.kind === "sub") {
			const sid = ctx.sessionManager?.getSessionId?.();
			if (!sid) return;
			const key = `${PROVIDER}:session:${sid}`;
			const entry = sessions.get(key);
			if (!entry) return;
			sessions.delete(key);
			clearTimeout(entry.idle);
			await entry.host.dispose();
			return;
		}
		const active = [...sessions.values()];
		sessions.clear();
		for (const entry of active) clearTimeout(entry.idle);
		await Promise.allSettled(active.map(entry => entry.host.dispose()));
		await defaultVibeDaemonPool.shutdownAll();
	});
}
