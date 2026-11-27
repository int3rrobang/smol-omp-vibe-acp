/**
 * Managed Vibe profile isolation and cached model autodiscovery.
 *
 * When `VIBE_ACP_HOME` is not explicitly set, the extension synthesizes a
 * dedicated `VIBE_HOME` overlay (`~/.omp/vibe-acp-home`) that inherits the
 * user's models, providers, and `.env` from `~/.vibe` while forcing
 * `enabled_tools = ["mcp_omp*.*", "omp_*"]` and disabling Vibe's own built-in
 * prompt/connectors/background checks so Vibe goes straight to omp's tools.
 */
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import type { Api, Effort } from "@oh-my-pi/pi-ai";
import type { ProviderModelConfig } from "@oh-my-pi/pi-coding-agent";
import { isEnoent, logger } from "@oh-my-pi/pi-utils";
import type { SessionConfigOption } from "@oh-my-pi/pi-utils/acp";

const DEFAULT_EFFORTS: readonly Effort[] = ["low", "medium", "high"];
const DEFAULT_FALLBACK_IDS = ["mistral-large-4-0", "mistral-medium-latest"] as const;

interface KnownModelSpec {
	name: string;
	reasoning: boolean;
	efforts?: readonly Effort[];
	defaultLevel?: Effort;
	requiresEffort?: boolean;
	input: ("text" | "image")[];
	cost: { input: number; output: number; cacheRead: number; cacheWrite: number };
	contextWindow: number;
	maxTokens: number;
}

const KNOWN_VIBE_MODELS: Readonly<Record<string, KnownModelSpec>> = {
	"mistral-medium-latest": {
		name: "Mistral Medium 3.5",
		reasoning: true,
		efforts: ["high"],
		defaultLevel: "high",
		requiresEffort: false,
		input: ["text", "image"],
		cost: { input: 0.4, output: 2, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 262_144,
		maxTokens: 32_768,
	},
	"mistral-medium-3.5": {
		name: "Mistral Medium 3.5",
		reasoning: true,
		efforts: ["high"],
		defaultLevel: "high",
		requiresEffort: false,
		input: ["text", "image"],
		cost: { input: 0.4, output: 2, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 262_144,
		maxTokens: 32_768,
	},
	"mistral-large-4-0": {
		name: "Mistral Large 4",
		reasoning: true,
		efforts: DEFAULT_EFFORTS,
		defaultLevel: "medium",
		requiresEffort: true,
		input: ["text", "image"],
		cost: { input: 0.68, output: 2.09, cacheRead: 0.07, cacheWrite: 0 },
		contextWindow: 1_000_000,
		maxTokens: 32_768,
	},
	"mistral-large-latest": {
		name: "Mistral Large",
		reasoning: true,
		efforts: DEFAULT_EFFORTS,
		defaultLevel: "medium",
		input: ["text", "image"],
		cost: { input: 0.68, output: 2.09, cacheRead: 0.07, cacheWrite: 0 },
		contextWindow: 262_144,
		maxTokens: 32_768,
	},
	"mistral-vibe-cli-latest": {
		name: "Mistral Vibe CLI",
		reasoning: true,
		efforts: DEFAULT_EFFORTS,
		defaultLevel: "medium",
		input: ["text", "image"],
		cost: { input: 0.4, output: 2, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 262_144,
		maxTokens: 32_768,
	},
	// Mistral-hosted third-party SKUs. Vibe reports their ladders over ACP; these cards supply
	// the API-equivalent estimate, priced at each vendor's own list rates (the `zai` and
	// `deepseek` provider cards in @oh-my-pi/pi-catalog's KDL rules) because Mistral publishes no
	// separate per-token price for the hosted lanes.
	"zai-glm-5-3": {
		name: "GLM 5.3 (Mistral Hosted)",
		reasoning: true,
		efforts: ["high"],
		defaultLevel: "high",
		requiresEffort: false,
		input: ["text"],
		cost: { input: 1.4, output: 4.4, cacheRead: 0.26, cacheWrite: 0 },
		contextWindow: 1_000_000,
		maxTokens: 131_072,
	},
	"zai-glm-5-3-flash": {
		name: "GLM 5.3 Flash (Mistral Hosted)",
		reasoning: true,
		efforts: ["low", "high", "max"],
		defaultLevel: "max",
		requiresEffort: true,
		input: ["text", "image"],
		cost: { input: 0.15, output: 0.5, cacheRead: 0.03, cacheWrite: 0 },
		contextWindow: 1_000_000,
		maxTokens: 131_072,
	},
	"deepseek-v4-1-flash-1017": {
		name: "DeepSeek V4.1 Flash (Mistral Hosted)",
		reasoning: true,
		efforts: ["low", "high", "max"],
		defaultLevel: "high",
		requiresEffort: false,
		input: ["text", "image"],
		cost: { input: 0.3, output: 1.2, cacheRead: 0.006, cacheWrite: 0 },
		contextWindow: 1_000_000,
		maxTokens: 384_000,
	},
	"devstral-2": {
		name: "Devstral 2",
		reasoning: false,
		input: ["text"],
		cost: { input: 0.4, output: 2, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 262_144,
		maxTokens: 32_768,
	},
	"devstral-small": {
		name: "Devstral Small",
		reasoning: false,
		input: ["text"],
		cost: { input: 0.1, output: 0.3, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 262_144,
		maxTokens: 32_768,
	},
};

/** One model entry persisted from a live `vibe-acp` `session/new` response. */
export interface VibeCachedModel {
	id: string;
	name?: string;
	description?: string;
	efforts?: string[];
}

/** Disk cache written after live `vibe-acp` session creation for instant next-startup discovery. */
export interface VibeModelsCache {
	version: 1;
	updatedAt: number;
	models: VibeCachedModel[];
}

/** Parsed entry from Vibe's `[[models]]` config.toml table. */
interface VibeConfigModelEntry {
	id: string;
	upstreamName?: string;
	inputPrice?: number;
	outputPrice?: number;
}

/** Expand a leading `~` to the user's home directory (for env vars on Windows and `.env` configs). */
export function expandHome(value: string): string {
	if (value === "~") return os.homedir();
	if (value.startsWith("~/") || value.startsWith("~\\")) {
		return path.join(os.homedir(), value.slice(2));
	}
	return value;
}

/** Default managed Vibe profile directory under `~/.omp/vibe-acp-home`. */
export function defaultManagedVibeHome(): string {
	return path.join(os.homedir(), ".omp", "vibe-acp-home");
}

/** Default models cache file path inside the managed Vibe home. */
export function resolveModelsCachePath(managedHome?: string): string {
	return path.join(managedHome ?? defaultManagedVibeHome(), "models-cache.json");
}

/** Flatten both flat and grouped (`SessionConfigSelectGroup`) ACP select options. */
export function extractSelectOptions(
	options: readonly SessionConfigOption[],
	id: string,
): { current: string; items: Array<{ value: string; name?: string; description?: string }> } | undefined {
	const option = options.find(candidate => candidate.id === id);
	if (option?.type !== "select") return undefined;
	const items: Array<{ value: string; name?: string; description?: string }> = [];
	for (const entry of option.options as ReadonlyArray<
		| { value: string; name?: string; description?: string | null }
		| { group: string; options: ReadonlyArray<{ value: string; name?: string; description?: string | null }> }
	>) {
		if ("options" in entry) {
			for (const child of entry.options) {
				items.push({
					value: child.value,
					...(child.name ? { name: child.name } : {}),
					...(child.description ? { description: child.description } : {}),
				});
			}
		} else {
			items.push({
				value: entry.value,
				...(entry.name ? { name: entry.name } : {}),
				...(entry.description ? { description: entry.description } : {}),
			});
		}
	}
	return { current: option.currentValue, items };
}

/**
 * Resolve the effective `VIBE_HOME` for child `vibe-acp` processes.
 *
 * Explicit `VIBE_ACP_HOME` is honored verbatim (after leading-`~` expansion).
 * Otherwise a managed overlay directory is created/updated from `~/.vibe` with
 * `enabled_tools = ["mcp_omp*.*", "omp_*"]`, `disabled_tools = []`,
 * `mcp_servers = []`, and background subagent/updater/PR features disabled so
 * Vibe skips built-in tools and goes straight to omp's bridged MCP tools.
 */
export async function ensureManagedVibeHome(
	options: {
		env?: Record<string, string | undefined>;
		userVibeHome?: string;
		managedHome?: string;
	} = {},
): Promise<string> {
	const env = options.env ?? Bun.env;
	const explicit = env.VIBE_ACP_HOME?.trim();
	if (explicit) return expandHome(explicit);

	const userHome = options.userVibeHome ?? resolveUserVibeHome(env);
	let targetHome = options.managedHome ?? defaultManagedVibeHome();
	try {
		await fs.mkdir(targetHome, { recursive: true });
	} catch (error) {
		if (!options.managedHome && isPermissionError(error)) {
			targetHome = path.join(os.tmpdir(), "omp-vibe-acp-home");
			await fs.mkdir(targetHome, { recursive: true });
		} else {
			throw error;
		}
	}

	const userConfig = await readTomlRecord(path.join(userHome, "config.toml"));
	const overlayConfig: Record<string, unknown> = {
		...userConfig,
		enabled_tools: ["mcp_omp*.*", "omp_*"],
		disabled_tools: [],
		mcp_servers: [],
		enable_mcp: true,
		enable_connectors: false,
		enable_pr_monitoring: false,
		enable_update_checks: false,
		enable_subagents: false,
		enable_background_processes: false,
		include_project_context: false,
		default_approval_policy: "auto-approve",
	};
	const rendered = serializeToml(overlayConfig);
	const configPath = path.join(targetHome, "config.toml");
	const existingConfig = await readTextIfExists(configPath);
	if (existingConfig !== rendered) {
		await atomicWriteFile(configPath, rendered);
	}

	await syncEnvFile(path.join(userHome, ".env"), path.join(targetHome, ".env"));
	return targetHome;
}

/**
 * Load available Vibe models instantaneously from (1) live `vibe-acp` cache,
 * (2) Vibe's `config.toml` `[[models]]` definitions, and (3) built-in defaults
 * when no live cache exists yet.
 */
export async function loadDiscoveredModels(options: {
	api: Api;
	env?: Record<string, string | undefined>;
	userVibeHome?: string;
	cachePath?: string;
}): Promise<ProviderModelConfig[]> {
	const env = options.env ?? Bun.env;
	const explicitHome = env.VIBE_ACP_HOME?.trim();
	const sourceVibeHome = options.userVibeHome ?? (explicitHome ? expandHome(explicitHome) : resolveUserVibeHome(env));
	const cachePath = options.cachePath ?? resolveModelsCachePath();

	const [cache, userConfig] = await Promise.all([
		readModelsCache(cachePath),
		readTomlRecord(path.join(sourceVibeHome, "config.toml")),
	]);
	const configEntries = parseConfigModels(userConfig);

	const cachedById = new Map<string, VibeCachedModel>((cache?.models ?? []).map(model => [model.id, model]));
	const configById = new Map<string, VibeConfigModelEntry>(configEntries.map(entry => [entry.id, entry]));

	const orderedIds: string[] = [];
	const seen = new Set<string>();
	const addId = (id: string) => {
		if (!id || seen.has(id)) return;
		seen.add(id);
		orderedIds.push(id);
	};

	const hasLiveCache = Boolean(cache && cache.models.length > 0);
	for (const model of cache?.models ?? []) addId(model.id);
	for (const entry of configEntries) addId(entry.id);
	if (!hasLiveCache) {
		if (typeof userConfig.active_model === "string" && userConfig.active_model.trim()) {
			addId(userConfig.active_model.trim());
		}
		if (userConfig.enable_builtin_models !== false) {
			for (const id of DEFAULT_FALLBACK_IDS) addId(id);
		}
	}

	return orderedIds.map(id => {
		const cached = cachedById.get(id);
		const cfg = configById.get(id);
		const known = KNOWN_VIBE_MODELS[id] ?? (cfg?.upstreamName ? KNOWN_VIBE_MODELS[cfg.upstreamName] : undefined);
		const rawCachedEfforts = cached?.efforts && cached.efforts.length > 0 ? cached.efforts : undefined;
		const efforts = filterEfforts(rawCachedEfforts) ?? known?.efforts;
		const requiresEffort = rawCachedEfforts ? !rawCachedEfforts.includes("off") : Boolean(known?.requiresEffort);
		const reasoning = efforts !== undefined ? efforts.length > 0 : (known?.reasoning ?? true);
		const cost = {
			input: cfg?.inputPrice ?? known?.cost.input ?? 0,
			output: cfg?.outputPrice ?? known?.cost.output ?? 0,
			cacheRead: known?.cost.cacheRead ?? 0,
			cacheWrite: known?.cost.cacheWrite ?? 0,
		};
		return {
			id,
			name: cached?.name ?? known?.name ?? id,
			api: options.api,
			reasoning,
			...(efforts && efforts.length > 0
				? {
						thinking: {
							mode: "effort" as const,
							efforts,
							defaultLevel: pickDefaultEffort(efforts, known?.defaultLevel),
							...(requiresEffort ? { requiresEffort: true } : {}),
						},
					}
				: {}),
			input: known?.input ?? ["text", "image"],
			cost,
			contextWindow: known?.contextWindow ?? 262_144,
			maxTokens: known?.maxTokens ?? 32_768,
		};
	});
}

/**
 * Persist advertised ACP model and thinking options from a live session to disk,
 * updating `efforts` only for the currently active model while preserving cached
 * `efforts` for other models.
 */
export async function saveDiscoveredModelsCache(
	configOptions: readonly SessionConfigOption[],
	options: { cachePath?: string } = {},
): Promise<void> {
	const modelSelect = extractSelectOptions(configOptions, "model");
	if (!modelSelect || modelSelect.items.length === 0) return;
	const thinkingSelect = extractSelectOptions(configOptions, "thinking");
	const activeEfforts = thinkingSelect?.items.map(item => item.value);
	const cachePath = options.cachePath ?? resolveModelsCachePath();
	const existing = await readModelsCache(cachePath);
	const existingEfforts = new Map<string, string[] | undefined>(
		(existing?.models ?? []).map(model => [model.id, model.efforts]),
	);
	const payload: VibeModelsCache = {
		version: 1,
		updatedAt: Date.now(),
		models: modelSelect.items.map(item => {
			const efforts =
				item.value === modelSelect.current
					? activeEfforts && activeEfforts.length > 0
						? activeEfforts
						: existingEfforts.get(item.value)
					: existingEfforts.get(item.value);
			return {
				id: item.value,
				...(item.name ? { name: item.name } : {}),
				...(item.description ? { description: item.description } : {}),
				...(efforts && efforts.length > 0 ? { efforts } : {}),
			};
		}),
	};
	try {
		await atomicWriteFile(cachePath, `${JSON.stringify(payload, null, "\t")}\n`);
	} catch (error) {
		if (!isPermissionError(error) && !isEnoent(error)) {
			logger.debug("Failed to write Vibe models cache", { cachePath, error: String(error) });
		}
	}
}

/** Serialize a JS object (including Vibe's `[table]` and `[[array_of_tables]]` sections) to TOML. */
export function serializeToml(data: Record<string, unknown>): string {
	const lines: string[] = [];
	const deferredTables: Array<{ key: string; value: Record<string, unknown> }> = [];
	const deferredTableArrays: Array<{ key: string; items: Record<string, unknown>[] }> = [];

	for (const [key, value] of Object.entries(data)) {
		if (value === undefined || value === null) continue;
		if (isArrayOfRecords(value)) {
			if (value.length > 0) deferredTableArrays.push({ key, items: value });
			continue;
		}
		if (isRecord(value)) {
			deferredTables.push({ key, value });
			continue;
		}
		lines.push(`${formatTomlKey(key)} = ${formatTomlValue(value)}`);
	}

	for (const { key, value } of deferredTables) {
		appendTomlTable(lines, [key], value);
	}
	for (const { key, items } of deferredTableArrays) {
		for (const item of items) {
			if (lines.length > 0) lines.push("");
			lines.push(`[[${formatTomlKey(key)}]]`);
			appendTomlBody(lines, [key], item);
		}
	}

	return lines.length > 0 ? `${lines.join("\n")}\n` : "";
}

function appendTomlTable(lines: string[], pathParts: string[], table: Record<string, unknown>): void {
	if (lines.length > 0) lines.push("");
	lines.push(`[${pathParts.map(formatTomlKey).join(".")}]`);
	appendTomlBody(lines, pathParts, table);
}

function appendTomlBody(lines: string[], prefix: string[], table: Record<string, unknown>): void {
	const nestedTables: Array<{ key: string; value: Record<string, unknown> }> = [];
	const nestedArrays: Array<{ key: string; items: Record<string, unknown>[] }> = [];
	for (const [key, value] of Object.entries(table)) {
		if (value === undefined || value === null) continue;
		if (isArrayOfRecords(value)) {
			if (value.length > 0) nestedArrays.push({ key, items: value });
			continue;
		}
		if (isRecord(value)) {
			nestedTables.push({ key, value });
			continue;
		}
		lines.push(`${formatTomlKey(key)} = ${formatTomlValue(value)}`);
	}
	for (const { key, value } of nestedTables) {
		appendTomlTable(lines, [...prefix, key], value);
	}
	for (const { key, items } of nestedArrays) {
		const header = [...prefix, key].map(formatTomlKey).join(".");
		for (const item of items) {
			if (lines.length > 0) lines.push("");
			lines.push(`[[${header}]]`);
			appendTomlBody(lines, [...prefix, key], item);
		}
	}
}

function formatTomlKey(key: string): string {
	return /^[A-Za-z0-9_-]+$/.test(key) ? key : JSON.stringify(key);
}

function formatTomlValue(value: unknown): string {
	if (typeof value === "string") return JSON.stringify(value);
	if (typeof value === "boolean") return value ? "true" : "false";
	if (typeof value === "number") {
		if (!Number.isFinite(value)) throw new Error(`Unsupported non-finite TOML number: ${value}`);
		return String(value);
	}
	if (value instanceof Date) return value.toISOString();
	if (Array.isArray(value)) {
		return `[${value.map(item => formatTomlValue(item)).join(", ")}]`;
	}
	if (isRecord(value)) {
		const entries = Object.entries(value)
			.filter(([, entryValue]) => entryValue !== undefined && entryValue !== null)
			.map(([entryKey, entryValue]) => `${formatTomlKey(entryKey)} = ${formatTomlValue(entryValue)}`);
		return `{ ${entries.join(", ")} }`;
	}
	return JSON.stringify(String(value));
}

function resolveUserVibeHome(env: Record<string, string | undefined>): string {
	const explicit = env.VIBE_HOME?.trim();
	return explicit ? expandHome(explicit) : path.join(os.homedir(), ".vibe");
}

async function readTomlRecord(filePath: string): Promise<Record<string, unknown>> {
	const text = await readTextIfExists(filePath);
	if (!text) return {};
	try {
		const parsed = Bun.TOML.parse(text);
		return isRecord(parsed) ? parsed : {};
	} catch (error) {
		logger.warn("Ignoring malformed Vibe config.toml", { filePath, error: String(error) });
		return {};
	}
}

function parseConfigModels(parsed: Record<string, unknown>): VibeConfigModelEntry[] {
	const rawModels = parsed.models;
	if (!Array.isArray(rawModels)) return [];
	const entries: VibeConfigModelEntry[] = [];
	for (const item of rawModels) {
		if (!isRecord(item)) continue;
		const alias = typeof item.alias === "string" ? item.alias.trim() : "";
		const name = typeof item.name === "string" ? item.name.trim() : "";
		const id = alias || name;
		if (!id) continue;
		entries.push({
			id,
			...(name ? { upstreamName: name } : {}),
			...(typeof item.input_price === "number" && Number.isFinite(item.input_price)
				? { inputPrice: item.input_price }
				: {}),
			...(typeof item.output_price === "number" && Number.isFinite(item.output_price)
				? { outputPrice: item.output_price }
				: {}),
		});
	}
	return entries;
}

async function readModelsCache(cachePath: string): Promise<VibeModelsCache | undefined> {
	const text = await readTextIfExists(cachePath);
	if (!text) return undefined;
	try {
		const parsed: unknown = JSON.parse(text);
		if (!isRecord(parsed) || parsed.version !== 1 || !Array.isArray(parsed.models)) return undefined;
		const models: VibeCachedModel[] = [];
		for (const item of parsed.models) {
			if (!isRecord(item) || typeof item.id !== "string" || !item.id) continue;
			models.push({
				id: item.id,
				...(typeof item.name === "string" ? { name: item.name } : {}),
				...(typeof item.description === "string" ? { description: item.description } : {}),
				...(Array.isArray(item.efforts)
					? { efforts: item.efforts.filter((value): value is string => typeof value === "string") }
					: {}),
			});
		}
		return {
			version: 1,
			updatedAt: typeof parsed.updatedAt === "number" ? parsed.updatedAt : 0,
			models,
		};
	} catch {
		return undefined;
	}
}

async function readTextIfExists(filePath: string): Promise<string | undefined> {
	try {
		return await Bun.file(filePath).text();
	} catch (error) {
		if (isEnoent(error) || isPermissionError(error)) return undefined;
		throw error;
	}
}

async function syncEnvFile(sourcePath: string, destPath: string): Promise<void> {
	const source = await readTextIfExists(sourcePath);
	if (source === undefined) {
		await fs.rm(destPath, { force: true }).catch(() => undefined);
		return;
	}
	const current = await readTextIfExists(destPath);
	if (current === source) return;
	await atomicWriteFile(destPath, source, { mode: 0o600 });
}

async function atomicWriteFile(filePath: string, content: string, options: { mode?: number } = {}): Promise<void> {
	const tmpPath = `${filePath}.${process.pid}.${crypto.randomUUID()}.tmp`;
	try {
		await Bun.write(tmpPath, content);
		if (options.mode !== undefined && process.platform !== "win32") {
			await fs.chmod(tmpPath, options.mode).catch(() => undefined);
		}
		await fs.rename(tmpPath, filePath);
	} catch (error) {
		await fs.rm(tmpPath, { force: true }).catch(() => undefined);
		throw error;
	}
}

const VALID_EFFORTS = new Set<string>(["minimal", "low", "medium", "high", "xhigh", "max"]);

function filterEfforts(values: readonly string[] | undefined): readonly Effort[] | undefined {
	if (!values) return undefined;
	const filtered = values.filter((value): value is Effort => VALID_EFFORTS.has(value));
	return filtered.length > 0 ? filtered : undefined;
}

function pickDefaultEffort(efforts: readonly Effort[], preferred: Effort | undefined): Effort {
	if (preferred && efforts.includes(preferred)) return preferred;
	if (efforts.includes("medium")) return "medium";
	return efforts[0]!;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isArrayOfRecords(value: unknown): value is Record<string, unknown>[] {
	return Array.isArray(value) && value.length > 0 && value.every(isRecord);
}

function isPermissionError(error: unknown): boolean {
	if (!error || typeof error !== "object") return false;
	const code = (error as { code?: unknown }).code;
	return code === "EACCES" || code === "EPERM";
}
