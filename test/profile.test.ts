import { afterEach, describe, expect, it, mock } from "bun:test";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";

mock.module("@oh-my-pi/pi-utils", () => ({
	$env: {},
	$which: () => undefined,
	isEnoent: (err: unknown) => Boolean(err && typeof err === "object" && (err as { code?: unknown }).code === "ENOENT"),
	logger: { debug: () => {}, warn: () => {}, error: () => {} },
	stableStringifyJson: (value: unknown) => JSON.stringify(value),
}));

const {
	ensureManagedVibeHome,
	expandHome,
	extractSelectOptions,
	loadDiscoveredModels,
	saveDiscoveredModelsCache,
	serializeToml,
} = await import("../src/profile.ts");

describe("profile & model discovery", () => {
	const tempDirs: string[] = [];

	async function mkTempDir(prefix: string): Promise<string> {
		const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
		tempDirs.push(dir);
		return dir;
	}

	afterEach(async () => {
		for (const dir of tempDirs.splice(0)) {
			await fs.rm(dir, { recursive: true, force: true }).catch(() => undefined);
		}
	});

	it("expandHome expands ~ prefixes and leaves regular paths intact", () => {
		const home = os.homedir();
		expect(expandHome("~")).toBe(home);
		expect(expandHome("~/vibe")).toBe(path.join(home, "vibe"));
		expect(expandHome("~\\vibe")).toBe(path.join(home, "vibe"));
		expect(expandHome("/abs/path")).toBe("/abs/path");
	});

	it("serializeToml round-trips scalars, arrays, tables, and array-of-tables through Bun.TOML.parse", () => {
		const input = {
			active_model: "devstral-2",
			enabled_tools: ["omp_*"],
			disabled_tools: [],
			nested: { flag: true, limit: 42 },
			models: [
				{ name: "mistral-vibe-cli-latest", alias: "devstral-2", input_price: 0.4, output_price: 2 },
				{ name: "mistral-large-4-0", alias: "large", input_price: 0.68, output_price: 2.09 },
			],
		};
		const toml = serializeToml(input);
		const parsed = Bun.TOML.parse(toml) as Record<string, unknown>;
		expect(parsed).toEqual(input);
	});

	it("ensureManagedVibeHome honors VIBE_ACP_HOME override verbatim with tilde expansion", async () => {
		const resolved = await ensureManagedVibeHome({
			env: { VIBE_ACP_HOME: "~/custom-vibe-home" },
		});
		expect(resolved).toBe(path.join(os.homedir(), "custom-vibe-home"));
	});

	it("ensureManagedVibeHome mirrors user config and .env while forcing omp_* tool isolation", async () => {
		const root = await mkTempDir("vibe-profile-");
		const userHome = path.join(root, "user");
		const managedHome = path.join(root, "managed");
		await fs.mkdir(userHome, { recursive: true });
		await Bun.write(
			path.join(userHome, "config.toml"),
			[
				'active_model = "custom-alias"',
				'enabled_tools = ["bash", "read_file"]',
				'disabled_tools = ["omp_*"]',
				"",
				"[[mcp_servers]]",
				'name = "external"',
				'command = "echo"',
				"",
				"[[models]]",
				'name = "mistral-vibe-cli-latest"',
				'alias = "custom-alias"',
				"input_price = 1.25",
				"output_price = 3.5",
			].join("\n"),
		);
		await Bun.write(path.join(userHome, ".env"), "MISTRAL_API_KEY=secret-from-user-env\n");

		const resolved = await ensureManagedVibeHome({
			env: {},
			userVibeHome: userHome,
			managedHome,
		});
		expect(resolved).toBe(managedHome);

		const parsed = Bun.TOML.parse(await Bun.file(path.join(managedHome, "config.toml")).text()) as Record<
			string,
			unknown
		>;
		expect(parsed.active_model).toBe("custom-alias");
		expect(parsed.enabled_tools).toEqual(["mcp_omp*.*", "omp_*"]);
		expect(parsed.disabled_tools).toEqual([]);
		expect(parsed.mcp_servers).toEqual([]);
		expect(parsed.enable_mcp).toBe(true);
		expect(parsed.enable_connectors).toBe(false);
		expect(parsed.enable_pr_monitoring).toBe(false);
		expect(parsed.enable_update_checks).toBe(false);
		expect(parsed.enable_subagents).toBe(false);
		expect(parsed.enable_background_processes).toBe(false);
		expect(parsed.include_project_context).toBe(false);
		expect(parsed.default_approval_policy).toBe("auto-approve");
		expect(parsed.models).toEqual([
			{ name: "mistral-vibe-cli-latest", alias: "custom-alias", input_price: 1.25, output_price: 3.5 },
		]);
		expect(await Bun.file(path.join(managedHome, ".env")).text()).toBe("MISTRAL_API_KEY=secret-from-user-env\n");

		// Re-running updates atomically when changed and leaves no temporary files behind
		await Bun.write(path.join(userHome, ".env"), "MISTRAL_API_KEY=updated-secret\n");
		await ensureManagedVibeHome({ env: {}, userVibeHome: userHome, managedHome });
		expect(await Bun.file(path.join(managedHome, ".env")).text()).toBe("MISTRAL_API_KEY=updated-secret\n");
		const files = await fs.readdir(managedHome);
		expect(files.some(name => name.endsWith(".tmp"))).toBe(false);
	});

	it("extractSelectOptions flattens grouped SessionConfigSelectGroup options", () => {
		const result = extractSelectOptions(
			[
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "m2",
					options: [
						{ group: "mistral", name: "Mistral", options: [{ value: "m1", name: "M1" }] },
						{ value: "m2", name: "M2" },
					] as unknown as Array<{ value: string; name: string }>,
				},
			],
			"model",
		);
		expect(result).toEqual({
			current: "m2",
			items: [
				{ value: "m1", name: "M1" },
				{ value: "m2", name: "M2" },
			],
		});
	});

	it("loadDiscoveredModels merges cold-start defaults with partial config.toml overrides unless disabled, and preserves per-model efforts in cache", async () => {
		const root = await mkTempDir("vibe-discovery-");
		const userHome = path.join(root, "user");
		const cachePath = path.join(root, "models-cache.json");
		await fs.mkdir(userHome, { recursive: true });

		// Empty user config + missing cache -> fallback defaults with accurate thinking.requiresEffort metadata
		const fallback = await loadDiscoveredModels({
			api: "vibe-acp-agent" as never,
			env: {},
			userVibeHome: userHome,
			cachePath,
		});
		expect(fallback.map(m => m.id)).toEqual(["mistral-large-4-0", "mistral-medium-latest"]);
		expect(fallback[0]?.thinking?.requiresEffort).toBe(true);
		expect(fallback[1]?.thinking?.efforts).toEqual(["high"]);
		expect(fallback[1]?.thinking?.requiresEffort).toBeUndefined();

		// Partial [[models]] override + active_model on cold start still retains built-in defaults
		await Bun.write(
			path.join(userHome, "config.toml"),
			[
				'active_model = "my-active-alias"',
				"[[models]]",
				'name = "mistral-vibe-cli-latest"',
				'alias = "my-vibe-alias"',
				"input_price = 0.9",
				"output_price = 2.7",
			].join("\n"),
		);
		const coldWithPartial = await loadDiscoveredModels({
			api: "vibe-acp-agent" as never,
			env: {},
			userVibeHome: userHome,
			cachePath,
		});
		expect(coldWithPartial.map(m => m.id)).toEqual([
			"my-vibe-alias",
			"my-active-alias",
			"mistral-large-4-0",
			"mistral-medium-latest",
		]);

		// Persist live session configOptions for model 1, then switch to model 2 without clobbering model 1's efforts
		await saveDiscoveredModelsCache(
			[
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "mistral-large-4-0",
					options: [
						{
							group: "flagship",
							name: "Flagship",
							options: [
								{ value: "mistral-large-4-0", name: "Mistral Large 4 Live" },
								{ value: "mistral-medium-latest", name: "Mistral Medium 3.5" },
							],
						},
					] as unknown as Array<{ value: string; name: string }>,
				},
				{
					id: "thinking",
					name: "Thinking",
					type: "select",
					currentValue: "high",
					options: [
						{ value: "off", name: "Off" },
						{ value: "low", name: "Low" },
						{ value: "high", name: "High" },
					],
				},
			],
			{ cachePath },
		);

		await saveDiscoveredModelsCache(
			[
				{
					id: "model",
					name: "Model",
					type: "select",
					currentValue: "mistral-medium-latest",
					options: [
						{ value: "mistral-large-4-0", name: "Mistral Large 4 Live" },
						{ value: "mistral-medium-latest", name: "Mistral Medium 3.5" },
					],
				},
				{
					id: "thinking",
					name: "Thinking",
					type: "select",
					currentValue: "medium",
					options: [
						{ value: "low", name: "Low" },
						{ value: "medium", name: "Medium" },
						{ value: "high", name: "High" },
					],
				},
			],
			{ cachePath },
		);

		const merged = await loadDiscoveredModels({
			api: "vibe-acp-agent" as never,
			env: {},
			userVibeHome: userHome,
			cachePath,
		});
		expect(merged.map(m => m.id)).toEqual(["mistral-large-4-0", "mistral-medium-latest", "my-vibe-alias"]);
		expect(merged[0]?.name).toBe("Mistral Large 4 Live");
		expect(merged[0]?.thinking?.efforts).toEqual(["low", "high"]);
		expect(merged[0]?.thinking?.requiresEffort).toBeUndefined();
		expect(merged[1]?.thinking?.efforts).toEqual(["low", "medium", "high"]);
		expect(merged[1]?.thinking?.requiresEffort).toBe(true);
		expect(merged[2]?.cost).toEqual({ input: 0.9, output: 2.7, cacheRead: 0, cacheWrite: 0 });
		const cacheDirFiles = await fs.readdir(root);
		expect(cacheDirFiles.some(name => name.endsWith(".tmp"))).toBe(false);
	});
});
