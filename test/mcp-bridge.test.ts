import { afterEach, describe, expect, it } from "bun:test";
import { McpBridge, type McpToolDefinition } from "../src/mcp-bridge.ts";

const SAMPLE_TOOLS: McpToolDefinition[] = [
	{
		name: "read",
		description: "Read a file",
		inputSchema: { type: "object", properties: { path: { type: "string" } }, required: ["path"] },
	},
];

describe("McpBridge", () => {
	const bridges: McpBridge[] = [];

	afterEach(() => {
		for (const bridge of bridges.splice(0)) bridge.close();
	});

	it("rejects unauthenticated requests and browser Origin headers", async () => {
		const bridge = new McpBridge(SAMPLE_TOOLS, async () => ({ content: [{ type: "text", text: "ok" }] }));
		bridges.push(bridge);

		const noAuth = await fetch(bridge.url, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
		});
		expect(noAuth.status).toBe(401);

		const wrongAuth = await fetch(bridge.url, {
			method: "POST",
			headers: { "content-type": "application/json", authorization: "Bearer wrong" },
			body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
		});
		expect(wrongAuth.status).toBe(401);

		const withOrigin = await fetch(bridge.url, {
			method: "POST",
			headers: {
				"content-type": "application/json",
				authorization: `Bearer ${bridge.token}`,
				origin: "https://evil.example",
			},
			body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
		});
		expect(withOrigin.status).toBe(403);
	});

	it("issues unique per-instance mcp-session-id headers on both single and batch responses", async () => {
		const bridgeA = new McpBridge(SAMPLE_TOOLS, async () => ({ content: [{ type: "text", text: "a" }] }));
		const bridgeB = new McpBridge(SAMPLE_TOOLS, async () => ({ content: [{ type: "text", text: "b" }] }));
		bridges.push(bridgeA, bridgeB);

		const single = await fetch(bridgeA.url, {
			method: "POST",
			headers: { "content-type": "application/json", authorization: `Bearer ${bridgeA.token}` },
			body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
		});
		expect(single.status).toBe(200);
		const sidA = single.headers.get("mcp-session-id");
		expect(sidA).toBeTruthy();

		const batch = await fetch(bridgeA.url, {
			method: "POST",
			headers: { "content-type": "application/json", authorization: `Bearer ${bridgeA.token}` },
			body: JSON.stringify([
				{ jsonrpc: "2.0", id: 1, method: "ping" },
				{ jsonrpc: "2.0", id: 2, method: "tools/list" },
			]),
		});
		expect(batch.status).toBe(200);
		expect(batch.headers.get("mcp-session-id")).toBe(sidA);

		const other = await fetch(bridgeB.url, {
			method: "POST",
			headers: { "content-type": "application/json", authorization: `Bearer ${bridgeB.token}` },
			body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
		});
		expect(other.headers.get("mcp-session-id")).not.toBe(sidA);
	});

	it("parks tools/call until resolved and passes through isError/content", async () => {
		const deferred = Promise.withResolvers<{ content: Array<{ type: "text"; text: string }>; isError?: boolean }>();
		const bridge = new McpBridge(SAMPLE_TOOLS, async () => deferred.promise);
		bridges.push(bridge);

		const pendingResponse = fetch(bridge.url, {
			method: "POST",
			headers: { "content-type": "application/json", authorization: `Bearer ${bridge.token}` },
			body: JSON.stringify({
				jsonrpc: "2.0",
				id: 9,
				method: "tools/call",
				params: { name: "read", arguments: { path: "README.md" } },
			}),
		});

		deferred.resolve({ content: [{ type: "text", text: "file contents" }], isError: true });
		const res = await pendingResponse;
		const body = (await res.json()) as { id: number; result: { content: unknown[]; isError?: boolean } };
		expect(body.id).toBe(9);
		expect(body.result.isError).toBe(true);
		expect(body.result.content).toEqual([{ type: "text", text: "file contents" }]);
	});
});
