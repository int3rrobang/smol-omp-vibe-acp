/**
 * Loopback streamable-HTTP MCP server exposing omp's tools to the ACP agent.
 * Vibe discovers and calls these tools inside its own turn; each call parks
 * until the host supplies omp's result on a later step, and the HTTP response
 * is held open meanwhile (bounded by the host's hold limit).
 */
import { timing } from "./timing.ts";

export interface McpToolDefinition {
	name: string;
	description: string;
	inputSchema: Record<string, unknown>;
}

/** MCP result content; image bytes are preserved. */
export type McpContent = { type: "text"; text: string } | { type: "image"; data: string; mimeType: string };

/** A completed or explicitly rejected MCP call. */
export interface McpToolOutput {
	content: McpContent[];
	isError?: boolean;
}

/** Park a forwarded call until the host supplies its actual result or cancels it. */
export type McpCallHandler = (name: string, args: unknown) => Promise<McpToolOutput>;

const PROTOCOL_VERSION = "2025-06-18";
const MAX_BODY_BYTES = 32 * 1024 * 1024;
type JsonRpcId = string | number | null;

interface JsonRpcRequest {
	id?: JsonRpcId;
	method?: unknown;
	params?: unknown;
}

/** Fixed-tool HTTP MCP server scoped to one ACP process; close also drains responses. */
export class McpBridge {
	readonly url: string;
	readonly token: string;
	readonly #server: Bun.Server<undefined>;
	readonly #sessionId: string;
	#closed = false;

	/** Start listening immediately on an ephemeral IPv4 loopback port. */
	constructor(tools: readonly McpToolDefinition[], onCall: McpCallHandler) {
		const byName = new Map(tools.map(tool => [tool.name, tool]));
		if (byName.size !== tools.length) throw new Error("Duplicate tool name");
		this.token = crypto.randomUUID();
		this.#sessionId = crypto.randomUUID();
		this.#server = Bun.serve({
			hostname: "127.0.0.1",
			port: 0,
			// Parked tool calls can stay open up to HOLD_LIMIT_MS (165s), well past Bun's 10s default.
			idleTimeout: 0,
			maxRequestBodySize: MAX_BODY_BYTES,
			fetch: request => this.#handle(request, byName, onCall),
		});
		this.url = `http://127.0.0.1:${this.#server.port}/mcp`;
	}

	close(): void {
		if (this.#closed) return;
		this.#closed = true;
		void this.#server.stop(true);
	}

	async #handle(request: Request, tools: Map<string, McpToolDefinition>, onCall: McpCallHandler): Promise<Response> {
		const { pathname } = new URL(request.url);
		if (pathname !== "/mcp") return new Response("Not found", { status: 404 });
		if (request.headers.has("origin")) return new Response("Forbidden", { status: 403 });
		if (request.headers.get("authorization") !== `Bearer ${this.token}`) {
			return new Response("Unauthorized", { status: 401 });
		}
		// No server-initiated stream: the spec lets a server refuse the SSE GET.
		if (request.method === "GET") return new Response(null, { status: 405, headers: { allow: "POST" } });
		if (request.method === "DELETE") return new Response(null, { status: 200 });
		if (request.method !== "POST") return new Response(null, { status: 405, headers: { allow: "POST" } });
		let payload: unknown;
		try {
			payload = await request.json();
		} catch {
			return json({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } });
		}
		if (Array.isArray(payload)) {
			const responses = await Promise.all(payload.map(message => dispatch(message, tools, onCall)));
			const settled = responses.filter(response => response !== undefined);
			return settled.length > 0
				? json(settled, { "mcp-session-id": this.#sessionId }, methodLabel(payload))
				: new Response(null, { status: 202 });
		}
		const response = await dispatch(payload, tools, onCall);
		if (!response) return new Response(null, { status: 202 });
		return json(response, { "mcp-session-id": this.#sessionId }, methodLabel(payload));
	}
}

/** Names of the JSON-RPC methods in a payload, for the timing trace. */
function methodLabel(payload: unknown): string {
	const messages = Array.isArray(payload) ? payload : [payload];
	return messages
		.map(message => (isRecord(message) && typeof message.method === "string" ? message.method : "?"))
		.join(",");
}

const SERVER_INFO = { name: "omp", title: "omp tool bridge", version: "1" };

async function dispatch(
	message: unknown,
	tools: Map<string, McpToolDefinition>,
	onCall: McpCallHandler,
): Promise<JsonRpcResponse | undefined> {
	if (!isRecord(message)) return error(null, -32600, "Invalid Request");
	const request = message as JsonRpcRequest;
	if (typeof request.method !== "string") return error(request.id ?? null, -32600, "Invalid Request");
	// Notifications expect no response body.
	if (request.id === undefined) {
		if (request.method === "notifications/initialized") return undefined;
		return undefined;
	}
	const id = request.id;
	const params = isRecord(request.params) ? request.params : {};
	switch (request.method) {
		case "initialize": {
			const requested = typeof params.protocolVersion === "string" ? params.protocolVersion : PROTOCOL_VERSION;
			return ok(id, {
				protocolVersion: requested,
				capabilities: { tools: {} },
				serverInfo: SERVER_INFO,
			});
		}
		case "ping":
			return ok(id, {});
		case "tools/list":
			return ok(id, {
				tools: [...tools.values()].map(tool => ({
					name: tool.name,
					description: tool.description,
					inputSchema: tool.inputSchema,
				})),
			});
		case "tools/call": {
			const name = typeof params.name === "string" ? params.name : undefined;
			const tool = name === undefined ? undefined : tools.get(name);
			if (name === undefined || !tool) {
				return ok(id, {
					content: [{ type: "text", text: `Unknown tool: ${String(name)}; no execution occurred.` }],
					isError: true,
				});
			}
			const output = await onCall(tool.name, params.arguments ?? {});
			return ok(id, {
				content: output.content,
				...(output.isError === true ? { isError: true } : {}),
			});
		}
		default:
			return error(id, -32601, `Method not found: ${request.method}`);
	}
}

type JsonRpcResponse = {
	jsonrpc: "2.0";
	id: JsonRpcId;
	result?: unknown;
	error?: { code: number; message: string };
};

function ok(id: JsonRpcId, result: unknown): JsonRpcResponse {
	return { jsonrpc: "2.0", id, result };
}

function error(id: JsonRpcId, code: number, message: string): JsonRpcResponse {
	return { jsonrpc: "2.0", id, error: { code, message } };
}

function json(payload: unknown, headers: Record<string, string> = {}, label?: string): Response {
	const body = JSON.stringify(payload);
	if (label !== undefined) timing("mcp bridge response", { methods: label, bytes: body.length });
	return new Response(body, {
		headers: { "content-type": "application/json", ...headers },
	});
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === "object" && !Array.isArray(value);
}
