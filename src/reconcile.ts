/**
 * Transcript mapping for the Vibe transport: replays earlier turns as labelled
 * text and sends trailing input directly. Vendored from the built-in provider
 * (`packages/ai/src/providers/antigravity-cli/reconcile.ts`) so the plugin is
 * self-contained.
 */
import type {
	DeveloperMessage,
	ImageContent,
	Message,
	TextContent,
	ToolResultMessage,
	UserMessage,
} from "@oh-my-pi/pi-ai";
import { stableStringifyJson } from "@oh-my-pi/pi-utils";
import type { ContentBlock } from "@oh-my-pi/pi-utils/acp";
import { isVibeAcpPayload } from "./types.ts";

/** New user-side input for Vibe. */
export type InputMessage = UserMessage | DeveloperMessage;

const TRANSCRIPT_WITH_INPUT_HEADER = `<conversation-checkpoint>
The following labelled messages replay the earlier conversation, including its images and tool results. They are history, not requests to repeat completed tool calls. Continue from the new input after this checkpoint.
`;

const TRANSCRIPT_ONLY_HEADER = `<conversation-checkpoint>
The following labelled messages replay the earlier conversation, including its images and tool results. They are history, not requests to repeat completed tool calls. Continue from the latest state in this checkpoint.
`;

/** Fingerprint model-visible ordered content, excluding timestamps, usage and presentation metadata. */
export function transcriptDigest(messages: readonly Message[]): string {
	const hash = new Bun.CryptoHasher("sha256");
	for (const message of messages) {
		hash.update(stableStringifyJson(messageContent(message)));
		hash.update("\n");
	}
	return hash.digest("hex");
}

/**
 * The newest assistant step whose recorded digest still matches the transcript leading up to it.
 *
 * A restarted process has no live conversation, but a matching digest proves the persisted Vibe
 * session holds exactly this history, so it can be resumed instead of replaying the transcript.
 * A mismatched digest (compaction, rewind, edit) falls back to a full replay.
 */
export function restorePoint(
	messages: readonly Message[],
): { conversationId: string; index: number } | undefined {
	for (let index = messages.length - 1; index >= 0; index--) {
		const message = messages[index];
		if (message?.role !== "assistant") continue;
		const payload = (message as { providerPayload?: unknown }).providerPayload;
		if (!isVibeAcpPayload(payload) || !payload.digest) continue;
		if (transcriptDigest(messages.slice(0, index + 1)) !== payload.digest) continue;
		return { conversationId: payload.conversationId, index };
	}
	return undefined;
}

/** Replay earlier turns as labelled text and image blocks, then send trailing input directly. */
export function replayPrompt(replay: readonly Message[]): ContentBlock[] {
	let split = replay.length;
	while (split > 0 && isInputMessage(replay[split - 1]!)) split--;
	const blocks: ContentBlock[] = [];
	if (split > 0) {
		blocks.push({
			type: "text",
			text: split < replay.length ? TRANSCRIPT_WITH_INPUT_HEADER : TRANSCRIPT_ONLY_HEADER,
		});
		for (const message of replay.slice(0, split)) {
			const tag = message.role === "toolResult" ? "tool_result" : message.role;
			const attrs =
				message.role === "toolResult"
					? ` id=${JSON.stringify(message.toolCallId)} name=${JSON.stringify(message.toolName)} error=${message.isError}`
					: "";
			blocks.push({ type: "text", text: `<${tag}${attrs}>` });
			if (typeof message.content === "string") blocks.push({ type: "text", text: message.content });
			else
				for (const part of message.content) {
					switch (part.type) {
						case "text":
							blocks.push({ type: "text", text: part.text });
							break;
						case "image":
							blocks.push({ type: "image", data: part.data, mimeType: part.mimeType });
							break;
						case "thinking":
							blocks.push({ type: "text", text: `<thinking>${part.thinking}</thinking>` });
							break;
						case "toolCall":
							blocks.push({
								type: "text",
								text: `<tool_call id=${JSON.stringify(part.id)} name=${JSON.stringify(part.name)}>${stableStringifyJson(part.arguments)}</tool_call>`,
							});
							break;
					}
				}
			blocks.push({ type: "text", text: `</${tag}>` });
		}
		blocks.push({ type: "text", text: "</conversation-checkpoint>" });
	}
	for (const message of replay.slice(split)) {
		if (isInputMessage(message)) blocks.push(...inputBlocks(message));
	}
	return blocks;
}

/** Supply actual delayed results only after the old prompt has confirmed cancellation. */
export function lateToolResultPrompt(results: ToolResultMessage | readonly ToolResultMessage[]): ContentBlock[] {
	const list: readonly ToolResultMessage[] = "role" in results ? [results] : results;
	const names = list.map(result => `\`${result.toolName}\``).join(", ");
	const blocks: ContentBlock[] = [
		{
			type: "text",
			text: `The previous turn was cancelled before the tool transport deadline while the host continued running ${names}. Execution has now finished. These are the actual results; do not repeat the completed calls.`,
		},
	];
	for (const result of list) {
		const error = result.isError ? " error=true" : "";
		blocks.push({
			type: "text",
			text: `<tool_result id=${JSON.stringify(result.toolCallId)} name=${JSON.stringify(result.toolName)}${error}>`,
		});
		blocks.push(...contentBlocks(result.content));
		blocks.push({ type: "text", text: "</tool_result>" });
	}
	return blocks;
}

/** ACP input preserves text/image ordering and the complete image bytes. */
export function inputBlocks(message: InputMessage): ContentBlock[] {
	return contentBlocks(message.content);
}

/** Whether a transcript message can be sent directly as ACP user input. */
export function isInputMessage(message: Message): message is InputMessage {
	return message.role === "user" || message.role === "developer";
}

function contentBlocks(content: string | readonly (TextContent | ImageContent)[]): ContentBlock[] {
	if (typeof content === "string") return [{ type: "text", text: content }];
	return content.flatMap((part): ContentBlock[] => {
		if (part.type === "text") return [{ type: "text", text: part.text }];
		if (part.type === "image") return [{ type: "image", data: part.data, mimeType: part.mimeType }];
		return [];
	});
}

function messageContent(message: Message): unknown {
	const content =
		typeof message.content === "string"
			? [{ type: "text", text: message.content }]
			: message.content.flatMap((part): unknown[] => {
					switch (part.type) {
						case "text":
							return [{ type: part.type, text: part.text }];
						case "image":
							return [{ type: part.type, data: part.data, mimeType: part.mimeType }];
						case "thinking":
							return [{ type: part.type, thinking: part.thinking }];
						case "toolCall":
							return [{ type: part.type, id: part.id, name: part.name, arguments: part.arguments }];
						// Opaque blocks from other providers are not sent to Vibe.
						default:
							return [];
					}
				});
	return message.role === "toolResult"
		? {
				role: message.role,
				toolCallId: message.toolCallId,
				toolName: message.toolName,
				isError: message.isError,
				content,
			}
		: { role: message.role, content };
}
