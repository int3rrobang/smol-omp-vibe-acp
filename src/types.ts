/** Provider payload recorded on each assistant step so the next call can find the retained host. */
export interface VibeAcpPayload {
	type: "vibeAcp";
	/** Vibe ACP session (persisted conversation) the step ran in. */
	conversationId: string;
	/**
	 * Digest of the transcript through this step. A process that starts without the live
	 * conversation compares it with the transcript it was handed before resuming that
	 * conversation instead of replaying the whole history as text.
	 */
	digest?: string;
}

/** Narrow an unknown `providerPayload` value to {@link VibeAcpPayload}. */
export function isVibeAcpPayload(value: unknown): value is VibeAcpPayload {
	return (
		value !== null &&
		typeof value === "object" &&
		(value as { type?: unknown }).type === "vibeAcp" &&
		typeof (value as { conversationId?: unknown }).conversationId === "string"
	);
}
