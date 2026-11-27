/**
 * Opt-in timing traces for the ACP pool and per-turn latency.
 *
 * These are diagnostic only — every call is a no-op unless `VIBE_ACP_TIMING` is
 * set, which keeps the omp log clean for normal use. Set `VIBE_ACP_TIMING=1` to
 * see cold-vs-warm acquires, boot time, `newSession`/`configure` cost, and the
 * prompt-to-first-chunk latency of each turn.
 */
import { $env, logger } from "@oh-my-pi/pi-utils";

/** Whether timing traces are enabled for this process (read once at module load). */
export const timingEnabled: boolean = (() => {
	const value = $env.VIBE_ACP_TIMING?.trim();
	if (!value) return false;
	return value !== "0" && value.toLowerCase() !== "false";
})();

/** Record one timing trace; silent unless {@link timingEnabled}. */
export function timing(message: string, fields: Record<string, unknown> = {}): void {
	if (!timingEnabled) return;
	logger.debug(message, fields);
}
