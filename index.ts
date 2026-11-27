/**
 * index.ts
 *
 * Entry point for the Mistral Vibe (`vibe-acp`) provider plugin for oh-my-pi.
 * Registers the `vibe` provider with its ACP transport, loopback MCP bridge,
 * warm-process daemon, and ACP-derived model/effort discovery.
 */

export { default } from "./src/index.ts";
export { defaultVibeDaemonPool, resolveVibeAcpBinary, VibeDaemonPool } from "./src/daemon.ts";
export * from "./src/profile.ts";
export { VibeAcpHost } from "./src/host.ts";
export { type StepBilling, type StepRates, VibeStepWriter } from "./src/step-writer.ts";
export * from "./src/types.ts";
