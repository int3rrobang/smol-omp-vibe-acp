# omp-vibe-acp-plugin

Mistral Vibe (`vibe-acp`) as a provider for **stock oh-my-pi**, packaged as an
omp extension. It needs no fork: the extension registers the provider, its
models, and an ACP transport at load time.

```
omp (this extension) ──spawn──► vibe-acp subprocess
        │  ACP session/new, session/prompt, session/cancel
        │  authenticated loopback HTTP MCP server ("omp" tools)
        └──◄ parallel tool calls / permission checks / usage / thinking config
```

omp's own tools are exposed to Vibe through an authenticated loopback MCP
bridge, so tool calls (including parallel batches) park the ACP turn, run in
omp, and resume on the next step. Authentication is Vibe's own: an existing
`vibe` sign-in (keyring / `~/.vibe/.env`) or `MISTRAL_API_KEY` works.

## Install

```sh
# link/install as an omp plugin (manifest: package.json#omp.extensions)
omp plugin link .

# or just point a run at the module
omp -e ./index.ts --model vibe/mistral-large-4-0

# or copy the directory into the agent extension root
cp -r . ~/.omp/agent/extensions/omp-vibe-acp-plugin
```

Requires `vibe-acp` on `PATH` (or `VIBE_ACP_PATH`) and either a signed-in Vibe
install or `MISTRAL_API_KEY`. `profile/` carries the Vibe home that makes omp the
only tool authority (`enabled_tools = ["omp_*"]`, connectors off); point
`VIBE_ACP_HOME` at a copy of it for that mode.

## Model autodiscovery

At load time the extension builds the `vibe/*` model roster without spawning a
cold Python subprocess on every startup:

1. Live ACP `configOptions` cached from the previous `vibe-acp` session
   (`~/.omp/vibe-acp-home/models-cache.json`),
2. Custom `[[models]]` aliases and pricing from Vibe's `config.toml`,
3. Built-in defaults (`vibe/mistral-large-4-0`, `vibe/mistral-medium-latest`)
   when no live cache exists yet.

If a requested model is not advertised by `vibe-acp` at session start, the
request fails explicitly rather than silently falling back to Vibe's active
model.

## Effort and cost follow the session

Vibe owns the model, its thinking ladder, and the bill, so the transport treats
the session as the source of truth instead of the omp request:

- **Effort.** omp's tiers are mapped onto the values `vibe-acp` advertises for
  the model that will run. A requested tier the ladder does not spell lands on
  the nearest supported one at or below it (`medium` → `high` on a two-tier
  GLM 5.3 or DeepSeek lane), and disabling reasoning sends the ACP `off` value.
  A request is never dropped in silence, and `off` is never chosen for a request
  that asked for reasoning.
- **Model.** When the session refuses a model switch, the step is attributed to
  the model Vibe reports as active, not the one omp asked for.
- **Cost.** A rate card for that active model produces the per-component
  estimate omp's stats read. Lanes with no card fall back to the amount
  `usage_update.cost` reports, recorded as a single total (ACP carries no
  component split), and each step is charged only the increase its own turn
  caused.

Hosted third-party SKUs (`zai-glm-5-3`, `zai-glm-5-3-flash`,
`deepseek-v4-1-flash-1017`) ship cards priced at the vendors' own list rates,
since Mistral publishes no separate per-token price for those lanes.

## Profile isolation & tool ownership

By default (when `VIBE_ACP_HOME` is unset), the transport maintains a managed
Vibe profile under `~/.omp/vibe-acp-home`. On launch it mirrors your
`~/.vibe/config.toml` (`[[models]]`, `[[providers]]`, `active_model`) and
`~/.vibe/.env`, and enforces:

- `enabled_tools = ["mcp_omp.*", "omp_*"]`
- `disabled_tools = []`
- `mcp_servers = []`
- `enable_mcp = true`, `enable_connectors = false`, `enable_pr_monitoring = false`, `enable_update_checks = false`, `enable_subagents = false`, `enable_background_processes = false`, `include_project_context = false`
- `default_approval_policy = "auto-approve"`

This hides Vibe's built-in tools, skips Vibe's subagents/background/PR/update work,
and — paired with bridge instructions injected into `<system-instructions>` —
directs the model straight to bridged `mcp_omp.*` calls (batched in parallel) without
redundant per-call approval prompts.

To override with a fully custom profile directory, set `VIBE_ACP_HOME`:

```sh
VIBE_ACP_HOME=~/.vibe-profiles/omp omp --model vibe/mistral-large-4-0 ...
```

## Why the provider is named `vibe` and the API `vibe-acp-agent`

Two names are involved and both are deliberate:

| Field       | Value            | Reason                                                                                                                                                                                                                                                     |
| ----------- | ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| provider id | `vibe`           | Model selector prefix (`vibe/<model>`). A provider named `vibe-acp` collides on builds that already ship the built-in provider: the built-in transport override rebuilds those rows with `api: "vibe-acp"` and the extension's transport is never reached. |
| API id      | `vibe-acp-agent` | `registerCustomApi` rejects built-in API names, so `vibe-acp` cannot be reused as an extension API id.                                                                                                                                                     |

`package.json` peer-depends on `@oh-my-pi/pi-ai`, `pi-utils`, and
`pi-coding-agent`; extensions import those host packages directly.

## Approvals

`initialize` is sent with the extension's capabilities only — no filesystem, no
terminal — and `requestPermission` auto-approves bridged `omp_*` calls while
rejecting any permission request carrying non-`omp` tool metadata. Bridged tool
calls park the ACP turn and resume on the next omp step, holding for up to
50 s before detaching cleanly ahead of Vibe's 60 s tool/script timeout and
delivering the late result on the same ACP session to preserve the KV cache.

## Caveats

- This extension is the only `vibe-acp` implementation: the transport
  (`src/host.ts`, `src/mcp-bridge.ts`, `src/step-writer.ts`, `src/reconcile.ts`)
  lives here, not in `packages/`, so it installs into stock omp instead of a
  fork.
- ACP reports usage and exposes model/thinking selection, but no per-request
  output-token cap, so `maxTokens` is advisory.
- One ACP session per omp session id (or unkeyed `conversationId`). Sessions
  run on a warm `vibe-acp` process pool: each active session owns a whole
  process, for two reasons. Vibe keeps one MCP catalog per process, not per
  session (`_host.py` `configure_mcp` installs "the catalog every session opened
  from now on resolves"), so a second session would be configured from the first
  one's tool groups and dispatch its calls into the first one's bridge. And Vibe
  fingerprints an MCP source per process on its bridge URL — a second bridge in
  the same process bumps that source's authorization descriptor revision and
  withdraws the routes the live session already discovered, so its next tool call
  fails `mcp_authorization_required` and every call after it `mcp_unknown_route`.
  Finished processes are recycled after
  `closeSession`, pre-warmed on
  `session_start`/`agent_end`/`before_subagent_spawn`, and evicted when idle,
  so subagents, composer predictions, and title forks skip the ~6–15 s cold
  Python boot. Sessions retire after five idle minutes, immediately when a
  turn leaves no parked tool call and no session id, or on `session_shutdown`.
