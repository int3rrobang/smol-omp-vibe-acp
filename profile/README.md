# Dedicated Vibe profile for the `vibe-acp` provider

The `vibe-acp` provider drives an installed [Mistral Vibe](https://github.com/mistralai/mistral-vibe)
CLI as an omp agent transport. omp exposes its own tools to the Vibe session
through a loopback MCP bridge (server alias `omp`), so a Vibe session can call
`omp_bash`, `omp_read`, connector tools, and so on.

By default Vibe still has its own tool loop: its `bash`, `read_file`, `edit`,
`task`, connectors and MCP servers are all active alongside the bridge. That is
fine for delegation, but it means two tool surfaces with two permission models
and duplicated connectors. This profile strips Vibe down to the bridge alone,
which makes omp the single tool authority — "true provider" mode.

## What this profile changes

| Setting | Effect |
| --- | --- |
| `enabled_tools = ["omp_*"]` | Only tools from the `omp` MCP server stay active; every Vibe built-in tool is disabled |
| `enable_connectors = false` | Vibe's managed connectors are not loaded (omp's connectors replace them) |
| `enable_mcp = true` | Required: the omp bridge is delivered as an ACP session MCP server |

Everything else — models, theme, thinking levels — is inherited from Vibe's
defaults. Add your own keys here if you want a pinned `active_model`, an
allowlist, or a different `[tools.*]` policy.

## Setup

1. Copy this directory to a stable location:

   ```shell
   mkdir -p ~/.vibe-profiles
   cp -R contrib/vibe-acp-profile ~/.vibe-profiles/omp
   ```

2. Point omp's Vibe child at it. `VIBE_ACP_HOME` is read by the provider and
   exported to `vibe-acp` as `VIBE_HOME`, so only omp-spawned Vibe processes use
   the profile; your normal `vibe` CLI keeps using `~/.vibe`.

   ```shell
   export VIBE_ACP_HOME="$HOME/.vibe-profiles/omp"
   ```

   Per-run alternative:

   ```shell
   VIBE_ACP_HOME="$HOME/.vibe-profiles/omp" omp
   ```

3. Provide credentials. The profile is a fresh Vibe home, so it has no stored
   sign-in:

   ```shell
   export MISTRAL_API_KEY="..."
   ```

   Alternatively run `VIBE_HOME="$HOME/.vibe-profiles/omp" vibe` once to sign in
   inside the profile.

4. Select a model, for example `vibe-acp/mistral-medium-3.5`, or delegate a
   subagent with `^vibe-acp/mistral-medium-3.5`.

## Verify

Ask the session to list its tools, or prompt something that needs a tool, for
example "use your bash tool to print pwd". In true-provider mode the call must
arrive as `omp_bash` and resolve through omp's own tool loop, so omp's approval
prompt (when enabled) is what you see, and the result comes back from omp, not
from Vibe.

Vibe writes its log to `$VIBE_ACP_HOME/logs/vibe.log`; the MCP server it
connected to appears there with the `omp` alias.

## Caveats

- The profile home has its own `trusted_folders.toml`, sessions and caches.
  Vibe only discovers project config files in trusted folders; a fresh profile
  therefore ignores them, which keeps omp's project configuration authoritative.
- With every Vibe tool disabled, anything the model does must go through omp's
  bridge. If the omp tool roster is empty (for example in a bare chat session
  without tools), the Vibe session has no tools at all.
- Vibe's own context management still runs; `enabled_tools` only filters which
  tools the model can see.
- `omp_*` matches the MCP server alias `omp`. If that alias changes, update the
  pattern.
- Bridge tool calls run through omp's own tool loop, so omp's approval mode
  (`tools.approvalMode`, `--approval-mode`), per-tool policy and restricted
  folders still gate them. Only Vibe-internal tool permissions auto-approve.
