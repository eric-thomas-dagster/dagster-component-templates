# dagster_instance_tools

"Ask the pipeline": read-only tools over the Dagster instance so an agent can answer *why is this asset stale / failing?* with real data.

| Tool | Answers |
|---|---|
| `list_recent_failures(hours, limit)` | failed runs: failed step keys, root-cause error class + first message line (prefers a failure-observation-contract AssetObservation logged by the failing component over the STEP_FAILURE event's own error chain -- the latter's outermost frame is Dagster's "Execution of step ... failed" wrapper), asset keys |
| `list_recent_runs(hours, status, limit)` | recent runs of ANY status (not just FAILURE) -- run_id/job_name/status/timings. Answers "what ran" / "did X succeed", which `list_recent_failures` alone can't: an agent with only that tool, seeing zero failures, has wrongly concluded everything succeeded, when really nothing had run at all. |
| `run_counts(hours, limit)` | counts of runs by status in the window, e.g. `{"counts": {"SUCCESS": 12, "FAILURE": 1}, "total": 13}` -- the direct answer to "how many runs succeeded/failed today". `truncated: true` means more runs exist in the window than `limit` returned; raise `limit` for an exact count on a busy instance. |
| `get_run_summary(run_id)` | status, timings, steps, failed-step error excerpt (redacted, truncated), tags |
| `get_run_logs(run_id, level, max_lines)` | tail of event-log messages, secrets redacted |
| `asset_status(asset_key)` | last materialization (time/run/data+code version), later failed run, `last_failure` (reason, error class/message, run, partition; from a real failure event if the storage keeps one, else a failure observation logged by our components, else the failed run; see `docs/failure_observation_contract.md`), partition counts, latest check results |
| `asset_lineage(asset_key, depth, direction)` | upstream/downstream assets |
| `stale_assets(limit, max_age_hours)` | stale assets (data-version staleness, or age/failed-run based) |
| `list_assets_owned_by(identity)` | which assets list `identity` (an email, or a literal `team:<name>`) in their own `owners` catalog metadata -- exact, case-insensitive match, no fuzzy matching. Requires `definitions_module` (owners live on AssetSpec, not the event log -- no degraded fallback). |
| `receipt_stats(asset_key, window_hours)` | optional: how answers built from the asset turned out (ContextReceiptStore) |

Every result is a compact dict; failures come back as `{"error": "..."}` (bad run id, unknown tool, disabled tool), never as an exception. `asset_key` is `a/b/c` (path joined by `/`).

## Wiring it into agentic_pipeline

`tool_use_loop`, `mcp_call` and `agent_call` get tools **only from MCP servers** (stdio / http / sse / fastmcp); there is no plain-callable tool mechanism. So `component.py` is itself a stdio MCP server (`pip install mcp`; verified with mcp 1.30.0 and 2.3.0 -- the server picks `MCPServer` (2.x) or `FastMCP` (1.x) automatically). It finds the instance through `DAGSTER_HOME`.

```yaml
- id: diagnose
  op: tool_use_loop
  model: gpt-5.4-mini
  api_key_env_var: OPENAI_API_KEY
  prompt_template: "Why is the asset `orders` stale or failing? Check status, the failing run's logs, and upstream lineage. Answer in 3 sentences."
  mcp_servers:
    - name: dagster
      type: stdio
      command: [python, /abs/path/to/assets/ai/dagster_instance_tools/component.py]
      env:
        DAGSTER_HOME: /abs/path/to/dagster_home
        DAGSTER_INSTANCE_TOOLS_ALLOW: "list_recent_failures,get_run_summary,get_run_logs,asset_status,asset_lineage"
        DAGSTER_INSTANCE_TOOLS_DEFINITIONS_MODULE: my_project.definitions   # optional, see below
```

Tools are namespaced by the loop as `dagster__asset_status`, etc. Server env vars: `DAGSTER_HOME` (required), `DAGSTER_INSTANCE_TOOLS_ALLOW` (csv), `..._MAX_CHARS` (default 8000), `..._DEFINITIONS_MODULE` (`pkg.mod[:attr]`), `..._RECEIPT_STORE` (`pkg.mod:factory`, a zero-arg callable returning a ContextReceiptStore; enables `receipt_stats`). The server only exposes the allowed tools. The process must use the same Python env as your project if you set a definitions module.

## As a Dagster resource

```yaml
type: dagster_community_components.DagsterInstanceToolsComponent
attributes: {allow: [asset_status, get_run_summary], definitions_module: my_project.definitions}
```
`context.resources.dagster_instance_tools.call("asset_status", {"asset_key": "orders"})`. With `store_resource_key` set, the named resource (a ContextReceiptStore) powers `receipt_stats`.

## Referencing it by key (`mcp_server_resource_key`)

Agents pick an MCP server by `server_resource_key` only -- the inline `command: [python, /abs/path/to/component.py]` shape above works, but every `mcp_servers:` entry that wants this toolset has to repeat `DAGSTER_HOME`/`DAGSTER_INSTANCE_TOOLS_*` by hand. Set `mcp_server_resource_key` on the component instead, and it registers a second, [`MCPServerResource`](../../../resources/mcp_server_resource)-shaped resource under that key -- built from this component's own `allow`/`max_result_chars`/`definitions_module` settings. `DAGSTER_HOME` and `DAGSTER_CLOUD_DEPLOYMENT_NAME` are read from the environment at **run time** (every time a consumer resolves this resource and calls its `.model_dump()`, not once at component load), same mechanism `dagster_workflow_tools` uses.

Inside a Dagster+ agent process, `main()` scopes the instance to one deployment via `instance.ref_for_deployment(DAGSTER_CLOUD_DEPLOYMENT_NAME)` when that env var is set -- the agent's own `DagsterInstance.get()` otherwise serves every deployment it manages, which read tools (listing runs, asset status) can return confusingly across, the same multi-deployment ambiguity `dagster_workflow_tools` hit for launching runs. `DAGSTER_CLOUD_DEPLOYMENT_NAME` is forwarded automatically, no need to list it in `mcp_extra_env_vars`.

MCP's stdio client doesn't inherit anything else from the current environment either -- if your Dagster instance's own config needs more (e.g. a Dagster+ agent's `DAGSTER_CLOUD_AGENT_LABEL`), list those names in `mcp_extra_env_vars` too, or the spawned server crashes at startup trying to resolve its instance.

```yaml
type: dagster_community_components.DagsterInstanceToolsComponent
attributes:
  resource_key: dagster_instance_tools
  mcp_server_resource_key: dagster_instance_tools_mcp
  allow: [list_recent_failures, get_run_summary, get_run_logs, asset_status, asset_lineage]
  definitions_module: my_project.definitions
```

Then, in any MCP-aware component instead of an inline `server:`:
```yaml
server_resource_key: dagster_instance_tools_mcp
```

`store_resource_key` (and so `receipt_stats`) isn't available through this path -- it resolves an in-process Dagster resource, which a separately spawned stdio server can't reach; a spawned server needing it would set its own `DAGSTER_INSTANCE_TOOLS_RECEIPT_STORE` (`pkg.mod:factory`) by hand.

## What needs the code location (`definitions_module`)

The instance (event log) alone cannot know the asset graph or partition set. Without `definitions_module`:
- `asset_lineage`: **upstream only**, from materialization data-provenance (assets materialized with tracked inputs); `downstream` returns a clear error.
- `asset_status.partitions`: materialized count + sample only; total / missing / failed are `null`.
- `stale_assets`: age-based (older than `max_age_hours`, or a failed run after the last materialization) instead of data-version staleness -- the result's first two fields are `data_version_staleness_available: false` and a `note` saying so plainly (an asset with no reason listed may still be stale by data version; a model skimming a long `assets` list won't miss this the way a trailing-field note was easy to miss).
- check results: discovered from the asset's last materialization run and recent check evaluations.

With it: full graph lineage, partition total/failed/missing, and Dagster's own data-version staleness (uses a private `dagster._core` resolver; falls back to age-based if unavailable).

## Safety

- Read-only: only instance read APIs are called; nothing launches, terminates, wipes or reports.
- `redact_text`: masks `Authorization` headers / `Bearer` tokens, `key=value` pairs with secret-looking keys (token, secret, password, api_key, ...), URL passwords, common credential shapes (sk-, ghp_, xox*, AKIA, JWT, private keys) and long base64/hex blobs. Applied to log lines and error text, and again to every result before it is returned. It is heuristic: treat it as a safety net, not a guarantee.
- `allow` is a hard list; `max_result_chars` bounds every result; each call logs `dagster_instance_tools call tool=... args=...` on logger `dagster_instance_tools.audit` (never results).

## Limits
- Logs are event-log messages only; compute stdout/stderr captures are not included.
- Built and tested against dagster 1.13 on an OSS `DagsterInstance` (local sqlite). Not verified against Dagster+ (it is the same instance API, but unconfirmed) or a remote Postgres instance.
- The new-style `FreshnessPolicy` state is surfaced in `asset_status.freshness` best-effort (untested; the freshness daemon populates it).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"dagster_instance_tools"` | Resource key the toolset is registered under |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `allow` | `List[str]` | — | `f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}."` |
| `max_result_chars` | `int` | `8000` | Upper bound on the serialized size of any tool result. |
| `definitions_module` | `str` | — | Optional 'pkg.module[:attr]' that yields your Definitions (attr defaults to `defs`). Enables downstream lineage, partition totals/missing, data-version staleness. Without it those degrade to event-log-only answers. |
| `store_resource_key` | `str` | — | Optional resource key of a ContextReceiptStore; enables the receipt_stats tool. |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/env shape as MCPServerResource) under this key, built from this component's own settings -- python -m this module, with the DAGSTER_INSTAN… _(full docs in schema.json + component README)_ |
| `mcp_extra_env_vars` | `List[str]` | — | mcp_server_resource_key only. Extra env var NAMES to copy (their current value, read fresh every time a consumer resolves the resource) from this process into the spawned MCP server's env. MCP's stdio client does not inh… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)
