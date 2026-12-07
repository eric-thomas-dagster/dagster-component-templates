# checkpoint

The **answer-receipt / checkpoint gate** for a data-answering agent. Before a data-backed answer can be treated as *accepted*, the agent submits
an **answer receipt** (question, answer, metric, definition, numbers cited, context commit) through a `submit_artifact` MCP tool. The receipt is
re-verified by 5 deterministic checks — plus any pluggable LLM-judge verifiers you configure — and nothing is ever trusted from the submission
snapshot: a receipt asset re-runs every verifier against the **live current context** every time it materializes, so drift since submission shows
up on re-materialization.

```yaml
type: dagster_community_components.CheckpointComponent
attributes:
  asset_name: metric_answer
  upstream_asset_key: context_analyst_corpus
  gated_asset_key: context_analyst_agent
  gated_tool_patterns: [run_query, run_metric]
  ledger: s3://my-bucket/checkpoints
  metric_definitions:
    weekly_active_users: metrics/wau.sql
  context_sha_source:
    kind: command
    command: ["git", "rev-parse", "HEAD"]
    cwd: /opt/dagster/context
  mcp_server_resource_key: checkpoint_tools
```

## What you get

| Output | |
|---|---|
| `{asset_name}_receipt` asset | one `DynamicPartitionsDefinition` partition per submitted receipt; `deps=[upstream_asset_key]`; one blocking `AssetCheckSpec` per verifier. Re-verifies against the live current context on every materialization and emits a markdown receipt. |
| `{asset_name}_accepted` asset | same partitions, `deps=[{asset_name}_receipt]`, no checks of its own — Dagster's own blocking-check semantics (not logic in this component) are what keep a rejected receipt's downstream from ever materializing. |
| Sensor (`default_status=RUNNING`) | diffs every ledger receipt_id against `instance.get_dynamic_partitions(...)`; for each new id, issues both an `AddDynamicPartitionsRequest` and a `RunRequest(partition_key=i)` in the same `SensorResult`. |
| Blocking gate check (`{asset_name}_checkpoint_gate`) | attaches to `gated_asset_key` (e.g. a `litellm_agent` asset). Reads that asset's latest materialization's `tool_calls` metadata; if any call's namespaced tool name (`{server}__{tool}`) ends with a configured `gated_tool_patterns` entry, the run must have an accepted checkpoint receipt or the check fails. |
| `submit_artifact` MCP tool | `question`, `answer`, `metric`, `definition_from`, `numbers_cited`, `context_commit`, `group_by_filters`, `no_definition_reason`. The run_id comes from MCP's out-of-band request `_meta` (`dagster_run_id`) — never a tool argument a prompt could spoof. Returns `{accepted, flavor, receipt_id, attempt, checks, feedback}`. |

## The 5 built-in deterministic verifiers

| Verifier | Passes when |
|---|---|
| `uses_a_defined_metric` | `metric` is set, OR `no_definition_reason` explicitly justifies not using one |
| `definition_file_matches` | `definition_from` matches the registered `metric_definitions[metric]` (soft-checks only that it was supplied when no registry is configured) |
| `numbers_reproduce` | every number in `numbers_cited` reproduces within `abs(n - h) <= 0.01` against a **fresh** re-query (`reproduction_source`) — skipped (passes) when unconfigured |
| `answer_states_the_numbers` | every cited number actually appears in `answer`, in some plausible textual form (`.2f` / `.1f` / `.0f` / plain `str()`) |
| `context_is_current` | `context_commit[:7] == <live current context sha>[:7]`, resolved fresh every time (`context_sha_source`) — skipped (passes) when unconfigured |

Plus any number of pluggable `judge_verifiers`: a free-text `criterion` + `minimum_score`, scored by any litellm-supported model (`model`,
`api_key_env_var` — this repo's standard litellm shape).

## Severity and outcome flavor

Every verifier — the 5 built-ins (via `verifier_severity`) and each judge verifier (via its own `severity` field) — has a `severity` of
`'blocking'` (the default for all of them) or `'warning'`. This reuses Dagster's own asset-check blocking mechanism directly: a `'blocking'`
verifier's `AssetCheckSpec` gets `blocking=True` (a failure halts the accepted asset, same as Dagster's own blocking-check semantics always did);
a `'warning'` verifier gets `blocking=False` (it still runs and reports its own pass/fail, it just never halts anything by itself). A judge
verifier is the natural candidate to mark `'warning'` — its score is inherently softer and more subjective than the 5 deterministic checks.

Each submission/receipt gets an overall 3-way `flavor`:

- **`failure`** — any blocking-severity verifier failed.
- **`warning`** — no blocking verifier failed, but at least one warning-severity verifier did.
- **`success`** — zero failures at all.

`flavor` is recorded in the ledger entry, shown as an `**Outcome:**` line near the top of the receipt markdown, surfaced as a `flavor`
materialization-metadata key, and returned by `submit_artifact` alongside `accepted` (`accepted = flavor != "failure"`). Leave every severity at
its default and `flavor` collapses to exactly today's binary accept/reject — `'warning'` can never fire unless you configure it.

## How it fits

A data-answering agent (e.g. a `litellm_agent` with SQL/metric tools) calls `submit_artifact` mid-run once it has an answer ready to claim as
data-backed. The sensor picks up the new receipt, materializes it (re-verifying against live current context), and — once accepted — the
`{asset_name}_accepted` asset confirms it downstream. The blocking gate check on the agent's own asset is what actually enforces the rule: a run
that called a gated tool but never got an accepted receipt fails its own materialization check.

**Verified:** all 5 deterministic verifiers against constructed receipt/context fixtures (tolerance math, format-variant text matching,
short-sha matching across file/env/subprocess `context_sha_source` kinds); the 3-part asset structure through
`dagster.components.testing.create_defs_folder_sandbox` + `build_all_defs` (a submitted receipt is picked up by the real sensor, materializes
with per-verifier checks, and Dagster's own blocking-check semantics halt the accepted asset on rejection); the blocking gate check against a
constructed `litellm_agent`-shaped `tool_calls` payload (double-underscore namespacing); the stdio MCP server launched as a real subprocess and
called through a real MCP `ClientSession`, confirming the `run_id` mechanism (`session.call_tool(..., meta={"dagster_run_id": ...})`) is what
reaches `submit_artifact`. Mocked: only the `judge_verifiers` `litellm.completion` call (no free/local judge backend exists).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Base name; produces '{asset_name}_receipt' and '{asset_name}_accepted' assets sharing one DynamicPartitionsDefinition, plus a sensor and a blocking check on gated_asset_key. |
| `upstream_asset_key` | `str` | The corpus/upstream asset this answer is gated on -- a lineage-only dep of the receipt asset. |
| `gated_asset_key` | `str` | The agent asset the blocking checkpoint-gate check attaches to. Its LATEST materialization's 'tool_calls' metadata (litellm_agent's exact shape) is inspected. |
| `ledger` | `str` | fsspec URL for the receipt ledger root (e.g. 's3://bucket/prefix', or a local path). |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['checkpoint', 'verification']. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `gated_tool_patterns` | `List[str]` | `lambda: ['run_query', 'run_metric']()` | Substrings matched via str.endswith(...) against each tool_calls entry's namespaced 'tool' value (e.g. 'context_analyst_sql_tools__run_query' matches 'run_query'). A match means this run needed a receipt. |
| `ledger_options` | `Dict[str, str]` | — | Extra fsspec storage_options (region, endpoint_url, key/secret -- e.g. a MinIO-style S3-compatible override). |
| `metric_definitions` | `Dict[str, str]` | — | metric name -> the definition_from value a receipt citing that metric must match. Unset: definition_file_matches only checks that definition_from was supplied. |
| `reproduction_source` | `Dict[str, Any]` | — | {database_url_env_var, sql}. sql is .format()-ed with the receipt's metric/context_commit/question plus group_by_filters; every numeric cell of the result is compared against numbers_cited (tolerance 0.01). Unset: number… _(full docs in schema.json + component README)_ |
| `context_sha_source` | `Dict[str, Any]` | — | {kind: file\|env\|command, ...}. file: {path (fsspec URL), json_key?}. env: {env_var}. command: {command (list or str), cwd?} -- stdout is the current context sha. Unset: context_is_current is skipped (passes). |
| `judge_verifiers` | `List[JudgeVerifierSpec]` | — | Extra pluggable judge verifiers alongside the 5 built-in deterministic ones. |
| `verifier_severity` | `Dict[str, str]` | — | {built-in verifier name: 'blocking' \| 'warning'} -- overrides a built-in verifier's default severity ('blocking' for all 5 unless listed here; a judge verifier sets its own `severity` field directly on its own entry in… _(full docs in schema.json + component README)_ |
| `sensor_minimum_interval_seconds` | `int` | `30` | Minimum seconds between sensor evaluations. |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource (python -m this module, with CHECKPOINT_* env vars set from this component's own settings) under this key. Any mcp_servers-aware component (e.g. litellm_agent) ca… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)
