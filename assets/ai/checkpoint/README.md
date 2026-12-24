# checkpoint

The **answer-artifact / checkpoint gate** for a data-answering agent. Before a data-backed answer can be treated as *accepted*, the agent submits
an **answer artifact** (question, answer, metric, definition, numbers cited, context commit) through a `submit_artifact` MCP tool. The artifact is
re-verified by 5 deterministic checks — plus any pluggable LLM-judge verifiers you configure — and nothing is ever trusted from the submission
snapshot: an artifact asset re-runs every verifier against the **live current context** every time it materializes, so drift since submission shows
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
| `{asset_name}_artifact` asset | one `DynamicPartitionsDefinition` partition per submitted artifact; `deps` = every key in `upstream_asset_key`/`upstream_asset_keys` (a string or a list); one blocking `AssetCheckSpec` per verifier. Re-verifies against the live current context on every materialization and emits a markdown artifact. |
| `{asset_name}_accepted` asset | same partitions, `deps=[{asset_name}_artifact]`, no checks of its own — Dagster's own blocking-check semantics (not logic in this component) are what keep a rejected artifact's downstream from ever materializing. |
| Sensor (`default_status=RUNNING`) | diffs every ledger artifact_id against `instance.get_dynamic_partitions(...)`; for each new id, issues both an `AddDynamicPartitionsRequest` and a `RunRequest(partition_key=i)` in the same `SensorResult`. |
| Blocking gate check (`{asset_name}_checkpoint_gate`) | attaches to `gated_asset_key` (e.g. a `litellm_agent` asset). Reads that asset's latest materialization's `tool_calls` metadata (litellm_agent) and any `<step>__tool_call_trace` metadata (agentic_pipeline step assets, e.g. a `tool_use_loop` step); if any call's namespaced tool name (`{server}__{tool}`) ends with a configured `gated_tool_patterns` entry, the run must have an accepted checkpoint artifact or the check fails. |
| `submit_artifact` MCP tool | `question`, `answer`, `metric`, `definition_from`, `numbers_cited`, `context_commit`, `group_by_filters`, `no_definition_reason`. The run_id comes from MCP's out-of-band request `_meta` (`dagster_run_id`) — never a tool argument a prompt could spoof. Returns `{accepted, flavor, artifact_id, attempt, checks, feedback}`. |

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

## Reproducing numbers (`reproduction_source`)

**`kind: sql`** (the default) runs your own SQL template against `database_url_env_var`'s SQLAlchemy URL. Its `{placeholders}` (`metric`,
`context_commit`, `question`, plus the artifact's `group_by_filters` keys) come from the agent's submission, so they are never pasted into the
SQL as raw text:

- a placeholder in single quotes is sent as a bound parameter: `WHERE metric_name = '{metric}'` runs as `WHERE metric_name = :cp_0`;
- an unquoted placeholder (`SELECT {metric} FROM ...`) is filled in only when its value is a plain number or identifier
  (`[A-Za-z_][A-Za-z0-9_]*`, dots allowed). Anything else fails `numbers_reproduce` instead of reaching the database.

```yaml
reproduction_source:
  database_url_env_var: WAREHOUSE_URL
  sql: "SELECT value FROM metric_values WHERE metric_name = '{metric}' AND region = '{region}'"
```

**`kind: context_sql_tool_server`** runs the context repo's own metric SQL (`run_metric`) in a `context_sql_tool_server` subprocess, so the
metric is defined in one place. Set exactly one backend: `duckdb_path`, or `warehouse` plus that warehouse's fields, using the same names as on
`context_sql_tool_server`. Credentials are env var names, read by the subprocess when it connects:

```yaml
reproduction_source:
  kind: context_sql_tool_server
  context_repo: my-org/business-context
  context_github_token_env_var: GITHUB_TOKEN
  warehouse: snowflake
  snowflake_account_env_var: SNOWFLAKE_ACCOUNT
  snowflake_user_env_var: SNOWFLAKE_USER
  snowflake_password_env_var: SNOWFLAKE_PASSWORD
  snowflake_database: ANALYTICS
  snowflake_schema: MARTS
```

`sql_resource_key` is not supported here: the subprocess has no Dagster resources to look it up in.

## The judge verifier: scoring, columns, ordering, caching, fail-closed, off-switch

A judge verifier is an LLM call, not a deterministic check — it's hardened accordingly:

- **Strict scoring rubric.** Every judge call is anchored to an explicit, strict 0.0–1.0 rubric (`_JUDGE_SCORING_RUBRIC`) on top of your free-text
  `criterion` — not just "score 0-10, pass at minimum_score" in a vacuum. Any unsupported, fabricated, or unverifiable statement in the answer must
  score 0.0–0.3, and the model is told to round DOWN to the lower band whenever genuinely unsure (a false pass is worse than a false fail here).
  This closes a real failure mode: a lenient free-text-only prompt let a genuine overclaim score *exactly* at the `minimum_score` threshold.
- **Column awareness.** When `reproduction_source` is configured, the judge prompt also lists that query's own result-set columns ("AVAILABLE
  COLUMNS") — reusing the SAME query already run for `numbers_reproduce`, not a second one. A claim referencing a field that isn't actually in
  that column list (e.g. "the region breakdown shows…" when there's no `region` column) must score 0.0–0.3.
- **Runs only after deterministic checks pass.** A judge verifier is invoked ONLY once every blocking-severity deterministic verifier has already
  passed — never unconditionally/in parallel. If a blocking-severity deterministic verifier has already failed, every judge verifier is skipped
  entirely (no litellm call, no cost) and reported as `"skipped: a blocking-severity deterministic verifier already failed; judge not invoked"`.
- **Cached by a hash of the inputs.** A judge result is cached at `{ledger_root}/.judge_cache/{sha256(model + prompt)}.json`, next to the ledger
  (same fsspec root). The cache key is `sha256(model id + the EXACT prompt text sent to litellm)` — the prompt itself already fully encodes the
  criterion, question, answer, rubric, and column list, so the key can never drift out of sync with what the model actually saw, and changing the
  rubric (as this release did) naturally invalidates old entries. `minimum_score` is deliberately NOT part of the key: only the score/reasoning are
  cached, and the pass/fail cutoff is re-applied fresh every time — so changing `minimum_score` later re-uses the same cached score instead of
  re-paying for an identical LLM call.
- **Fails closed on API errors.** A litellm call that raises (network error, rate limit, unparseable response, even a missing `litellm` package)
  is a **FAILED** verifier, never a silently-passed or silently-skipped one (`detail` starts with `"judge error: ..."`). A failed call is never
  cached, so a transient error can't poison a later, successful retry at the identical input.
- **Usage metadata.** Each judge verifier's AssetCheckResult carries `llm/model`, `llm/prompt_version` (from the spec's optional
  `prompt_version`), `llm/input_tokens`, `llm/output_tokens`, `llm/cost_usd` (litellm's `completion_cost`), `llm/calls_made` and
  `llm/cache_hits` — the same `llm/*` keys `litellm_batch_completion`, `litellm_agent` and `llm_judge` emit. A cache hit reports 0 tokens/cost;
  a token/cost key the provider didn't report is omitted, never an error.
- **Off-switch.** `judge_enabled: false` (component field, default `true`) disables every judge verifier entirely — each one's own check passes
  trivially and no litellm call is ever made; the 5 deterministic verifiers always still run regardless. The `CHECKPOINT_JUDGE_ENABLED` env var
  (`false`/`off`/`0`/`no` disables; anything else, or unset, leaves the field's own value in effect) is checked at verify-time as an additional
  ops-level kill-switch, for quick disabling without redeploying the component's own YAML config. Judges run only when BOTH allow it: the env
  var can turn judges off but never back on over `judge_enabled: false`. With `mcp_server_resource_key` set, the spawned `submit_artifact`
  server inherits the deployment's `CHECKPOINT_JUDGE_ENABLED` (the component only writes the key into the server's env when
  `judge_enabled: false`), so the off switch applies at submission time too, not just on the artifact asset.

## Severity and outcome flavor

Every verifier — the 5 built-ins (via `verifier_severity`) and each judge verifier (via its own `severity` field) — has a `severity` of
`'blocking'` (the default for all of them) or `'warning'`. This reuses Dagster's own asset-check blocking mechanism directly: a `'blocking'`
verifier's `AssetCheckSpec` gets `blocking=True` (a failure halts the accepted asset, same as Dagster's own blocking-check semantics always did);
a `'warning'` verifier gets `blocking=False` (it still runs and reports its own pass/fail, it just never halts anything by itself). A judge
verifier is the natural candidate to mark `'warning'` — its score is inherently softer and more subjective than the 5 deterministic checks.

Each submission/artifact gets an overall 3-way `flavor`:

- **`failure`** — any blocking-severity verifier failed.
- **`warning`** — no blocking verifier failed, but at least one warning-severity verifier did.
- **`success`** — zero failures at all.

`flavor` is recorded in the ledger entry, shown as an `**Outcome:**` line near the top of the artifact markdown, surfaced as a `flavor`
materialization-metadata key, and returned by `submit_artifact` alongside `accepted` (`accepted = flavor != "failure"`). Leave every severity at
its default and `flavor` collapses to exactly today's binary accept/reject — `'warning'` can never fire unless you configure it.

## Ledger store: files or SQL

`ledger` is an fsspec URL (`s3://bucket/prefix`, a local path, `memory://...`; one JSON file per artifact) or a
SQLAlchemy database URL (`postgresql://...`, `sqlite:///...`). With a database URL the ledger is two tables,
`checkpoint_artifacts` and `checkpoint_judge_cache`, created on first use. `ledger_options` takes `table_prefix`,
`schema` and `engine_kwargs` there. Keep the URL (and its password) out of YAML with `ledger_url_env_var: CHECKPOINT_DB_URL`:
the component and its `submit_artifact` MCP server both read that env var at run time. A Postgres ledger needs a
driver such as `psycopg2-binary`.

```yaml
ledger_url_env_var: CHECKPOINT_DB_URL   # e.g. postgresql://user:pass@host:5432/db
```

## Gating agentic_pipeline steps

The gate reads tool calls from litellm_agent's `tool_calls` metadata and from agentic_pipeline's per-step
`<step>__tool_call_trace` metadata (a `tool_use_loop` step, or a routed specialist that uses tools). Put the step's
asset (`<asset_name_prefix>_<step id>`) in `gated_asset_keys`. agentic_pipeline sends the run id as MCP request
`_meta`, so a `submit_artifact` call from that step's tools counts for that run. An `mcp_call` step records no tool
name in its metadata; to gate one, use `gate_mode_overrides: {<asset>: always_require_artifact}`.

## How it fits

A data-answering agent (e.g. a `litellm_agent` with SQL/metric tools) calls `submit_artifact` mid-run once it has an answer ready to claim as
data-backed. The sensor picks up the new artifact, materializes it (re-verifying against live current context), and — once accepted — the
`{asset_name}_accepted` asset confirms it downstream. The blocking gate check on the agent's own asset is what actually enforces the rule: a run
that called a gated tool but never got an accepted artifact fails its own materialization check.

**Verified:** all 5 deterministic verifiers against constructed artifact/context fixtures (tolerance math, format-variant text matching,
short-sha matching across file/env/subprocess `context_sha_source` kinds); the 3-part asset structure through
`dagster.components.testing.create_defs_folder_sandbox` + `build_all_defs` (a submitted artifact is picked up by the real sensor, materializes
with per-verifier checks, and Dagster's own blocking-check semantics halt the accepted asset on rejection); the blocking gate check against a
constructed `litellm_agent`-shaped `tool_calls` payload (double-underscore namespacing); the stdio MCP server launched as a real subprocess and
called through a real MCP `ClientSession`, confirming the `run_id` mechanism (`session.call_tool(..., meta={"dagster_run_id": ...})`) is what
reaches `submit_artifact`. The judge hardening pass: the strict-rubric and column-wiring text is checked directly against `_build_judge_prompt`'s
real output (no LLM call involved); skip-after-deterministic-failure, the disk cache (hit/miss call counts via a fake `litellm.completion`),
fail-closed-on-error, and both off-switch paths (`judge_enabled=False` and `CHECKPOINT_JUDGE_ENABLED`) are each confirmed against the real
`_verify_all`/`_verify_judge` functions. Mocked: only the `judge_verifiers` `litellm.completion` call itself (no free/local judge backend exists).

**Validated against a real multi-component deployment, not just this repo's own fixtures:** `hooli-data-eng-pipelines`' `hooli_agents` Slack
assistant (`eric-thomas-dagster/hooli-data-eng-pipelines` PR #267) wires `CheckpointComponent` in front of a real data-answering agent, backed
by a real `context_analyst_corpus` (`DocumentCorpusComponent` reading a GitHub-hosted business-definitions repo) and a real
`ContextSqlToolServerComponent` reproducing numbers against a warehouse. Its own test plan replayed the checkpoint against the live context
repo and confirmed: a correct answer is **accepted**; a number 1,000 off, a stale context commit, a wrong definition file, and an unsupported
claim (a judge-only failure, no deterministic verifier catches it) are each **rejected, with the specific reason** -- the exact "handles
conflicting/stale claims, doesn't just rubber-stamp a plausible-sounding answer" property a benchmark for this kind of system needs to
demonstrate, checked against a real agent and a real warehouse rather than only this component's own constructed test fixtures.

**The `question` field:** `submit_artifact`'s own tool description instructs the calling agent to submit ONLY the data-relevant question when a
turn mixed chatter with the question (e.g. "thanks, and what was Q3 revenue by region?" → submit just "what was Q3 revenue by region?"). This is
the primary fix — it's docs/prompt-guidance, since there's no reliable way to validate from inside a tool call whether chatter got through. On
top of it, a conservative, non-blocking heuristic (`_mixed_question_hint`) appends an advisory note to `feedback` when `question` looks like it
still starts with conversational lead-in text; it never affects `accepted`, `flavor`, or any verifier.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Base name; produces '{asset_name}_artifact' and '{asset_name}_accepted' assets sharing one DynamicPartitionsDefinition, plus a sensor and a blocking check on every gated asset in gated_asset_keys. |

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
| `upstream_asset_key` | `Union[str, List[str]]` | — | The corpus/upstream asset(s) this answer is gated on -- lineage-only dep(s) of the artifact asset. A string, or a list of strings (each becomes its own dep). Slash notation for multi-part keys. Merged with upstream_asset… _(full docs in schema.json + component README)_ |
| `upstream_asset_keys` | `Union[str, List[str]]` | — | Plural spelling of upstream_asset_key: a list of upstream asset keys, each a lineage-only dep of the artifact asset. Merged with upstream_asset_key (duplicates dropped). |
| `gated_asset_key` | `str` | — | Deprecated singular alias for one entry in gated_asset_keys -- still accepted, merged in automatically; prefer gated_asset_keys for new configs. |
| `gated_asset_keys` | `List[str]` | `list()` | The agent asset(s) the blocking checkpoint-gate check attaches to -- one shared ledger/metric registry gates every asset listed here (e.g. two front ends to the same answering agent, such as an analyst UI and a Slack rou… _(full docs in schema.json + component README)_ |
| `gate_mode_overrides` | `Dict[str, Literal['tool_calls', 'always_require_artifact']]` | — | {gated asset key: mode}, overriding the default 'tool_calls' mode for that one asset. 'tool_calls' (default for every asset not listed here): the gate only requires an accepted artifact if that asset's LATEST materializa… _(full docs in schema.json + component README)_ |
| `gated_tool_patterns` | `List[str]` | `lambda: ['run_query', 'run_metric']()` | 'tool_calls'-mode gated assets only. Substrings matched via str.endswith(...) against each tool_calls entry's namespaced 'tool' value (e.g. 'context_analyst_sql_tools__run_query' matches 'run_query'). A match means this… _(full docs in schema.json + component README)_ |
| `allow_unverified_when_honest` | `bool` | `false` | Default False (back-compat): an artifact that failed verification always fails the gate, period. True: the gate also passes a run whose LATEST artifact honestly reports it could not verify -- `no_definition_reason` is se… _(full docs in schema.json + component README)_ |
| `ledger_resource_key` | `str` | — | Name (resource_key) of the database connection to use, set up once in this project. The ledger is kept there, instead of in ledger or ledger_url_env_var. |
| `ledger` | `str` | — | Where the artifact ledger lives: an fsspec URL for the ledger root (e.g. 's3://bucket/prefix', or a local path), or a SQLAlchemy database URL (postgresql://..., sqlite:///...) for a SQL ledger (tables created on first us… _(full docs in schema.json + component README)_ |
| `ledger_url_env_var` | `str` | — | Name of an env var holding the ledger location (same forms as `ledger`), read at run time: the way to point the ledger at a database (e.g. a Postgres URL with a password) without putting the URL in YAML. Used when `ledge… _(full docs in schema.json + component README)_ |
| `ledger_options` | `Dict[str, Any]` | — | Extra fsspec storage_options (endpoint_url, key/secret, nested client_kwargs -- e.g. a MinIO-style S3-compatible override). A bare region_name is mapped into client_kwargs.region_name automatically (s3fs itself ignores a… _(full docs in schema.json + component README)_ |
| `metric_definitions` | `Dict[str, str]` | — | metric name -> the definition_from value an artifact citing that metric must match. Unset: definition_file_matches only checks that definition_from was supplied. Merged with metric_definitions_source (below) when both ar… _(full docs in schema.json + component README)_ |
| `metric_definitions_source` | `Dict[str, Any]` | — | Derive metric_definitions straight from the context repo instead of (or alongside) a static map -- so a new metric added upstream doesn't also need a separate change here. {context_repo ('owner/name'), context_ref? (defa… _(full docs in schema.json + component README)_ |
| `reproduction_source` | `Dict[str, Any]` | — | {kind: sql\|context_sql_tool_server, ...}. kind='sql' (default, back-compat -- the `kind` key can be omitted entirely): {database_url_env_var, sql}. sql's {placeholders} are filled from the artifact's metric/context_comm… _(full docs in schema.json + component README)_ |
| `context_sha_source` | `Dict[str, Any]` | — | {kind: file\|env\|command\|github, ...}. file: {path (fsspec URL), json_key?}. env: {env_var}. command: {command (list or str), cwd?} -- stdout is the current context sha. github: {repo ('owner/name'), ref? (branch/tag/s… _(full docs in schema.json + component README)_ |
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. The judges sign in with it instead of with their own api_key_env_var. |
| `judge_verifiers` | `List[JudgeVerifierSpec]` | — | Extra pluggable judge verifiers alongside the 5 built-in deterministic ones. |
| `judge_enabled` | `bool` | `true` | Off-switch for ALL judge_verifiers (deterministic verifiers always still run). false: every judge verifier's own check passes trivially (detail notes it was disabled) and no litellm call is ever made -- useful for debugg… _(full docs in schema.json + component README)_ |
| `verifier_severity` | `Dict[str, str]` | — | {built-in verifier name: 'blocking' \| 'warning'} -- overrides a built-in verifier's default severity ('blocking' for all 5 unless listed here; a judge verifier sets its own `severity` field directly on its own entry in… _(full docs in schema.json + component README)_ |
| `sensor_minimum_interval_seconds` | `int` | `30` | Minimum seconds between sensor evaluations. |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource (python -m this module, with CHECKPOINT_* env vars set from this component's own settings) under this key. Any mcp_servers-aware component (e.g. litellm_agent) ca… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)
