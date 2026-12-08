# `SqlServerStoredProcedureWorkspaceComponent`

Wrap plain **T-SQL stored procedures** on an on-prem SQL Server estate as Dagster assets — the T-SQL equivalent of `ssis_workspace` (SSISDB packages), for shops that run ETL directly out of stored procedures instead of (or alongside) SSIS. Many SQL Server estates have both; this component and `ssis_workspace` are siblings, not alternatives.

## When to use this

- You have T-SQL stored procedures doing ETL on SQL Server, currently kicked off by SQL Server Agent jobs, and want Dagster to own their orchestration + observability.
- You're mid-migration off a legacy scheduler and want Dagster to run the stored procedures during parallel-run periods.
- You want stored procedures to appear in the same asset graph as downstream Snowflake mart tables, dbt models, and BI reports.

## Full workspace shape (parity with other workspace components)

- **`@public`** class + `StateBackedComponent` caching (discovery cached to disk via `write_state_to_path`; refresh with `dg utils refresh-defs-state`).
- **`assets_by_procedure:`** — per-procedure overrides keyed by qualified name (`<schema>.<procedure>`), including real run-order `deps:` between procedures (SQL Server has no native concept of inter-procedure dependency). Mirrors the official `dagster-databricks` `DatabricksWorkspaceComponent.assets_by_task_key` shape.
- **`procedure_selector:`** — filter by schema / include / exclude fnmatch patterns.
- **`action: execute` is subsettable** (`can_subset=true`) — materializing one procedure runs only that procedure (plus any `assets_by_procedure` dependency ahead of it, in dependency order), not every discovered procedure.
- **`polling_sensor:`** — poll `msdb.dbo.sysjobhistory` for SQL-Agent-triggered runs and emit `AssetObservation`.
- **`demo_mode:`** — skip the real SQL Server connection entirely; discovery, execute, and the sensor all run a synthetic/simulated path instead. Use to smoke-test the whole shape (including `can_subset` ordering and `assets_by_procedure`) with no SQL Server available.

## Connection options

Either supply a full SQLAlchemy URL via `connection_string_env_var`:

```yaml
connection:
  connection_string_env_var: SQL_SERVER_URL   # value e.g. mssql+pyodbc://svc:pw@sql-01/Canvas?driver=ODBC+Driver+18+for+SQL+Server
```

...or the flat fields (component builds the pyodbc URL):

```yaml
connection:
  server:   "{{ env.SQL_SERVER }}"
  database: Canvas
  user:     "{{ env.SQL_USER }}"
  password: "{{ env.SQL_PASSWORD }}"
  driver:   "ODBC Driver 18 for SQL Server"
  trust_server_certificate: true                 # only for lab servers
```

## Per-partition connection routing — N sites, one schema

For shops running the SAME stored procedures against several parallel SQL Server instances (one per site), `connection.connection_string_by_partition` routes each partition value to its own connection string instead of needing one component instance per site:

```yaml
partition_type: static
partition_values: "site_a, site_b, site_c"

connection:
  connection_string_by_partition:
    values:
      site_a: SITE_A_SQL_SERVER_URL
      site_b: SITE_B_SQL_SERVER_URL
      # site_c intentionally omitted — falls back to connection_string_env_var / the flat fields below
  connection_string_env_var: DEFAULT_SQL_SERVER_URL
```

Each value in `values` names an env var holding that site's own full SQLAlchemy URL (same shape `connection_string_env_var` already takes) — never a raw connection string literal. A partition value missing from `values` falls back to `connection_string_env_var` / the flat `server`/`user`/`password` fields if either is set, else raises.

This component only supports single-axis partitioning (`partition_type`, no `MultiPartitionsDefinition`/`partition_dimensions`), so a partition key is already the bare site value — there's no combined multi-partition key to disambiguate. That's why, unlike `dlt_load_collection`'s own `connection_string_by_partition` (which pairs with a required `partition_static_dimension` to pull one dimension out of a `MultiPartitionKey`), this component accepts an optional `dimension` key in the same dict shape (for field-shape parity across the catalog) but ignores it — there's nothing to disambiguate here. Validated at config time: `connection_string_by_partition` requires a `values` mapping.

Discovery (`sys.procedures`/`sys.schemas`) and the `polling_sensor` are unpartitioned and always use the static `connection_string_env_var` / flat fields — only `action: execute` resolves a connection per-partition, since that's the only path with a real partition key to route on.

## assets_by_procedure — per-procedure overrides, dependencies, and parameters

```yaml
assets_by_procedure:
  dbo.LoadSilverClaims:
    key: silver/claims
    group_name: silver
    params:
      BusinessDate: "{partition_key}"
    sql_agent_job_name: "Nightly - Load Silver Claims"
  dbo.LoadGoldClaims:
    key: gold/claims
    deps: [silver/claims]
```

Keyed by the procedure's qualified name (`<schema>.<procedure>`). `key` / `group_name` / `description` / `kinds` / `owners` replace; `deps` / `metadata` / `tags` merge onto whatever the default spec already set. `params:` is a dict of `EXEC` parameter name → value, bound as real SQL parameters (never string-interpolated) — `{partition_key}` and `{run_id}` are substituted at execute time via plain Python string replacement, not Jinja. `sql_agent_job_name` names the SQL Agent job wrapping this procedure (if any); it's required for `polling_sensor` coverage of this specific procedure — a procedure without it is simply skipped by the sensor, not an error (most stored procedures aren't wrapped in a SQL Agent job at all).

**`params` values and numeric-looking YAML scalars (fixed).** A `params` value is passed through with its real Python type (int/float/bool/str/date), so the driver can bind it natively — on purpose, so a value like `rate: "1.50"` survives as the exact string `"1.50"` (not the float `1.5`, silently losing the trailing zero) and an unquoted `count: 5` still arrives as the int `5`. This works via `dg.Resolver.passthrough()` on the `params` field, which skips Dagster's own Jinja2/`NativeTemplate` re-parsing step that otherwise runs on *every* string value any component resolves from YAML (quoted or not) — the one tradeoff is that `{{ env.XXX }}`-style Jinja templating no longer works *inside* a `params` value specifically (put a secret in `connection`'s own `_env_var` fields instead, never in `params`).

## Actions

- **`action: noop` (default)** — external asset shape. Every discovered procedure becomes a Dagster asset, but materialize does nothing. Use this when Dagster only observes the procedures (via `polling_sensor: true`) without triggering them.
- **`action: execute`** — materialize runs `EXEC [schema].[procedure] @Param = :value` (parameters from `assets_by_procedure.params`, bound, not interpolated). **Subsettable** (`can_subset=true`): materializing one procedure in the UI (or via `dg launch --select`) executes only that procedure — if an `assets_by_procedure` dependency of it is also selected, that dependency runs first; procedures outside the current selection never run.

## Observing SQL-Agent-triggered runs

A stored procedure has no catalog of its own run history the way SSISDB does for SSIS packages — the only way to see a run SQL Agent (not Dagster) triggered is via the job that wraps it:

```yaml
assets_by_procedure:
  dbo.LoadSilverClaims:
    sql_agent_job_name: "Nightly - Load Silver Claims"
polling_sensor: true
observation_interval_seconds: 300
```

The sensor queries `msdb.dbo.sysjobhistory` joined to `msdb.dbo.sysjobs`, filtered to each mapped procedure's job name, and emits `AssetObservation` for job-history rows (`step_id = 0`, the job outcome row) it hasn't seen before (cursor-based dedup by `instance_id`), with `run_status = 1` (succeeded). Procedures without a `sql_agent_job_name` set are not watched at all.

## Demo mode — no SQL Server required

`demo_mode: true` replaces every real SQL query with a synthetic/simulated equivalent:

- Discovery returns a fixed 2-procedure catalog (`dbo.LoadSilverClaims`, `dbo.LoadGoldClaims`) instead of querying `sys.procedures`.
- `action: execute` logs a simulated `EXEC` and always succeeds (deterministic, seeded on the procedure's own qualified name).
- The polling sensor emits a simulated job-history row per mapped procedure per tick instead of querying `msdb.dbo.sysjobhistory`.

Use it to exercise the whole component shape — `can_subset` ordering, `assets_by_procedure` overrides, the sensor — with no real SQL Server available. `_build_engine()` itself raises loudly if ever reached while `demo_mode: true`, as a backstop against a future code path silently falling through to a real connection attempt.

## Declared procedures — skip discovery entirely

Set `procedures: [{schema_name, procedure_name}, ...]` to declare the exact procedure list instead of discovering it from `sys.procedures`/`sys.schemas`. This bypasses the whole `StateBackedComponent` state-file cache round-trip (no state file is read or written at all) — useful for a converter-generated static definition (e.g. migrating a known set of stored procedures from ADF/SSIS) where the deploy pipeline already knows exactly which procedures exist and doesn't want a live SQL Server connection just to list them. Same convention as `ssis_workspace`'s own `packages:` field.

```yaml
procedures:
  - {schema_name: dbo, procedure_name: LoadSilverClaims}
  - {schema_name: dbo, procedure_name: LoadGoldClaims}
```

## `dry_run`

Set `dry_run: true` to log the `EXEC [schema].[procedure] @p = :p` statement each `action: execute` procedure would run (the same SQLAlchemy named-parameter binding the real path uses — parameters are never string-interpolated) and skip the real SQL Server connection entirely. Combine with `procedures:` above for a fully offline dry-run of a generated project, with no connection details needed at all.

## Capturing result sets — `capture_result_set`

Set `capture_result_set: true` to attach the rows a procedure call returns (a `SELECT` inside the proc, not just DML) to its materialization, in addition to `rows_affected`:

- **`sqlserver/result_set`** — the procedure's FIRST result set only, as a JSON list of row dicts. Kept for backward compatibility with any existing config/dashboard written against the single-result-set shape.
- **`sqlserver/result_sets`** — a JSON list of *every* result set the procedure produced, each one a list of row dicts, walked via the DBAPI cursor's `nextset()` (pyodbc implements this for `mssql+pyodbc`). A procedure with only one `SELECT` still gets this key, as `[result_set]`.

A procedure wrapping multiple `SELECT`s used to only ever surface its first result set — this is now a real `cursor.nextset()` walk, not just the first fetch. Both keys are only attached when the procedure actually returns rows (`capture_result_set: true` and the call's `returns_rows`); a DML-only procedure still only gets `rows_affected`.

## Known limitations

- **Two instances, same `asset_key_prefix` (or both defaulting to the same one)** — `asset_key_prefix` (defaulted from `["sqlserver", connection.server or "demo"]`) is the one value this component uses to keep two instances' asset keys, `@multi_asset` node name, AND `defs_state` cache key all disjoint. This is correct, standard Dagster behavior (confirmed live: any two components declaring the *same* asset key always raise `DagsterInvalidDefinitionError: Duplicate asset key`, regardless of which component created them) — not a bug in this component. It bites in two shapes:
  - Two instances against the same server (or both in `demo_mode` with no server set), **neither** setting `asset_key_prefix` explicitly — give each a distinct one.
  - Two instances **explicitly** given the *same* `asset_key_prefix` that also declare (via `procedures:` or discovery + `procedure_selector`) an *overlapping* set of procedures — e.g. both naming `dbo.LoadSilverClaims` — will always collide on that procedure's exact asset key, same prefix or not. Either give each instance a distinct prefix, or make sure their procedure sets are disjoint (via `procedures:`/`procedure_selector`); a shared prefix only works when the two instances' procedure sets never actually overlap.

## Companion components

- **`ssis_workspace`** — the SSIS-package sibling for the same SQL Server estate; many shops run both stored procedures and SSIS packages side by side.
- **`snowflake_workspace` / `sql_transform`** — the natural downstream (a stored procedure lands data on-prem, a warehouse transform picks it up).
- **`mssql_io_manager`, `mssql_resource`** — lower-level MSSQL building blocks for custom assets this component doesn't cover.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `connection` | `SqlServerConnectionConfig` | Connection to the SQL Server instance. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"sql_server"` | Dagster asset group. |
| `kinds` | `List[str]` | — | Asset kinds badge. Default: ['sqlserver', 'tsql']. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Additional asset tags. |
| `owners` | `List[str]` | — | Asset owners (team names / email addresses). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily'\|'weekly'\|'monthly'\|'hourly'\|'cron'\|'static'\|'dynamic', or None for unpartitioned. Applies the SAME partitions_def to every imported procedure. |
| `partition_start` | `str` | — | ISO start date for time-based partition types (e.g. '2024-01-01'). |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for partition_type='static'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `demo_mode` | `bool` | `false` | Skip the real SQL Server connection entirely. Discovery returns a small synthetic procedure catalog (2 procedures); execute, the polling sensor, all log a simulated lifecycle instead of running real T-SQL. Use to smoke-t… _(full docs in schema.json + component README)_ |
| `procedure_selector` | `SqlServerProcedureSelector` | — | Filter which procedures become assets. Omit for every procedure. |
| `procedures` | `List[SqlServerProcedureDeclaration]` | — | Explicitly declare procedures (name only) instead of discovering them from sys.procedures/sys.schemas -- skips the whole StateBackedComponent cache round-trip (no state file read or written), so a generated/offline proje… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | Log the `EXEC [schema].[procedure] @p = :p` statement each execute-mode procedure would run (same SQLAlchemy named-parameter binding the real path uses) and skip the real SQL Server connection entirely -- same convention… _(full docs in schema.json + component README)_ |
| `capture_result_set` | `bool` | `false` | If true, a procedure call that returns rows (a SELECT inside the proc, not just DML) has every result set it produces captured and attached to the materialization, in addition to rows_affected: 'sqlserver/result_set' (th… _(full docs in schema.json + component README)_ |
| `assets_by_procedure` | `Dict[str, SqlServerProcedureOverride]` | — | Per-procedure overrides keyed by qualified name ('<schema>.<procedure>'). Mirrors the official dagster-databricks DatabricksWorkspaceComponent.assets_by_task_key shape. Per-procedure keys (all optional): key, group_name… _(full docs in schema.json + component README)_ |
| `action` | `str` | `"noop"` | noop (default) = external asset, declare-only, materialize does nothing. execute = materialize runs EXEC [schema].[procedure] (with assets_by_procedure.params bound as parameters, never string-interpolated). Subsettable… _(full docs in schema.json + component README)_ |
| `polling_sensor` | `bool` | `false` | If true, adds ONE sensor (not one per procedure) that polls msdb.dbo.sysjobhistory for completions of each procedure's sql_agent_job_name (set via assets_by_procedure) and emits AssetObservation for runs Dagster did not… _(full docs in schema.json + component README)_ |
| `observation_interval_seconds` | `int` | `300` | Seconds between sensor polls. Only used when polling_sensor=True. |
| `asset_key_prefix` | `List[str]` | — | Prefix for every emitted asset key. Default: ['sqlserver', <server-host>]. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'). |
| `defs_state` | `ResolvedDefsStateConfig` | `DefsStateConfigArgs.local_filesystem()` | — |

[//]: # (FIELDS:END)
