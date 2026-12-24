# dlt Load Collection (Advanced)

> **Advanced / escape-hatch component.** If a dedicated hand-built component for your vendor already exists in this catalog (search `manifest.json` or the Designer UI), use that one instead -- it has typed fields and committed tests pinned to that vendor's real, verified API shape. Use `dlt_load_collection` for the long tail: a generic SQL database, a generic REST API, or a generic set of files in a bucket, with no custom source vendor behind them.

> **Not the same class as `dagster_dlt.DltLoadCollectionComponent`.** Dagster's official `dagster-dlt` package has its own, differently-designed component by that name (external-module `loads: [{pipeline: ..., source: ...}]` config). This component -- `dagster_community_components.DltYamlSourceComponent` -- is fully YAML-driven and unrelated; it was renamed from an earlier identical name specifically to avoid that collision.

Declare a collection of dlt resources (tables / REST endpoints / file globs) entirely in YAML -- no custom Python module required -- across three of dlt's own built-in generic source engines:

| `source_type` | dlt engine | Resources field | Resource shape |
|---|---|---|---|
| `sql_database` | `dlt.sources.sql_database.sql_table` (one call per resource) | `sql_resources` | `{name, primary_key?, columns?, schema?}` |
| `rest_api` | `dlt.sources.rest_api.rest_api_source` | `rest_api_resources` | `{name, primary_key?, columns?, endpoint: {path, ...}}` (same shape as `dlt_rest_api_source`) |
| `filesystem` | `dlt.sources.filesystem.filesystem` + a csv/parquet/jsonl/json/auto reader | `filesystem_resources` | `{name, primary_key?, columns?, file_glob, file_format?}` |

Each `source_type` has its own resources field (instead of one shared `resources` field) and its own source-config fields (`connection_string`/`client`/`filesystem_bucket_url`) -- only the field matching the active `source_type` is used; setting one of the other two raises a clear error. This keeps every field in this component unambiguous for schema-driven tooling: a single field whose item shape silently changes based on a sibling `source_type` value can't be expressed in this repo's schema.json dialect (`x-dagster-visible-when` only gates whole fields, not array items), so three independently-typed, independently-gated fields are used instead -- the same pattern `connection_string`/`client`/`filesystem_bucket_url` already use.

This is the sibling to `integrations/dlt_pipeline_assets` (which requires a hand-written `@dlt.source` function in a separate module this component imports by dotted path) for the subset of dlt sources that are themselves pure config, not custom code.

## Relationship to `dlt_rest_api_source`

`assets/ingestion/dlt_rest_api_source` is the predecessor to this component's `source_type: rest_api` mode, and is now **deprecated in favor of it** -- the same `client`/`resources` config shape works unchanged (as `rest_api_resources` here), with `sql_database`/`filesystem` sources and every feature added since also available. `dlt_rest_api_source`'s code stays in place for existing installs; new instances should use `source_type: rest_api` here instead.

## asset_shape

- `single` (default, matches every other multi-table ingestion component in this catalog): one asset that unions every resource's rows into one DataFrame, tagged with a `_resource_type` column.
- `multi_asset`: one independently-materializable asset per resource, named `{asset_name}_{resource_name}`. Materializing one resource never builds, fetches, or (for `rest_api`) even requests the others -- each dlt resource object is only constructed for resources selected in the current run.

## table_name_map

Overrides the destination table name per resource, keyed by the resource's declared `name`:

```yaml
table_name_map:
  customers: raw_customers   # other resources keep their declared name as the destination table
```

## write_disposition (idempotent re-runs)

dlt's own default is `append` -- with no `primary_key` and no explicit `write_disposition`, every materialization appends, so re-materializing the same partition **duplicates rows** (2 materializations of 5 source rows produce 10 rows). **This component infers `merge` automatically whenever a resource declares `primary_key`** (a natural key implies you want dedup-on-rerun); set `write_disposition` explicitly to override that inference:

```yaml
sql_resources:
  - name: orders
    primary_key: order_id   # -> write_disposition is inferred as 'merge'
  - name: events
    primary_key: event_id
    write_disposition: append   # explicit override: keep appending despite the key
  - name: snapshot_table
    write_disposition: replace   # no natural key -- full-refresh every run instead
```

`write_disposition: merge` needs a dedup key -- either `primary_key` or `merge_key` (str or list of str); setting `merge` with neither raises a clear error at `build_defs` time instead of silently falling back to appending (verified: 2 loads of the same 2 rows produced 4 with no key set). Works the same way across all three `source_type` values -- passed to `sql_table(write_disposition=..., merge_key=...)`, `DltResource.apply_hints(write_disposition=..., merge_key=...)` (filesystem), or straight through into the `rest_api_source` resource config (`EndpointResource.write_disposition`/`merge_key`).

## Schema change control (`on_schema_change`)

Maps to dlt's native `schema_contract` (a dict of `{tables, columns, data_type}`, each `'evolve'` or `'freeze'`). `tables` is always `'evolve'` -- **verified** (dlt 1.30.0) that `schema_contract={"tables": "freeze", ...}` rejects creating ANY table dlt's local pipeline state doesn't already know about, including a brand new resource's very first materialization ever; freezing it would make `allow_new_columns`/`block_all` unusable for any resource that hasn't already landed at least one row.

| `on_schema_change` | `tables` | `columns` | `data_type` | Effect |
|---|---|---|---|---|
| `allow_all` (default) | evolve | evolve | evolve | Today's behavior -- accept any change. |
| `allow_new_columns` | evolve | evolve | freeze | New columns are accepted; a column's data type changing is rejected. |
| `block_all` | evolve | freeze | freeze | Both new columns and data type changes are rejected. |

A resource's own first materialization (and any nested/sub-tables within it, e.g. from a nested JSON array) can always create its initial schema in every mode -- `block_all` only locks down an *already-established* table's columns/types, never blocks a table from being created at all.

```yaml
on_schema_change: block_all   # component-level default -- applies to every resource

sql_resources:
  - name: orders
    primary_key: order_id
  - name: staging_table
    on_schema_change: allow_all   # per-resource override: this one stays permissive
```

A rejected change fails the run with a clear error naming the table and the column (or, for `tables`, just the table):

```
DltYamlSourceComponent: schema change rejected on table 'orders', column 'new_field' --
'columns' is 'freeze' under on_schema_change='block_all' (component-level default or a
per-resource override), and this run's data would have changed it. Set
on_schema_change='allow_all' (or the matching per-resource override) if this change is
expected, or fix the upstream data/schema if it isn't.
```

dlt itself raises `PipelineStepFailed` several layers removed from the actual violation, with a verbose multi-paragraph dump (job ids, `dlt pipeline ... abort-packages` CLI hints, ephemeral-storage notes); this component extracts the table/column/contract-entity/mode from dlt's own message text and re-raises the concise version above instead.

## Column pseudonymization (`hash_columns`)

Replaces a column's value with a salted SHA-256 hex digest before it reaches the destination -- the same deterministic-hashing pattern [dlt's own docs recommend for PII](https://dlthub.com/docs/general-usage/customising-pipelines/pseudonymizing_columns), wired up as a config option instead of a custom Python module (`DltResource.add_map(...)` under the hood, applied per resource across all three `source_type`s). Deterministic means the same input always hashes to the same output under a given salt, so joins across hashed datasets still work -- this pseudonymizes, it does not anonymize.

```yaml
hash_columns: [email, ssn]   # component-level default -- applies to every resource
hash_salt: "{{ env.PII_HASH_SALT }}"   # or hash_salt_env_var: PII_HASH_SALT

sql_resources:
  - name: customers
    primary_key: id
  - name: internal_staff
    hash_columns: []   # per-resource override: exempt this one from hashing
```

- `hash_salt`/`hash_salt_env_var` is **required** once `hash_columns` is set anywhere (component-level or per-resource) -- a hardcoded or shared-across-installs salt would let the hash be reversed by a dictionary attack on common values like emails, defeating the point. Keep the salt stable across runs: changing it changes every hash, breaking joins against previously-hashed data.
- A column missing from a given resource's rows is skipped, not an error -- different resources commonly have different shapes. A `None` value is left as `None`, not hashed to a string.
- Per-resource `hash_columns` overrides the component-level default entirely for that resource; set it to `[]` (not omitted) to opt a specific resource *out* of an otherwise component-wide default.

## Incremental loading (`incremental`)

Per-resource, opt-in -- only loads rows (or, for `filesystem`, files) past the last synced cursor value, instead of the full resource every run. Uses dlt's own native incremental mechanism directly (`dlt.sources.incremental(...)` for `sql_database`/`filesystem`; a real, pre-existing `endpoint.incremental` for `rest_api`, which the top-level `incremental` key here is translated into for a consistent shape across all three `source_type`s):

```yaml
sql_resources:
  - name: orders
    primary_key: id
    write_disposition: merge   # pair incremental with merge + a key to upsert changed rows
    incremental:
      cursor_path: updated_at
      initial_value: "2024-01-01T00:00:00Z"   # omit to start from the very beginning

rest_api_resources:
  - name: orders
    endpoint: { path: orders }
    incremental:
      cursor_path: updated_at   # a JSON path into the response, not a column name
      initial_value: "2024-01-01T00:00:00Z"
      start_param: updated_since   # the query param the cursor value is sent as

filesystem_resources:
  - name: records
    file_glob: "orders/*.csv"
    incremental:
      cursor_path: modification_date   # the only sensible value here -- see below
      initial_value: "2024-01-01T00:00:00Z"
```

- `cursor_path` is required. For `sql_database` it's a column name; for `rest_api` it's a JSON path into each response item; for `filesystem` it should be `modification_date` (the file's own mtime -- the only field dlt's `FileItem` exposes that's suited to this).
- `initial_value` is optional -- omit it to start from the beginning on the very first run and establish the high-water mark from there.
- `lag` (seconds) is optional on all three -- tolerates clock skew or late-arriving rows by re-including a small overlap window on every run.
- `start_param`/`end_param` are **rest_api only** (the query param name(s) the cursor value is sent as -- a REST API has no WHERE-clause or file-mtime equivalent to filter server-side by); setting either for `sql_database`/`filesystem` is rejected.
- **Pairs with `write_disposition: merge` and a `primary_key`** to upsert changed rows. Without one, a row that changed upstream and gets re-synced lands as an *additional* row, not a replacement, same as any other resource without a key.
- **Deletes in the source are never detected.** A row removed upstream simply stops being re-synced -- it is not removed from the destination.
- **Where the cursor state lives:** dlt's own pipeline state, synced into the destination automatically on every run (dlt's `restore_from_destination`, on by default) *when a real `destination` is configured*. With the default in-memory/local DuckDB mode (`destination` unset), state only survives between runs if the local DuckDB file and dlt's pipelines directory persist on the same filesystem -- which most ephemeral/serverless Dagster run environments do not guarantee. Losing state is not an error: the next run just starts over from `initial_value` (or the very beginning, if unset) -- harmless under `merge`, duplicative under `append`.
- For `rest_api`, dlt's own native, nested `endpoint.incremental` already works with zero code here -- the top-level `incremental` shown above is a convenience translated into it, so set it in exactly one place, never both.
- **Don't combine with `partition_window_params` on the same resource** (`rest_api` only) -- they're two different range-narrowing mechanisms (a persistent dlt-state cursor vs. a Dagster-partition-driven API query window); setting both on one resource is rejected with a clear error. Use `incremental` for a plain "just load what's new" sync; use `partition_window_params` when you need a Dagster-partitioned, backfillable extraction window.

## Row sampling cap (`max_rows_per_resource`)

Caps how many rows a resource loads -- a real cap on real rows landed in the real destination, never a dry run or a preview. Meant for a first run to cheaply check a connection and the shape of the data, not for routine use; never applied unless set.

```yaml
max_rows_per_resource: 100   # component-level default -- applies to every resource

sql_resources:
  - name: orders
  - name: huge_table
    max_rows_per_resource: 10   # per-resource override: an even smaller cap for this one
```

- Unset (default, both component- and resource-level): no cap.
- Per-resource `max_rows_per_resource` overrides the component-level default; an explicit `null` on a resource opts it *out* of a component-level cap.
- Counts actual rows everywhere, including `filesystem` (not files, and not "pages" within one file).

## Column exclusion (`exclude_columns`)

Drops named columns from every row before it reaches the destination -- the same per-resource `add_map` mechanism as `hash_columns` above, applied *before* it in the chain:

```yaml
exclude_columns: [internal_notes]   # component-level default -- applies to every resource

sql_resources:
  - name: customers
  - name: audit_log
    exclude_columns: [internal_notes, raw_payload]   # per-resource override: extra exclusions
```

- A column in both `exclude_columns` and `hash_columns` ends up excluded, not hashed-then-excluded.
- A column missing from a given resource's rows is skipped, not an error -- matching `hash_columns`.
- Per-resource `exclude_columns` overrides the component-level default; set it to `[]` (not omitted) to opt a specific resource *out* of an otherwise component-wide default.

## Custom per-resource metadata (`x_` prefix)

A resource entry (in `sql_resources`/`rest_api_resources`/`filesystem_resources`) can carry arbitrary extra keys for a subclass's own use (e.g. a blocking rows-landed check or a column-contract check reading `min_rows`/`contract_columns` off the YAML) by prefixing them with `x_`:

```yaml
rest_api_resources:
  - name: orders
    endpoint: { path: orders }
    x_min_rows: 10
    x_contract_columns: [order_id, customer_id, amount]
```

`x_`-prefixed keys are guaranteed to never reach the underlying dlt call (required for `rest_api`, whose `EndpointResource` validation rejects any key it doesn't recognize; `sql_database`/`filesystem` already ignore unrecognized keys harmlessly, but the convention is recommended everywhere for consistency). A subclass reads them directly off the active resources field -- this component does nothing with them beyond guaranteeing they're stripped before any dlt call.

## column_lineage (single mode only)

```yaml
deps: [raw_sales]
column_lineage:
  revenue: [price, quantity]   # both from raw_sales (the only entry of deps)
```

Emits `dagster/column_lineage` metadata the same way every other single-asset ingestion component in this catalog does. Only applies in `asset_shape: single` -- `multi_asset` mode has several output assets and no single obvious upstream-to-output column mapping, so it's ignored there.

## Per-resource asset metadata and asset_key (multi_asset mode only)

In `asset_shape: multi_asset`, each resource entry can set its own `description`, `owners`, `tags` (merged over the component-level `asset_tags`), `metadata` (static `AssetOut` metadata), and `asset_key` (str, or a list of str for a multi-segment key) -- overriding the default single-segment `{asset_name}_{resource_name}` key:

```yaml
rest_api_resources:
  - name: customers
    endpoint: { path: customers }
    description: "Customer records"
    owners: ["team:crm"]
    tags: { pii: "true" }
    asset_key: ["crm", "customers"]   # instead of the default my_api_tables_customers
```

These keys have no effect in `asset_shape: single` -- there's only one asset, so there's no per-resource asset identity to set them on.

## Overridable seams (subclassing)

`_build_resources(self, selected_names=None, run_context=None)` and `_build_pipeline(self, pipeline_name, dataset_name)` are real methods, not closures trapped inside `build_defs` -- a subclass can override either (e.g. to force a demo-mode pipeline regardless of the configured `destination`, or to add a resource kind this component doesn't natively support) without reimplementing the rest of the component. `_resolve_destination`/`_resolve_destination_with_bucket`/`_resolve_staging`/`_dest_table_names`/`_active_resources` are the other reachable seams.

## Secrets

- `sql_database`: `connection_string` (or `connection_string_env_var` for an env-var-name indirection) takes any SQLAlchemy connection string. Use `"{{ env.VAR_NAME }}"` for the inline form.
- `rest_api`: same `client`/`resources` secret convention as `dlt_rest_api_source` -- `{{ env.VAR_NAME }}` anywhere inside `client:`/`rest_api_resources:`, resolved by dg's component-YAML loader before this component ever sees it.
- `filesystem`: by default, `filesystem_bucket_url` credentials resolve from the cloud provider's standard environment variables (e.g. `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` for S3). For SFTP/Azure (or multiple accounts of the same provider in one project), set `filesystem_credentials` instead -- see "SFTP and Azure source credentials" below.

## SFTP and Azure source credentials

`filesystem_credentials` is an inline alternative to env-var-based resolution, passed straight to dlt's `filesystem()` as `credentials` -- keys are dlt's own credential field names, values may be `"{{ env.VAR_NAME }}"` references. S3/GCS credentials aren't covered here; use their standard environment variables instead.

```yaml
# SFTP
filesystem_bucket_url: "sftp://host.example.com/incoming"
filesystem_credentials:
  sftp_username: "{{ env.SFTP_USERNAME }}"
  sftp_password: "{{ env.SFTP_PASSWORD }}"
  # or key-based auth (sftp_key_filename must be a path already on disk --
  # dlt has no config-based way to load key material directly from an env var):
  # sftp_key_filename: "/etc/secrets/sftp_key"
  # sftp_key_passphrase: "{{ env.SFTP_KEY_PASSPHRASE }}"
```

```yaml
# Azure (account key)
filesystem_bucket_url: "az://my-container/incoming"
filesystem_credentials:
  azure_storage_account_name: "{{ env.AZURE_STORAGE_ACCOUNT_NAME }}"
  azure_storage_account_key: "{{ env.AZURE_STORAGE_ACCOUNT_KEY }}"
  # or a SAS token instead of the account key:
  # azure_storage_sas_token: "{{ env.AZURE_STORAGE_SAS_TOKEN }}"
  # or service-principal auth:
  # azure_tenant_id: "{{ env.AZURE_TENANT_ID }}"
  # azure_client_id: "{{ env.AZURE_CLIENT_ID }}"
  # azure_client_secret: "{{ env.AZURE_CLIENT_SECRET }}"
```

Use `"{{ env.VAR_NAME }}"` (not the `"{{ env('VAR_NAME') }}"` function form) -- an unset variable then reaches the component as `None` and raises a clear, named error (`filesystem_credentials.<key> resolved to None`) instead of silently sending a credential of the literal string `"None"`.

## Validation

Fails fast with a clear message at `Definitions`-build time, before this ever reaches dlt's own (less friendly) validation:

- The resources field matching the active `source_type` (`sql_resources`/`rest_api_resources`/`filesystem_resources`) must be a non-empty list; every entry needs `name`; resource names must be unique. Setting one of the *other two* resources fields raises a clear error (they'd silently be ignored otherwise).
- `source_type='rest_api'`: every resource needs `endpoint.path`.
- `source_type='filesystem'`: every resource needs `file_glob`.
- `source_type='sql_database'` requires `connection_string`/`connection_string_env_var`; `rest_api` requires `client`; `filesystem` requires `filesystem_bucket_url`.
- `table_name_map` keys not present in the active resources field raise a clear error naming the offending key(s).
- `on_schema_change` (component-level or per-resource) must be one of `allow_all`/`allow_new_columns`/`block_all`.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set `destination` to persist directly to any dlt-supported destination (snowflake, bigquery, postgres, filesystem, etc.). See `../DESTINATIONS.md` -- `bucket_url` here means the same thing it does in every other ingestion component in this repo (the DESTINATION bucket); the filesystem SOURCE bucket (for `source_type='filesystem'`) is the separate `filesystem_bucket_url` field.

## Configuration

| Field | Required | Description |
|---|---|---|
| `asset_name` | required | Name of the asset (or asset prefix, in multi_asset mode) that will hold the data |
| `source_type` | required | `sql_database` \| `rest_api` \| `filesystem` |
| `sql_resources` / `rest_api_resources` / `filesystem_resources` | required (whichever matches `source_type`) | List of `{name, primary_key?, columns?, ...}` dicts -- see the table above for per-source_type required keys |

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset (or asset prefix, in multi_asset mode) that will hold the data |
| `source_type` | `Literal['sql_database', 'rest_api', 'filesystem']` | Which dlt built-in generic source engine builds these resources: 'sql_database' (dlt.sources.sql_database.sql_table, one call per declared resource), 'rest_api' (dlt.sources.rest_api.rest_api_source, same config shape as… _(full docs in schema.json + component README)_ |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `connection_string` | `str` | — | SQLAlchemy connection string for the source database, e.g. 'postgresql://user:pass@host:5432/db'. Required when source_type='sql_database' (or connection_string_env_var). Use "{{ env.VAR_NAME }}" for secrets. |
| `connection_string_env_var` | `str` | — | Alternative to connection_string: name of an env var holding the SQLAlchemy connection string. Resolved at run-time. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"dlt_load_collection"` | Asset group for organization |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Auto-inferred from source_type/destination if not set. |
| `deps` | `List[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill strategy for a partitioned asset. Unset keeps Dagster's default. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is the only entry of `deps`; with several upstream asse… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying time-based partitions definition. 0 (default) excludes the current, still-in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the underlying partitions definition (defaults to UTC). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec. Overrides flat fields when set. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current date partition (time partitions). |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current static/dynamic partition key. |
| `partition_static_dimension` | `str` | — | When partitioning on multiple dimensions (partition_dimensions / a MultiPartitionsDefinition), names the ONE dimension partition_static_column should be matched against -- e.g. 'site' -- instead of the whole combined mul… _(full docs in schema.json + component README)_ |
| `partition_window_params` | `Dict[str, str]` | — | source_type='rest_api' only: push the partition's time window into the API requests so each partition fetches only its own slice: {start_param: ..., end_param: ..., format: iso \| date \| epoch \| epoch_ms}. Ignored (wit… _(full docs in schema.json + component README)_ |
| `partition_window_resources` | `List[str]` | — | Resources that take partition_window_params (default: all of them, rest_api only). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `table_name_map` | `Dict[str, str]` | — | Override the destination table name for specific resources, keyed by the resource's declared 'name': {resource_name: destination_table_name}. Resources not listed keep their declared name as the destination table name. |
| `bucket_url` | `str` | — | Bucket/path URL for filesystem-shaped DESTINATION storage -- same field name/meaning as every other ingestion component in this repo. Required when destination='filesystem' is the final target; also used as the staging a… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `sql_resources` | `List[Dict[str, Any]]` | — | `"Required when source_type='sql_database' (ignored otherwise). One dict per table, each requiring 'name' (also the destination table name, unless overridden via table_name_map). Optional 'primary_key' (str or list of st… _(full docs in schema.json + component README)_ |
| `rest_api_resources` | `List[Dict[str, Any]]` | — | `"Required when source_type='rest_api' (ignored otherwise). One dict per resource, each requiring 'name' and 'endpoint: {path: ...}' (same shape as dlt_rest_api_source's `resources`). 'columns' here is a dlt column-schem… _(full docs in schema.json + component README)_ |
| `filesystem_resources` | `List[Dict[str, Any]]` | — | `"Required when source_type='filesystem' (ignored otherwise). One dict per file-glob, each requiring 'name' and 'file_glob' (e.g. 'orders/*.csv'); optional per-resource 'file_format' overrides the top-level file_format… _(full docs in schema.json + component README)_ |
| `asset_shape` | `Literal['single', 'multi_asset']` | `"single"` | 'single' (default, matches every other multi-table ingestion component in this repo): one asset that unions every resource's rows into one DataFrame, tagged with a `_resource_type` column. 'multi_asset': one independentl… _(full docs in schema.json + component README)_ |
| `connection_string_by_partition` | `Dict[str, Any]` | — | Route a partition DIMENSION to one of several connection strings, for source_type='sql_database' against N parallel databases selected by a partition key -- e.g. the same schema at each of several sites, one site per Mul… _(full docs in schema.json + component README)_ |
| `schema_name` | `str` | — | Source database schema name (sql_database only). Per-resource 'schema' overrides this. |
| `sql_backend` | `Literal['sqlalchemy', 'pyarrow', 'pandas', 'connectorx']` | `"sqlalchemy"` | dlt sql_table extraction backend (sql_database only). |
| `client` | `Dict[str, Any]` | — | dlt rest_api_source 'client' config (base_url required; optional auth, headers, paginator -- see dlt_rest_api_source's README for the full shape reference). Required when source_type='rest_api'. |
| `filesystem_bucket_url` | `str` | — | Bucket/path URL to read SOURCE files from (e.g. 's3://my-bucket/landing', 'gs://my-bucket/landing', 'az://my-container/landing', 'sftp://host/path', or 'file:///local/path'). Required when source_type='filesystem'. If 'f… _(full docs in schema.json + component README)_ |
| `filesystem_credentials` | `Dict[str, Any]` | — | Inline credentials for the SOURCE bucket, passed straight to dlt's filesystem() as 'credentials' -- keys are dlt's own credential field names, values may be '{{ env.VAR_NAME }}' references. Only needed when env-var-based… _(full docs in schema.json + component README)_ |
| `file_format` | `Literal['csv', 'parquet', 'jsonl', 'json', 'auto']` | `"csv"` | Reader applied to each matched file (filesystem only). Per-resource 'file_format' overrides this. 'json' reads a single JSON object or array-of-objects per file (not newline-delimited -- use 'jsonl' for that). 'auto' dis… _(full docs in schema.json + component README)_ |
| `on_schema_change` | `Literal['allow_all', 'allow_new_columns', 'block_all']` | `"allow_all"` | What to do when incoming data's shape differs from the destination table's established schema (new columns, a column's data type changing, or -- for nested/sub-tables -- a brand new nested table appearing). 'allow_all' (… _(full docs in schema.json + component README)_ |
| `max_rows_per_resource` | `int` | — | Caps how many rows EACH resource loads, across every resource that doesn't set its own per-resource 'max_rows_per_resource' override. Unset (default): no cap. This still loads real rows into the real destination -- it is… _(full docs in schema.json + component README)_ |
| `exclude_columns` | `List[str]` | — | Column names to drop from every row before it reaches the destination, across every resource that doesn't set its own per-resource 'exclude_columns' override. Applied before 'hash_columns' in the same per-resource chain… _(full docs in schema.json + component README)_ |
| `hash_columns` | `List[str]` | — | Column names to pseudonymize (salted SHA-256, hex-encoded) before the data reaches the destination -- the same deterministic-hashing pattern dlt's own docs recommend for PII (same salt -> same input always hashes to the… _(full docs in schema.json + component README)_ |
| `hash_salt` | `str` | — | Salt for 'hash_columns'. Required (this or hash_salt_env_var) when hash_columns is set anywhere -- a hardcoded/shared salt across installs would let the hash be reversed by dictionary attack on common values (e.g. emails… _(full docs in schema.json + component README)_ |
| `hash_salt_env_var` | `str` | — | Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time. |
| `destination` | `str` | — | dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', 'mssql', 'motherduck', 'sqlalchemy'). 'sqlalchemy' is dlt's generic SQL dest… _(full docs in schema.json + component README)_ |
| `dataset_name` | `str` | — | Target dataset/schema in the destination. Defaults to the asset name. |
| `persist_only` | `bool` | `false` | If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (only meaningful for SQL destinations -- non-SQL destinations always emit MaterializeResult). |
| `destination_credentials_url` | `str` | — | Inline connection string passed to dlt's destination factory. Useful when one Dagster project ingests into multiple accounts of the same destination type. If unset, dlt resolves credentials from env vars using the conven… _(full docs in schema.json + component README)_ |
| `destination_credentials_env_var` | `str` | — | Alternative to destination_credentials_url: name of an env var holding the connection string. Resolved at run-time. |
| `destination_file_format` | `str` | — | File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' (parquet needs the pyarrow package). Files are then written uncompressed, one folder per table, so they open directly. Leave empty for dlt's d… _(full docs in schema.json + component README)_ |
| `athena_query_result_bucket` | `str` | — | Optional S3 path where Athena writes query results. Only used when destination='athena'. |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when include_preview_metadata is True. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1). |

[//]: # (FIELDS:END)

## Examples

### 1. sql_database

```yaml
type: dagster_community_components.DltYamlSourceComponent
attributes:
  asset_name: warehouse_core_tables
  source_type: sql_database
  connection_string: "{{ env.WAREHOUSE_CONNECTION_STRING }}"
  schema_name: public
  sql_resources:
    - name: customers
      primary_key: id
    - name: orders
      primary_key: order_id
      columns: [order_id, customer_id, amount, created_at]
  asset_shape: multi_asset
```

### 2. rest_api

```yaml
type: dagster_community_components.DltYamlSourceComponent
attributes:
  asset_name: my_api_tables
  source_type: rest_api
  client:
    base_url: "https://api.example.com"
    auth:
      type: bearer
      token: "{{ env.MY_API_TOKEN }}"
  rest_api_resources:
    - name: customers
      primary_key: id
      endpoint:
        path: customers
  table_name_map:
    customers: raw_customers
```

### 3. filesystem

```yaml
type: dagster_community_components.DltYamlSourceComponent
attributes:
  asset_name: landing_zone_files
  source_type: filesystem
  filesystem_bucket_url: "s3://my-bucket/landing"
  filesystem_resources:
    - name: orders
      file_glob: "orders/*.csv"
      primary_key: order_id
    - name: events
      file_glob: "events/*.parquet"
      file_format: parquet
```

See `example.yaml` for the rest_api shape as a runnable file (sql_database/filesystem variants commented out, ready to uncomment).

## Partitioning

When `partition_type` is set, set `partition_date_column` (time partitions) or `partition_static_column` (static/dynamic/multi partitions) and each run returns only the rows in its partition; a backfill run covers its whole range. For `source_type='rest_api'` only, `partition_window_params` pushes the partition's time window into the API requests (same mechanism as `dlt_rest_api_source`) so each partition fetches only its own slice -- ignored (with a warning) for `sql_database`/`filesystem`. `backfill_policy` (`single_run` / `multi_run`) is opt-in; `single_run` needs a partition-range-aware IO manager.

### Multi-dimension partitions: matching one dimension, not the whole key

With `partition_dimensions` (a `MultiPartitionsDefinition`), a run's partition key is a *combined* string like `"2024-01-01|dc_01"` -- comparing that against a single-column value like `"dc_01"` in `partition_static_column` never matches. Set **`partition_static_dimension`** (e.g. `site`) to match just that one dimension's value out of the multi-partition key instead of the whole thing.

### N parallel site databases, selected by a partition dimension

The common case this unlocks: the same schema exists at several sites (same table names, one database per site), and you want one component instance -- not one per site -- covering all of them, partitioned by `date x site`. **`connection_string_by_partition`** routes the `site` partition dimension's value to one of several connection strings:

```yaml
source_type: sql_database
partition_dimensions:
  - { name: date, type: daily, start: "2024-01-01" }
  - { name: site, type: static, values: "dc_01,dc_02,dc_03" }
partition_static_column: site
partition_static_dimension: site
connection_string_by_partition:
  dimension: site
  values:
    dc_01: SITE_DC01_CONNECTION_STRING   # each value names an env var, never a raw literal
    dc_02: SITE_DC02_CONNECTION_STRING
    dc_03: SITE_DC03_CONNECTION_STRING
sql_resources:
  - name: readings
```

Each value names an env var (resolved the same way as `connection_string_env_var`) holding that site's own connection string -- never a raw connection string literal. `connection_string_by_partition.dimension` must match `partition_static_dimension` (a clear `ValueError` at build time otherwise, since the rows filtered must match the connection routed to). A partition value with no entry in `values` falls back to `connection_string`/`connection_string_env_var` if either is set (with a warning), else the run fails with a clear "could not resolve a connection string" error -- same as the unmapped case always has.
