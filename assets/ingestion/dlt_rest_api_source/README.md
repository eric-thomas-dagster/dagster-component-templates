# dlt REST API Source (Advanced)

> **Deprecated -- superseded by `dlt_load_collection`.** `dlt_load_collection` (`source_type: rest_api`, `rest_api_resources:` field) covers the exact same `client`/`resources` config shape as this component's `client`/`resources`, plus the `sql_database` and `filesystem` source engines, and now has every feature this component has. New instances should use `dlt_load_collection` instead. This component's code stays in place for any project that already installed it -- it is not being removed.

> **Advanced / escape-hatch component.** If a dedicated hand-built component for your vendor already exists in this catalog (search `manifest.json` or the Designer UI), use that one instead -- it has typed fields and committed tests pinned to that vendor's real, verified API shape. Use `dlt_rest_api_source` for the long tail: a vendor with no dedicated component yet, an internal/private API, or a one-off integration not worth hand-building a whole component for.

Bring-your-own REST API source config. This component is a thin, config-driven passthrough to dlt's generic REST API source engine (`dlt.sources.rest_api.rest_api_source`) -- the exact same underlying engine every hand-built `*_ingestion` component in this repo (chargify_ingestion, reclaim_ingestion, hotjar_ingestion, and ~20 others) wraps with vendor-specific typed fields. This component skips the typed-fields layer and exposes the underlying config shape directly as resolvable YAML attributes:

```yaml
client:
  base_url: "https://api.example.com"
  auth: { ... }          # bearer / api_key / http_basic / oauth2_client_credentials
  headers: { ... }        # optional
  paginator: { ... }       # optional
resources:
  - name: customers
    endpoint:
      path: customers
      data_selector: "$"   # optional
      params: { ... }      # optional
      paginator: { ... }    # optional
```

That's the entire `rest_api_source` config contract -- `client` + `resources` -- so any REST API that fits it can be wired up with zero new Python code.

## asset_shape and table_name_map

- `asset_shape` (default `single`): one asset that unions every resource's rows into one DataFrame, tagged with a `_resource_type` column -- matches every other multi-table ingestion component in this catalog. Set `asset_shape: multi_asset` for one independently-materializable asset per resource (named `{asset_name}_{resource_name}`); materializing one resource never requests or persists the others, since the config handed to `rest_api_source()` only ever contains the selected resource(s).
- `table_name_map`: override the destination table name per resource, keyed by the resource's declared `name`, e.g. `table_name_map: {customers: raw_customers}`.

See `assets/ingestion/dlt_load_collection`, which shares this same `asset_shape`/`table_name_map` convention and additionally covers `sql_database`/`filesystem` sources (not just REST APIs).

## write_disposition (idempotent re-runs)

dlt's own default is `append` -- with no `primary_key` and no explicit `write_disposition`, every materialization appends, so re-materializing the same partition duplicates rows. **This component infers `merge` automatically whenever a resource declares `primary_key`**; set `write_disposition` explicitly to override:

```yaml
resources:
  - name: orders
    primary_key: order_id   # -> write_disposition is inferred as 'merge'
    endpoint: { path: orders }
```

`write_disposition: merge` needs a dedup key -- either `primary_key` or `merge_key` (str or list of str); setting `merge` with neither raises a clear error at `build_defs` time instead of silently falling back to appending.

## Custom per-resource metadata (`x_` prefix)

A `resources:` entry can carry arbitrary extra keys for a subclass's own use (e.g. a blocking rows-landed check reading `min_rows` off the YAML) by prefixing them with `x_`: they're guaranteed to never reach `rest_api_source()` (which otherwise rejects any key it doesn't recognize), and are readable off `self.resources` in a subclass.

## Per-resource asset metadata and asset_key (multi_asset mode only)

In `asset_shape: multi_asset`, each `resources:` entry can set its own `description`, `owners`, `tags` (merged over the component-level `asset_tags`), `metadata` (static `AssetOut` metadata), and `asset_key` (str, or a list of str for a multi-segment key) -- overriding the default single-segment `{asset_name}_{resource_name}` key.

## Overridable seams (subclassing)

`_build_resources(self, selected_names=None, run_context=None)` and `_build_pipeline(self, pipeline_name, dataset_name)` are real methods, not closures trapped inside `build_defs` -- a subclass can override either without reimplementing the rest of the component. `_resolve_destination`/`_resolve_destination_with_bucket`/`_resolve_staging`/`_dest_table_names` are the other reachable seams.

## Where to find config snippets

[dltHub's Context marketplace](https://dlthub.com/context) (`https://dlthub.com/context/source/<vendor>`) is a real, community-maintained library of pre-researched `rest_api_source` config snippets for specific vendors, generated from their public API docs. This session found it genuinely useful and accurate for several vendors when researching hand-built components -- but not all; always sanity-check a pasted snippet against the vendor's actual API docs (auth flow, pagination shape, required params) before trusting it in production, the same way every hand-built component in this repo cites its own primary-source verification. Paste the `client` / `resources` blocks it generates directly into this component's attributes.

## Secrets

This component does no secret-resolution of its own. Use this repo's existing component-YAML templating convention -- `{{ env.VAR_NAME }}` -- anywhere inside `client:` / `resources:` (the same mechanism already used by, e.g., `integrations/snowflake_workspace`'s nested `workspace:` block). It's resolved by dg's component loader before these values ever reach this component, so arbitrarily nested auth/header/param dicts can pull secrets from the environment with no special-casing required here:

```yaml
client:
  base_url: "https://api.example.com"
  auth:
    type: bearer
    token: "{{ env.MY_VENDOR_API_TOKEN }}"
```

## Supported auth shapes

Matches what the hand-built components in this catalog already use:

| `auth.type` | Shape |
|---|---|
| `bearer` | `{type: bearer, token: ...}` |
| `api_key` | `{type: api_key, name: ..., api_key: ..., location: header\|query}` |
| `http_basic` | `{type: http_basic, username: ..., password: ...}` |
| `oauth2_client_credentials` | `{type: oauth2_client_credentials, access_token_url: ..., client_id: ..., client_secret: ...}` |

## Dependent (parent/child) resources

Some real APIs need one request per row of a parent resource (e.g. "list surveys, then fetch each survey's responses"). dlt's `resolve` mechanism handles this -- see `hotjar_ingestion` in this repo for a complete worked example (its `survey_details` / `survey_responses` resources N+1 off of `surveys`):

```yaml
resources:
  - name: surveys
    endpoint:
      path: "sites/{{ env.SITE_ID }}/surveys"
      data_selector: results
  - name: survey_responses
    endpoint:
      path: "sites/{{ env.SITE_ID }}/surveys/{survey_id}/responses"
      data_selector: results
      params:
        survey_id:
          type: resolve
          resource: surveys
          field: id
```

## Validation

Since there's no vendor-specific API shape to validate against, this component validates the generic config shape itself at Definitions-build time (before it ever reaches dlt), with clear error messages:

- `client.base_url` is required.
- `resources` must be a non-empty list.
- Each resource entry requires `name` and `endpoint.path`.
- A malformed `endpoint` (not a mapping, or missing `path`) raises a clear `ValueError` naming the offending resource, instead of a raw pydantic/dlt traceback.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set `destination` to persist directly to any dlt-supported destination (snowflake, bigquery, postgres, filesystem, etc.). See `../DESTINATIONS.md`.

## Configuration

| Field | Required | Description |
|---|---|---|
| `asset_name` | required | Name of the asset that will hold the data |
| `client` | required | dlt `rest_api_source` `client` config (`base_url`, `auth`, optional `headers`/`paginator`) |
| `resources` | required | dlt `rest_api_source` `resources` list (non-empty; each needs `name` + `endpoint.path`) |

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the data |
| `client` | `Dict[str, Any]` | dlt rest_api_source `client` config -- required keys/shape: `base_url` (required), `auth` (a dict; supports dlt's built-in auth types: {type: bearer, token: ...}, {type: api_key, name: ..., api_key: ..., location: header… _(full docs in schema.json + component README)_ |
| `resources` | `List[Dict[str, Any]]` | dlt rest_api_source `resources` list -- one dict per resource, each requiring `name` and `endpoint` (`endpoint.path` is required; optional `endpoint.data_selector`, `endpoint.params`, `endpoint.paginator`). Supports dlt'… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"dlt_rest_api_source"` | Asset group for organization |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Auto-inferred from destination if not set. |
| `deps` | `List[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run (rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by backfill_pol… _(full docs in schema.json + component README)_ |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current date partition (time partitions). |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current static/dynamic partition key. |
| `partition_window_params` | `Dict[str, str]` | — | Push the partition's time window into the API requests so each partition fetches only its own slice, instead of the full extract: {start_param: <request param for the window start>, end_param: <request param for the wind… _(full docs in schema.json + component README)_ |
| `partition_window_resources` | `List[str]` | — | Resources that take partition_window_params (default: all of them). List only the resources whose endpoint filters by time. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `table_name_map` | `Dict[str, str]` | — | Override the destination table name for specific resources, keyed by the resource's declared 'name': {resource_name: destination_table_name}. Resources not listed keep their declared name as the destination table name. |
| `bucket_url` | `str` | — | Bucket/path URL for filesystem-shaped storage (e.g. 's3://my-bucket/path', 'gs://my-bucket/path', 'az://my-container/path', or 'file:///local/path'). Required when destination='filesystem' (the final write target). Also… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_shape` | `Literal['single', 'multi_asset']` | `"single"` | 'single' (default, matches every other multi-table ingestion component in this repo): one asset that unions every resource's rows into one DataFrame, tagged with a `_resource_type` column. 'multi_asset': one independentl… _(full docs in schema.json + component README)_ |
| `destination` | `str` | — | dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', 'mssql', 'motherduck', 'sqlalchemy'). 'sqlalchemy' is dlt's generic SQL dest… _(full docs in schema.json + component README)_ |
| `dataset_name` | `str` | — | Target dataset/schema in the destination. Defaults to the asset name. |
| `persist_only` | `bool` | `false` | If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (only meaningful for SQL destinations -- non-SQL destinations always emit MaterializeResult). |
| `destination_credentials_url` | `str` | — | Inline connection string passed to dlt's destination factory. Useful when one Dagster project ingests into multiple accounts of the same destination type. If unset, dlt resolves credentials from env vars using the conven… _(full docs in schema.json + component README)_ |
| `destination_credentials_env_var` | `str` | — | Alternative to destination_credentials_url: name of an env var holding the connection string. Resolved at run-time. |
| `destination_file_format` | `str` | — | File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' (parquet needs the pyarrow package). Files are then written uncompressed, one folder per table, so they open directly. Leave empty for dlt's d… _(full docs in schema.json + component README)_ |
| `athena_query_result_bucket` | `str` | — | Optional S3 path where Athena writes query results (e.g. 's3://my-bucket/results/'). Only used when destination='athena'. May be omitted to use Athena-managed query results instead. |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1). |

[//]: # (FIELDS:END)

## Examples

### 1. Simple single-resource GET with HTTP Basic auth

Mirrors `chargify_ingestion`'s real resource shape in this repo:

```yaml
type: dagster_community_components.DltRestApiSourceComponent
attributes:
  asset_name: my_vendor_ingestion
  client:
    base_url: "https://mysite.chargify.com"
    auth:
      type: http_basic
      username: "{{ env.MY_VENDOR_API_KEY }}"
      password: "x"
  resources:
    - name: customers
      endpoint:
        path: customers.json
        data_selector: "$"
```

### 2. Bearer auth + cursor pagination, persisted to Snowflake

```yaml
type: dagster_community_components.DltRestApiSourceComponent
attributes:
  asset_name: my_other_vendor_ingestion
  client:
    base_url: "https://api.example.com/v1"
    auth:
      type: bearer
      token: "{{ env.MY_OTHER_VENDOR_TOKEN }}"
  resources:
    - name: items
      endpoint:
        path: items
        data_selector: "results"
        paginator:
          type: cursor
          cursor_param: cursor
          cursor_path: next_cursor
        params:
          limit: 100
  destination: snowflake
  destination_credentials_env_var: SNOWFLAKE_CONNECTION_STRING
```

### 3. Dependent (`resolve`) child resource

Mirrors `hotjar_ingestion`'s real `surveys` -> `survey_responses` chaining in this repo:

```yaml
type: dagster_community_components.DltRestApiSourceComponent
attributes:
  asset_name: my_vendor_parent_child_ingestion
  client:
    base_url: "https://api.hotjar.io/v1"
    auth:
      type: bearer
      token: "{{ env.HOTJAR_ACCESS_TOKEN }}"
  resources:
    - name: surveys
      endpoint:
        path: "sites/{{ env.HOTJAR_SITE_ID }}/surveys"
        data_selector: results
        paginator:
          type: cursor
          cursor_param: cursor
          cursor_path: next_cursor
        params:
          limit: 100
    - name: survey_responses
      endpoint:
        path: "sites/{{ env.HOTJAR_SITE_ID }}/surveys/{survey_id}/responses"
        data_selector: results
        params:
          survey_id:
            type: resolve
            resource: surveys
            field: id
          limit: 100
```

See `example.yaml` for all three as a single file (examples 2 and 3 commented out, ready to uncomment).

## Partitioning

When `partition_type` is set, set `partition_date_column` (time partitions) or `partition_static_column` (static/dynamic/multi partitions) and each run returns only the rows in its partition; a backfill run covers its whole range. By default the extract is still fetched in full and loaded to the destination (dlt deduplicates by key), so the partition only scopes what downstream assets receive. To fetch just the partition's slice, set `partition_window_params` to the API's own time-filter parameters, e.g. `{start_param: updated_since, end_param: updated_until, format: iso}`; the window (the whole range for a backfill run) is then written into every resource's request (or only those in `partition_window_resources`). The parameter names are API specific, so take them from the API's docs. `backfill_policy` (`single_run` / `multi_run`) is opt-in; `single_run` needs a partition-range-aware IO manager.
