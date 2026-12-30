# DbtSemanticLayerQueryComponent

Queries [dbt's Semantic Layer](https://docs.getdbt.com/docs/use-dbt-semantic-layer/dbt-sl) and materializes the result as a pandas DataFrame asset. You name metrics, group-bys and filters; dbt compiles the SQL from the project's governed MetricFlow definitions and runs it on the warehouse. Use it so pipelines and agents get numbers from the same metric definitions as your BI tools, instead of from hand-written SQL.

```yaml
type: dagster_community_components.DbtSemanticLayerQueryComponent
attributes:
  asset_name: revenue_by_region_monthly
  metrics: [revenue, order_count]
  group_by:
    - metric_time__month
    - customer__region
  where:
    - "{% raw %}{{ Dimension('customer__region') }}{% endraw %} = 'EMEA'"
  order_by: [-revenue]
  limit: 100
```

## How it works

It uses the [Semantic Layer GraphQL API](https://docs.getdbt.com/docs/dbt-cloud-apis/sl-graphql) at `https://<host>/api/graphql`:

1. `createQuery(environmentId, metrics, groupBy, where, orderBy, limit)` returns a `queryId`.
2. `query(environmentId, queryId, pageNum: 1)` is polled every `poll_interval_seconds` until `status` is `SUCCESSFUL` or `FAILED`. A `FAILED` query fails the run with dbt's own error message (unknown metric, bad dimension, warehouse error...). A query still running after `timeout_seconds` fails the run too.
3. Pages 2..`totalPages` are fetched (dbt returns 1024 rows per page) and concatenated.

Results come back as `jsonResult` (base64 pandas JSON, no extra dependency) by default. Set `result_format: arrow` to get `arrowResult` (base64 Arrow IPC) instead, which keeps types better on large results. It needs `pyarrow`, which is imported only then.

## Query fields

| Field | Example | Notes |
|---|---|---|
| `metrics` | `[revenue, order_count]` | Metric names from your semantic models. At least one. |
| `group_by` | `[metric_time__month, customer__region]` | A dimension or entity name. A `__day`/`__week`/`__month`/`__quarter`/`__year` (etc.) suffix sets the time grain, as does the mapping form `{name: metric_time, grain: month}`. A custom granularity name (e.g. `fiscal_quarter`) passes through in the mapping form. |
| `where` | see below | dbt filter strings. Several entries are ANDed. |
| `order_by` | `[-revenue, metric_time__month]` | A metric or group-by name; a leading `-` means descending. A bare name listed in `metrics` orders by that metric, anything else by a group-by. Mapping form: `{metric: revenue, descending: true}` or `{group_by: metric_time, grain: month}`. |
| `limit` | `100` | Unset for no limit. |

## `where` filters and Dagster's YAML templating

dbt filters use Jinja: `{{ Dimension('customer__region') }} = 'EMEA'`, `{{ TimeDimension('metric_time', 'day') }} >= '2024-01-01'`, `{{ Entity('order_id') }} = 42`. Dagster renders every string in `defs.yaml` as Jinja when it loads the component, so an unescaped `{{ Dimension(...) }}` fails at load time (`Dimension not found in scope`). Escape the dbt part so it reaches dbt verbatim. Either way works:

```yaml
where:
  # 1. wrap the dbt expression in {% raw %} ... {% endraw %}
  - "{% raw %}{{ Dimension('customer__region') }}{% endraw %} = 'EMEA'"
  # 2. emit the braces as string literals
  - "{{ '{{' }} TimeDimension('metric_time', 'day') {{ '}}' }} >= '2024-01-01'"
```

Both resolve to the plain dbt filter (the tests check this through Dagster's own YAML resolver). Quote the whole entry in YAML: an unquoted value starting with `{` is a YAML mapping. Python construction (`DbtSemanticLayerQueryComponent(where=[...])`) does no templating, so no escaping is needed there.

## Partitions

Set the standard partition fields (`partition_type`, `partition_start`, ... or `partition_dimensions`) to make a partitioned asset. On a partitioned run these tokens are substituted inside `where` (single braces, so Dagster's templating does not touch them):

| Token | Value |
|---|---|
| `{partition_key}` | The partition key (comma-joined for a range) |
| `{partition_date}` | Start of the time window, `YYYY-MM-DD` |
| `{partition_start}`, `{partition_end}` | Window bounds, `YYYY-MM-DDTHH:MM:SS` |
| `{partition_<dimension>}` | One axis of a multi-partition key |

```yaml
where:
  - "{% raw %}{{ TimeDimension('metric_time', 'day') }}{% endraw %} = '{partition_date}'"
partition_type: daily
partition_start: "2024-01-01"
```

With `backfill_policy: single_run`, filter on `{partition_start}`/`{partition_end}` so one run covers the whole range.

## Output and metadata

A DataFrame with one column per group-by and per metric, named as dbt returns them (the case follows the warehouse: Snowflake returns `REVENUE`, `METRIC_TIME__MONTH`).

Materialization metadata: `row_count`, `metrics`, `group_by` (as sent, with grains), `where` (after partition substitution), `query_id`, `pages`, `columns`, `dbt_semantic_layer_url`, `compiled_sql` (the SQL dbt generated, unless `include_compiled_sql: false`) and `preview` (unless `include_preview_metadata: false`). A failed query's `dg.Failure` carries the `query_id` and the compiled SQL too.

## Auth and hosts

- `service_token_env_var` (default `DBT_CLOUD_SERVICE_TOKEN`): a dbt [service token](https://docs.getdbt.com/docs/dbt-cloud-apis/service-tokens) with the Semantic Layer Only permission (or Metadata Only plus Semantic Layer Only).
- `environment_id_env_var` (default `DBT_CLOUD_ENVIRONMENT_ID`): the numeric id of the deployment environment where the Semantic Layer is configured.

Both are read when the asset runs, never when definitions load, so `dg check defs` works without them.

`host` defaults to `semantic-layer.cloud.getdbt.com` (North America multi-tenant). Use `semantic-layer.emea.dbt.com` (EMEA), `semantic-layer.au.dbt.com` (APAC), `semantic-layer.<your access URL>` (single tenant) or `<account prefix>.semantic-layer.<region>.dbt.com` (multi-cell). A full URL such as `https://semantic-layer.emea.dbt.com/api/graphql` also works.

## Using it from agents

The point of a semantic layer for agents is that an answer like "EMEA revenue last month was 1.2M" comes from the metric definition, not from SQL the model wrote. Two ways to wire that up:

**As a step in an `agentic_pipeline`.** `op: invoke_component` runs this component's real asset in-process (no new asset in the lineage graph) and passes the rows to the next step. The asset has no inputs, so no `source:` is needed:

```yaml
steps:
  - id: emea_revenue
    op: invoke_component
    component_type: dagster_community_components.DbtSemanticLayerQueryComponent
    attributes:
      metrics: [revenue]
      group_by: [metric_time__month]
      where:
        - "{% raw %}{{ Dimension('customer__region') }}{% endraw %} = 'EMEA'"
      order_by: [-metric_time__month]
      limit: 3
  - id: summary
    op: llm_call
    source: emea_revenue
    model: gpt-5.4-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: "Summarize the monthly EMEA revenue trend in two sentences, citing the numbers exactly:\n{text}"
```

`asset_name` is filled in with a placeholder by `invoke_component`. The same `{% raw %}` escaping applies, because the pipeline's YAML goes through the same Dagster templating.

**As a materialized asset an agent reads.** Materialize the query on a schedule (or per partition) and point the agent at the asset, e.g. through an MCP tool that reads it. The materialization metadata keeps the metric names, filters and compiled SQL next to the numbers, so an answer can be traced back to its definition.

**Checking agent numbers with `checkpoint`.** The `checkpoint` component's `numbers_reproduce` verifier re-runs a query and compares it with the numbers an agent cited. Its `reproduction_source` runs SQL (`kind: sql` against a SQLAlchemy URL, or `kind: context_sql_tool_server`); it does not call the Semantic Layer API directly. To reproduce numbers from the governed definition, persist this asset's output to a warehouse table (with a database IO manager) and point `reproduction_source.sql` at that table, or paste the `compiled_sql` this asset records into it.

## Example

See [`example.yaml`](example.yaml) for a daily-partitioned query with partition-scoped filters.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates (a DataFrame of the query result). |
| `metrics` | `List[str]` | Semantic Layer metric names to query, e.g. [revenue, order_count]. At least one. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a dbt Semantic Layer login in this project (a service_login_resource component). It fills in whichever of these are left empty: service_token_env_var, host. |
| `host` | `str` | `"semantic-layer.cloud.getdbt.com"` | Semantic Layer host: semantic-layer.cloud.getdbt.com (North America), semantic-layer.emea.dbt.com (EMEA), semantic-layer.au.dbt.com (APAC), or semantic-layer.<your access URL> for single tenant / multi-cell. A full https… _(full docs in schema.json + component README)_ |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `limit` | `int` | — | Maximum rows dbt returns. Unset for no limit. |
| `timeout_seconds` | `int` | `300` | Give up (and fail the run) if the query has not finished after this many seconds. |
| `poll_interval_seconds` | `float` | `1.0` | Seconds between status polls. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"dbt_semantic_layer"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Catalog tags. |
| `kinds` | `List[str]` | — | Asset kinds (auto-includes 'dbt', 'semantic-layer'). |
| `deps` | `List[str]` | — | Upstream Dagster asset keys this query depends on (e.g. the dbt models behind the metrics), for lineage. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill strategy for a partitioned asset. 'single_run' runs a whole range at once: filter with {partition_start}/{partition_end} (not {partition_key}) so the range is covered. Leave unset for one run per partition. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None. Use the {partition_*} tokens in `where` to scope each run. |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'emea,amer,apac'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression, e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | end_offset for time-based partitions: 0 (default) holds only completed windows; 1 includes the current one. |
| `partition_timezone` | `str` | — | IANA timezone for time-based partitions (UTC when unset). |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `where` | `List[str]` | `list()` | Filters in dbt's where syntax, e.g. "{{ Dimension('customer__region') }} = 'EMEA'" or "{{ TimeDimension('metric_time', 'day') }} >= '2024-01-01'". In defs.yaml wrap the {{ ... }} in {% raw %}...{% endraw %} so Dagster's… _(full docs in schema.json + component README)_ |
| `order_by` | `List[Union[str, Dict[str, Any]]]` | `list()` | Ordering. A metric or group-by name, prefixed with '-' for descending ('-revenue', 'metric_time__month'), or a mapping {metric: revenue, descending: true} / {group_by: metric_time, grain: month}. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `group_by` | `List[Union[str, Dict[str, Any]]]` | `list()` | Dimensions / entities to group by. Each item is a name ('customer__region'), a name with a time-grain suffix ('metric_time__month'), or a mapping {name: metric_time, grain: month}. |
| `environment_id_env_var` | `str` | `"DBT_CLOUD_ENVIRONMENT_ID"` | Env var holding the dbt environment id (the deployment environment with the Semantic Layer configured). |
| `service_token_env_var` | `str` | `"DBT_CLOUD_SERVICE_TOKEN"` | Env var holding a dbt service token with Semantic Layer access. |
| `result_format` | `Literal['json', 'arrow']` | `"json"` | Ask dbt for jsonResult (default, no extra dependency) or arrowResult (base64 Arrow IPC, needs pyarrow; better for large results). |
| `include_compiled_sql` | `bool` | `true` | Attach the SQL dbt compiled for the query to the materialization metadata (compiled_sql). |
| `include_preview_metadata` | `bool` | `true` | Attach a markdown preview of the result (metadata key 'preview'). |
| `preview_rows` | `int` | `25` | Rows in the preview when include_preview_metadata=True. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions per run. |

[//]: # (FIELDS:END)

## Requirements

`dagster`, `pandas`, `requests`. `pyarrow` only for `result_format: arrow`.
