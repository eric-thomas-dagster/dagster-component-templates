# MarketDataIngestionComponent

Historical OHLCV price bars for a list of stock and ETF symbols, as a pandas DataFrame asset. Use it to give a research agent real prices, to backtest, or to track a watchlist.

| Provider | Key needed | Notes |
|---|---|---|
| `yfinance` (default) | No | Yahoo Finance via the `yfinance` package. Unofficial and rate-limited, so fine for research and daily agent context, not for anything that needs an SLA. |
| `alpaca` | Yes, an Alpaca key pair (a free paper account works) | Alpaca Market Data API v2 (`/v2/stocks/bars`). `alpaca_feed: iex` is free; `sip` (all US exchanges) needs a paid data plan. |

## Output

One row per (symbol, bar):

| Column | Type | |
|---|---|---|
| `symbol` | str | Upper-cased ticker |
| `timestamp` | datetime (UTC) | Bar start time |
| `open` / `high` / `low` / `close` | float | Split- and dividend-adjusted unless `adjust: false` |
| `volume` | int | |
| `provider` | str | `yfinance` or `alpaca` |

Materialization metadata: `row_count`, `window_start`, `window_end`, `symbols_returned`, `symbols_missing` and a `preview` of the last 10 rows.

A symbol with no bars in the window (a weekend, a holiday, a halt or a typo) is listed in `symbols_missing` and logged. It fails the run only with `fail_on_missing_symbols: true`.

## Partitions

With `partition_type` set, each partition fetches exactly its own time window, so a backfill reproduces history and a daily agent reads the same prices on a re-run:

| `partition_type` | Window |
|---|---|
| `daily` | One calendar day |
| `trading_days` | One weekday (Monday-Friday). Market holidays still get a partition, which comes back empty. |
| `weekly` / `monthly` | One week / month |
| `hourly` / `cron` | One hour / one window of `partition_cron_schedule` |
| `multi` | The `date` axis's day, crossed with a static axis (`partition_values`) |
| `static` / `dynamic` | No time window: the last `lookback_days` days |

Unpartitioned, each run fetches the last `lookback_days` days up to now. Set `partition_static_column: symbol` with `partition_type: static` and `partition_values` set to your symbols to get one partition per symbol: each run keeps only its own symbol's bars. `partition_dimensions`, `partition_timezone`, `partition_end_offset` and `backfill_policy` work as in the other ingestion components.

Today's daily bar is still in progress until the market closes. Schedule a daily run after the close, or read yesterday's partition.

## Example

```yaml
type: dagster_community_components.MarketDataIngestionComponent
attributes:
  asset_name: daily_prices
  symbols: [AAPL, MSFT, NVDA, SPY]
  provider: yfinance
  interval: 1d
  partition_type: trading_days
  partition_start: "2026-01-01"
  group_name: market_data
```

With Alpaca:

```yaml
type: dagster_community_components.MarketDataIngestionComponent
attributes:
  asset_name: daily_prices
  symbols: [AAPL, MSFT, NVDA, SPY]
  provider: alpaca
  alpaca_feed: iex
  alpaca_key_id_env_var: ALPACA_API_KEY_ID
  alpaca_secret_key_env_var: ALPACA_API_SECRET_KEY
  partition_type: trading_days
  partition_start: "2026-01-01"
```

## Persisting to a warehouse

Like the other ingestion components, this one loads with [dlt](https://dlthub.com) when `destination` is set. It exposes the same seven destination fields: `destination`, `dataset_name`, `persist_only`, `destination_credentials_url`, `destination_credentials_env_var`, `bucket_url` and `athena_query_result_bucket`. [DESTINATIONS.md](../DESTINATIONS.md) covers credentials, staging for Databricks and Athena, and multi-account setups.

| `destination` | `persist_only` | Result |
|---|---|---|
| unset | — | Returns the DataFrame (through the IO manager). |
| set | `false` | Loads the bars with dlt, **and** returns this run's bars as a DataFrame for downstream assets. |
| set | `true` | Loads the bars with dlt and returns only metadata. |

`write_disposition` defaults to `merge`, which upserts on `(symbol, timestamp)`. Re-running or backfilling a partition updates its bars rather than duplicating them. `table_name` defaults to the asset name.

`exclude_columns`, `hash_columns` (with `hash_salt` or `hash_salt_env_var`) and `max_rows_per_resource` shape this run's bars before they are loaded and returned, so the warehouse and the DataFrame match. `on_schema_change` sets dlt's schema contract on the load.

```yaml
type: dagster_community_components.MarketDataIngestionComponent
attributes:
  asset_name: daily_prices
  symbols: [AAPL, MSFT, NVDA, SPY]
  partition_type: trading_days
  partition_start: "2026-01-01"
  destination: snowflake          # credentials from DESTINATION__SNOWFLAKE__CREDENTIALS__* env vars
  dataset_name: market_data
  table_name: daily_bars
  persist_only: true
```

## Feeding an agent

To give a research agent today's prices, use the asset as an `agentic_pipeline` source. A DataFrame source reaches the model as JSON records:

```yaml
source:
  kind: upstream_asset
  upstream_asset_key: daily_prices
```

To let the agent look up and trade symbols itself, pair this with [`alpaca_trading_tools`](../../ai/alpaca_trading_tools/README.md).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the output asset. |
| `symbols` | `List[str]` | Ticker symbols to fetch, e.g. [AAPL, MSFT, SPY]. A comma-separated string also works. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run (rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by backfill_pol… _(full docs in schema.json + component README)_ |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set. |
| `deps` | `List[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `Literal['daily', 'trading_days', 'weekly', 'monthly', 'hour…` | — | Partitioning. Time types (daily, trading_days = Monday-Friday, weekly, monthly, hourly, cron, and multi's date axis) fetch exactly their own window, so backfills reproduce history. static / dynamic partitions have no tim… _(full docs in schema.json + component README)_ |
| `partition_start` | `str` | — | First partition (ISO date). Required with a time partition_type. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current date partition (time partitions). |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current static/dynamic partition key. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `table_name` | `str` | — | Destination table name (under dataset_name). Defaults to the asset name. |
| `write_disposition` | `Literal['merge', 'append', 'replace']` | `"merge"` | dlt write disposition. 'merge' (default) upserts on (symbol, timestamp), so re-running or backfilling a window updates its bars instead of duplicating them. 'append' adds rows. 'replace' overwrites the table with this run's window only. |
| `bucket_url` | `str` | — | Bucket/path URL (s3://, gs://, az://, or local). Required when destination='filesystem'. Also used as the staging area when destination='databricks' or 'athena'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `provider` | `Literal['yfinance', 'alpaca']` | `"yfinance"` | Data source. yfinance: Yahoo Finance, no key needed. alpaca: Alpaca Market Data API v2, needs a key pair. |
| `interval` | `Literal['1m', '5m', '15m', '1h', '1d', '1wk']` | `"1d"` | Bar size. Yahoo only serves intraday bars (1m-1h) for recent history (about 7 days for 1m, 60 for 5m-1h). |
| `adjust` | `bool` | `true` | Adjust prices for splits and dividends (yfinance auto_adjust / Alpaca adjustment=all). |
| `lookback_days` | `int` | `30` | Fetch bars from this many days ago up to now when the run has no time window (unpartitioned, or a static/dynamic partition). |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1). |
| `fail_on_missing_symbols` | `bool` | `false` | Fail the run if any symbol returns no bars. Off by default: weekends, holidays and halted symbols legitimately return none. |
| `alpaca_key_id_env_var` | `str` | `"ALPACA_API_KEY_ID"` | alpaca only: env var holding the API key id. |
| `alpaca_secret_key_env_var` | `str` | `"ALPACA_API_SECRET_KEY"` | alpaca only: env var holding the API secret key. |
| `alpaca_feed` | `Literal['iex', 'sip']` | `"iex"` | alpaca only: 'iex' (free) or 'sip' (all US exchanges, paid plan). |
| `destination` | `str` | — | dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', 'motherduck'). Unset: no dlt load; the asset just returns the DataFrame. |
| `dataset_name` | `str` | — | Target dataset/schema in the destination. Defaults to the asset name. |
| `persist_only` | `bool` | `false` | If True with destination set: emit a MaterializeResult and skip returning the DataFrame (nothing goes through the IO manager). If False: also return this run's bars as a DataFrame for downstream assets. |
| `destination_credentials_url` | `str` | — | Inline connection string passed to dlt's destination factory. Useful when one Dagster project ingests into multiple accounts of the same destination type. |
| `destination_credentials_env_var` | `str` | — | Alternative to destination_credentials_url: name of an env var holding the connection string. |
| `destination_file_format` | `str` | — | File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' (parquet needs the pyarrow package). Files are then written uncompressed, one folder per table, so they open directly. Leave empty for dlt's d… _(full docs in schema.json + component README)_ |
| `athena_query_result_bucket` | `str` | — | S3 URL for Athena query results. Only used when destination='athena'. |
| `on_schema_change` | `Literal['allow_all', 'allow_new_columns', 'block_all']` | `"allow_all"` | What to do when incoming data's shape differs from the destination table's established schema (new columns, or a column's data type changing). 'allow_all' (default, today's behavior): accept any change. 'allow_new_column… _(full docs in schema.json + component README)_ |
| `hash_columns` | `List[str]` | — | Column names to pseudonymize (salted SHA-256, hex-encoded) before the data reaches the destination -- same deterministic-hashing pattern dlt's own docs recommend for PII (https://dlthub.com/docs/general-usage/customising… _(full docs in schema.json + component README)_ |
| `hash_salt` | `str` | — | Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns is set -- a hardcoded/shared salt would let the hash be reversed by dictionary attack on common values. Use "{{ env.VAR_NAME }}" for the inlin… _(full docs in schema.json + component README)_ |
| `hash_salt_env_var` | `str` | — | Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time. |
| `exclude_columns` | `List[str]` | — | Column names to drop from every row before it reaches the destination. Applied before hash_columns (so a column in both ends up excluded, not hashed-then-excluded). A column missing from a given resource's rows is skippe… _(full docs in schema.json + component README)_ |
| `max_rows_per_resource` | `int` | — | Caps how many rows each resource loads. Unset (default): no cap. This still loads real rows into the real destination -- it is not a dry run or a preview -- meant for a first run to check a connection and the shape of th… _(full docs in schema.json + component README)_ |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `10` | Bars (the most recent ones) to include in the preview metadata when `include_preview_metadata` is True. |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here. |

[//]: # (FIELDS:END)

## Requirements

`dagster`, `pandas`, `requests`, plus `yfinance` for the default provider. `dlt` (with your destination's extra, e.g. `dlt[snowflake]`) is needed only when `destination` is set. `tabulate` is optional and gives a nicer metadata preview.
