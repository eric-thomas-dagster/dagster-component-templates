# S3 to Database Asset

## Deprecated

Use [`object_store_copy_asset`](../../infrastructure/object_store_copy_asset). It reads the file with the same read
options and loads it into the table, and it takes the file a storage monitor sensor names in the run config.
Existing `s3_to_database_asset` definitions keep working and log a `DeprecationWarning`.

This definition:

```yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: orders_ingestion
  s3_bucket: landing
  s3_key: orders/{partition_date}.csv
  aws_region: us-east-1
  resource_key: postgres_resource
  table_name: orders
  schema_name: public
  file_format: csv
  column_mapping: '{"cust_id": "customer_id"}'
  dtype_mapping: '{"order_id": "int64"}'
  pre_copy_script: DELETE FROM public.orders_staging
  partition_type: daily
  partition_start: "2026-01-01"
  backfill_policy: single_run
```

becomes:

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: orders_ingestion
  source_url: "s3://landing/orders/{partition_date}.csv"
  template_vars: true                    # renders {partition_date} / {partition_key}
  source_storage_options: {region_name: us-east-1}
  table_resource_key: postgres_resource
  dest_table: orders
  table_schema: public
  source_format: csv
  table_column_mapping: {cust_id: customer_id}
  dtype_mapping: {order_id: int64}
  table_pre_sql: DELETE FROM public.orders_staging
  partition_type: daily
  partition_start: "2026-01-01"
  backfill_policy: single_run
```

| s3_to_database_asset | object_store_copy_asset |
|---|---|
| `s3_bucket` + `s3_key` | `source_url: s3://<bucket>/<key>` |
| `wildcard`, `recursive` | same names (`source_url` is then the folder) |
| `aws_region` | `source_storage_options: {region_name: ...}` |
| (credentials: boto3's default chain) | s3fs uses the same default chain; explicit keys: `source_storage_options_env_vars: {key: AWS_ACCESS_KEY_ID, secret: AWS_SECRET_ACCESS_KEY, token: AWS_SESSION_TOKEN}` |
| `resource_key` | `table_resource_key` |
| `database_url` | `table_url_env_var` (the URL in an env var) |
| `table_name`, `schema_name`, `if_exists` | `dest_table`, `table_schema`, `table_if_exists` |
| `file_format` (default `csv`) | `source_format` (default `auto`, from the extension) |
| `column_mapping` (JSON text) | `table_column_mapping` (a mapping) |
| `dtype_mapping`, `json_orient`, `csv_delimiter`, `header_row`, `csv_quotechar`, `csv_escapechar` | same names (`dtype_mapping` also takes a mapping) |
| `pre_copy_script` | `table_pre_sql` |
| `load_mode: redshift_copy`, `redshift_iam_role`, `copy_options` | `table_load_method: redshift_copy`, `redshift_iam_role`, `redshift_copy_options` |
| `upsert_keys` (redshift_copy) | `table_if_exists: upsert`, `table_upsert_keys` |
| `{partition_key}` / `{partition_date}` in `s3_key` | `template_vars: true` |
| `dry_run`, `include_preview_metadata`, `preview_rows`, `column_lineage`, `backfill_policy`, partitions | same names |

Differences: `json_orient` defaulted to `records` here; object_store_copy_asset uses pandas' default unless you set
`json_orient: records`. With `redshift_copy`, a csv `header_row` (default 0) now adds `IGNOREHEADER 1` itself, so take
`IGNOREHEADER` out of `redshift_copy_options`. `partition_date_column` did nothing here; in object_store_copy_asset it
keeps only the partition's rows. `partition_static_dim` / `partition_static_column` did nothing and have no equivalent.

**s3_monitor**: point the sensor's job at the new asset and set `op_name` to the asset's op name (`asset_name`, with
`/` as `__`). The monitor's run config (`{bucket, key, size, etag, ...}`) then names the file, and its bucket and key
replace those of `source_url`. A run config written by hand for this component (`{s3_bucket, s3_key}`) becomes
`{bucket, key}` or `{source_url: "s3://bucket/key"}`.

Load files from S3 into database tables, designed to work with S3 sensors that pass file information via `run_config`.

## Purpose

This component enables event-driven data ingestion from S3 to databases. It's designed to work seamlessly with sensors (like the S3 Sensor) that detect new files and pass their locations via run configuration.

### Sensor + Asset Pattern

```
┌──────────────┐         ┌─────────────────┐         ┌──────────────┐
│  S3 Sensor   │─────────│   Run Config    │─────────│ S3 to DB     │
│              │  pass   │                 │  reads  │   Asset      │
│ Detects new  │────────▶│  s3_bucket      │────────▶│              │
│ files in S3  │         │  s3_key         │         │ Writes to DB │
└──────────────┘         │  s3_size        │         └──────────────┘
                         │  s3_last_mod    │
                         └─────────────────┘
```

### Pattern 2 — static, no sensor needed

Set `s3_bucket` and `s3_key` directly on the component. No `run_config` is required at all -- this is for a pipeline with a known, fixed source location (e.g. a converter-generated static Copy activity), not a file-arrival trigger. A `run_config` value, when one IS given, still takes precedence over the static fields -- they're a fallback, not a conflicting source, so the sensor-driven pattern above keeps working unchanged if you add static fields later.

### Wildcard -- copy every matching object into one table

Set `wildcard` (e.g. `*.csv`) to treat `s3_key` as an object-key prefix and load every object under it matching the pattern into `table_name` (all matches go into the same table in one combined write -- `table_name` isn't templated per-match). Set `recursive: true` to also match objects in "subdirectories" (keys containing `/` past the prefix). Requires `s3_bucket` and `s3_key` to both be set statically (wildcard mode has no run_config path).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset |
| `table_name` | `str` | Name of the database table to write to |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Key of a registered SQL resource (e.g. postgres_resource) to use for the destination connection instead of database_url. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Description of the asset |
| `group_name` | `str` | — | Asset group name for organization |
| `owners` | `List[str]` | — | Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set. |
| `deps` | `list[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run (reads and concatenates one S3 file per day in the range, then writes once). 'multi_run' launches one run… _(full docs in schema.json + component README)_ |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', or None for unpartitioned. With a partition type set, the partition key is exposed via context.partition_key for use in filtering / templating. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is set. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the upstream DataFrame to the current date partition key. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'. |
| `partition_static_dim` | `str` | — | Dimension name for the static axis in multi-partitioning, e.g. 'customer'. |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the upstream DataFrame to the current static partition value. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `if_exists` | `str` | `"append"` | How to behave if table exists: 'fail', 'replace', 'append'. load_mode='redshift_copy' only accepts 'append'/'replace' (there's no notion of 'does the table exist yet' separate from whether COPY can run against it). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `s3_bucket` | `str` | — | Static S3 bucket, used when a materialization's run_config doesn't supply 's3_bucket' (e.g. when this asset isn't triggered by a sensor at all). A run_config value, when given, still takes precedence -- this is a fallbac… _(full docs in schema.json + component README)_ |
| `s3_key` | `str` | — | Static S3 key/prefix, used the same way as s3_bucket -- a fallback for when run_config doesn't supply 's3_key'. Supports the same '{partition_key}'/'{partition_date}' templating as the run_config-supplied key. When `wild… _(full docs in schema.json + component README)_ |
| `wildcard` | `str` | — | Glob pattern (e.g. '*.csv') matched against object keys under the s3_key prefix. Every matching object is read and concatenated into the same write to table_name. Requires s3_bucket and s3_key to be set statically on the… _(full docs in schema.json + component README)_ |
| `recursive` | `bool` | `false` | wildcard only. Match objects in 'subdirectories' (keys containing '/' beyond the prefix) too. |
| `database_url` | `str` | — | Database connection URL (use ${DB_URL} for env var). Set this OR resource_key. |
| `schema_name` | `str` | — | Database schema name (optional) |
| `load_mode` | `Literal['pandas', 'redshift_copy']` | `"pandas"` | 'pandas' (default): download each object, parse into a DataFrame, write via to_sql -- unchanged existing behavior. 'redshift_copy': skip the download/parse step entirely and issue a real Redshift COPY FROM 's3://...' sta… _(full docs in schema.json + component README)_ |
| `redshift_iam_role` | `str` | — | load_mode='redshift_copy' only, required: the ARN of an IAM role attached to the Redshift cluster, used as COPY's own `IAM_ROLE` authorization (Redshift's recommended auth method over embedding access keys in the COPY statement). |
| `copy_options` | `str` | — | load_mode='redshift_copy' only: extra COPY options appended verbatim after the FORMAT clause (e.g. "IGNOREHEADER 1 TIMEFORMAT 'auto'"). Not validated -- passed through exactly as written, since COPY's own option grammar… _(full docs in schema.json + component README)_ |
| `upsert_keys` | `List[str]` | — | load_mode='redshift_copy' only: column name(s) forming the natural key to upsert on, via Redshift's documented staging-table pattern (COPY into a temp staging table, DELETE matching rows from the target, INSERT the stagi… _(full docs in schema.json + component README)_ |
| `aws_region` | `str` | — | AWS region (optional, uses default if not specified) |
| `file_format` | `str` | `"csv"` | Expected file format: 'csv', 'json', 'parquet', 'auto' (detect from extension) |
| `csv_delimiter` | `str` | `","` | CSV delimiter character (if format is CSV) |
| `header_row` | `int` | `0` | CSV only: row number to use as column names (0-indexed, None for no header -- columns come out named 0, 1, 2, ...). Same field name/semantics as file_ingestion's header_row. |
| `csv_quotechar` | `str` | — | CSV only: quote character (pandas default '"' when unset). |
| `csv_escapechar` | `str` | — | CSV only: escape character for quote/delimiter characters inside a field. |
| `json_orient` | `str` | `"records"` | JSON orientation: 'records', 'split', 'index', 'columns', 'values' |
| `column_mapping` | `Union[str, int]` | — | JSON string for renaming columns, e.g. {"old_name": "new_name"} |
| `dtype_mapping` | `str` | — | JSON string for specifying column types, e.g. {"col1": "int64"} |
| `pre_copy_script` | `str` | — | SQL executed against the destination database immediately before the FIRST write to each distinct destination table this asset run touches (e.g. 'TRUNCATE TABLE orders') -- matches Azure Data Factory Copy activity's Sink… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | If true, download and parse each matched object (so logs show real row/column counts) but skip BOTH pre_copy_script and the actual write to the destination table -- nothing reaches the database. Use to validate a new wil… _(full docs in schema.json + component README)_ |
| `include_preview_metadata` | `bool` | `false` | Include a preview of the DataFrame about to be written, in metadata, so builder UIs can show 'what's being sunk' without warehouse access. |
| `preview_rows` | `int` | `25` | Rows in the preview when include_preview_metadata=True. Random sample if len > 10x preview_rows; else head. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |

[//]: # (FIELDS:END)

## Features

- **Event-Driven**: Triggered by sensors, processes files as they arrive
- **Multiple Formats**: Supports CSV, JSON, and Parquet files
- **Flexible DB Support**: Works with any SQLAlchemy-compatible database
- **Column Mapping**: Rename columns during ingestion
- **Type Casting**: Specify column data types
- **Schema Support**: Write to specific database schemas
- **Auto-Detection**: Automatically detect file format from extension
- **Chunked Writes**: Efficiently writes large datasets in batches

## Configuration

### Required Parameters

- **asset_name** (string) - Unique name for this asset
- **database_url** (string) - Database connection URL (use `${DB_URL}` for env var)
- **table_name** (string) - Name of the database table to write to

### Optional Parameters

- **schema_name** (string) - Database schema name
- **if_exists** (string) - Behavior if table exists: `fail`, `replace`, `append` (default: `append`)
- **aws_region** (string) - AWS region for S3 client
- **file_format** (string) - File format: `csv`, `json`, `parquet`, `auto` (default: `csv`)
- **csv_delimiter** (string) - CSV delimiter character (default: `,`)
- **json_orient** (string) - JSON orientation: `records`, `split`, `index`, `columns`, `values`
- **column_mapping** (string) - JSON mapping to rename columns
- **dtype_mapping** (string) - JSON mapping of column types
- **description** (string) - Asset description
- **group_name** (string) - Asset group for organization

## AWS Authentication

This component uses boto3 to access S3, which automatically discovers credentials from multiple sources **in this order**:

### Quick Start (Local Development)

**Option 1: AWS CLI Configuration** (Recommended)
```bash
# Install AWS CLI
brew install awscli  # macOS
# or: pip install awscli

# Configure credentials
aws configure
# Enter your AWS Access Key ID, Secret Access Key, and region

# Test access
aws s3 ls s3://your-bucket/

# Run Dagster (automatically uses configured credentials)
dagster dev
```

**Option 2: Environment Variables**
```bash
export AWS_ACCESS_KEY_ID="your-access-key"
export AWS_SECRET_ACCESS_KEY="your-secret-key"
export AWS_DEFAULT_REGION="us-east-1"

dagster dev
```

**Option 3: AWS Profile**
```bash
# Use specific profile
export AWS_PROFILE=staging
dagster dev
```

### Production (IAM Roles)

When running on AWS infrastructure (EC2, ECS, EKS, Lambda):
- **No configuration needed!**
- AWS automatically provides credentials via IAM role
- This is the most secure option

### Credential Discovery Order

boto3 automatically checks these locations:
1. Environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
2. AWS credentials file (`~/.aws/credentials`)
3. AWS config file (`~/.aws/config`)
4. IAM role (when running on AWS infrastructure)
5. Container credentials (ECS, EKS)

### Troubleshooting

If you see "Unable to locate credentials":
```bash
# Test AWS access
aws s3 ls

# If this fails, configure credentials:
aws configure
```

For detailed setup instructions, see the **AWS Authentication Setup Guide** in the repository docs.

## Usage with S3 Sensor

### Step 1: Create the S3 Sensor

```yaml
# File: defs/components/s3_orders_sensor.yaml
type: dagster_designer_components.S3SensorComponent
attributes:
  sensor_name: s3_orders_sensor
  bucket_name: my-data-bucket
  prefix: incoming/orders/
  pattern: ".*\\.csv$"
  job_name: process_s3_files_job
  minimum_interval_seconds: 60
```

### Step 2: Create the S3 to Database Asset

```yaml
# File: defs/components/orders_to_db.yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: orders_ingestion
  database_url: ${DATABASE_URL}
  table_name: orders
  schema_name: public
  if_exists: append
  file_format: csv
  description: Load order files from S3 to database
  group_name: ingestion
```

### Step 3: Create a Job

```yaml
# File: defs/components/process_orders_job.yaml
type: dagster_designer_components.JobComponent
attributes:
  job_name: process_s3_files_job
  asset_selection: ["orders_ingestion"]
  description: Process order files from S3
```

### How It Works

1. **Sensor Detects File**: S3 sensor detects new file `incoming/orders/2024-01-15.csv`
2. **Sensor Triggers Job**: Passes run_config with file information:
   ```python
   {
     "ops": {
       "config": {
         "s3_bucket": "my-data-bucket",
         "s3_key": "incoming/orders/2024-01-15.csv",
         "s3_size": 1024000,
         "s3_last_modified": "2024-01-15T10:30:00"
       }
     }
   }
   ```
3. **Asset Processes File**:
   - Downloads file from S3
   - Parses data (CSV/JSON/Parquet)
   - Applies transformations
   - Writes to database table

## Run Config Schema

This component expects run_config from sensors with:

```python
{
  "ops": {
    "config": {
      "s3_bucket": str,        # Required: S3 bucket name
      "s3_key": str,           # Required: Object key/path
      "s3_size": int,          # Optional: File size in bytes
      "s3_last_modified": str  # Optional: ISO format timestamp
    }
  }
}
```

## Database Connection Examples

### PostgreSQL
```
postgresql://user:password@localhost:5432/dbname
postgresql+psycopg2://user:password@localhost/dbname
```

### MySQL
```
mysql://user:password@localhost:3306/dbname
mysql+pymysql://user:password@localhost/dbname
```

### SQLite
```
sqlite:///path/to/database.db
```

### Snowflake
```
snowflake://user:password@account/database/schema?warehouse=wh
```

## Advanced Examples

### CSV with Column Mapping and Types

```yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: customers_ingestion
  database_url: ${DATABASE_URL}
  table_name: customers
  file_format: csv
  csv_delimiter: "|"
  column_mapping: '{"cust_id": "customer_id", "cust_name": "name", "email_addr": "email"}'
  dtype_mapping: '{"customer_id": "int64", "signup_date": "datetime64[ns]"}'
```

### JSON Files

```yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: events_ingestion
  database_url: ${DATABASE_URL}
  table_name: events
  file_format: json
  json_orient: records
  if_exists: append
```

### Parquet with Schema

```yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: analytics_data
  database_url: ${DATABASE_URL}
  table_name: fact_orders
  schema_name: analytics
  file_format: parquet
  if_exists: append
```

### Auto-Detect Format

```yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: multi_format_ingestion
  database_url: ${DATABASE_URL}
  table_name: data
  file_format: auto  # Detects .csv, .json, or .parquet
```

## Environment Variables

### Required
- **DATABASE_URL** - Database connection string

### Optional (if not using IAM roles)
- **AWS_ACCESS_KEY_ID** - AWS access key
- **AWS_SECRET_ACCESS_KEY** - AWS secret key
- **AWS_DEFAULT_REGION** - Default AWS region

## Requirements

### Python Packages
- boto3 >= 1.26.0
- pandas >= 2.0.0
- sqlalchemy >= 2.0.0
- pyarrow >= 10.0.0

### Database Drivers
Choose based on your database:
- PostgreSQL: `psycopg2-binary`
- MySQL: `pymysql`
- Snowflake: `snowflake-sqlalchemy`
- SQL Server: `pymssql`

### AWS Permissions
S3 bucket read permissions:
- `s3:GetObject`
- `s3:ListBucket`

## Complete Example: Orders Pipeline

### 1. S3 Sensor Configuration
```yaml
type: dagster_designer_components.S3SensorComponent
attributes:
  sensor_name: orders_sensor
  bucket_name: company-data
  prefix: orders/incoming/
  pattern: "orders_\\d{8}\\.csv$"  # Matches orders_20240115.csv
  job_name: orders_ingestion_job
  minimum_interval_seconds: 300
```

### 2. S3 to DB Asset Configuration
```yaml
type: dagster_community_components.S3ToDatabaseAssetComponent
attributes:
  asset_name: orders_raw
  database_url: ${DATABASE_URL}
  table_name: orders_raw
  schema_name: staging
  file_format: csv
  csv_delimiter: ","
  if_exists: append
  column_mapping: '{"order_date": "created_at", "cust_id": "customer_id"}'
  dtype_mapping: '{"order_id": "int64", "customer_id": "int64", "amount": "float64"}'
  description: Raw orders from S3
  group_name: staging
```

### 3. Job Configuration
```yaml
type: dagster_designer_components.JobComponent
attributes:
  job_name: orders_ingestion_job
  asset_selection: ["orders_raw"]
  description: Ingest orders from S3 to database
```

### 4. Downstream Processing Asset
```python
# defs/assets.py
from dagster import asset

@asset(deps=["orders_raw"])
def orders_cleaned():
    """Clean and validate orders data."""
    # Your transformation logic here
    pass
```

## Troubleshooting

### Issue: "No run config provided"

**Solution:**
Ensure the asset is triggered by a sensor that passes run_config, not manually materialized.

### Issue: "Access Denied" from S3

**Solution:**
1. Verify AWS credentials are configured
2. Check S3 bucket permissions
3. Ensure IAM role/user has `s3:GetObject` permission

### Issue: "Table does not exist"

**Solution:**
1. Set `if_exists: 'fail'` to create the table on first run
2. Or manually create the table schema
3. Use `if_exists: 'replace'` to recreate the table

### Issue: "Connection refused" to database

**Solution:**
1. Verify DATABASE_URL is correct
2. Check database is running and accessible
3. Verify firewall/security group allows connections
4. Test connection manually: `psql $DATABASE_URL`

### Issue: Column type mismatch

**Solution:**
Use `dtype_mapping` to explicitly set column types:
```yaml
dtype_mapping: '{"id": "int64", "price": "float64", "date": "datetime64[ns]"}'
```

### Issue: "... is not valid JSON" from `dtype_mapping` or `column_mapping`

**Solution:**
This means the JSON string you gave one of those fields doesn't parse -- fix the JSON. (Previously,
invalid JSON in either field was silently ignored and the component proceeded as if the field had
never been set, with no warning; this is now a hard, clearly-worded error at component build time.)

## Performance Tips

1. **Use Parquet**: Much faster than CSV for large files
2. **Set Appropriate Types**: Use `dtype_mapping` to avoid type inference
3. **Batch Processing**: Component automatically chunks writes in batches of 1000
4. **Compression**: Compress files in S3 to reduce download time
5. **Database Indexes**: Create indexes on frequently queried columns

## Monitoring

The asset provides metadata for each run:
- Number of rows inserted
- Number of columns
- Column names
- S3 source file details
- Target table information
- File format used

Access in Dagster UI under asset materialization metadata.

## Security Best Practices

1. **Use Environment Variables**: Never hard-code credentials
   ```yaml
   database_url: ${DATABASE_URL}
   ```

2. **IAM Roles**: Prefer IAM roles over access keys for S3 access

3. **Database Permissions**: Grant only necessary permissions:
   - CREATE TABLE (if table doesn't exist)
   - INSERT (for appending data)
   - TRUNCATE (if using replace mode)

4. **Network Security**: Use VPC endpoints for S3 and database access

## Contributing

Found a bug or have a feature request?
- Open an issue: https://github.com/eric-thomas-dagster/dagster-component-templates/issues
- Submit a PR: https://github.com/eric-thomas-dagster/dagster-component-templates/pulls

## License

MIT License