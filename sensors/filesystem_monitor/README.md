# Filesystem Monitor Sensor

Monitor local filesystem directories for new files and trigger jobs automatically.

## Purpose

This sensor continuously monitors a specified directory for new files matching a pattern. When files are detected, it automatically triggers a job and passes file information via run_config to downstream assets.

Perfect for:
- Processing files as they arrive in a directory
- ETL pipelines that start with file ingestion
- Event-driven workflows based on file system events
- Automated data processing pipelines

## Recording arrival vs. triggering a run (`emit`)

By default (`emit: run_request`) this sensor *causes execution* — it launches `job_name` for every detected file. Set **`emit: materialization`** instead when another scheduler or process already writes these files (a nightly export, another team's pipeline) and this sensor should only *record* that the file arrived — it never triggers a run:

```yaml
emit: materialization
asset_key: exports/daily_export
```

Each matching file emits an `AssetMaterialization` for `asset_key` (metadata: `file_path`, `file_name`, `mtime`, `size_bytes`), with the same mtime-cursor/arrival-stability/dedup logic as `run_request` mode — just a different kind of event at the end.

## Partitioning by multiple path segments (`partition_dimensions`)

`partition_key_template` (above) produces one flat string. For a `MultiPartitionsDefinition` where the dimensions live in different parts of the file's path — e.g. `dc_01/2024-01-01/readings.csv`, partitioned by `site x date` — set **`partition_dimensions`** to the named regex groups in `file_pattern` to combine into a `MultiPartitionKey` instead:

```yaml
recursive: true
file_pattern: "(?P<site>dc_\\d+)/(?P<date>\\d{4}-\\d{2}-\\d{2})/.*\\.csv"
partition_dimensions: [site, date]
```

When set, `file_pattern` is matched against the file's path **relative to `directory_path`** (so it can span subdirectory segments), not just the basename — the only way those named groups could exist in the match at all — and `partition_key_template` is ignored. Works with either `emit` mode: with `emit: run_request` the `RunRequest` carries the `MultiPartitionKey`; with `emit: materialization` the `AssetMaterialization` does.

## Arrival stability — don't trigger on a file that's still being written

A file can match the pattern and have a fresh mtime while it's still mid-write or mid-transfer.
Three independent, composable checks catch that:

```yaml
min_age_seconds: 60        # skip a file whose mtime is younger than this
min_size_bytes: 1024       # skip a file smaller than this
require_stable_size: true  # skip a file whose size changed since the last tick
```

`min_age_seconds`/`min_size_bytes` are one-shot checks against the current tick's `stat()`.
`require_stable_size` is stronger: it tracks `{file_path: last_seen_size}` across ticks in a
small JSON state file (`file_stability_state_path`, independent of the sensor's own mtime
cursor), and only fires once a file's size matches what was recorded on a *prior* tick -- a file
seen for the first time is always held back for at least one tick, so a slow copy that keeps
touching mtime (where `min_age_seconds` alone wouldn't help) still gets caught. Put the state file
outside the watched directory, or the sensor will pick up its own state file as a new "file" to
process.

## Archiving a file after it triggers (`move_after_processing`)

By default a processed file is left exactly where it was -- the mtime cursor alone keeps it
from firing twice. Set **`move_after_processing: true`** with **`archive_directory`** to also
move the file out of `directory_path` once it has triggered, so it's physically gone from the
watched directory:

```yaml
move_after_processing: true
archive_directory: /data/incoming/_archive
```

**Ordering and failure modes.** The move happens *before* the RunRequest/AssetMaterialization is
built and before the cursor advances past that file -- not after. If the move fails (permissions,
disk full, a bad cross-device setup), the sensor does not fire for that file this tick, and
doesn't advance the cursor past it either; the file is simply left in place and retried on the
next tick, the same way any other transient per-file error here already is. The alternative
ordering (fire the run, then try to move) was rejected: if the move then failed, the run would
already have been launched and the cursor already advanced past the file, leaving it stuck in
`directory_path` forever, unarchived, with no retry and no visible signal -- a silent, permanent
failure of the exact guarantee this field promises.

This doesn't make the two operations atomic with each other -- nothing can, short of a two-phase
ledger this component doesn't implement, because a sensor tick has no way to persist a partial
result. If the whole process crashes between archiving a file and this tick returning, that one
file's move already happened but its run never got requested, and (since it's no longer in
`directory_path` to rescan) it won't be retried. That's a narrow, documented window; the
alternative ordering doesn't close it either -- it just trades "possibly lost on a process
crash" for "silently left unarchived forever on an ordinary move failure," which is both worse
and far more likely.

Moving uses `shutil.move`, not `os.rename` -- `os.rename` raises across filesystems/devices
(e.g. `archive_directory` on a different mount or network share than `directory_path`, a
completely plausible setup), while `shutil.move` falls back to copy-then-delete in that case.

**Filename collisions.** If a file with the same name already exists in `archive_directory`
(e.g. the same filename arrives again on a later day), the moved file is suffixed with its own
mtime (`invoice.csv` → `invoice_20251207T140512.csv`) rather than silently overwriting the
earlier file or raising an error.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `sensor_name` | `str` | Unique name for this sensor |
| `directory_path` | `str` | Path to the directory to monitor for new files |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_key` | `str` | — | Required when emit='materialization'. Dagster asset key to materialize once a matching file is detected. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_mode` | `str` | `"run_config"` | How the sensor surfaces detected files: 'run_config' (default — embed file metadata in run_config), 'static_partition' (yield RunRequest(partition_key=<from partition_key_template>) — use when the target asset has a stat… _(full docs in schema.json + component README)_ |
| `partition_key_template` | `str` | `"{file_stem}"` | Template for the partition key per detected file. Fields: {file_path}, {file_name}, {file_stem} (filename without extension). Default `{file_stem}` — e.g. `/tmp/approvals/t3.json` → `t3`. |
| `partition_dimensions` | `list` | — | Named regex groups in file_pattern to combine into a MultiPartitionKey, for a multi-dimension partitions_def -- e.g. partition_dimensions: [site, date] with file_pattern: '(?P<site>dc_\d+)/(?P<date>\d{4}-\d{2}-\d{2})/.*\… _(full docs in schema.json + component README)_ |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_name` | `str` | — | Required when emit='run_request'. Name of the job to trigger when files are detected. |
| `minimum_interval_seconds` | `int` | `30` | Minimum time (in seconds) between sensor evaluations |
| `default_status` | `str` | `"running"` | Default status of the sensor (running or stopped) |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `file_pattern` | `str` | `".*"` | Regex pattern to match files (e.g., '.*\.csv$' for CSV files) |
| `emit` | `str` | `"run_request"` | 'run_request' (default) launches job_name via RunRequest for each detected file -- this sensor causes execution. 'materialization' instead emits an AssetMaterialization for asset_key -- for files another scheduler or pro… _(full docs in schema.json + component README)_ |
| `recursive` | `bool` | `false` | Whether to recursively search subdirectories |
| `dynamic_partitions_name` | `str` | — | Required when partition_mode='dynamic_partition'. Must match the downstream asset's `dynamic_partition_name:` field. |
| `dynamic_partition_keep_days` | `int` | — | When set (partition_mode='dynamic_partition'), partitions this sensor registered are deleted once older than this many days -- dynamic partitions otherwise accumulate forever. Tracked via a small JSON state file (d… _(full docs in schema.json + component README)_ |
| `dynamic_partition_state_path` | `str` | — | Where dynamic_partition_keep_days persists its {partition_key: first_seen} state. Defaults to './{sensor_name}_dynamic_partition_state.json'. Ignored when dynamic_partition_keep_days is unset. Accepts a local path or an fsspec URL (s3://bucket/state.json, gs://..., az://...; needs the matching fsspec filesystem package). The local default does not survive code-server restarts or redeploys (Dagster+ Serverless and Kubernetes start fresh containers), so ages reset and pruning may never fire there: use an object-store URL. |
| `min_age_seconds` | `int` | — | Skip a file whose mtime is younger than this many seconds -- it may still be being written or transferred in. Checked against the file's mtime at the time of this tick, not when it first appeared. Unset (default): no age check. |
| `min_size_bytes` | `int` | — | Skip a file smaller than this many bytes -- catches a file that exists but hasn't finished being written/copied yet. Unset (default): no size check. |
| `require_stable_size` | `bool` | `false` | Skip a file whose size has changed since the last tick this sensor ran (tracked via file_stability_state_path, independent of the mtime cursor) -- catches an in-progress write/transfer even when mtime keeps advancing (e… _(full docs in schema.json + component README)_ |
| `file_stability_state_path` | `str` | — | Where require_stable_size persists its {file_path: last_seen_size} state. Defaults to './{sensor_name}_file_stability_state.json'. Ignored when require_stable_size is false. |
| `move_after_processing` | `bool` | `false` | After a matching file is successfully identified as new and its RunRequest/AssetMaterialization has been built for this tick, move it out of directory_path into archive_directory -- so it physically can't be rescanned or… _(full docs in schema.json + component README)_ |
| `archive_directory` | `str` | — | Required when move_after_processing is true. Directory a matching file is moved into once it has triggered -- created automatically if it doesn't exist. The move happens BEFORE the RunRequest/AssetMaterialization is emit… _(full docs in schema.json + component README)_ |
| `batch_into_one_run` | `bool` | `false` | Launch ONE run per check that found new files, instead of one per file -- for a job that processes the whole folder each time (e.g. an extractor listing a directory), where a run per file would repeat the same work. Whil… _(full docs in schema.json + component README)_ |
| `track_each_file` | `bool` | `false` | Remember each file instead of the newest modification time. Use it for a folder people drop files into: a copied file keeps its old modification time, and would be missed otherwise. A file is new when it wasn't there at the last check, or was changed since. |

[//]: # (FIELDS:END)

## Features

- **Pattern Matching**: Use regex to filter specific file types
- **Recursive Monitoring**: Optionally search subdirectories
- **Run Config Support**: Passes file metadata to downstream assets
- **Deduplication**: Tracks processed files to avoid duplicates
- **Error Handling**: Gracefully handles missing directories and file access errors

## Configuration

### Required Parameters

- **sensor_name** (string) - Unique name for this sensor
- **directory_path** (string) - Path to the directory to monitor
- **job_name** (string) - Name of the job to trigger

### Optional Parameters

- **file_pattern** (string) - Regex pattern to match files (default: `".*"` matches all files)
- **minimum_interval_seconds** (integer) - Time between checks in seconds (default: `30`)
- **recursive** (boolean) - Search subdirectories (default: `false`)
- **default_status** (string) - Initial sensor status: `running` or `stopped` (default: `"running"`)

## Usage

### Basic Example

Monitor a directory for CSV files:

```yaml
# File: defs/components/csv_sensor.yaml
type: dagster_community_components.FilesystemMonitorSensorComponent
attributes:
  sensor_name: csv_files_sensor
  directory_path: /data/incoming
  file_pattern: ".*\\.csv$"
  job_name: process_csv_files
  minimum_interval_seconds: 60
```

### Recursive Monitoring

Monitor directory and all subdirectories:

```yaml
type: dagster_community_components.FilesystemMonitorSensorComponent
attributes:
  sensor_name: recursive_file_sensor
  directory_path: /data/warehouse
  file_pattern: ".*\\.(csv|json|parquet)$"
  recursive: true
  job_name: ingest_all_files
```

### Multiple File Types

Monitor for different file formats:

```yaml
type: dagster_community_components.FilesystemMonitorSensorComponent
attributes:
  sensor_name: multi_format_sensor
  directory_path: /data/exports
  file_pattern: "report_.*\\.(xlsx|csv|json)$"
  job_name: process_reports
```

## Run Config Schema

This sensor passes file information to downstream assets via run_config:

```python
{
  "ops": {
    "config": {
      "file_path": str,           # Full path to the file
      "file_name": str,           # Base filename
      "file_size": int,           # File size in bytes
      "file_modified_time": float, # Unix timestamp
      "directory_path": str       # Parent directory path
    }
  }
}
```

## Usage with Assets

### Create Asset That Accepts File Info

```yaml
# File: defs/components/file_processor.yaml
type: dagster_community_components.FileTransformerAssetComponent
attributes:
  asset_name: process_incoming_files
  # This asset will receive file info from sensor
```

Or create a custom Python asset:

```python
from dagster import asset, Config, AssetExecutionContext

class FileConfig(Config):
    file_path: str
    file_name: str
    file_size: int
    file_modified_time: float
    directory_path: str

@asset
def process_file(context: AssetExecutionContext, config: FileConfig):
    context.log.info(f"Processing file: {config.file_path}")
    context.log.info(f"File size: {config.file_size} bytes")

    # Read and process the file
    with open(config.file_path, 'r') as f:
        data = f.read()
        # Process data...

    return data
```

### Create Job

```yaml
# File: defs/components/file_processing_job.yaml
type: dagster_designer_components.JobComponent
attributes:
  job_name: process_csv_files
  asset_selection: ["process_incoming_files"]
```

## Complete Example Pipeline

### 1. Filesystem Sensor

```yaml
# defs/components/data_files_sensor.yaml
type: dagster_community_components.FilesystemMonitorSensorComponent
attributes:
  sensor_name: data_files_sensor
  directory_path: /data/incoming
  file_pattern: "data_.*\\.csv$"
  job_name: data_ingestion_job
  minimum_interval_seconds: 30
```

### 2. File Processing Asset

```yaml
# defs/components/ingest_file.yaml
type: dagster_community_components.FileTransformerAssetComponent
attributes:
  asset_name: ingest_data_file
  output_format: parquet
  output_directory: /data/processed
```

### 3. Job

```yaml
# defs/components/data_ingestion_job.yaml
type: dagster_designer_components.JobComponent
attributes:
  job_name: data_ingestion_job
  asset_selection: ["ingest_data_file"]
```

### How It Works

1. **File Arrives**: New file `data_20240115.csv` appears in `/data/incoming`
2. **Sensor Detects**: Sensor checks directory every 30 seconds, finds new file
3. **Job Triggered**: Sensor creates RunRequest with file information
4. **Asset Processes**: Asset receives file path and processes the file
5. **Output Created**: Processed data saved to `/data/processed`

## Pattern Examples

### CSV Files Only
```yaml
file_pattern: ".*\\.csv$"
```

### JSON Files
```yaml
file_pattern: ".*\\.json$"
```

### Multiple Extensions
```yaml
file_pattern: ".*\\.(csv|json|txt)$"
```

### Date-Stamped Files
```yaml
file_pattern: "report_\\d{8}\\.csv$"  # Matches report_20240115.csv
```

### Files Starting with Prefix
```yaml
file_pattern: "^export_.*\\.xlsx$"  # Matches export_*.xlsx
```

## Directory Permissions

Ensure Dagster has read access to the monitored directory:

```bash
# Check permissions
ls -la /data/incoming

# Grant read access if needed
chmod 755 /data/incoming
```

## Troubleshooting

### Issue: "Directory does not exist"

**Solution**: Verify the directory path exists:
```bash
ls -la /data/incoming
```

Create the directory if needed:
```bash
mkdir -p /data/incoming
```

### Issue: "No new files found" (when you expect files)

**Solutions**:
1. Check the file pattern matches your files:
   ```bash
   ls /data/incoming | grep -E "your_pattern"
   ```

2. Verify sensor status is "running" in Dagster UI

3. Check minimum_interval_seconds - sensor may not have run yet

### Issue: Files processed multiple times

**Solution**: This sensor tracks file modification times to prevent reprocessing. If files are being modified after initial detection, they'll be processed again. Consider:
- Moving processed files to a different directory
- Using a downstream asset to track processed files
- Archiving files after processing

### Issue: Permission denied

**Solution**: Grant Dagster read permissions:
```bash
chmod 644 /data/incoming/*.csv
```

## Performance Considerations

1. **Large Directories**: For directories with thousands of files, use more specific file_pattern to reduce scan time

2. **Frequent Changes**: Increase minimum_interval_seconds for directories that change very frequently

3. **Deep Directory Trees**: Set recursive=false if you don't need subdirectory scanning

4. **File Processing Time**: Ensure your job can complete before the next sensor evaluation

## Integration Examples

### With S3 Upload

Monitor local directory, then upload to S3:

```python
@asset
def upload_to_s3(context: AssetExecutionContext, config: FileConfig):
    import boto3
    s3 = boto3.client('s3')
    s3.upload_file(config.file_path, 'my-bucket', config.file_name)
```

### With Database Loading

Monitor for CSV files, load into database:

```python
@asset
def load_to_database(context: AssetExecutionContext, config: FileConfig):
    import pandas as pd
    from sqlalchemy import create_engine

    df = pd.read_csv(config.file_path)
    engine = create_engine(context.resources.database_url)
    df.to_sql('data_table', engine, if_exists='append')
```

### With Data Validation

Monitor files and validate before processing:

```python
@asset
def validate_and_process(context: AssetExecutionContext, config: FileConfig):
    import pandas as pd

    df = pd.read_csv(config.file_path)

    # Validate
    assert len(df) > 0, "Empty file"
    assert 'id' in df.columns, "Missing id column"

    # Process
    # ...
```

## Monitoring

The sensor provides metadata for each run:
- File path and name
- File size
- Modification timestamp
- Directory path

Access this information in:
- Dagster UI under sensor evaluations
- Asset materialization metadata
- Run logs

## Best Practices

1. **Use Specific Patterns**: More specific file_pattern reduces false positives
2. **Set Appropriate Intervals**: Balance between responsiveness and system load
3. **Handle Partial Files**: Consider checking file stability before processing
4. **Archive Processed Files**: Move files after processing to keep directory clean
5. **Monitor Disk Space**: Ensure adequate space for incoming files
6. **Use Subdirectories**: Organize files by date or type for better management

## Pruning registered partitions (`dynamic_partition_keep_days`)

With `partition_mode: dynamic_partition`, registered partitions otherwise accumulate forever -- every file this sensor ever saw stays a registered partition. Set `dynamic_partition_keep_days` to delete partitions once they're older than that many days:

```yaml
partition_mode: dynamic_partition
dynamic_partitions_name: "files"
dynamic_partition_keep_days: 30   # delete partitions registered more than 30 days ago
```

Tracked via a small JSON state file (`dynamic_partition_state_path`, defaults to `./{sensor_name}_dynamic_partition_state.json`) mapping `{partition_key: first_seen}`, independent of the sensor's own cursor. Pruning runs every tick, even one that finds no new files. Keep this state file outside the watched directory -- otherwise the sensor will pick it up as a file to process.

## Requirements

- Python 3.8+
- Dagster 1.5.0+
- Read permissions on monitored directory

## Contributing

Found a bug or have a feature request?
- GitHub Issues: https://github.com/eric-thomas-dagster/dagster-component-templates/issues

## License

MIT License

## One run per batch (`batch_into_one_run`)

By default the sensor launches one run for every new file. That suits a job that handles the file named in its run. A job that processes the whole folder each time (for example `structured_document_extractor` reading `path: /data/invoices/*.pdf`) would repeat the same work once per file, and several of those runs could read the same files at once.

Set `batch_into_one_run: true` for that kind of job:

- one run per check that found new files, however many arrived;
- while a run of the job is still going, the sensor waits and leaves its cursor alone, so files that arrive in the meantime are picked up by the next run instead of being read twice.

It needs `partition_mode: run_config` (the default).

```yaml
type: dagster_community_components.FilesystemMonitorSensorComponent
attributes:
  sensor_name: invoice_fields_new_files
  directory_path: /data/invoices
  file_pattern: "(?i).*\\.(?:pdf|png)$"
  job_name: invoice_fields_job
  batch_into_one_run: true
```

