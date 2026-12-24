# PipesPythonAsset

Run a Python script through Dagster Pipes in an isolated Python environment: a virtualenv this component builds and caches (`mode: virtualenv`), an existing interpreter (`mode: external_python`), or an environment uv builds at run time from `requirements` (`mode: uv`, with `python_version`, `index_urls`, `uv_executable`).

`upstream_asset_keys` passes upstream values to the script as `context.extras["inputs"]` (keyed by asset key; a DataFrame becomes a list of row dicts). `value_from_custom_message: true` makes the script's last `context.report_custom_message(value)` the asset's value, stored by the IO manager (default: the asset only records reported metadata). A relative `script_path` that does not exist under the working directory is looked up in the component's folder.

```yaml
type: dagster_community_components.PipesPythonAssetComponent
attributes:
  asset_name: order_total
  script_path: scripts/score.py
  mode: uv
  requirements: ["pandas==2.2.2"]
  python_version: "3.11"
  upstream_asset_keys: [raw/orders]
  value_from_custom_message: true
```

Confirmed real gap before building: this repo's two existing Pipes components (`ecs_pipes_asset`, `modal_pipes_asset`) both use Dagster Pipes clients only against hosted containers (an ECS task, a Modal function) — neither creates a local virtualenv or targets a given local interpreter. No component anywhere in this repo calls `venv.create` or similar.

**With `script_path`, the script must call `dagster_pipes.open_dagster_pipes()` itself** and report back via `context.report_asset_materialization(...)` — same convention as `ecs_pipes_asset`/`modal_pipes_asset`. This is an *existing* script you wrote.

**With `callable_path` instead**, you give this component a real, importable top-level function (`module.path:function_name` — not pickled, not a closure) and it auto-generates the `open_dagster_pipes()` wrapper for you: it calls your function with the Pipes `extras` unpacked as keyword arguments and reports its return value as materialization metadata — no hand-written script, no `dagster_pipes` import in your own code.

```python
# scripts/extract_features.py
from dagster_pipes import open_dagster_pipes

with open_dagster_pipes() as pipes:
    model_version = pipes.extras.get("model_version")
    # ... do the work, using whatever's installed in THIS interpreter ...
    pipes.report_asset_materialization(metadata={"rows": 12345})
```

## `mode: "virtualenv"` — run in a fresh virtualenv

```yaml
mode: virtualenv
requirements:
  - pandas==2.2.2
  - scikit-learn==1.5.0
venv_path: ./.pipes_venvs/feature_extraction   # optional; default: ./.pipes_venvs/{asset_name}
reuse_venv: true                               # default: skip rebuilding if requirements are unchanged
```

Builds a real virtualenv via the standard library's `venv.create()`, installs `dagster-pipes` (always, so the script can actually import it) plus `requirements`. A hash of the requirements list is tracked in the venv (`.requirements_hash`); with `reuse_venv: true` (default), an unchanged requirements list skips rebuilding on the next run — an unpinned or changed list rebuilds.

## `mode: "external_python"` — run with an existing Python interpreter

```yaml
mode: external_python
python_executable: /opt/venvs/ml-prod/bin/python
```

Runs the script against an already-existing interpreter directly. No venv is created or managed — you own that interpreter's lifecycle. `python_executable_env_var` is an alternative to the literal `python_executable` path, for reading the interpreter path from an env var instead (e.g. a pre-provisioned venv set up out-of-band).

## `callable_path` — a bare function instead of a script

```yaml
mode: external_python
python_executable: /opt/venvs/ml-prod/bin/python
callable_path: my_package.features:extract
extras:
  model_version: "3"
```

```python
# my_package/features.py — a plain function, no dagster_pipes import needed
def extract(model_version):
    ...
    return {"rows": 12345}
```

The generated wrapper calls `extract(**pipes.extras)` and reports the return value as the `result` metadata key (JSON-encoded if possible, `repr()`'d otherwise). With `mode: virtualenv`, the module must also be installed into that venv — add your own package to `requirements`, since the freshly built venv has its own, separate site-packages.

## Concurrency, retries, and timeouts

- `pool: <name>` — Dagster's native named concurrency pool, sharing a fixed number of slots across every asset/op using the same pool name. The slot count is configured at the deployment level (`dagster.yaml`'s `concurrency: pools:`, or the Dagster+ UI).
- `retry_policy_max_retries`/`retry_policy_delay_seconds`/`retry_policy_backoff` — a `RetryPolicy`; a retry re-runs the script (and, in `mode='virtualenv'`, may rebuild the venv if `reuse_venv=False`).
- `timeout_seconds` — bounds how long this step waits, via a background-thread wrapper. `PipesSubprocessClient.run()` has no native timeout, and the spawned child process is NOT terminated on timeout (this component has no handle on its internal `Popen` object) -- it's left running until it exits on its own.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset key emitted by this component. The script may also report additional asset materializations via the Pipes context. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Fail this asset if the script hasn't finished after this many seconds. Enforced via a background-thread wrapper -- PipesSubprocessClient.run() has no native timeout, and on timeout the spawned child process is NOT termin… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned. The resolved partition key (or, for a range, each key in turn) is passed to the subprocess via extras['partition_key']. |
| `partition_start` | `str` | — | Partition start in ISO format. Required for time-based partition_type values. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values (or a list) for partition_type='static' or 'multi'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partitioning (e.g. date x currency): a list of {name, type, ...same per-axis fields as the flat partition_type shape}. Mutually exclusive with partition_type. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression for the date axis, e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, still-in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the partitions definition (defaults to UTC when unset). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. A retry re-runs the script (and, in mode='virtualenv', may rebuild the venv if reuse_venv=False). |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `mode` | `Literal['virtualenv', 'external_python', 'uv']` | `"virtualenv"` | 'virtualenv': build/reuse a fresh venv from `requirements`. 'external_python': run against an existing interpreter at `python_executable`/`python_executable_env_var`, no venv created. 'uv': `uv run --no-project --isolate… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `script_path` | `str` | — | Path to the Python script to run (absolute, relative to the Dagster process working directory, or relative to this component's folder). Must call dagster_pipes.open_dagster_pipes() itself. Exactly one of script_path/call… _(full docs in schema.json + component README)_ |
| `callable_path` | `str` | — | Alternative to script_path: 'module.path:function_name', a real importable top-level function (no closures). This component auto-generates the open_dagster_pipes() wrapper, calls the function with Pipes extras unpacked a… _(full docs in schema.json + component README)_ |
| `requirements` | `List[str]` | — | mode='virtualenv' or 'uv': package specs to install into the environment, alongside dagster-pipes (always installed), e.g. ['pandas==2.2.2', 'requests>=2.31']. |
| `python_version` | `str` | — | mode='uv' only: Python for the environment (`uv run --python`), e.g. '3.11'. uv downloads it if missing. Default: uv's choice. |
| `index_urls` | `List[str]` | — | mode='uv' only: package indexes -- the first becomes --index-url, the rest --extra-index-url. Put credentials in UV_INDEX_* env vars, not in the URL. |
| `uv_executable` | `str` | `"uv"` | mode='uv' only: the uv executable (a name on PATH or a path). |
| `venv_path` | `str` | — | mode='virtualenv' only: where to build/cache the venv. Defaults to './.pipes_venvs/{asset_name}'. |
| `reuse_venv` | `bool` | `true` | mode='virtualenv' only: reuse the existing venv at venv_path if its installed requirements already match (tracked via a hash file). False always rebuilds. |
| `python_executable` | `str` | — | mode='external_python' only: path to an existing Python interpreter to run the script with (literal). Exactly one of python_executable/python_executable_env_var is required in this mode. |
| `python_executable_env_var` | `str` | — | mode='external_python' only: env var holding the path to an existing Python interpreter (e.g. a pre-provisioned venv's bin/python). Exactly one of python_executable/python_executable_env_var is required in this mode. |
| `args` | `List[str]` | — | Extra command-line arguments appended after the script path. |
| `env_vars` | `Dict[str, str]` | — | Additional env vars for the script's process (merged with the parent process's own environment). |
| `cwd` | `str` | — | Working directory for the script. |
| `extras` | `Dict[str, Any]` | — | Arbitrary extra data passed through to the script via the Pipes context (PipesSubprocessClient.run(extras=...)). Fixed in this component's own YAML -- for a value an operator should be able to override per run launch, us… _(full docs in schema.json + component README)_ |
| `upstream_asset_keys` | `Union[str, List[str]]` | — | Upstream assets whose values are loaded and passed to the script in extras['inputs'], keyed by asset key ('a/b' style). A DataFrame is passed as a list of row dicts; other values as JSON. |
| `value_from_custom_message` | `bool` | `false` | The script's last context.report_custom_message(value) becomes the asset's value (stored by the IO manager; None when it sends none), with the reported materialization metadata attached. Default false: the asset only rec… _(full docs in schema.json + component README)_ |
| `config_schema` | `Dict[str, Dict[str, Any]]` | — | Per-RUN config, editable in the Dagster launchpad/UI at launch time (unlike `extras`, which is fixed in this component's own YAML) -- e.g. for an on-demand run with operator-chosen parameters. Shape: {field_name: {type… _(full docs in schema.json + component README)_ |
| `check_specs` | `List[Dict[str, Any]]` | — | Pre-declares checks so the script (or callable_path function) can report real AssetCheckResults through dagster_pipes' own report_asset_check(check_name=..., passed=...) protocol method -- Dagster requires a check to be… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition. Required when partition_type='dynamic'. |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.yaml's concurrency: pools… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Requirements

```
dagster
dagster-pipes
```

## Migrating from Airflow

- `@task.virtualenv` → `mode: "virtualenv"`; `@task.external_python` → `mode: "external_python"`; with `callable_path` either works over a bare function, as the decorators do; `pool` → `pool`.
