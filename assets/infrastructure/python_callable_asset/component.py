"""PythonCallableAssetComponent.

Run a Python callable as a Dagster asset with an optional emulated Airflow task
context (`context_mode: airflow`), so a converted callable body can run unmodified.
This is the Airflow-context variant: for general Python (an importable function with
args/kwargs/inputs, inline code, or a loop) use `assets/infrastructure/python_asset`.
"""

import importlib
import inspect
import json
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, field_validator, model_validator


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


def _bare_tags_to_pairs(data, field="asset_tags"):
    """A list-form tag with no '=' / ':' (e.g. `asset_tags: [pii, team=data]`) is a bare tag: it
    becomes "<tag>=" so coerce_field_shapes turns the list into {"pii": "", "team": "data"}
    (Dagster's own convention for value-less tags, as kinds use)."""
    if isinstance(data, dict) and isinstance(data.get(field), (list, tuple)):
        data = dict(data)
        data[field] = [
            f"{x.strip()}=" if isinstance(x, str) and "=" not in x and ":" not in x else x
            for x in data[field] if not (isinstance(x, str) and not x.strip())
        ]
    return data


# BEGIN generic timeout wrapper (inlined per component; keep copies identical — see tests/test_generic_timeout_drift.py)
def _run_with_timeout(fn, timeout_seconds, *args, **kwargs):
    """Bounds how long this step waits for `fn`, raising dg.Failure past timeout_seconds.
    Python threads can't be forcibly killed -- fn keeps running in the background past the
    deadline (same documented trade-off as this repo's own @timeout decorator); this bounds
    the STEP's wait, not the underlying call itself. Deliberately NOT `with ThreadPoolExecutor()`
    -- that form's __exit__ calls shutdown(wait=True), which blocks until the background call
    finishes anyway, silently defeating the timeout for a call that hangs indefinitely."""
    if not timeout_seconds:
        return fn(*args, **kwargs)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args, **kwargs)
    try:
        result = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError:
        executor.shutdown(wait=False)
        raise dg.Failure(description=f"Exceeded timeout_seconds={timeout_seconds}.") from None
    executor.shutdown(wait=False)
    return result
# END generic timeout wrapper


# --- Airflow-compat shims: inlined, not a separate importable package (see component README) -----------------

class _AirflowVariable:
    """Mirrors Airflow's `Variable.get` -- reads `AIRFLOW_VAR_<KEY upper>`, Airflow's own real,
    documented env-var-backing convention for Variables (not invented here)."""

    @staticmethod
    def get(key: str, default_var: Any = None) -> Any:
        import os
        val = os.environ.get(f"AIRFLOW_VAR_{str(key).upper()}")
        return val if val is not None else default_var


class _AirflowS3Hook:
    """A small, explicitly partial shim over `airflow.providers.amazon.aws.hooks.s3.S3Hook`,
    covering only `get_key` / `check_for_key` / `load_string` / `read_key` against boto3 directly.
    Not a verified full parity port -- extend as real converted callables need more methods."""

    def __init__(self, client: Optional[Any] = None, **boto_kwargs):
        if client is not None:
            self._client = client
        else:
            import boto3
            self._client = boto3.client("s3", **boto_kwargs)

    def check_for_key(self, key: str, bucket_name: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self._client.head_object(Bucket=bucket_name, Key=key)
            return True
        except ClientError:
            return False

    def get_key(self, key: str, bucket_name: str) -> Any:
        return self._client.get_object(Bucket=bucket_name, Key=key)

    def read_key(self, key: str, bucket_name: str) -> str:
        obj = self.get_key(key, bucket_name)
        return obj["Body"].read().decode("utf-8")

    def load_string(self, string_data: str, key: str, bucket_name: str, replace: bool = False) -> None:
        if not replace and self.check_for_key(key, bucket_name):
            raise ValueError(f"Key {key!r} already exists in bucket {bucket_name!r} and replace=False.")
        self._client.put_object(Bucket=bucket_name, Key=key, Body=string_data.encode("utf-8"))


class _AirflowTaskInstance:
    """Mirrors Airflow's `ti` -- `xcom_pull(task_ids=...)` resolves from this run's `inputs` values
    (the only upstreams this component loads a value for); `try_number` mirrors Dagster's 0-indexed
    `context.retry_number` as Airflow's 1-indexed convention. `xcom_push(key, value)` records a keyed
    XCom for this task: it can be read back with `xcom_pull(key=...)` in the same callable and is
    recorded on the materialization as metadata `xcom/<key>`.

    Other runs / other DAGs, as Airflow 3 writes it: `xcom_pull(dag_id=..., task_ids=...,
    key=..., include_prior_dates=True, run_id=...)` reads an XCom recorded by an earlier run
    (see `_xcom_lookup`); `task_ids` may be a list (-> a list of values, None for each one
    not found)."""

    def __init__(self, upstream_values: Dict[str, Any], retry_number: int, task_id: Optional[str] = None,
                 dag_id: Optional[str] = None, lookup: Optional[Any] = None):
        self._upstream_values = upstream_values
        self.try_number = retry_number + 1
        self.task_id = task_id
        self.dag_id = dag_id
        self._lookup = lookup  # (dag_id, task_id, key, run_id) -> value or None
        self.pushed_xcoms: Dict[str, Any] = {}

    def xcom_push(self, key: str, value: Any) -> None:
        if not isinstance(key, str) or not key:
            raise ValueError(f"ti.xcom_push: key must be a non-empty string, got {key!r}.")
        self.pushed_xcoms[key] = value

    def xcom_pull(self, task_ids: Any = None, key: Optional[str] = "return_value", dag_id: Optional[str] = None,
                  include_prior_dates: bool = False, *, run_id: Optional[str] = None, default: Any = None,
                  **_ignored: Any) -> Any:
        key = key or "return_value"
        if isinstance(task_ids, (list, tuple)):
            return [self._pull_one(t, key, dag_id, include_prior_dates, run_id, default) for t in task_ids]
        return self._pull_one(task_ids, key, dag_id, include_prior_dates, run_id, default)

    def _pull_one(self, task_ids: Any, key: str, dag_id: Optional[str], include_prior_dates: bool,
                  run_id: Optional[str], default: Any) -> Any:
        if task_ids is not None:
            task_ids = str(task_ids)
        own_dag = dag_id is None or dag_id == self.dag_id
        own_task = task_ids is None or (self.task_id is not None and task_ids == self.task_id)
        if own_task and own_dag and run_id is None and key in self.pushed_xcoms:
            return self.pushed_xcoms[key]
        if task_ids is None:
            return default
        cross_run = dag_id is not None or run_id is not None or include_prior_dates
        if cross_run:
            if own_dag and run_id is None and key == "return_value" and task_ids in self._upstream_values:
                return self._upstream_values[task_ids]
            value = self._lookup(dag_id, task_ids, key, run_id) if self._lookup is not None else None
            return default if value is None else value
        if task_ids not in self._upstream_values:
            raise ValueError(
                f"ti.xcom_pull(task_ids={task_ids!r}): {task_ids!r} is not declared in `inputs` "
                f"(declared: {sorted(self._upstream_values)}); add `inputs: {{{task_ids}: <asset_key>}}` "
                "to load its value, or use `deps` only if you don't need the value."
            )
        return self._upstream_values[task_ids]


def _xcom_metadata(pushed: Dict[str, Any]) -> Dict[str, Any]:
    """`xcom/<key>` metadata for keys pushed with ti.xcom_push: JSON-serialisable values as-is
    (dicts/lists become JSON metadata), anything else as its repr."""
    out: Dict[str, Any] = {}
    for key, value in pushed.items():
        try:
            json.dumps(value)
        except (TypeError, ValueError):
            out[f"xcom/{key}"] = dg.MetadataValue.text(repr(value))
            continue
        if value is None:
            out[f"xcom/{key}"] = dg.MetadataValue.null()
        elif isinstance(value, (dict, list)):
            out[f"xcom/{key}"] = dg.MetadataValue.json(value)
        else:
            out[f"xcom/{key}"] = value
    return out


# --- XComs across runs (same format as task_graph_job) -----------------------------------------
# Each materialization records `task/id` and `task/outputs` ({key: value}, `return_value`
# included, JSON values only) -- the metadata task_graph_job writes per step -- so a later run of
# this component, or a task_graph_job step, can `xcom_pull(dag_id=..., task_ids=...)` it. Both are
# also written under their older names `airflow/task_id` / `airflow/xcom`; readers accept either.

XCOM_RUNS_LIMIT = 50          # runs a cross-run xcom_pull looks back through
XCOM_METADATA_LIMIT = 65536   # bytes of JSON kept as `task/outputs` metadata


def _md_python(md) -> dict:
    """Dagster metadata -> plain values (a MetadataValue's `.value`)."""
    return {k: getattr(v, "value", v) for k, v in (md or {}).items()}


def _xcom_record(value: Any, pushed: Optional[Dict[str, Any]]) -> Optional[dict]:
    """This task's XComs as JSON for its `task/outputs` metadata ({key: value}, `return_value`
    included). Values that aren't JSON are left out; None if the whole record is over the limit."""
    data = {}
    for k, v in [*(pushed or {}).items(), ("return_value", value)]:
        try:
            data[str(k)] = json.loads(json.dumps(v))
        except (TypeError, ValueError):
            continue
    text = json.dumps(data)
    return data if len(text.encode("utf-8")) <= XCOM_METADATA_LIMIT else None


def _xcom_from_runs(context, dag_id: str, task_id: str, key: str, run_id: Optional[str] = None) -> Any:
    """An XCom of another run: `run_id`'s, else the newest earlier run (of the last
    XCOM_RUNS_LIMIT) of job `dag_id` where task `task_id` recorded `key` as `task/outputs` step
    output metadata. None when there is none."""
    inst = context.instance
    if run_id:
        run_ids = [str(run_id)]
    else:
        runs = inst.get_runs(dg.RunsFilter(job_name=dag_id), limit=XCOM_RUNS_LIMIT)
        run_ids = [r.run_id for r in runs if r.run_id != context.run.run_id]
    for rid in run_ids:
        for rec in inst.get_records_for_run(rid, of_type=dg.DagsterEventType.STEP_OUTPUT).records:
            md = _md_python(getattr(rec.event_log_entry.dagster_event.event_specific_data, "metadata", None))
            if md.get("task/id", md.get("airflow/task_id")) != task_id:
                continue
            data = md.get("task/outputs", md.get("airflow/xcom"))
            if isinstance(data, dict) and key in data:
                return data[key]
    return None


def _xcom_from_asset(context, asset_key_str: str, key: str) -> Any:
    """An XCom read off the latest materialization of asset `asset_key_str` (any run, this one
    included): its `task/outputs` record, else its `xcom/<key>` metadata, else -- for
    `return_value` -- the asset's value loaded through its IO manager. None when there is none."""
    try:
        akey = dg.AssetKey.from_user_string(asset_key_str)
    except Exception:  # noqa: BLE001
        return None
    record = context.instance.get_latest_materialization_event(akey)
    if record is None:
        return None
    mat = record.asset_materialization
    md = _md_python(mat.metadata if mat else {})
    data = md.get("task/outputs", md.get("airflow/xcom"))
    if isinstance(data, dict) and key in data:
        return data[key]
    if f"xcom/{key}" in md:
        return md[f"xcom/{key}"]
    if key != "return_value":
        return None
    try:
        return context.op_execution_context.load_asset_value(akey)
    except Exception:  # noqa: BLE001 -- no IO-manager value (e.g. a runless report): nothing to pull
        return None


def _xcom_lookup(context, dag_id: Optional[str], task_id: str, key: str, run_id: Optional[str]) -> Any:
    """`ti.xcom_pull(dag_id=..., task_ids=task_id, key=...)` across runs. First the newest run of
    job `dag_id` (default: this run's job) whose step recorded `task/id == task_id`
    (task_graph_job steps, and python_callable_asset materializations, record that); then -- the
    usual shape of a converted Airflow 3 `@asset` DAG, whose asset key is its dag_id / task_id --
    the latest materialization of asset `<dag_id>/<task_id>`, then of asset `<task_id>`."""
    value = _xcom_from_runs(context, dag_id or context.job_name, task_id, key, run_id)
    if value is not None or run_id:
        return value
    candidates = [task_id] if not dag_id or dag_id == task_id else [f"{dag_id}/{task_id}", task_id]
    for cand in candidates:
        value = _xcom_from_asset(context, cand, key)
        if value is not None:
            return value
    return None


def _result_value(result: Any) -> Any:
    if isinstance(result, dg.Output):
        return result.value
    if isinstance(result, dg.MaterializeResult):
        return getattr(result, "value", None)
    return result


def _with_extra_metadata(result: Any, extra: Dict[str, Any]) -> Any:
    """Attach `extra` metadata to the callable's result: merged into a returned dg.Output /
    dg.MaterializeResult (the callable's own keys win), or a plain value wrapped in dg.Output."""
    if not extra:
        return result
    if isinstance(result, dg.Output):
        return result.with_metadata({**extra, **(result.metadata or {})})
    if isinstance(result, dg.MaterializeResult):
        return dg.MaterializeResult(
            asset_key=result.asset_key, metadata={**extra, **(result.metadata or {})},
            check_results=result.check_results, data_version=result.data_version,
            tags=result.tags, value=result.value,
        )
    return dg.Output(result, metadata=extra)


class _AirflowDagRun:
    def __init__(self, conf: Dict[str, Any]):
        self.conf = conf


# --- outlet_events / previous_metadata / asset_state_store -------------------------------------
# This component materializes ONE asset, so whichever Airflow Asset/Dataset the callable indexes
# these accessors with (an object with .uri/.name, or a plain string) they all address this
# asset: `.extra` becomes this materialization's metadata, the state store lives on this asset.

def _asset_ref_name(asset: Any) -> str:
    for attr in ("uri", "name", "key"):
        val = getattr(asset, attr, None)
        if val:
            return str(val)
    return str(asset)


class _OutletEventAccessor:
    """Airflow's `outlet_events[asset]`: `.extra` is a dict the task fills in (assign it whole or
    set keys); it's recorded as metadata on this asset's materialization."""

    def __init__(self, asset: Any):
        self.asset = asset
        self._extra: Dict[str, Any] = {}

    @property
    def extra(self) -> Dict[str, Any]:
        return self._extra

    @extra.setter
    def extra(self, value: Dict[str, Any]) -> None:
        if not isinstance(value, dict):
            raise TypeError(f"outlet_events[...].extra must be a dict, got {type(value).__name__}")
        self._extra = dict(value)

    def add_partitions(self, *keys: Any) -> None:
        raise NotImplementedError(
            "outlet_events[...].add_partitions(...) records partition keys chosen at run time: use "
            "RuntimePartitionAssetComponent, whose outlet_events supports add_partitions (the task body runs unchanged)."
        )


class _OutletEventAccessors:
    """Airflow's `outlet_events` mapping: `outlet_events[asset].extra = {...}` /
    `outlet_events[asset].extra["k"] = v`, asset being an Asset/Dataset or a string."""

    def __init__(self):
        self._by_name: Dict[str, _OutletEventAccessor] = {}

    def __getitem__(self, asset: Any) -> _OutletEventAccessor:
        name = _asset_ref_name(asset)
        if name not in self._by_name:
            self._by_name[name] = _OutletEventAccessor(asset)
        return self._by_name[name]

    def __contains__(self, asset: Any) -> bool:
        return _asset_ref_name(asset) in self._by_name

    def extra_metadata(self) -> Dict[str, Any]:
        merged: Dict[str, Any] = {}
        for accessor in self._by_name.values():
            merged.update(accessor.extra)
        return merged


_STATE_PREFIX = "state/"


class _AssetState:
    """One asset's state: `get(key, default=None)` / `set(key, value)` / `delete(key)` /
    `clear()`. Reads see the previous materialization's `state/<key>` metadata plus anything set
    in this run; every key is written back as `state/<key>` metadata, so state carries from run
    to run until deleted."""

    def __init__(self, previous: Dict[str, Any]):
        self._values: Dict[str, Any] = {
            k[len(_STATE_PREFIX):]: v for k, v in previous.items() if k.startswith(_STATE_PREFIX)
        }
        self._touched = False

    def get(self, key: str, default: Any = None) -> Any:
        return self._values.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._values[key] = value
        self._touched = True

    def delete(self, key: str) -> None:
        self._values.pop(key, None)
        self._touched = True

    def clear(self) -> None:
        self._values.clear()
        self._touched = True

    def as_metadata(self) -> Dict[str, Any]:
        return {f"{_STATE_PREFIX}{k}": v for k, v in self._values.items()}


class _AssetStateStore:
    """Airflow 3's `asset_state_store[asset]` (AIP-103), backed by this asset's materialization
    metadata instead of a separate store."""

    def __init__(self, previous: Dict[str, Any]):
        self._state = _AssetState(previous)

    def __getitem__(self, asset: Any) -> _AssetState:
        return self._state

    def metadata(self) -> Dict[str, Any]:
        return self._state.as_metadata()


def _metadata_entries_to_plain(metadata: Dict[str, Any]) -> Dict[str, Any]:
    """Materialization metadata {key: MetadataValue} -> {key: plain Python value}."""
    out: Dict[str, Any] = {}
    for key, entry in (metadata or {}).items():
        out[key] = getattr(entry, "value", entry)
    return out


def _previous_metadata(context: "dg.AssetExecutionContext", asset_key: "dg.AssetKey") -> Dict[str, Any]:
    """Metadata of this asset's latest materialization before this run (any partition), as plain
    values; {} if it has never been materialized."""
    record = context.instance.get_latest_materialization_event(asset_key)
    if record is None or record.run_id == context.run.run_id:
        return {}
    mat = record.asset_materialization
    return _metadata_entries_to_plain(mat.metadata if mat else {})


def _plain_values_metadata(values: Dict[str, Any]) -> Dict[str, Any]:
    """Plain values -> metadata: dicts/lists as JSON, None as null, other JSON scalars as-is,
    anything else as its repr."""
    out: Dict[str, Any] = {}
    for key, value in values.items():
        try:
            json.dumps(value)
        except (TypeError, ValueError):
            out[str(key)] = dg.MetadataValue.text(repr(value))
            continue
        if value is None:
            out[str(key)] = dg.MetadataValue.null()
        elif isinstance(value, (dict, list)):
            out[str(key)] = dg.MetadataValue.json(value)
        else:
            out[str(key)] = value
    return out


# Names injected into any callable that declares them (whatever context_mode), and into the
# Airflow context dict for `**kwargs` callables under context_mode='airflow'.
_ASSET_EVENT_KWARGS = ("outlet_events", "previous_metadata", "asset_state_store")


# Jinja: exactly these root identifiers are supported; anything else raises at load time, not at run time.
_JINJA_WHITELIST = {"ds", "ds_nodash", "logical_date", "params", "var"}
_JINJA_IDENTIFIER_RE = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)")


def _validate_jinja_identifiers(value: Any, *, field_name: str) -> None:
    """Recursively scans string leaves of `value` for `{{ <identifier>` and raises ValueError at
    component-load time if `<identifier>` is not in `_JINJA_WHITELIST` -- matches Airflow's own
    fixed macro set rather than exposing arbitrary Jinja globals."""
    if isinstance(value, str):
        for name in _JINJA_IDENTIFIER_RE.findall(value):
            if name not in _JINJA_WHITELIST:
                raise ValueError(
                    f"{field_name}: unsupported Jinja variable {{{{ {name} }}}} -- only "
                    f"{sorted(_JINJA_WHITELIST)} are supported in context_mode='airflow'."
                )
    elif isinstance(value, dict):
        for v in value.values():
            _validate_jinja_identifiers(v, field_name=field_name)
    elif isinstance(value, (list, tuple)):
        for v in value:
            _validate_jinja_identifiers(v, field_name=field_name)


def _jinja_env():
    import jinja2
    from jinja2.sandbox import SandboxedEnvironment

    # Sandboxed, not jinja2.Environment: the whitelist above only checks the
    # top-level identifier (`{{ ds }}`), not what a template does with it once
    # bound -- e.g. `{{ params.__class__.__mro__ }}` or `{{ ds.__init__ }}`
    # would still pass _validate_jinja_identifiers but reach into Python
    # internals a plain Environment happily renders. SandboxedEnvironment
    # blocks attribute/method access to unsafe internals at render time.
    env = SandboxedEnvironment(undefined=jinja2.StrictUndefined)
    env.filters["ds"] = lambda dt: dt.strftime("%Y-%m-%d")
    env.filters["ds_nodash"] = lambda dt: dt.strftime("%Y%m%d")
    return env


class _VarValueProxy:
    """`var.value.FOO` -> `_AirflowVariable.get("FOO")`, matching `{{ var.value.FOO }}` usage."""

    def __getattr__(self, key: str) -> Any:
        return _AirflowVariable.get(key) or ""


class _Var:
    def __init__(self):
        self.value = _VarValueProxy()


def _jinja_render_deep(value: Any, jinja_ctx: Dict[str, Any]) -> Any:
    if isinstance(value, str):
        if "{{" not in value:
            return value
        env = _jinja_env()
        try:
            return env.from_string(value).render(**jinja_ctx)
        except Exception as e:  # noqa: BLE001
            raise ValueError(f"Jinja render failed for {value!r}: {e}") from e
    if isinstance(value, dict):
        return {k: _jinja_render_deep(v, jinja_ctx) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jinja_render_deep(v, jinja_ctx) for v in value]
    return value


# --------------------------------------------------------------------------
# Airflow Param validation (param_schema) -- a small, dependency-free subset of JSON Schema,
# matching what Airflow's `Param(default, type=..., enum=..., minimum=...)` is used for.
# --------------------------------------------------------------------------

_PARAM_TYPES = {"string", "integer", "number", "boolean", "array", "object", "null"}
_PARAM_SCHEMA_KEYS = {
    "type", "enum", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum",
    "minLength", "maxLength", "pattern", "format", "default", "description", "title",
}


def _param_spec(spec: Any) -> Dict[str, Any]:
    """'integer' / ['integer', 'null'] shorthand -> {'type': ...}; a dict passes through."""
    if isinstance(spec, (str, list)):
        return {"type": spec}
    return dict(spec or {})


def _validate_param_schema_spec(param_schema: Optional[Dict[str, Any]]) -> None:
    for name, raw in (param_schema or {}).items():
        if not isinstance(raw, (str, list, dict)):
            raise ValueError(
                f"param_schema[{name!r}] must be a type name ('integer'), a list of type names, or a "
                f"dict like {{type: integer, minimum: 0}}; got {raw!r}"
            )
        spec = _param_spec(raw)
        unknown = set(spec) - _PARAM_SCHEMA_KEYS
        if unknown:
            raise ValueError(
                f"param_schema[{name!r}]: unsupported key(s) {sorted(unknown)} -- supported: "
                f"{sorted(_PARAM_SCHEMA_KEYS)}"
            )
        types = spec.get("type")
        for t in ([types] if isinstance(types, str) else (types or [])):
            if t not in _PARAM_TYPES:
                raise ValueError(
                    f"param_schema[{name!r}]: unknown type {t!r} -- use one of {sorted(_PARAM_TYPES)}"
                )
        if "pattern" in spec:
            re.compile(spec["pattern"])


def _param_type_ok(value: Any, t: str) -> bool:
    if t == "null":
        return value is None
    if t == "boolean":
        return isinstance(value, bool)
    if t == "integer":
        return isinstance(value, int) and not isinstance(value, bool) or (
            isinstance(value, float) and value.is_integer()
        )
    if t == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if t == "string":
        return isinstance(value, str)
    if t == "array":
        return isinstance(value, (list, tuple))
    if t == "object":
        return isinstance(value, dict)
    return True


def _param_errors(name: str, value: Any, spec: Dict[str, Any]) -> List[str]:
    errors: List[str] = []
    types = spec.get("type")
    if types is not None:
        tlist = [types] if isinstance(types, str) else list(types)
        if not any(_param_type_ok(value, t) for t in tlist):
            want = tlist[0] if len(tlist) == 1 else " or ".join(tlist)
            errors.append(f"param {name!r}={value!r} is {type(value).__name__}, expected type {want}")
            return errors
    if "enum" in spec and value not in spec["enum"]:
        errors.append(f"param {name!r}={value!r} is not one of {spec['enum']!r}")
    is_num = isinstance(value, (int, float)) and not isinstance(value, bool)
    if is_num:
        if "minimum" in spec and value < spec["minimum"]:
            errors.append(f"param {name!r}={value!r} is below minimum {spec['minimum']!r}")
        if "maximum" in spec and value > spec["maximum"]:
            errors.append(f"param {name!r}={value!r} is above maximum {spec['maximum']!r}")
        if "exclusiveMinimum" in spec and value <= spec["exclusiveMinimum"]:
            errors.append(f"param {name!r}={value!r} must be > {spec['exclusiveMinimum']!r}")
        if "exclusiveMaximum" in spec and value >= spec["exclusiveMaximum"]:
            errors.append(f"param {name!r}={value!r} must be < {spec['exclusiveMaximum']!r}")
    if isinstance(value, str):
        if "minLength" in spec and len(value) < spec["minLength"]:
            errors.append(f"param {name!r} is shorter than minLength {spec['minLength']}")
        if "maxLength" in spec and len(value) > spec["maxLength"]:
            errors.append(f"param {name!r} is longer than maxLength {spec['maxLength']}")
        if "pattern" in spec and not re.search(spec["pattern"], value):
            errors.append(f"param {name!r}={value!r} does not match pattern {spec['pattern']!r}")
        fmt = spec.get("format")
        if fmt in ("date", "date-time", "time"):
            try:
                if fmt == "date":
                    datetime.strptime(value, "%Y-%m-%d")
                elif fmt == "date-time":
                    datetime.fromisoformat(value.replace("Z", "+00:00"))
                else:
                    datetime.strptime(value.split("+")[0].split(".")[0], "%H:%M:%S")
            except ValueError:
                errors.append(f"param {name!r}={value!r} is not a valid {fmt}")
    return errors


def _apply_param_schema(params: Dict[str, Any], param_schema: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Fill schema defaults for missing params, then validate every schema'd param. Returns the
    filled params; raises ValueError listing every problem at once. Params with no schema entry
    pass through unchecked (like an Airflow param given as a plain value)."""
    if not param_schema:
        return params
    out = dict(params)
    errors: List[str] = []
    for name, raw in param_schema.items():
        spec = _param_spec(raw)
        if name not in out:
            if "default" in spec:
                out[name] = spec["default"]
            else:
                types = spec.get("type")
                tlist = [types] if isinstance(types, str) else list(types or [])
                if "null" not in tlist:
                    errors.append(f"param {name!r} has no value and no default in param_schema")
                continue
        errors.extend(_param_errors(name, out[name], spec))
    if errors:
        raise ValueError("Invalid params: " + "; ".join(errors))
    return out


def _resolve_callable(callable_path: str):
    if ":" not in callable_path:
        raise ValueError(f"callable_path must be 'module.path:function_name', got {callable_path!r}")
    mod_path, fn_name = callable_path.split(":", 1)
    mod = importlib.import_module(mod_path)
    fn = getattr(mod, fn_name)
    return fn


# BEGIN run-template vars (inlined per component; keep copies identical, see tests/test_run_template_vars.py)
def _run_template_vars(context, partition_key=None):
    """Run-time values a `template_vars: true` component substitutes into its text as `{name}`.

    Written as single-brace `{name}` because Dagster renders every component string through Jinja
    when the YAML loads: Airflow's `{{ ds }}` would be rendered (to an empty string) at LOAD time,
    while `{ds}` survives to run time. Names (Airflow equivalent in brackets):
      partition_key            the run's partition key (comma-joined for a key range) [-]
      partition_date           YYYY-MM-DD start of the partition's time window
      partition_start/_end     ISO datetimes of the partition's time window
      partition_<dimension>    each dimension's key of a multi-partition
      ds / ds_nodash           YYYY-MM-DD / YYYYMMDD of the logical date [{{ ds }} / {{ ds_nodash }}]
      ts / ts_nodash           ISO logical datetime / YYYYMMDDTHHMMSS [{{ ts }} / {{ ts_nodash }}]
      logical_date             ISO logical datetime, same as ts [{{ logical_date }}]
      data_interval_start/_end ISO datetimes [{{ data_interval_start }} / {{ data_interval_end }}]
      prev_ds / next_ds (+ _nodash)  the calendar day before / after ds [{{ prev_ds }} / {{ next_ds }}]
      run_id                   the Dagster run id [{{ run_id }}]
      retry_number / try_number  0-based retry of this step / 1-based attempt [{{ ti.try_number }}]
    Any date/time name also takes a strftime format after a colon: `{ts:%H}`, `{logical_date:%Y/%m/%d}`,
    `{data_interval_end:%Y%m%d%H}` (Airflow's `{{ logical_date.strftime("%H") }}`), and/or an offset
    of days, hours or weeks: `{ds:-3d}`, `{ds_nodash:+1w}`, `{ts:-2h:%H}` (Airflow's `macros.ds_add`).
    `{ts@America/New_York:%Y-%m-%d}` reads the moment in that time zone first (daylight saving included).
    Logical date: the start of the partition's time window. A partition key that isn't time-based
    but reads as a date ('2026-01-03', '20260103', '2026-01-03-05:00') is used as one. An
    unpartitioned run uses, in order: the `template_vars/logical_date` run tag (ISO date or datetime,
    to pin the business date of a manual rerun), its schedule tick (the dagster/scheduled_execution_time
    tag), else the current UTC time, with data_interval_start == data_interval_end; it has no
    partition_* names. With the run tag `template_vars/interval_cron` (and optionally
    `template_vars/interval_timezone`, default UTC) an unpartitioned run reproduces Airflow 2's data
    interval: data_interval_end = that time, data_interval_start = the cron's previous tick, and
    ds / ts / logical_date = data_interval_start. Set it with cron_schedule's `tags`.

    `partition_key` renders the values of ONE key of a backfill range (backfill_policy single_run)."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz

    try:
        run_id = context.run.run_id
    except Exception:
        run_id = getattr(context, "run_id", "")
    tokens = {"run_id": str(run_id or "")}
    try:
        retry = int(getattr(context, "retry_number", 0) or 0)
    except Exception:
        retry = 0
    tokens["retry_number"] = str(retry)
    tokens["try_number"] = str(retry + 1)
    keys = []
    try:
        partitioned = bool(context.has_partition_key or context.has_partition_key_range)
    except Exception:
        partitioned = False
    if partition_key is not None:
        keys = [partition_key]
    elif partitioned:  # also true for an unpartitioned asset inside a partitioned run
        for read in (lambda: list(context.partition_keys), lambda: [context.partition_key],
                     lambda: [context.run.tags["dagster/partition"]]):
            try:
                keys = [k for k in read() if k is not None]
            except Exception:
                continue
            if keys:
                break
    start = end = None
    if keys:
        tokens["partition_key"] = ",".join(str(k) for k in keys)
        try:
            if partition_key is not None:
                window = context.assets_def.partitions_def.time_window_for_partition_key(partition_key)
            else:
                window = context.partition_time_window
            start, end = window.start, window.end
        except Exception:
            first = str(keys[0])
            for fmt, step in (("%Y-%m-%d-%H:%M", _td(hours=1)), ("%Y-%m-%d", _td(days=1)), ("%Y%m%d", _td(days=1))):
                try:
                    start = _dt.strptime(first, fmt).replace(tzinfo=_tz.utc)
                except ValueError:
                    continue
                end = start + step
                break
        if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
            for dimension, value in keys[0].keys_by_dimension.items():
                tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
        if start is not None:
            tokens["partition_start"] = start.strftime("%Y-%m-%dT%H:%M:%S")
            tokens["partition_end"] = end.strftime("%Y-%m-%dT%H:%M:%S")
            tokens["partition_date"] = start.strftime("%Y-%m-%d")
    if start is None:
        tags = {}
        try:
            tags = dict(context.run.tags or {})
        except Exception:
            pass
        for tag in ("template_vars/logical_date", "dagster/scheduled_execution_time"):
            raw = tags.get(tag)
            if not raw:
                continue
            try:
                start = _dt.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
            except ValueError:
                if tag == "template_vars/logical_date":
                    raise ValueError(f"template_vars: run tag {tag}={raw!r} is not an ISO date or datetime.") from None
                start = None
                continue
            if start.tzinfo is None:
                start = start.replace(tzinfo=_tz.utc)
            break
        if start is None:
            start = _dt.now(_tz.utc).replace(microsecond=0)
        end = start
        cron = tags.get("template_vars/interval_cron")
        if cron:
            zone = tags.get("template_vars/interval_timezone") or "UTC"
            try:
                from dagster._utils.schedules import reverse_cron_string_iterator as _rev
            except ImportError as exc:  # pragma: no cover - older/newer Dagster without the helper
                raise ValueError("template_vars/interval_cron needs dagster._utils.schedules.reverse_cron_string_iterator") from exc
            previous = next(_rev(end.timestamp() - 1, str(cron), str(zone)))
            start = previous.astimezone(end.tzinfo) if end.tzinfo else previous
    tokens.update({
        "ds": start.strftime("%Y-%m-%d"),
        "ds_nodash": start.strftime("%Y%m%d"),
        "ts": start.isoformat(),
        "ts_nodash": start.strftime("%Y%m%dT%H%M%S"),
        "logical_date": start.isoformat(),
        "data_interval_start": start.isoformat(),
        "data_interval_end": end.isoformat(),
        "prev_ds": (start - _td(days=1)).strftime("%Y-%m-%d"),
        "prev_ds_nodash": (start - _td(days=1)).strftime("%Y%m%d"),
        "next_ds": (start + _td(days=1)).strftime("%Y-%m-%d"),
        "next_ds_nodash": (start + _td(days=1)).strftime("%Y%m%d"),
    })
    return tokens


def _render_run_template(value, tokens):
    """Replace known `{name}` tokens in strings, recursively through dicts and lists. Only names in
    `tokens` are replaced, so other braces (JSON, awk '{print $1}', shell `${var}`) are left alone;
    `${name}` is never touched. A `{partition_...}` name the run doesn't have (an unpartitioned run,
    or a dimension the partition doesn't have) raises instead of silently running with it.
    `{name:FORMAT}` formats a date/time name with strftime, e.g. `{ts:%H}` or `{ds:%Y/%m/%d}`;
    `{name:+Nd}` / `{name:-Nh}` / `{name:+Nw}` shifts it by days, hours or weeks first, keeping the
    name's own layout (`{ds_nodash:-3d}` is YYYYMMDD) unless a format follows: `{ds:-3d:%Y%m%d}`.
    Using either on a name whose value isn't a date/time (run_id, a non-date partition key) raises.
    `{name@Area/City}` converts the moment to that time zone before the offset and format:
    `{ts@America/New_York:-1d:%Y%m%d}`. It needs a name with a time and a zone (ts, logical_date,
    data_interval_start/_end); on others, and for an unknown zone, it raises."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td

    def _parse(name, raw):
        text = str(raw).replace("Z", "+00:00")
        for layout in ("%Y%m%dT%H%M%S", "%Y%m%d"):
            try:
                return _dt.strptime(text, layout)
            except ValueError:
                pass
        try:
            return _dt.fromisoformat(text)
        except ValueError:
            return None

    def _layout(name, raw):
        text = str(raw)
        if _re.fullmatch(r"\d{8}T\d{6}", text):
            return "%Y%m%dT%H%M%S"
        if _re.fullmatch(r"\d{8}", text):
            return "%Y%m%d"
        if _re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            return "%Y-%m-%d"
        if _re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", text):
            return "%Y-%m-%dT%H:%M:%S"
        return None

    if isinstance(value, str):
        def _one(match):
            name, zone, fmt = match.group(1), match.group(2), match.group(3)
            if name in tokens:
                if zone is not None:
                    from zoneinfo import ZoneInfo as _Zone
                    when = _parse(name, tokens[name])
                    if when is None or when.tzinfo is None:
                        raise ValueError(
                            f"template_vars: {{{name}@{zone}}} -- {name} ({tokens[name]!r}) has no time zone to convert "
                            "from; use ts, logical_date, data_interval_start or data_interval_end."
                        )
                    try:
                        moved = when.astimezone(_Zone(zone)).isoformat()
                    except Exception as exc:
                        raise ValueError(f"template_vars: {{{name}@{zone}}} -- unknown time zone {zone!r}.") from exc
                    if fmt is None:
                        return moved
                    return _render_run_template("{" + name + ":" + fmt + "}", {**tokens, name: moved})
                if fmt is None:
                    return tokens[name]
                offset = _re.fullmatch(r"([+-]\d+)([dhw])(?::(.+))?", fmt)
                when = _parse(name, tokens[name])
                if when is None:
                    raise ValueError(
                        f"template_vars: {{{name}:{fmt}}} -- {name} is not a date/time in this run "
                        f"({tokens[name]!r}); a :format or :offset applies to ds, ts, logical_date, "
                        "data_interval_start/_end, prev_ds/next_ds (+ _nodash) and a time-based partition's "
                        "partition_date/_start/_end."
                    )
                if offset is None:
                    return when.strftime(fmt)
                amount, unit, out = int(offset.group(1)), offset.group(2), offset.group(3)
                when = when + {"d": _td(days=amount), "h": _td(hours=amount), "w": _td(weeks=amount)}[unit]
                if out:
                    return when.strftime(out)
                layout = _layout(name, tokens[name])
                return when.strftime(layout) if layout else when.isoformat()
            if name.startswith("partition_"):
                raise ValueError(
                    f"template_vars: {{{name}}} has no value in this run ("
                    + ("unpartitioned run" if "partition_key" not in tokens else "available: " + ", ".join(sorted(t for t in tokens if t.startswith("partition_"))))
                    + ")."
                )
            return match.group(0)

        return _re.sub(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)(?:@([A-Za-z][A-Za-z0-9_+/-]*))?(?::([^{}\n]+))?\}", _one, value)
    if isinstance(value, dict):
        return {k: _render_run_template(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_render_run_template(v, tokens) for v in value)
    return value
# END run-template vars


# BEGIN connection object (inlined per component; keep copies identical, see tests/test_connection_objects.py)
def _connection_object(context, key):
    """The connection itself, as an asset with a typed parameter gets it. `context.resources.<key>` is the bare client for
    Dagster's own S3, Cloud Storage and BigQuery connections, without `.get_client()`."""
    kept = getattr(context.resources, "original_resource_dict", None) or {}
    return kept[key] if key in kept else getattr(context.resources, key)
# END connection object


class PythonCallableAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an arbitrary Python callable as a Dagster asset -- Airflow PythonOperator / `@task` equivalent.

    `context_mode: airflow` injects an Airflow-compatible execution context (`ds`, `ds_nodash`, `ts`,
    `logical_date`, `data_interval_start`/`data_interval_end`, `run_id`, `params`, `dag_run.conf`,
    `ti.xcom_pull`/`ti.try_number`, `Variable`, `S3Hook`, `outlet_events`, `previous_metadata`,
    `asset_state_store`) into the callable's call -- only the names the
    callable's own signature declares (or everything, if it declares `**kwargs`), and supports the same
    set of variables as Jinja templates (`{{ ds }}`, `{{ logical_date | ds }}`, `{{ params.x }}`,
    `{{ var.value.FOO }}`) in `args`/`kwargs` string fields.
    """

    asset_key: str = Field(description="Dagster asset key, slash-delimited (e.g. 'mydag/mytask').")
    op_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of the op that computes the asset (letters, digits and underscores). Unset "
            "(default): Dagster names it after the asset key (e.g. 'mydag__mytask'), as before. Set it "
            "when a job (or another op) in the same code location already has that name -- e.g. an "
            "Airflow 3 `@asset` DAG, whose task id equals the DAG id, converted to this asset plus a "
            "job of the same name -- which otherwise fails with 'Op/Graph definition names must be "
            "unique'."
        ),
    )
    callable_path: str = Field(description="'module.path:function_name' (e.g. 'mypkg.tasks:extract').")
    args: Optional[List[Any]] = Field(default=None, description="Static positional arguments passed to the callable.")
    kwargs: Optional[Dict[str, Any]] = Field(default=None, description="Static keyword arguments passed to the callable.")
    template_vars: bool = Field(
        default=False,
        description=(
            "Fill run-time values written as `{name}` into `args` and `kwargs`, e.g. kwargs: {path: '/data/{ds}/raw.csv'}. The names: "
            "{ds}, {ds_nodash}, {ts}, {logical_date}, {data_interval_start}, {data_interval_end}, {partition_key}, "
            "{partition_<dimension>}, {run_id} and the others shell_command_asset's template_vars knows; a date or time also takes a "
            "format, {ds:%Y/%m/%d}. Only these names are replaced. In YAML use this rather than `{{ ds }}`, which Dagster reads itself."
        ),
    )
    resources: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Shared connections to hand to the callable: {argument: resource key}, e.g. {redis: redis_resource}. The "
            "argument gets the resource object, such as the project's Redis, Kafka or Postgres connection, so the "
            "callable needs no address or password of its own."
        ),
    )
    inputs: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "{name: upstream_asset_key} loads the whole value via the IO manager. {name: "
            "'upstream_asset_key.metadata_key'} (a '.' in the value) instead reads just that named metadata "
            "entry off the upstream asset's materialization event FROM THIS RUN -- Airflow's multi-value "
            "xcom_push/xcom_pull-by-key pattern, where a task pushes several named values and a later task "
            "reads one by name. Missing metadata (upstream didn't set it, or didn't run in this run) falls "
            "back to `input_defaults[name]` if set, else fails loudly. `name` doubles as the Airflow task_id "
            "for `ti.xcom_pull(task_ids=name)`, and -- if the callable's signature declares a parameter called "
            "`name` -- is bound directly to it (TaskFlow-style). Keys must be valid Python identifiers."
        ),
    )
    input_defaults: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Default value for an `inputs` metadata-lookup entry ('asset_key.metadata_key') whose metadata key is missing from the upstream's materialization in this run. Entries with no default raise instead of silently passing None.",
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys -- no value loaded (use `inputs` to load a value).",
    )
    context_mode: Literal["none", "airflow"] = Field(
        default="none",
        description=(
            "'airflow' injects the Airflow-compatible context described above; 'none' calls the callable "
            "with just `args`/`kwargs`. In either mode a callable that declares `outlet_events` (Airflow's "
            "outlet_events[asset].extra -> this materialization's metadata), `previous_metadata` (dict: "
            "metadata of this asset's previous materialization) or `asset_state_store` (Airflow 3 "
            "asset_state_store[asset].get/set, stored as `state/<key>` metadata and carried run to run) "
            "receives it."
        ),
    )
    params: Optional[Dict[str, Any]] = Field(default=None, description="Static dict exposed as `params` (mirrors Airflow's DAG-level params).")
    dag_run_conf_tag: Optional[str] = Field(
        default="airflow/dag_run_conf",
        description=(
            "Run tag name carrying a JSON-encoded `dag_run.conf` dict -- set `dg launch --tags "
            "'airflow/dag_run_conf={\"key\": \"value\"}'` (or your own tag name). Absent tag -> `{}`. "
            "Set to None/null to disable."
        ),
    )
    dag_run_conf_overrides_params: bool = Field(
        default=True,
        description=(
            "context_mode='airflow': keys in the triggering run's conf (the `dag_run_conf_tag` run "
            "tag) override the same keys of `params`, key by key, for that run -- Airflow 2's default "
            "(core.dag_run_conf_overrides_params=True). `dag_run.conf` itself is always the raw conf. "
            "Set false to keep `params` exactly as configured."
        ),
    )
    param_schema: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Optional validation of `params` (Airflow's `Param(default, type=...)`), checked in "
            "context_mode='airflow' after the run conf is merged in: {name: type} or {name: {type, "
            "enum, minimum, maximum, exclusiveMinimum, exclusiveMaximum, minLength, maxLength, "
            "pattern, format (date / date-time / time are checked), default}}. Types: string, integer, number, boolean, array, object, null (or a "
            "list of them). A `default` fills a missing param. A param with no value, no default and "
            "no 'null' type, or a value of the wrong type, fails the step with a clear error. Params "
            "with no entry here are not checked."
        ),
    )
    airflow_version: Literal[2, 3] = Field(
        default=2,
        description=(
            "Controls only `logical_date`: 2 (default) = partition interval start (Airflow 2's "
            "execution_date semantics -- the overwhelmingly common case for already-written DAGs). "
            "3 = partition interval end (approximates Airflow 3's CronTriggerTimetable aligning "
            "logical_date with run_after; not a full timetable port). `data_interval_start`/"
            "`data_interval_end` are always the true interval regardless of this setting."
        ),
    )
    on_missing_date: Literal["warn", "fail"] = Field(
        default="warn",
        description=(
            "Only matters for context_mode='airflow' on an UN-PARTITIONED asset with no "
            "logical_date/data_interval_* run tags available (neither cron_schedule's/"
            "interval_schedule's add_logical_date_tag/add_interval_tags nor a partition window). "
            "'warn' (default, preserves old behavior): logs a clear warning and falls back to "
            "datetime.now(utc) -- was previously SILENT, which is the bug this field fixes. "
            "'fail': raises instead, for pipelines where a wrong date silently flowing into a "
            "query/filename would be worse than not running at all."
        ),
    )

    # --- Common attributes (same shape as ssh_asset / dataframe_join) ---------------------------------
    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Human-readable description surfaced in the Dagster UI.")
    timeout_seconds: Optional[int] = Field(default=None, description="Kill the wait and fail the run if the callable hasn't returned after this many seconds. Enforced via a background-thread wrapper -- the callable itself may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself. Unset: no timeout.")
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed "
            "number of slots shared across every asset/op using the same pool name). The "
            "pool's own slot count is configured at the deployment level (dagster.yaml's "
            "concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, still-in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the partitions definition (defaults to UTC).")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is time-based.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec. Overrides flat fields when set.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static or multi partitioning.")
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None, description="Backfill execution strategy for a partitioned asset.")
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="For backfill_policy='multi_run' only.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), "
            "'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )

    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional tags applied to the asset in the Dagster catalog: a mapping ({team: data}; non-string values become strings), or a list of 'key=value' / 'key:value' strings, or bare 'key' strings (a tag with an empty value) -- e.g. [pii, team=data] -> {pii: '', team: data}.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-inferred from component name when unset.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")

    @field_validator("op_name")
    @classmethod
    def _validate_op_name(cls, v):
        if v is not None and not re.fullmatch(r"[A-Za-z0-9_]+", v):
            raise ValueError(
                f"op_name {v!r} is not a valid Dagster name: use only letters, digits and underscores "
                "(e.g. replace '-' and '.' in an Airflow task_id with '_')."
            )
        return v

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(_bare_tags_to_pairs(data), lists=("deps", "owners", "kinds"), csv=("partition_values",), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate_resources(self):
        for name, key in (self.resources or {}).items():
            if not name.isidentifier() or not key.isidentifier():
                raise ValueError(f"resources: {{{name!r}: {key!r}}} must be an argument name and a resource key")
            if name in (self.kwargs or {}) or name in (self.inputs or {}):
                raise ValueError(f"resources: {name!r} is given twice: here and in kwargs or inputs")
        return self

    @model_validator(mode="after")
    def _validate_inputs_and_jinja(self):
        for name, spec in (self.inputs or {}).items():
            if not name.isidentifier():
                raise ValueError(f"PythonCallableAssetComponent: inputs key {name!r} must be a valid Python identifier.")
            if "." in spec:
                asset_key_part, metadata_key = spec.rsplit(".", 1)
                if not asset_key_part or not metadata_key:
                    raise ValueError(
                        f"PythonCallableAssetComponent: inputs[{name!r}] = {spec!r} looks like a metadata "
                        "lookup ('asset_key.metadata_key') but is missing one side."
                    )
        if self.context_mode == "airflow":
            _validate_jinja_identifiers(self.args, field_name="args")
            _validate_jinja_identifiers(self.kwargs, field_name="kwargs")
        _validate_param_schema_spec(self.param_schema)
        if self.param_schema:
            # Static params with a wrong type fail at load time, not on the first run. A missing
            # param is not an error here: the run conf may still supply it.
            for _name, _value in (self.params or {}).items():
                if _name in self.param_schema:
                    _errs = _param_errors(_name, _value, _param_spec(self.param_schema[_name]))
                    if _errs:
                        raise ValueError("PythonCallableAssetComponent: " + "; ".join(_errs))
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Python Callable Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        asset_deps = [dg.AssetKey(d.split("/")) for d in (component.deps or [])]
        ins: Dict[str, dg.AssetIn] = {}
        metadata_inputs: Dict[str, tuple] = {}  # name -> (AssetKey, metadata_key)
        metadata_input_deps: List[dg.AssetKey] = []
        for name, spec in (component.inputs or {}).items():
            if "." in spec:
                asset_key_part, metadata_key = spec.rsplit(".", 1)
                akey = dg.AssetKey.from_user_string(asset_key_part)
                metadata_inputs[name] = (akey, metadata_key)
                metadata_input_deps.append(akey)
            else:
                ins[name] = dg.AssetIn(key=dg.AssetKey.from_user_string(spec))

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        ins_keys = {ai.key for ai in ins.values()}
        all_deps = asset_deps + [k for k in metadata_input_deps if k not in ins_keys and k not in asset_deps]
        timeout_seconds = component.timeout_seconds

        _asset_key_obj = dg.AssetKey(component.asset_key.split("/"))
        _common = dict(
            ins=ins or None,
            deps=all_deps,
            group_name=component.group_name,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys=set((component.resources or {}).values()) or None,
        )
        _spec_kwargs = dict(
            description=component.description,
            freshness_policy=_freshness_policy_obj,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
        )
        if component.op_name:
            # @dg.asset can't name its op when key= is given, so a one-output multi_asset carries the
            # chosen op name. The output keeps @dg.asset's own name ('result'), so a returned
            # dg.Output / dg.MaterializeResult behaves the same.
            _asset_decorator = dg.multi_asset(
                name=component.op_name,
                outs={"result": dg.AssetOut(key=_asset_key_obj, **_spec_kwargs)},
                **_common,
            )
        else:
            _asset_decorator = dg.asset(key=_asset_key_obj, **_common, **_spec_kwargs)

        @_asset_decorator
        # No return annotation on purpose: `-> Any` made Dagster reject a returned dg.Output
        # ("received Output object for output 'result' which does not have an Output annotation").
        def _the_asset(context: dg.AssetExecutionContext, **upstream_kwargs):
            fn = _resolve_callable(component.callable_path)
            sig_params = inspect.signature(fn).parameters
            has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig_params.values())

            for name, (akey, metadata_key) in metadata_inputs.items():
                record = context.instance.get_latest_materialization_event(akey)
                entry = None
                if record is not None and record.run_id == context.run.run_id:
                    mat = record.asset_materialization
                    entry = mat.metadata.get(metadata_key) if mat else None
                if entry is not None:
                    upstream_kwargs[name] = entry.value
                elif name in (component.input_defaults or {}):
                    upstream_kwargs[name] = component.input_defaults[name]
                else:
                    raise dg.Failure(
                        description=(
                            f"inputs[{name!r}] = '{akey.to_user_string()}.{metadata_key}': metadata key "
                            f"{metadata_key!r} not found on {akey.to_user_string()}'s materialization in "
                            "this run, and no default set in input_defaults."
                        ),
                    )

            call_kwargs: Dict[str, Any] = dict(component.kwargs or {})
            call_args: List[Any] = list(component.args or [])
            if component.template_vars:
                call_args, call_kwargs = _render_run_template([call_args, call_kwargs], _run_template_vars(context))
            airflow_ti = None

            # outlet_events / previous_metadata / asset_state_store: built only when the callable
            # can receive them (declares the name, or takes **kwargs in airflow mode).
            def _wants(name: str) -> bool:
                return name in sig_params or (has_var_kw and component.context_mode == "airflow")

            outlet_events = _OutletEventAccessors() if _wants("outlet_events") else None
            state_store = None
            asset_event_kwargs: Dict[str, Any] = {}
            if outlet_events is not None:
                asset_event_kwargs["outlet_events"] = outlet_events
            if _wants("previous_metadata") or _wants("asset_state_store"):
                previous = _previous_metadata(context, context.asset_key)
                if _wants("previous_metadata"):
                    asset_event_kwargs["previous_metadata"] = previous
                if _wants("asset_state_store"):
                    state_store = _AssetStateStore(previous)
                    asset_event_kwargs["asset_state_store"] = state_store

            if component.context_mode == "airflow":
                logical_date = None
                data_interval_start = None
                data_interval_end = None

                # Priority 1: run tags set by cron_schedule's/interval_schedule's own
                # add_logical_date_tag / add_interval_tags -- the schedule component
                # already resolved the real date for this run; trust it over anything
                # this asset could re-derive itself.
                run_tags = context.run.tags or {}
                tagged_logical_date = run_tags.get("logical_date")
                tagged_start = run_tags.get("data_interval_start")
                tagged_end = run_tags.get("data_interval_end")
                if tagged_logical_date or tagged_start or tagged_end:
                    if tagged_start:
                        data_interval_start = datetime.fromisoformat(tagged_start)
                    if tagged_end:
                        data_interval_end = datetime.fromisoformat(tagged_end)
                    if tagged_logical_date:
                        logical_date = datetime.fromisoformat(tagged_logical_date)
                    elif data_interval_start is not None or data_interval_end is not None:
                        logical_date = data_interval_start if component.airflow_version == 2 else data_interval_end
                    if data_interval_start is None:
                        data_interval_start = logical_date
                    if data_interval_end is None:
                        data_interval_end = logical_date

                # Priority 2: a real partition window (existing behavior).
                elif context.has_partition_key or context.has_partition_key_range:
                    window = context.partition_time_window
                    data_interval_start, data_interval_end = window.start, window.end
                    logical_date = data_interval_start if component.airflow_version == 2 else data_interval_end

                # Priority 3: neither is available -- this used to SILENTLY fall back
                # to now(), changing behavior with no trace. Loud by default now;
                # on_missing_date='fail' refuses outright instead.
                else:
                    if component.on_missing_date == "fail":
                        raise dg.Failure(
                            description=(
                                "context_mode='airflow' needs a date, but this run has no "
                                "logical_date/data_interval_* tag and no partition window. "
                                "Set the schedule's add_logical_date_tag (or add_interval_tags), "
                                "partition this asset, or set on_missing_date='warn' to fall "
                                "back to now() instead."
                            ),
                        )
                    context.log.warning(
                        "context_mode='airflow': no logical_date/data_interval_* run tag and "
                        "no partition window -- falling back to datetime.now(utc). Set the "
                        "schedule's add_logical_date_tag/add_interval_tags, partition this "
                        "asset, or set on_missing_date='fail' to refuse instead of guessing."
                    )
                    logical_date = datetime.now(timezone.utc)
                    data_interval_start = data_interval_end = logical_date

                dag_run_conf: Dict[str, Any] = {}
                if component.dag_run_conf_tag:
                    raw = (context.run.tags or {}).get(component.dag_run_conf_tag)
                    if raw:
                        try:
                            dag_run_conf = json.loads(raw)
                        except (TypeError, ValueError):
                            context.log.warning(
                                f"dag_run_conf_tag {component.dag_run_conf_tag!r} is not valid JSON, ignoring: {raw!r}"
                            )

                effective_params: Dict[str, Any] = dict(component.params or {})
                if component.dag_run_conf_overrides_params and isinstance(dag_run_conf, dict):
                    effective_params.update(dag_run_conf)
                try:
                    effective_params = _apply_param_schema(effective_params, component.param_schema)
                except ValueError as exc:
                    raise dg.Failure(description=f"{component.asset_key}: {exc}") from None

                airflow_ti = _AirflowTaskInstance(
                    upstream_kwargs, context.retry_number, task_id=context.asset_key.to_python_identifier(),
                    dag_id=context.job_name,
                    lookup=lambda dag_id, task_id, key, run_id: _xcom_lookup(context, dag_id, task_id, key, run_id),
                )
                airflow_ctx: Dict[str, Any] = {
                    "ds": logical_date.strftime("%Y-%m-%d"),
                    "ds_nodash": logical_date.strftime("%Y%m%d"),
                    "ts": logical_date.isoformat(),
                    "logical_date": logical_date,
                    "data_interval_start": data_interval_start,
                    "data_interval_end": data_interval_end,
                    "run_id": context.run.run_id,
                    "params": effective_params,
                    "dag_run": _AirflowDagRun(dag_run_conf),
                    "ti": airflow_ti,
                    "Variable": _AirflowVariable,
                    "S3Hook": _AirflowS3Hook,
                    **asset_event_kwargs,
                }
                if has_var_kw:
                    call_kwargs.update(airflow_ctx)
                else:
                    for name, val in airflow_ctx.items():
                        if name in sig_params:
                            call_kwargs[name] = val

                jinja_ctx = {
                    "ds": airflow_ctx["ds"], "ds_nodash": airflow_ctx["ds_nodash"],
                    "logical_date": logical_date, "params": effective_params, "var": _Var(),
                }
                call_args = _jinja_render_deep(call_args, jinja_ctx)
                call_kwargs = _jinja_render_deep(call_kwargs, jinja_ctx)

            for name, val in asset_event_kwargs.items():  # explicit params, any context_mode
                if name in sig_params and call_kwargs.get(name) is None:
                    call_kwargs[name] = val

            for name, val in upstream_kwargs.items():  # TaskFlow-style direct binding from `inputs`
                if has_var_kw or name in sig_params:
                    call_kwargs.setdefault(name, val)

            for name, key in (component.resources or {}).items():
                call_kwargs[name] = _connection_object(context, key)

            context.log.info(f"calling {component.callable_path}(args={call_args}, kwargs={list(call_kwargs)})")
            result = _run_with_timeout(fn, timeout_seconds, *call_args, **call_kwargs)
            context.log.info(f"{component.callable_path} returned: {result!r}"[:500])
            # A returned dg.Output (value + metadata) or dg.MaterializeResult (metadata) passes
            # straight through -- also under timeout_seconds, where the callable runs on a worker
            # thread and can't reach the asset context. Keys pushed with ti.xcom_push are added
            # as `xcom/<key>` metadata; outlet_events[...].extra entries as plain metadata keys;
            # asset_state_store values as `state/<key>`.
            extra: Dict[str, Any] = {}
            if outlet_events is not None:
                extra.update(_plain_values_metadata(outlet_events.extra_metadata()))
            if state_store is not None:
                extra.update(_plain_values_metadata(state_store.metadata()))
            if airflow_ti is not None:
                extra.update(_xcom_metadata(airflow_ti.pushed_xcoms))
            # The XCom record task_graph_job writes per step, so a later run (this component's
            # `xcom_pull(dag_id=..., include_prior_dates=True)`, or a task_graph_job step) can read it.
            extra["task/id"] = extra["airflow/task_id"] = context.asset_key.path[-1]
            xcom = _xcom_record(_result_value(result), airflow_ti.pushed_xcoms if airflow_ti is not None else None)
            if xcom is not None:
                extra["task/outputs"] = extra["airflow/xcom"] = dg.MetadataValue.json(xcom)
            return _with_extra_metadata(result, extra)

        return dg.Definitions(assets=[_the_asset])


# --------------------------------------------------------------------------
# get_upstream_value -- read a named value from ANY asset, not just a declared dependency
# --------------------------------------------------------------------------

_NO_DEFAULT = object()


def get_upstream_value(
    context: "dg.AssetExecutionContext",
    asset_key: str,
    metadata_key: Optional[str] = None,
    scope: Literal["this_run", "latest"] = "this_run",
    default: Any = _NO_DEFAULT,
) -> Any:
    """Read a value produced by ANY asset, by key -- not necessarily a declared dependency.
    Airflow's `ti.xcom_pull(task_ids=X)` for a task that isn't your direct upstream (stubbed
    by converters inside graph-form DAGs today).

    ```python
    from dagster_community_components import get_upstream_value

    @dg.asset
    def report(context):
        row_count = get_upstream_value(context, "extract/orders", metadata_key="row_count", default=0)
        full_df = get_upstream_value(context, "extract/orders")  # the whole IO-manager value
    ```

    Args:
        asset_key: slash-delimited asset key string.
        metadata_key: if set, reads that one named metadata entry off the asset's
            materialization event (Airflow's multi-value XCom push/pull-by-key -- same
            convention as `python_callable_asset`'s own `inputs: {name: 'key.metadata_key'}`).
            If unset, loads the asset's FULL value via its IO manager
            (`context.op_execution_context.load_asset_value`, the same real mechanism
            `dynamic_fanout_asset`'s `upstream_asset_key` already uses).
        scope: 'this_run' (default) -- only consider a materialization from the CURRENT run,
            matching Airflow's "the upstream task already ran earlier in this same DAG run."
            'latest' -- the most recent materialization ever, from any run (a previous
            scheduled run's value, or a cross-DAG lookup).
        default: returned when nothing is found for the given scope. If omitted entirely
            (not even `None`), raises `dg.Failure` with a clear message instead of silently
            returning `None`.
    """
    akey = dg.AssetKey.from_user_string(asset_key)
    record = context.instance.get_latest_materialization_event(akey)
    found_this_run = record is not None and record.run_id == context.run.run_id

    if scope == "this_run" and not found_this_run:
        if default is not _NO_DEFAULT:
            return default
        raise dg.Failure(
            description=f"get_upstream_value: no materialization of {akey.to_user_string()} found in this run (scope='this_run').",
        )
    if record is None:
        if default is not _NO_DEFAULT:
            return default
        raise dg.Failure(description=f"get_upstream_value: {akey.to_user_string()} has never been materialized.")

    if metadata_key is not None:
        mat = record.asset_materialization
        entry = mat.metadata.get(metadata_key) if mat else None
        if entry is None:
            if default is not _NO_DEFAULT:
                return default
            raise dg.Failure(
                description=f"get_upstream_value: metadata key {metadata_key!r} not found on {akey.to_user_string()}'s materialization.",
            )
        return entry.value

    try:
        return context.op_execution_context.load_asset_value(akey)
    except Exception as e:  # noqa: BLE001
        if default is not _NO_DEFAULT:
            return default
        raise dg.Failure(
            description=f"get_upstream_value: could not load {akey.to_user_string()}'s value: {type(e).__name__}: {e}",
        ) from e
