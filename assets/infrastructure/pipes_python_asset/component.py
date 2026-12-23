"""PipesPythonAssetComponent.

Run a Python script in a fresh virtualenv or a given external interpreter, through Dagster
Pipes -- the Airflow `@task.virtualenv` / `@task.external_python` equivalent.

Verified real gap before building: this repo's two existing Pipes components (`ecs_pipes_asset`,
`modal_pipes_asset`) both use `dagster.PipesSubprocessClient`/other Pipes clients only against
hosted containers (an ECS task, a Modal function) -- neither creates a local virtualenv or
targets a given local interpreter. No component anywhere in this repo calls `venv.create` or
similar.

The script itself must call `dagster_pipes.open_dagster_pipes()` and report back via
`context.report_asset_materialization(...)` -- same convention as `ecs_pipes_asset`/
`modal_pipes_asset`'s `app_file`/task definitions: this component launches an EXISTING script
you wrote, it does not serialize a Python callable's body into another interpreter (Dagster
Pipes itself is script-based, not callable-serialization-based).

`callable_path` (an alternative to `script_path`) closes that gap for the common case: a
real, importable top-level function (no closures -- it is looked up by dotted path, the same
`module.path:function_name` convention `wait_until_asset`'s `callable_path` field already uses
in this repo, not pickled). This component auto-generates the `open_dagster_pipes()` wrapper
script around it, calls it with the Pipes `extras` unpacked as keyword arguments, and reports
its return value as materialization metadata -- the Airflow `@task.external_python` /
`@task.virtualenv` equivalent for a bare function instead of a hand-written script.
"""
import hashlib
import importlib
import json
import os
import subprocess
import sys
import tempfile
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, create_model, model_validator


def _build_config_cls(config_schema: Dict[str, Dict[str, Any]]) -> type:
    """Dynamically build a Pydantic `dg.Config` class from the YAML shape:

        config_schema:
          vol_shock:    {type: float, default: 0.0}
          scenario_id:  {type: str}

    Fields without a `default` are required -- Dagster surfaces them as required in the
    launchpad's config form. Resolved at RUN launch time (unlike `extras`, which is fixed in
    this component's own YAML), so an on-demand run can override these per launch. Verbatim
    copy of jobs/partitioned_asset_launcher_job's own `_build_config_cls` -- same shape, same
    convention, inlined per this repo's no-shared-helper-files rule."""
    TYPE_MAP: Dict[str, Any] = {
        "str": str, "string": str,
        "int": int, "integer": int,
        "float": float, "number": float,
        "bool": bool, "boolean": bool,
    }
    fields: Dict[str, Any] = {}
    for name, spec in config_schema.items():
        py_type = TYPE_MAP.get(str(spec.get("type", "str")).lower(), str)
        if "default" in spec:
            fields[name] = (py_type, spec["default"])
        else:
            fields[name] = (py_type, ...)
    return create_model("PipesPythonRunConfig", __base__=dg.Config, **fields)


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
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

    # Both shapes set: ambiguous. Pick one.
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
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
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
# END partitions-def builder


_WRAPPER_SCRIPT_TEMPLATE = '''"""Auto-generated by PipesPythonAssetComponent -- do not edit. See callable_path={callable_path!r}."""
import importlib
import json

from dagster_pipes import open_dagster_pipes

_mod_path, _fn_name = {callable_path!r}.split(":", 1)
_fn = getattr(importlib.import_module(_mod_path), _fn_name)

with open_dagster_pipes() as pipes:
    _result = _fn(**pipes.extras)
    # {{"metadata": {{...}}, "checks": [{{"name", "passed", "severity"?, "metadata"?}}, ...]}} lets the
    # function report its OWN checks (e.g. a model's own calibration RMSE) through the real Pipes
    # report_asset_check protocol, resolved against check_specs declared on the asset -- instead of
    # the whole return value becoming one undifferentiated metadata blob. A plain dict with neither
    # key (or any non-dict return) keeps the exact old behavior: back-compat, no regression.
    if isinstance(_result, dict) and ("metadata" in _result or "checks" in _result):
        _metadata = _result.get("metadata") or {{}}
        for _chk in (_result.get("checks") or []):
            pipes.report_asset_check(
                check_name=_chk["name"], passed=_chk["passed"],
                severity=_chk.get("severity", "ERROR"), metadata=_chk.get("metadata"),
            )
    else:
        try:
            json.dumps(_result)
            if isinstance(_result, dict):
                # Explicit {{raw_value, type}} schema: dagster_pipes' own metadata normalization
                # treats ANY dict-typed metadata value as if it already WERE this schema, and
                # rejects it otherwise -- a real, latent bug a dict-returning callable would have
                # hit even before checks/config_schema existed (scalars/lists/strings were never
                # affected -- only a bare dict return needs this).
                _metadata = {{"result": {{"raw_value": _result, "type": "json"}}}}
            else:
                _metadata = {{"result": _result}}
        except TypeError:
            _metadata = {{"result": repr(_result)}}
    pipes.report_asset_materialization(metadata=_metadata)
'''


def _validate_callable_path(callable_path: str) -> None:
    """Fail fast (before ever spawning a subprocess) if callable_path doesn't resolve."""
    if ":" not in callable_path:
        raise ValueError(f"callable_path must be 'module.path:function_name', got {callable_path!r}")
    mod_path, fn_name = callable_path.split(":", 1)
    fn = getattr(importlib.import_module(mod_path), fn_name)
    if not callable(fn):
        raise ValueError(f"callable_path {callable_path!r} resolved to a non-callable: {fn!r}")


def _write_wrapper_script(callable_path: str, dest_dir: str) -> str:
    os.makedirs(dest_dir, exist_ok=True)
    path = os.path.join(dest_dir, "_pipes_callable_wrapper.py")
    with open(path, "w", encoding="utf-8") as f:
        f.write(_WRAPPER_SCRIPT_TEMPLATE.format(callable_path=callable_path))
    return path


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


def _venv_python_path(venv_path: str) -> str:
    if os.name == "nt":
        return os.path.join(venv_path, "Scripts", "python.exe")
    return os.path.join(venv_path, "bin", "python")


def _ensure_venv(venv_path: str, requirements: List[str], reuse: bool, log) -> str:
    """Builds (or reuses) a virtualenv at `venv_path` with `dagster-pipes` + `requirements`
    installed. Tracks a hash of the requirements list in `.requirements_hash` inside the venv
    so a changed requirements list rebuilds, and an unchanged one (with reuse=True) doesn't."""
    python_bin = _venv_python_path(venv_path)
    marker_path = os.path.join(venv_path, ".requirements_hash")
    req_hash = hashlib.sha256("\n".join(sorted(requirements)).encode("utf-8")).hexdigest()

    if reuse and os.path.exists(python_bin) and os.path.exists(marker_path):
        with open(marker_path, encoding="utf-8") as f:
            if f.read().strip() == req_hash:
                log.info(f"Reusing existing venv at {venv_path} (requirements unchanged).")
                return python_bin

    import venv as venv_module
    log.info(f"Building venv at {venv_path} (requirements: {requirements})...")
    venv_module.create(venv_path, with_pip=True, clear=True)
    pip_bin = os.path.join(venv_path, "Scripts", "pip.exe") if os.name == "nt" else os.path.join(venv_path, "bin", "pip")
    subprocess.run([pip_bin, "install", "--quiet", "dagster-pipes", *requirements], check=True)
    with open(marker_path, "w", encoding="utf-8") as f:
        f.write(req_hash)
    return python_bin


class PipesPythonAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Python script in a fresh virtualenv or a given external interpreter, through
    Dagster Pipes -- the Airflow `@task.virtualenv` / `@task.external_python` equivalent.

    The script must call `dagster_pipes.open_dagster_pipes()` itself and report back via the
    Pipes context (same convention as this repo's other Pipes components).
    """

    asset_name: str = Field(description="Dagster asset key emitted by this component. The script may also report additional asset materializations via the Pipes context.")
    script_path: Optional[str] = Field(default=None, description="Path (relative to the Dagster process working directory) to the Python script to run. Must call dagster_pipes.open_dagster_pipes() itself. Exactly one of script_path/callable_path is required.")
    callable_path: Optional[str] = Field(default=None, description="Alternative to script_path: 'module.path:function_name', a real importable top-level function (no closures). This component auto-generates the open_dagster_pipes() wrapper, calls the function with Pipes extras unpacked as keyword arguments, and reports its return value as materialization metadata -- the Airflow @task.external_python/@task.virtualenv equivalent for a bare function. Exactly one of script_path/callable_path is required. With mode='virtualenv', the module must also be installed into that venv (add it to `requirements`) -- the fresh venv has its own site-packages, separate from the process validating this config.")

    mode: Literal["virtualenv", "external_python"] = Field(
        default="virtualenv",
        description="'virtualenv': build/reuse a fresh venv from `requirements`. 'external_python': run against an existing interpreter at `python_executable`/`python_executable_env_var`, no venv created.",
    )
    requirements: Optional[List[str]] = Field(default=None, description="mode='virtualenv' only: pip package specs to install into the venv, alongside dagster-pipes (always installed).")
    venv_path: Optional[str] = Field(default=None, description="mode='virtualenv' only: where to build/cache the venv. Defaults to './.pipes_venvs/{asset_name}'.")
    reuse_venv: bool = Field(default=True, description="mode='virtualenv' only: reuse the existing venv at venv_path if its installed requirements already match (tracked via a hash file). False always rebuilds.")
    python_executable: Optional[str] = Field(default=None, description="mode='external_python' only: path to an existing Python interpreter to run the script with (literal). Exactly one of python_executable/python_executable_env_var is required in this mode.")
    python_executable_env_var: Optional[str] = Field(default=None, description="mode='external_python' only: env var holding the path to an existing Python interpreter (e.g. a pre-provisioned venv's bin/python). Exactly one of python_executable/python_executable_env_var is required in this mode.", json_schema_extra={"ui:widget": "env_var"})

    args: Optional[List[str]] = Field(default=None, description="Extra command-line arguments appended after the script path.")
    env_vars: Optional[Dict[str, str]] = Field(default=None, description="Additional env vars for the script's process (merged with the parent process's own environment).")
    cwd: Optional[str] = Field(default=None, description="Working directory for the script.")
    extras: Optional[Dict[str, Any]] = Field(default=None, description="Arbitrary extra data passed through to the script via the Pipes context (PipesSubprocessClient.run(extras=...)). Fixed in this component's own YAML -- for a value an operator should be able to override per run launch, use config_schema instead.")

    config_schema: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Per-RUN config, editable in the Dagster launchpad/UI at launch time (unlike "
            "`extras`, which is fixed in this component's own YAML) -- e.g. for an on-demand "
            "run with operator-chosen parameters. Shape: {field_name: {type: str|int|float|bool, "
            "default: ...}}; a field with no `default` is required at launch time. Resolved "
            "values are merged into the same Pipes `extras` dict the subprocess receives, under "
            "these field names (an `extras` key of the same name is overridden)."
        ),
    )
    check_specs: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Pre-declares checks so the script (or callable_path function) can report real "
            "AssetCheckResults through dagster_pipes' own report_asset_check(check_name=..., "
            "passed=...) protocol method -- Dagster requires a check to be declared via "
            "check_specs before a Pipes-reported check result can resolve against it. Shape: "
            "[{name: str, blocking: bool, description: str}, ...] (blocking defaults to False; "
            "description is optional). Only resolved for a non-partitioned run or a single "
            "partition key -- a partition-RANGE run (see partition_type) merges metadata only, "
            "same limitation as this repo's other Pipes components."
        ),
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned. The resolved partition key (or, for a range, each key in turn) is passed to the subprocess via extras['partition_key'].",
    )
    partition_start: Optional[str] = Field(default=None, description="Partition start in ISO format. Required for time-based partition_type values.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values (or a list) for partition_type='static' or 'multi'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition. Required when partition_type='dynamic'.")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partitioning (e.g. date x currency): a list of {name, type, ...same per-axis fields as the flat partition_type shape}. Mutually exclusive with partition_type.",
    )
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression for the date axis, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, still-in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the partitions definition (defaults to UTC when unset).")

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. A retry re-runs the script (and, in mode='virtualenv', may rebuild the venv if reuse_venv=False).")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed "
            "number of slots shared across every asset/op using the same pool name). The "
            "pool's own slot count is configured at the deployment level (dagster.yaml's "
            "concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Fail this asset if the script hasn't finished after this many seconds. Enforced via a background-thread wrapper -- PipesSubprocessClient.run() has no native timeout, and on timeout the spawned child process is NOT terminated (Python threads can't be forcibly killed, and this component has no handle on the Popen object PipesSubprocessClient creates internally); this only bounds how long the asset step waits, leaving an orphaned process running until it exits on its own.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        if not isinstance(data, dict):
            return data
        out = dict(data)
        for k in ("requirements", "args", "deps", "owners", "kinds"):
            v = out.get(k)
            if isinstance(v, str):
                out[k] = [x.strip() for x in v.split(",") if x.strip()]
        v = out.get("asset_tags")
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            out["asset_tags"] = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        return out

    @model_validator(mode="after")
    def _validate_mode_fields(self):
        if bool(self.script_path) == bool(self.callable_path):
            raise ValueError("PipesPythonAssetComponent: exactly one of `script_path`/`callable_path` is required.")
        if self.callable_path:
            _validate_callable_path(self.callable_path)
        if self.mode == "virtualenv":
            if self.python_executable or self.python_executable_env_var:
                raise ValueError("PipesPythonAssetComponent: `python_executable`/`python_executable_env_var` is only used with mode='external_python'.")
        else:
            if bool(self.python_executable) == bool(self.python_executable_env_var):
                raise ValueError("PipesPythonAssetComponent: mode='external_python' requires exactly one of `python_executable`/`python_executable_env_var`.")
            if self.requirements:
                raise ValueError("PipesPythonAssetComponent: `requirements` is only used with mode='virtualenv'.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Pipes Python Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        venv_path = component.venv_path or os.path.join(".pipes_venvs", component.asset_name)
        asset_key = dg.AssetKey.from_user_string(component.asset_name)

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        partitions_def = _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, component.partition_dimensions,
            cron_schedule=component.partition_cron_schedule,
            cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
        )

        check_specs = [
            dg.AssetCheckSpec(
                name=chk["name"], asset=asset_key,
                blocking=chk.get("blocking", False), description=chk.get("description"),
            )
            for chk in (component.check_specs or [])
        ]

        ConfigCls = _build_config_cls(component.config_schema) if component.config_schema else None

        def _asset_fn(context: dg.AssetExecutionContext, config=None):
            if component.mode == "virtualenv":
                python_bin = _ensure_venv(venv_path, component.requirements or [], component.reuse_venv, context.log)
            elif component.python_executable_env_var:
                python_bin = os.environ[component.python_executable_env_var]
            else:
                python_bin = component.python_executable

            if component.callable_path:
                script_path = _write_wrapper_script(component.callable_path, os.path.join(venv_path, ".pipes_wrappers") if component.mode == "virtualenv" else tempfile.mkdtemp(prefix="pipes_callable_"))
            else:
                script_path = component.script_path

            command = [python_bin, script_path, *(component.args or [])]
            client = dg.PipesSubprocessClient(env=component.env_vars or None, cwd=component.cwd)

            base_extras = dict(component.extras or {})
            if config is not None:
                base_extras.update(config.model_dump())

            is_range = (not context.has_partition_key) and context.has_partition_key_range
            if context.has_partition_key or is_range:
                partition_keys: List[Optional[str]] = [str(k) for k in context.partition_keys]
            else:
                partition_keys = [None]

            def _run_one(partition_key: Optional[str]):
                extras = dict(base_extras)
                if partition_key:
                    extras.setdefault("partition_key", partition_key)

                def _do_run():
                    return client.run(context=context, command=command, extras=extras or None)
                return _run_with_timeout(_do_run, component.timeout_seconds)

            if not is_range:
                invocation = _run_one(partition_keys[0])
                yield from invocation.get_results()
                return

            # Range: one subprocess launch per partition, folded into one MaterializeResult.
            # Pipes-reported checks are not evaluated per-partition in this path -- same
            # documented limitation as ecs_pipes_asset's own metadata_checks range handling.
            merged_metadata: Dict[str, Any] = {"partition_keys": dg.MetadataValue.json(partition_keys)}
            for pk in partition_keys:
                invocation = _run_one(pk)
                for res in invocation.get_results():
                    for mk, mv in (getattr(res, "metadata", None) or {}).items():
                        merged_metadata[f"{pk}/{mk}"] = mv
            yield dg.MaterializeResult(asset_key=asset_key, metadata=merged_metadata)

        if ConfigCls is not None:
            @dg.asset(
                key=asset_key,
                description=component.description,
                group_name=component.group_name,
                deps=deps_keys,
                owners=component.owners or [],
                tags=component.asset_tags or None,
                kinds=set(component.kinds) if component.kinds else None,
                retry_policy=_retry_policy,
                pool=component.pool,
                partitions_def=partitions_def,
                check_specs=check_specs or None,
            )
            def _pipes_asset(context: dg.AssetExecutionContext, config: ConfigCls):  # type: ignore[valid-type]
                yield from _asset_fn(context, config)
        else:
            @dg.asset(
                key=asset_key,
                description=component.description,
                group_name=component.group_name,
                deps=deps_keys,
                owners=component.owners or [],
                tags=component.asset_tags or None,
                kinds=set(component.kinds) if component.kinds else None,
                retry_policy=_retry_policy,
                pool=component.pool,
                partitions_def=partitions_def,
                check_specs=check_specs or None,
            )
            def _pipes_asset(context: dg.AssetExecutionContext):
                yield from _asset_fn(context, None)

        return dg.Definitions(assets=[_pipes_asset])
