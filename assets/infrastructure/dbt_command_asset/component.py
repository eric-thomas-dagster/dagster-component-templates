"""DbtCommandAssetComponent.

Run ONE `dbt <command>` as ONE Dagster asset. The whole invocation is a single node in the asset graph: this is
not the dagster-dbt per-model asset graph (`enriched_dbt_project` does that), and not dbt Cloud
(`dbt_cloud_trigger_job`). Building, running and summarising the dbt command is the
inlined "shared dbt CLI" block, identical in `resources/dbt_command_resource` and `jobs/dbt_run_job` (kept in step
by tests/test_dbt_cli_drift.py), so all three run dbt the same way.

Builds `dbt <command> --project-dir <dir> [--profiles-dir ...] [--target ...] [--select ...] [--exclude ...]
[--selector ...] [--vars '<json>'] [--full-refresh] [--threads N] [--args '<json>'] <extra_args>` and runs it with
the dbt CLI (subprocess, output streamed into the Dagster log) or, with `use_dbt_runner: true`, in-process through
dbt's programmatic `dbtRunner` (lazy import of dbt-core). A non-zero exit fails the asset. After `run`, `build`,
`test`, `seed` and `snapshot` the fresh `target/run_results.json` is summarised into metadata (node count, status
counts, elapsed seconds, failing nodes); after `source freshness`, `target/sources.json` is summarised the same way.
"""
import json
import os
import shlex
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, field_validator, model_validator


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


# Commands whose run_results.json reflects real per-node execution (compile/docs/run-operation also write it, but
# with "success" for nodes that merely compiled; deps/ls/parse never write it).
_RUN_RESULTS_COMMANDS = frozenset({"run", "build", "test", "seed", "snapshot"})


def _tokens(value: Union[None, str, List[str]]) -> List[str]:
    """A select/exclude value as CLI tokens: 'a b' or ['a', 'b'] -> ['a', 'b'] (dbt takes them space-separated)."""
    if value is None:
        return []
    if isinstance(value, str):
        return shlex.split(value)
    out: List[str] = []
    for v in value:
        out.extend(shlex.split(str(v)))
    return out


# BEGIN shared dbt CLI (inlined per component; keep copies identical — see tests/test_dbt_cli_drift.py)
# The one dbt CLI implementation, inlined into resources/dbt_command_resource,
# assets/infrastructure/dbt_command_asset and jobs/dbt_run_job so each component.py works on its own.
import json  # noqa: E402,F401,F811
import os  # noqa: E402,F401,F811
import subprocess  # noqa: E402,F401,F811
import sys  # noqa: E402,F401,F811
import threading  # noqa: E402,F401,F811
from typing import Any, Dict, List, Optional  # noqa: E402,F401,F811

import dagster as dg  # noqa: E402,F401,F811

_PROBLEM_STATUSES = ("error", "fail", "runtime error", "warn")


def summarise_dbt_artifact(path: str, min_mtime: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Summarise a run_results.json / sources.json file: node_count, status_counts,
    elapsed_seconds and `problems` (up to 50 nodes whose status is error/fail/runtime
    error/warn, with unique_id and a 500-character message). Returns None when the file is
    missing, unreadable, or older than `min_mtime` (1-second tolerance) -- never raises,
    since this is metadata enrichment, not a correctness requirement."""
    try:
        if min_mtime is not None and os.path.getmtime(path) < (min_mtime - 1.0):
            return None
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None
    results = data.get("results") or []
    counts: Dict[str, int] = {}
    problems: List[Dict[str, Any]] = []
    for node in results:
        status = str(node.get("status", "unknown"))
        counts[status] = counts.get(status, 0) + 1
        if status in _PROBLEM_STATUSES:
            problems.append({
                "unique_id": node.get("unique_id"),
                "status": status,
                "message": (str(node.get("message") or node.get("error") or ""))[:500],
            })
    elapsed = data.get("elapsed_time")
    return {
        "node_count": len(results),
        "status_counts": counts,
        "elapsed_seconds": float(elapsed) if elapsed is not None else None,
        "problems": problems[:50],
    }


def build_dbt_args(
    command_parts: List[str],
    project_dir: str,
    *,
    macro: Optional[str] = None,
    profiles_dir: Optional[str] = None,
    profile: Optional[str] = None,
    target: Optional[str] = None,
    select: Optional[List[str]] = None,
    exclude: Optional[List[str]] = None,
    selector: Optional[str] = None,
    vars_json: Optional[str] = None,
    macro_args_json: Optional[str] = None,
    full_refresh: bool = False,
    fail_fast: bool = False,
    threads: Optional[int] = None,
    target_path: Optional[str] = None,
    extra_args: Optional[List[str]] = None,
) -> List[str]:
    """The dbt argument list after the executable (also what dbtRunner.invoke takes).
    Every flag lands AFTER the full subcommand path (`docs generate --project-dir P`, never
    `docs --project-dir P generate`, which dbt rejects). `select`/`exclude` are lists of
    tokens (`--select a b`); `vars_json`/`macro_args_json` are already-serialised JSON."""
    args: List[str] = list(command_parts)
    if macro:
        args.append(macro)
    args += ["--project-dir", project_dir]
    if profiles_dir:
        args += ["--profiles-dir", profiles_dir]
    if profile:
        args += ["--profile", profile]
    if target:
        args += ["--target", target]
    if select:
        args += ["--select", *select]
    if exclude:
        args += ["--exclude", *exclude]
    if selector:
        args += ["--selector", selector]
    if vars_json:
        args += ["--vars", vars_json]
    if macro_args_json:
        args += ["--args", macro_args_json]
    if full_refresh:
        args.append("--full-refresh")
    if fail_fast:
        args.append("--fail-fast")
    if threads is not None:
        args += ["--threads", str(threads)]
    if target_path:
        args += ["--target-path", target_path]
    args += [str(a) for a in (extra_args or [])]
    return args


def run_dbt_process(
    cmd: List[str],
    *,
    cwd: str,
    env: Dict[str, str],
    timeout_seconds: Optional[float] = None,
    log: Any = None,
    merge_stderr: bool = False,
) -> Dict[str, Any]:
    """Run a dbt command line, streaming each output line LIVE to `log.info` (or to
    sys.stdout/sys.stderr when no log is given). Kills the process after `timeout_seconds`.
    Returns {exit_code, stdout (raw text), lines (stripped output lines), stderr,
    timed_out}. `merge_stderr=True` folds stderr into the same stream (and `lines`);
    otherwise stderr is read once stdout drains (dbt writes almost everything to stdout)."""

    def _emit(line: str, is_err: bool) -> None:
        if log is not None:
            log.info(line)
        elif is_err:
            sys.stderr.write(line + "\n")
            sys.stderr.flush()
        else:
            sys.stdout.write(line + "\n")
            sys.stdout.flush()

    proc = subprocess.Popen(
        cmd, cwd=cwd, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT if merge_stderr else subprocess.PIPE,
        text=True, bufsize=1, encoding="utf-8", errors="replace",
    )
    timed_out = {"flag": False}
    timer: Optional[threading.Timer] = None
    if timeout_seconds:
        def _kill():
            timed_out["flag"] = True
            proc.kill()
        timer = threading.Timer(timeout_seconds, _kill)
        timer.start()

    raw_lines: List[str] = []
    lines: List[str] = []
    stderr_text = ""
    try:
        for raw_line in proc.stdout or []:
            stripped = raw_line.rstrip("\n")
            raw_lines.append(raw_line)
            lines.append(stripped)
            _emit(stripped, is_err=False)
        if not merge_stderr:
            stderr_text = (proc.stderr.read() if proc.stderr else "") or ""
            if stderr_text:
                _emit(stderr_text.rstrip("\n"), is_err=True)
        proc.wait()
    finally:
        if timer:
            timer.cancel()
    return {
        "exit_code": proc.returncode,
        "stdout": "".join(raw_lines),
        "lines": lines,
        "stderr": stderr_text,
        "timed_out": timed_out["flag"],
    }


def run_dbt_in_process(args: List[str], env_overrides: Optional[Dict[str, str]] = None, log: Any = None) -> Dict[str, Any]:
    """Run dbt in-process through dbt-core's programmatic `dbtRunner` (dbt-core >= 1.5).
    `env_overrides` is applied to os.environ for the call only. Returns the same shape as
    `run_dbt_process` (exit_code 0 on success, else 1; timed_out is always False)."""
    try:
        from dbt.cli.main import dbtRunner
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise dg.Failure(description=f"use_dbt_runner: true needs dbt-core installed ({exc}).") from exc
    env_overrides = env_overrides or {}
    saved = {k: os.environ.get(k) for k in env_overrides}
    os.environ.update(env_overrides)
    try:
        res = dbtRunner().invoke(args)
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    if res.exception is not None and log is not None:
        log.error(f"dbt raised: {res.exception}")
    lines = [str(res.exception)] if res.exception else []
    return {
        "exit_code": 0 if res.success else 1,
        "stdout": "\n".join(lines),
        "lines": lines,
        "stderr": "",
        "timed_out": False,
    }
# END shared dbt CLI


def _build_dbt_args(component) -> List[str]:
    """The dbt argument list after the executable (also what dbtRunner.invoke takes)."""
    return build_dbt_args(
        shlex.split(component.command), component.project_dir,
        macro=component.macro,
        profiles_dir=component.profiles_dir,
        profile=component.profile,
        target=component.target,
        select=_tokens(component.select),
        exclude=_tokens(component.exclude),
        selector=component.selector,
        vars_json=json.dumps(component.vars, sort_keys=True) if component.vars else None,
        macro_args_json=json.dumps(component.macro_args, sort_keys=True) if component.macro_args else None,
        full_refresh=component.full_refresh,
        fail_fast=component.fail_fast,
        threads=component.threads,
        target_path=component.target_path,
        extra_args=list(component.extra_args or []),
    )


def _target_dir(component) -> str:
    target_path = component.target_path or "target"
    if os.path.isabs(target_path):
        return target_path
    return os.path.join(component.project_dir, target_path)


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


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
# END scaffold partitions-def builder


# BEGIN depends-on-past (inlined per component; keep copies identical, see tests/test_depends_on_past.py)
def _depends_on_past_dep(asset_key, partitions_def):
    """Airflow's `depends_on_past`: the AssetDep that makes a time-partitioned asset depend on its own
    previous partition (backfills then run partitions in order). Raises at load for a partitions_def
    that isn't time-window based (static, dynamic, multi), where "previous" has no meaning."""
    import dagster as _dg

    if not isinstance(partitions_def, _dg.TimeWindowPartitionsDefinition):
        raise ValueError(
            "depends_on_past: true needs time-window partitions (partition_type daily / hourly / weekly / "
            f"monthly / cron); this asset's partitions are {type(partitions_def).__name__ if partitions_def else 'none'}."
        )
    return _dg.AssetDep(asset_key, partition_mapping=_dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1))


def _check_previous_partition(context, asset_key, partitions_def):
    """Fail the step unless the partition before the run's first partition is materialized. The very
    first partition of the definition goes ahead. Returns the previous key checked (or None)."""
    try:
        window = context.partition_time_window
    except Exception:
        window = None
    if window is None:
        return None
    previous = partitions_def.get_prev_partition_window(window.start)
    if previous is None:
        return None
    prev_key = partitions_def.get_partition_key_for_timestamp(previous.start.timestamp())
    done = context.instance.get_materialized_partitions(asset_key)
    if prev_key not in done:
        raise RuntimeError(
            f"depends_on_past: the previous partition {prev_key!r} of {asset_key.to_user_string()} has not "
            "been materialized, so this partition does not run (Airflow's depends_on_past). Materialize "
            f"{prev_key!r} first, or backfill the range in order."
        )
    return prev_key
# END depends-on-past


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


class DbtCommandAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a single `dbt <command>` (build, run, test, seed, snapshot, run-operation, source freshness, ...) as one
    Dagster asset.

    ```yaml
    type: dagster_community_components.DbtCommandAssetComponent
    attributes:
      asset_name: dbt_daily_marts
      command: build
      project_dir: /opt/dbt/analytics
      profiles_dir: /opt/dbt/profiles
      target: prod
      select: "tag:daily"
      exclude: "tag:slow"
      vars:
        run_date: "2026-12-12"
    ```
    """

    asset_name: str = Field(description="Dagster asset key for the dbt invocation.")
    command: str = Field(
        default="build",
        description=(
            "dbt subcommand: build, run, test, seed, snapshot, run-operation, 'source freshness', compile, "
            "'docs generate', deps, ... Multi-word subcommands are written with a space."
        ),
    )
    project_dir: str = Field(description="Path to the dbt project (the folder with dbt_project.yml). Also the working directory.")
    profiles_dir: Optional[str] = Field(default=None, description="Folder holding profiles.yml (dbt's default: the project folder, then ~/.dbt).")
    profile: Optional[str] = Field(default=None, description="--profile: the profiles.yml profile to use instead of the one dbt_project.yml names.")
    target: Optional[str] = Field(default=None, description="dbt target (profiles.yml output) to use, e.g. 'prod'.")
    select: Optional[Union[str, List[str]]] = Field(default=None, description="--select: a node selection, e.g. 'tag:daily +orders' or a list of selectors.")
    exclude: Optional[Union[str, List[str]]] = Field(default=None, description="--exclude: nodes to leave out, e.g. 'tag:slow' or a list.")
    selector: Optional[str] = Field(default=None, description="--selector: a named selector from selectors.yml.")
    vars: Optional[Dict[str, Any]] = Field(default=None, description="--vars: project variables as a mapping, passed as JSON.")
    macro: Optional[str] = Field(default=None, description="For command 'run-operation': the macro name.")
    macro_args: Optional[Dict[str, Any]] = Field(default=None, description="For command 'run-operation': the macro's --args as a mapping, passed as JSON.")
    full_refresh: bool = Field(default=False, description="Add --full-refresh (rebuild incremental models and seeds from scratch).")
    fail_fast: bool = Field(default=False, description="Add --fail-fast (stop at the first failure).")
    threads: Optional[int] = Field(default=None, description="--threads: number of concurrent dbt threads (default: the profile's).")
    target_path: Optional[str] = Field(default=None, description="--target-path: where dbt writes artifacts (default 'target' inside project_dir). run_results.json is read from here.")
    extra_args: Optional[List[str]] = Field(default=None, description="Extra CLI arguments appended as-is, e.g. ['--warn-error', '--no-partial-parse'].")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra environment variables for dbt (e.g. DBT_ENV_SECRET_* names that profiles.yml reads with env_var()). Use Dagster env templating for secret values.")
    dbt_executable: str = Field(default="dbt", description="dbt executable (name on PATH or full path) for subprocess mode.")
    use_dbt_runner: bool = Field(default=False, description="Run dbt in-process through dbt-core's dbtRunner instead of a subprocess (needs dbt-core and the adapter installed in the code location).")
    parse_run_results: bool = Field(default=True, description="Summarise target/run_results.json (or sources.json for 'source freshness') into metadata.")
    log_tail_lines: int = Field(default=200, description="How many trailing output lines to keep in the dbt_log_tail metadata (and in the failure message).")
    dry_run: bool = Field(default=False, description="Log and record the dbt command without running it.")

    group_name: str = Field(default="dbt", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this dbt run waits for (e.g. the load that fills its sources).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['dbt']).")

    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into vars, macro_args, select, "
            "exclude, extra_args and env values when the run starts: {partition_key}, {partition_date}, "
            "{partition_start}, {partition_end}, {partition_<dimension>}, {ds}, {ds_nodash}, {ts}, "
            "{ts_nodash}, {logical_date}, {data_interval_start}, {data_interval_end}, {prev_ds}, "
            "{next_ds}, {prev_ds_nodash}, {next_ds_nodash}, {run_id}; a date/time name also takes a "
            "strftime format, e.g. {ts:%H}. For example, `vars: {ds: '{ds}'}` passes the run's date to "
            "dbt. Only these names are replaced. An unpartitioned run's ds is its schedule tick (else "
            "now, UTC) and it has no {partition_*} values. Default False: everything is passed as "
            "written."
        ),
    )
    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', "
            "'dynamic', or None for unpartitioned (default). Partitioning this asset lets it share a "
            "partitioned job (e.g. a daily-partitioned job) with other partitioned assets -- Dagster "
            "refuses a partitioned schedule over unpartitioned assets. With template_vars, {ds} / "
            "{partition_key} are this asset's own partition."
        ),
    )
    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    backfill_policy: Optional[str] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill "
            "range in one run; {partition_key} is then the comma-joined keys and {ds} / "
            "{data_interval_start} / {data_interval_end} span the range) or 'multi_run' (one run "
            "per partition, optionally capped by backfill_policy_max_partitions_per_run). Unset: "
            "Dagster's default (one run per partition)."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    depends_on_past: bool = Field(default=False, description="Run a partition only after this asset's previous partition has materialized (time-window partitions only): backfills run in order, and a partition fails before doing any work when the previous one is not materialized. The definition's first partition goes ahead.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")
    timeout_seconds: Optional[float] = Field(default=None, description="Kill the dbt process and fail the asset after this many seconds (subprocess mode).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",), strs=("env",))
        if isinstance(data, dict) and isinstance(data.get("extra_args"), (list, tuple)):  # YAML numbers -> strings
            data["extra_args"] = [str(x).lower() if isinstance(x, bool) else str(x) for x in data["extra_args"]]
        return data

    @field_validator("command")
    @classmethod
    def _command_not_empty(cls, v):
        if not str(v).strip():
            raise ValueError("DbtCommandAssetComponent: command must not be empty.")
        parts = shlex.split(v)
        if parts and parts[0] == "dbt":
            parts = parts[1:]
        return " ".join(parts)

    @model_validator(mode="after")
    def _validate(self):
        first = self.command.split()[0]
        if self.macro and first != "run-operation":
            raise ValueError("DbtCommandAssetComponent: macro is only used with command 'run-operation'.")
        if first == "run-operation" and not self.macro and len(self.command.split()) == 1:
            raise ValueError("DbtCommandAssetComponent: command 'run-operation' needs macro (or command 'run-operation <macro>').")
        if self.log_tail_lines < 0:
            raise ValueError("DbtCommandAssetComponent: log_tail_lines must be >= 0.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="dbt Command", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        partitions_def = _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, component.partition_dimensions,
            cron_schedule=component.partition_cron_schedule,
            cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
        )
        backfill_policy = None
        if partitions_def is not None and component.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and component.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=component.backfill_policy_max_partitions_per_run or 1
            )
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"dbt {component.command} in {component.project_dir}",
            group_name=component.group_name,
            deps=deps_keys + ([_depends_on_past_dep(dg.AssetKey.from_user_string(component.asset_name), partitions_def)] if component.depends_on_past else []),
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"dbt"},
            retry_policy=_retry_policy,
            pool=component.pool,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _dbt_command(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if component.depends_on_past:
                _check_previous_partition(context, dg.AssetKey.from_user_string(component.asset_name), partitions_def)
            run = component
            if component.template_vars:
                tokens = _run_template_vars(context)
                context.log.info(f"template_vars: {tokens}")
                run = component.model_copy(update={
                    f: _render_run_template(getattr(component, f), tokens)
                    for f in ("vars", "macro_args", "select", "exclude", "extra_args", "env")
                })
            args = _build_dbt_args(run)
            command_line = " ".join(shlex.quote(a) for a in [component.dbt_executable, *args])
            metadata: Dict[str, Any] = {
                "dbt_command": dg.MetadataValue.text(command_line),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            if component.dry_run:
                context.log.info(f"[dry_run] would run: {command_line}")
                return dg.MaterializeResult(metadata=metadata)

            context.log.info(f"$ {command_line}")
            started = time.time()
            env_overrides = {k: str(v) for k, v in (run.env or {}).items()}
            if component.use_dbt_runner:
                outcome = run_dbt_in_process(args, env_overrides, context.log)
            else:
                outcome = run_dbt_process(
                    [component.dbt_executable, *args], cwd=component.project_dir,
                    env={**os.environ, **env_overrides}, timeout_seconds=component.timeout_seconds,
                    log=context.log, merge_stderr=True,
                )

            summary = None
            first = component.command.split()[0]
            if component.parse_run_results:
                if first in _RUN_RESULTS_COMMANDS:
                    summary = summarise_dbt_artifact(os.path.join(_target_dir(component), "run_results.json"), started)
                elif component.command.startswith("source freshness"):
                    summary = summarise_dbt_artifact(os.path.join(_target_dir(component), "sources.json"), started)

            tail = "\n".join(outcome["lines"][-component.log_tail_lines:]) if component.log_tail_lines else ""
            metadata["exit_code"] = dg.MetadataValue.int(int(outcome["exit_code"] if outcome["exit_code"] is not None else -1))
            metadata["duration_seconds"] = dg.MetadataValue.float(round(time.time() - started, 3))
            if tail:
                metadata["dbt_log_tail"] = dg.MetadataValue.text(tail)
            if summary is not None:
                metadata["dbt_node_count"] = dg.MetadataValue.int(summary["node_count"])
                metadata["dbt_status_counts"] = dg.MetadataValue.json(summary["status_counts"])
                if summary["elapsed_seconds"] is not None:
                    metadata["dbt_elapsed_seconds"] = dg.MetadataValue.float(summary["elapsed_seconds"])
                if summary["problems"]:
                    metadata["dbt_problems"] = dg.MetadataValue.json(summary["problems"])

            if outcome["timed_out"]:
                raise dg.Failure(description=f"dbt {component.command} timed out after {component.timeout_seconds}s and was killed.", metadata=metadata)
            if outcome["exit_code"] != 0:
                failed = ""
                if summary and summary["problems"]:
                    failed = " Failing nodes: " + ", ".join(str(p["unique_id"]) for p in summary["problems"][:10]) + "."
                raise dg.Failure(
                    description=f"dbt {component.command} exited with code {outcome['exit_code']}.{failed}",
                    metadata=metadata,
                )
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_dbt_command])
