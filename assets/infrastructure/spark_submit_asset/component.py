"""SparkSubmitAssetComponent.

Run `spark-submit` as a Dagster asset -- the Airflow `SparkSubmitOperator` equivalent for a Spark cluster reached
through a local Spark install (standalone `spark://` master, YARN, a `k8s://` master URL or `local[*]`).
`spark_submit_resource` offers the same command as an injectable resource method for your own assets; this
component is the no-code asset.

Builds the documented `spark-submit` command line (`--master`, `--deploy-mode`, `--class`, `--name`, one
`--conf key=value` per entry, comma-joined `--packages` / `--jars` / `--py-files` / `--files` / `--archives`,
memory/core/executor sizing, `--queue`, Kerberos `--principal` / `--keytab` or `--proxy-user`), then the
application and its arguments. Output is streamed into the Dagster log; a non-zero exit code (outside
`success_exit_codes`) or a timeout fails the asset, with the output tail attached.
"""
import os
import shlex
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field, model_validator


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


def _build_spark_submit_command(component, master: Optional[str]) -> List[str]:
    binary = component.spark_submit_binary
    if component.spark_home and binary == "spark-submit":
        binary = os.path.join(component.spark_home, "bin", "spark-submit")
    cmd: List[str] = [binary]
    if master:
        cmd += ["--master", master]
    if component.deploy_mode:
        cmd += ["--deploy-mode", component.deploy_mode]
    if component.class_name:
        cmd += ["--class", component.class_name]
    if component.name:
        cmd += ["--name", component.name]
    for flag, value in (
        ("--driver-memory", component.driver_memory),
        ("--executor-memory", component.executor_memory),
        ("--driver-cores", component.driver_cores),
        ("--executor-cores", component.executor_cores),
        ("--num-executors", component.num_executors),
        ("--total-executor-cores", component.total_executor_cores),
        ("--queue", component.queue),
    ):
        if value is not None:
            cmd += [flag, str(value)]
    for flag, values in (
        ("--packages", component.packages),
        ("--exclude-packages", component.exclude_packages),
        ("--repositories", component.repositories),
        ("--jars", component.jars),
        ("--py-files", component.py_files),
        ("--files", component.files),
        ("--archives", component.archives),
    ):
        if values:
            cmd += [flag, ",".join(values)]
    if component.driver_class_path:
        cmd += ["--driver-class-path", component.driver_class_path]
    if component.properties_file:
        cmd += ["--properties-file", component.properties_file]
    if component.principal:
        cmd += ["--principal", component.principal]
    if component.keytab:
        cmd += ["--keytab", component.keytab]
    if component.proxy_user:
        cmd += ["--proxy-user", component.proxy_user]
    for k, v in (component.conf or {}).items():
        cmd += ["--conf", f"{k}={v}"]
    if component.verbose:
        cmd.append("--verbose")
    cmd += list(component.extra_args or [])
    cmd.append(component.application)
    cmd += [str(a) for a in (component.application_args or [])]
    return cmd


def _run_subprocess(cmd, cwd: Optional[str], env: Dict[str, str], timeout_seconds: Optional[float], log, shell: bool = False) -> Dict[str, Any]:
    """Run cmd (an argv list, or a shell command line with shell=True), streaming each output line into the
    Dagster log; kill it after timeout_seconds."""
    import subprocess
    import threading

    extra = {"shell": True} if shell else {}
    proc = subprocess.Popen(
        cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1, **extra,
    )
    timed_out = {"flag": False}
    timer = None
    if timeout_seconds:
        def _kill():
            timed_out["flag"] = True
            proc.kill()
        timer = threading.Timer(timeout_seconds, _kill)
        timer.start()
    lines: List[str] = []
    try:
        for line in proc.stdout or []:
            line = line.rstrip("\n")
            lines.append(line)
            log.info(line)
        proc.wait()
    finally:
        if timer:
            timer.cancel()
    return {"exit_code": proc.returncode, "lines": lines, "timed_out": timed_out["flag"]}


def _redact(cmd: List[str]) -> str:
    """The command for logs and metadata, with --conf values whose key looks secret masked."""
    out: List[str] = []
    for i, part in enumerate(cmd):
        if i > 0 and cmd[i - 1] == "--conf" and "=" in part:
            key = part.split("=", 1)[0]
            if any(w in key.lower() for w in ("password", "secret", "token", "credential")):
                part = f"{key}=***"
        out.append(shlex.quote(part))
    return " ".join(out)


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


# BEGIN run_window (inlined per component; keep copies identical — ported verbatim from
# sensors/event_automation's own business_hours_only parser/checker, same format and same
# fail-open-on-malformed-input behavior, just renamed for this field's own name; extended with
# calendar rules: run_window_only_on, holiday-aware business days, day_of_month:N, weekday names)
_WEEKDAY_MAP = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}
_WEEKDAY_FULL_NAMES = {
    "monday": "mon", "tuesday": "tue", "wednesday": "wed", "thursday": "thu",
    "friday": "fri", "saturday": "sat", "sunday": "sun",
}
_NAMED_EXCLUDE_RULES = frozenset(
    {"last_business_day", "first_business_day", "month_end", "month_start", "weekend"}
)
# Full calendar-rule vocabulary accepted by both run_window_only_on and run_window_exclude_dates
# (plus 'day_of_month:N' and literal ISO 'YYYY-MM-DD' dates).
_RUN_WINDOW_NAMED_RULES = frozenset(
    _NAMED_EXCLUDE_RULES | {"business_day", "holiday"} | set(_WEEKDAY_MAP)
)
_RUN_WINDOW_VOCABULARY = (
    "month_start, month_end, first_business_day, last_business_day, business_day, weekend, "
    "holiday, mon..sun (or monday..sunday), day_of_month:N (1..31, or -1..-31 counted from the "
    "month end: -1 = last day), or a literal ISO 'YYYY-MM-DD' date"
)
# run_window_only_on with no run_window: the whole day, every day, in UTC (only the date rules apply).
_RUN_WINDOW_IMPLIED_SPEC = "00:00-24:00 UTC"


def _parse_run_window(spec: str) -> Tuple[int, int, str, Optional[List[int]]]:
    """Parse 'HH:MM-HH:MM tz [day,day,...]' into (start_min, end_min, tz, weekdays). Raises
    ValueError on malformed input."""
    parts = spec.strip().split()
    if len(parts) < 2:
        raise ValueError(f"run_window needs 'HH:MM-HH:MM tz [days]', got '{spec}'")
    window, tz_name = parts[0], parts[1]
    start_str, _, end_str = window.partition("-")
    sh, _, sm = start_str.partition(":")
    eh, _, em = end_str.partition(":")
    start_min = int(sh) * 60 + int(sm or 0)
    end_min = int(eh) * 60 + int(em or 0)
    weekdays: Optional[List[int]] = None
    if len(parts) >= 3:
        weekdays = []
        for day in parts[2].split(","):
            key = day.strip().lower()[:3]
            if key in _WEEKDAY_MAP:
                weekdays.append(_WEEKDAY_MAP[key])
    return start_min, end_min, tz_name, weekdays


def _normalize_run_window_rule(entry: str) -> str:
    """Lower-case a named rule (and map monday..sunday to mon..sun); ISO dates pass through."""
    key = entry.strip().lower()
    key = _WEEKDAY_FULL_NAMES.get(key, key)
    if key.startswith("day_of_month:"):
        key = "day_of_month:" + key.split(":", 1)[1].strip()
    return key


def _load_run_window_holiday_calendar(name: str, years):
    """Build the holiday calendar named by run_window_holiday_calendar via the optional
    `holidays` package (imported lazily): an ISO country code with an optional subdivision
    ('US', 'DE-BY', 'GB-ENG'; subdivision matched case-insensitively) or a financial market
    ('NYSE'). Raises ImportError if the package is missing, ValueError for an unknown code."""
    import holidays as _holidays_pkg

    code, _, subdiv = name.strip().partition("-")
    code, subdiv = code.strip().upper(), (subdiv.strip() or None)
    if code in _holidays_pkg.list_supported_financial():
        if subdiv:
            raise ValueError(
                f"run_window_holiday_calendar={name!r}: financial market calendars take no subdivision."
            )
        return _holidays_pkg.financial_holidays(code, years=years)
    countries = _holidays_pkg.list_supported_countries()
    if code not in countries:
        raise ValueError(
            f"run_window_holiday_calendar={name!r}: unknown country/market code {code!r} -- use "
            f"an ISO country code with an optional subdivision (e.g. 'US', 'DE-BY', 'GB-ENG') "
            f"or a financial market (e.g. 'NYSE')."
        )
    if subdiv:
        by_upper = {s.upper(): s for s in countries[code]}
        if subdiv.upper() not in by_upper:
            raise ValueError(
                f"run_window_holiday_calendar={name!r}: unknown subdivision {subdiv!r} for "
                f"{code}; known: {', '.join(countries[code])}."
            )
        subdiv = by_upper[subdiv.upper()]
    return _holidays_pkg.country_holidays(code, subdiv=subdiv, years=years)


def _run_window_holiday_set(local_date, holidays=None, holiday_calendar=None) -> set:
    """ISO date strings that count as holidays for local_date's year: run_window_holidays plus
    the named holiday calendar (via the optional `holidays` package, imported lazily). A
    calendar that fails at run time (package missing, unknown code) is skipped -- fail open --
    and only the explicit dates are used."""
    result = set(holidays or [])
    if holiday_calendar:
        try:
            cal = _load_run_window_holiday_calendar(holiday_calendar, [local_date.year])
            result.update(d.isoformat() for d in cal.keys())
        except Exception:
            pass
    return result


def _run_window_is_business_day(d, holiday_set) -> bool:
    return d.weekday() < 5 and d.isoformat() not in holiday_set


def _date_matches_named_exclude_rule(local: datetime, rule: str, holiday_set=None) -> bool:
    """True if local's resolved-tz calendar date matches a recurring named rule (evaluated fresh
    every call against local's own year/month -- never a one-off date). With a non-empty
    holiday_set, business_day / first_business_day / last_business_day skip those holidays."""
    import calendar

    holiday_set = holiday_set or set()
    d = local.date() if isinstance(local, datetime) else local
    rule = _normalize_run_window_rule(rule)
    if rule == "weekend":
        return d.weekday() >= 5  # Sat=5, Sun=6
    if rule in _WEEKDAY_MAP:
        return d.weekday() == _WEEKDAY_MAP[rule]
    if rule == "holiday":
        return d.isoformat() in holiday_set
    if rule == "business_day":
        return _run_window_is_business_day(d, holiday_set)
    last_day = calendar.monthrange(d.year, d.month)[1]
    if rule == "month_start":
        return d.day == 1
    if rule == "month_end":
        return d.day == last_day
    if rule.startswith("day_of_month:"):
        n = int(rule.split(":", 1)[1])
        target = n if n > 0 else last_day + 1 + n
        return d.day == target
    if rule == "first_business_day":
        for day in range(1, last_day + 1):
            if _run_window_is_business_day(d.replace(day=day), holiday_set):
                return d.day == day
        return False
    if rule == "last_business_day":
        for day in range(last_day, 0, -1):
            if _run_window_is_business_day(d.replace(day=day), holiday_set):
                return d.day == day
        return False
    return False


def _run_window_rule_matches(local: datetime, entry: str, holiday_set) -> bool:
    """One run_window_only_on / run_window_exclude_dates entry against local's date."""
    key = _normalize_run_window_rule(entry)
    if key in _RUN_WINDOW_NAMED_RULES or key.startswith("day_of_month:"):
        return _date_matches_named_exclude_rule(local, key, holiday_set)
    return entry.strip() == local.strftime("%Y-%m-%d")


def _is_in_run_window(
    now_ts: float,
    spec: str,
    exclude_dates: Optional[List[str]] = None,
    only_on: Optional[List[str]] = None,
    holidays: Optional[List[str]] = None,
    holiday_calendar: Optional[str] = None,
) -> bool:
    """True if now_ts falls in the daily window (and optional day-of-week list), and its
    resolved-tz calendar date passes the calendar rules. Order, all on the date in run_window's
    own timezone: (1) only_on set -> the date must match at least one entry; (2) the date must
    not match any exclude_dates entry (exclude wins over only_on); (3) the existing day-of-week
    and HH:MM window. Each rule entry is a literal ISO 'YYYY-MM-DD' date or a named recurring
    rule (_RUN_WINDOW_VOCABULARY), re-evaluated against the current month/week. The holiday set
    is holidays plus holiday_calendar's dates; when it's empty everything behaves exactly as
    before (business day = Mon-Fri). Fails open (returns True -- never blocks) on a malformed
    spec or any unexpected error."""
    try:
        start_min, end_min, tz_name, weekdays = _parse_run_window(spec)
    except Exception:
        return True
    try:
        try:
            from zoneinfo import ZoneInfo
            tz = ZoneInfo(tz_name) if tz_name.upper() != "UTC" else timezone.utc
        except Exception:
            tz = timezone.utc
        local = datetime.fromtimestamp(now_ts, tz=tz)
        if only_on or exclude_dates:
            holiday_set = (
                _run_window_holiday_set(local.date(), holidays, holiday_calendar)
                if (holidays or holiday_calendar) else set()
            )
            if only_on and not any(_run_window_rule_matches(local, e, holiday_set) for e in only_on):
                return False
            for entry in exclude_dates or []:
                if _run_window_rule_matches(local, entry, holiday_set):
                    return False
        cur_min = local.hour * 60 + local.minute
        if weekdays is not None and local.weekday() not in weekdays:
            return False
        if start_min <= end_min:
            return start_min <= cur_min < end_min
        return cur_min >= start_min or cur_min < end_min  # overnight window, e.g. 22:00-06:00
    except Exception:
        return True


def _run_window_closed(
    now_ts: float,
    spec: Optional[str],
    exclude_dates: Optional[List[str]] = None,
    only_on: Optional[List[str]] = None,
    holidays: Optional[List[str]] = None,
    holiday_calendar: Optional[str] = None,
) -> bool:
    """True when the asset should skip (not fail) right now. run_window unset and only_on unset
    -> never closed (the other calendar fields are ignored, as before). run_window unset but
    only_on set -> run_window is implied as '00:00-24:00 UTC' (whole day; set run_window
    explicitly, e.g. '00:00-24:00 Europe/Berlin', to judge dates in another timezone)."""
    if not spec:
        if not only_on:
            return False
        spec = _RUN_WINDOW_IMPLIED_SPEC
    return not _is_in_run_window(
        now_ts, spec, exclude_dates=exclude_dates, only_on=only_on,
        holidays=holidays, holiday_calendar=holiday_calendar,
    )


def _assert_valid_run_window_rules(entries, field_name: str):
    for d in entries or []:
        if not isinstance(d, str):
            raise ValueError(
                f"{field_name} entries must be strings: one of {_RUN_WINDOW_VOCABULARY}; got {d!r}"
            )
        key = _normalize_run_window_rule(d)
        if key in _RUN_WINDOW_NAMED_RULES:
            continue
        if key.startswith("day_of_month:"):
            raw = key.split(":", 1)[1]
            try:
                n = int(raw)
            except ValueError:
                n = 0
            if n == 0 or not -31 <= n <= 31:
                raise ValueError(
                    f"{field_name}: {d!r} -- day_of_month:N needs N in 1..31 or -1..-31 "
                    f"(-1 = last day of the month)."
                )
            continue
        try:
            datetime.strptime(d.strip(), "%Y-%m-%d")
        except ValueError:
            raise ValueError(
                f"{field_name}: {d!r} is not a supported rule. Use one of: {_RUN_WINDOW_VOCABULARY}."
            )


def _assert_valid_run_window_exclude_dates(exclude_dates):
    """Rejects a run_window_exclude_dates entry that isn't a real, parseable 'YYYY-MM-DD'
    date or one of the supported named recurring rules (e.g. a typo'd rule name) -- confirmed
    real-world gap: an unrecognized value was silently ACCEPTED at config time and then
    matched nothing in _is_in_run_window's checks, so it silently excluded nothing at runtime
    -- no error, no warning. Named/relative calendar rules (see _RUN_WINDOW_VOCABULARY) ARE
    supported -- each is resolved fresh every run against the asset's current month/week,
    recurring, not a one-off date."""
    _assert_valid_run_window_rules(exclude_dates, "run_window_exclude_dates")


def _assert_valid_run_window_calendar(exclude_dates, only_on=None, holidays=None, holiday_calendar=None):
    """Model-validation check for all the run_window calendar fields: rule names, holiday ISO
    dates, and the holiday calendar code (which needs the optional `holidays` package)."""
    _assert_valid_run_window_exclude_dates(exclude_dates)
    _assert_valid_run_window_rules(only_on, "run_window_only_on")
    for h in holidays or []:
        try:
            datetime.strptime(str(h).strip(), "%Y-%m-%d")
        except ValueError:
            raise ValueError(f"run_window_holidays: {h!r} is not an ISO 'YYYY-MM-DD' date.")
    if holiday_calendar:
        try:
            _load_run_window_holiday_calendar(holiday_calendar, [datetime.now().year])
        except ImportError:
            raise ValueError(
                f"run_window_holiday_calendar={holiday_calendar!r} needs the optional `holidays` "
                f"package: pip install holidays (or list the dates in run_window_holidays instead)."
            )
    uses_holiday = any(
        isinstance(e, str) and _normalize_run_window_rule(e) == "holiday"
        for e in list(only_on or []) + list(exclude_dates or [])
    )
    if uses_holiday and not (holidays or holiday_calendar):
        raise ValueError(
            "the 'holiday' rule needs run_window_holidays and/or run_window_holiday_calendar -- "
            "with neither set it would match no date."
        )
# END run_window


# BEGIN on_window_closed (inlined per component; keep copies identical, see tests/test_on_window_closed_drift.py)
def _window_closed_metadata(run_window, only_on=None) -> dict:
    """Metadata of a materialization recorded with on_window_closed='continue' (no work done)."""
    import dagster as _dg

    metadata = {
        "skipped": _dg.MetadataValue.bool(True),
        "skip_reason": _dg.MetadataValue.text("window_closed"),
        "run_window": _dg.MetadataValue.text(run_window) if run_window else _dg.MetadataValue.null(),
        "dry_run": _dg.MetadataValue.bool(False),
    }
    if only_on:
        metadata["run_window_only_on"] = _dg.MetadataValue.json(list(only_on))
    return metadata
# END on_window_closed


# BEGIN resource_gate step hold (inlined per component; keep copies identical)
import time as _gate_time  # noqa: E402

_RESOURCE_GATE_KEYS = {"resource_key", "counters", "locks", "timeout_seconds"}


def _validate_resource_gate(spec, owner):
    """The `resource_gate` field's shape: {resource_key?, counters?: {name: units >= 1},
    locks?: {name: shared|exclusive}, timeout_seconds?}, with at least one counter or lock."""
    if spec is None:
        return
    if not isinstance(spec, dict):
        raise ValueError(f"{owner}: resource_gate must be a mapping, got {type(spec).__name__}")
    unknown = set(spec) - _RESOURCE_GATE_KEYS
    if unknown:
        raise ValueError(f"{owner}: resource_gate has unknown key(s) {sorted(unknown)} (allowed: {sorted(_RESOURCE_GATE_KEYS)})")
    counters = spec.get("counters") or {}
    locks = spec.get("locks") or {}
    if not counters and not locks:
        raise ValueError(f"{owner}: resource_gate needs counters and/or locks")
    for name, units in counters.items():
        if isinstance(units, bool) or not isinstance(units, int) or units < 1:
            raise ValueError(f"{owner}: resource_gate.counters.{name} must be an integer >= 1, got {units!r}")
    for name, mode in locks.items():
        if mode not in ("shared", "exclusive"):
            raise ValueError(f"{owner}: resource_gate.locks.{name} must be 'shared' or 'exclusive', got {mode!r}")
    timeout = spec.get("timeout_seconds")
    if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0):
        raise ValueError(f"{owner}: resource_gate.timeout_seconds must be a number >= 0, got {timeout!r}")


def _resource_gate_key(spec):
    return (spec or {}).get("resource_key") or "resource_gate"


def _resource_gate_hold(context, spec):
    """Context manager holding the step's counters / locks on the resource_gate_resource named
    by spec.resource_key for as long as the step runs."""
    gate = getattr(context.resources, _resource_gate_key(spec))
    run = getattr(context, "run", None)
    run_id = getattr(run, "run_id", None) or context.run_id
    step = "step"
    for read in (
        lambda: context.get_step_execution_context().step.key,
        lambda: context.op_execution_context.get_step_execution_context().step.key,
        lambda: context.op_execution_context.op.name,
    ):
        try:
            step = read()
            break
        except Exception:
            continue
    return gate.acquire(
        f"{run_id}:{step}",
        counters=spec.get("counters") or None,
        locks=spec.get("locks") or None,
        timeout_seconds=spec.get("timeout_seconds"),
        log=context.log,
    )
# END resource_gate step hold


class SparkSubmitAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run `spark-submit` (application, class, master, deploy mode, conf, packages, jars, py files, args) as a
    Dagster asset; a non-zero exit fails it.

    ```yaml
    type: dagster_community_components.SparkSubmitAssetComponent
    attributes:
      asset_name: daily_sessions_spark
      application: /opt/jobs/sessions.py
      master: yarn
      deploy_mode: cluster
      conf:
        spark.executor.memory: 4g
      packages: [org.apache.spark:spark-avro_2.12:3.5.1]
      application_args: ["--date", "2026-12-12"]
    ```
    """

    asset_name: str = Field(description="Dagster asset key for the Spark application run.")
    application: str = Field(description="Application to submit: a .py file, a .jar, or an hdfs:// / s3a:// / gs:// URL to one.")
    class_name: Optional[str] = Field(default=None, description="--class: main class of a Java/Scala application.")
    master: Optional[str] = Field(default=None, description="--master URL: yarn, spark://host:7077, k8s://https://host:443, local[*].")
    master_env_var: Optional[str] = Field(default=None, description="Env var holding the master URL (used when master is unset).", json_schema_extra={"ui:widget": "env_var"})
    deploy_mode: Optional[str] = Field(default=None, description="--deploy-mode: 'client' or 'cluster'.")
    name: Optional[str] = Field(default=None, description="--name: Spark application name (default: Spark's own).")
    conf: Optional[Dict[str, str]] = Field(default=None, description="Spark configuration; each entry becomes --conf key=value.")
    packages: Optional[List[str]] = Field(default=None, description="--packages: Maven coordinates (groupId:artifactId:version).")
    exclude_packages: Optional[List[str]] = Field(default=None, description="--exclude-packages: groupId:artifactId entries to exclude while resolving packages.")
    repositories: Optional[List[str]] = Field(default=None, description="--repositories: extra Maven repository URLs.")
    jars: Optional[List[str]] = Field(default=None, description="--jars: jars for the driver and executor classpaths.")
    py_files: Optional[List[str]] = Field(default=None, description="--py-files: .py/.zip/.egg files for the PYTHONPATH.")
    files: Optional[List[str]] = Field(default=None, description="--files: files placed in each executor's working directory.")
    archives: Optional[List[str]] = Field(default=None, description="--archives: archives extracted into each executor's working directory.")
    driver_memory: Optional[str] = Field(default=None, description="--driver-memory, e.g. '2g'.")
    executor_memory: Optional[str] = Field(default=None, description="--executor-memory, e.g. '4g'.")
    driver_cores: Optional[int] = Field(default=None, description="--driver-cores (cluster deploy mode).")
    executor_cores: Optional[int] = Field(default=None, description="--executor-cores.")
    num_executors: Optional[int] = Field(default=None, description="--num-executors (YARN, Kubernetes).")
    total_executor_cores: Optional[int] = Field(default=None, description="--total-executor-cores (standalone, Mesos).")
    queue: Optional[str] = Field(default=None, description="--queue: YARN queue.")
    driver_class_path: Optional[str] = Field(default=None, description="--driver-class-path.")
    properties_file: Optional[str] = Field(default=None, description="--properties-file: a Spark properties file (default conf/spark-defaults.conf).")
    principal: Optional[str] = Field(default=None, description="--principal: Kerberos principal (with keytab).")
    keytab: Optional[str] = Field(default=None, description="--keytab: path to the Kerberos keytab for principal.")
    proxy_user: Optional[str] = Field(default=None, description="--proxy-user: user to impersonate (not combinable with principal/keytab).")
    verbose: bool = Field(default=False, description="Add --verbose.")
    application_args: Optional[List[str]] = Field(default=None, description="Arguments passed to the application after its path.")
    extra_args: Optional[List[str]] = Field(default=None, description="Extra spark-submit options placed before the application, as-is.")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra environment variables for spark-submit (e.g. HADOOP_CONF_DIR, PYSPARK_PYTHON, JAVA_HOME).")
    spark_home: Optional[str] = Field(default=None, description="SPARK_HOME; when set (and spark_submit_binary is the default), $SPARK_HOME/bin/spark-submit is run and SPARK_HOME is exported.")
    spark_submit_binary: str = Field(default="spark-submit", description="spark-submit executable (name on PATH or full path).")
    working_dir: Optional[str] = Field(default=None, description="Working directory for spark-submit (default: the code location's).")
    success_exit_codes: Optional[List[int]] = Field(default=None, description="Exit codes treated as success besides 0.")
    log_tail_lines: int = Field(default=200, description="How many trailing output lines to keep in the spark_log_tail metadata.")
    dry_run: bool = Field(default=False, description="Log and record the spark-submit command (and pre_commands / post_commands) without running anything. A master_env_var that is unset does not fail a dry run: the command is rendered without --master and metadata `master_unresolved` names the env var.")

    group_name: str = Field(default="spark", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this Spark job waits for.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['spark']).")

    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into application, application_args, "
            "conf values, env values, name and extra_args when the run starts: {partition_key}, "
            "{partition_date}, {partition_start}, {partition_end}, {partition_<dimension>}, {ds}, "
            "{ds_nodash}, {ts}, {ts_nodash}, {logical_date}, {data_interval_start}, "
            "{data_interval_end}, {prev_ds}, {next_ds}, {prev_ds_nodash}, {next_ds_nodash}, {run_id}; a "
            "date/time name also takes a strftime format, e.g. {ts:%H} or {logical_date:%Y/%m/%d}. "
            "Write `{ds}`, not `{{ ds }}` (double braces are rendered by Dagster when the YAML loads, "
            "not at run time). Only these names are replaced; `${VAR}` is left alone. An unpartitioned "
            "run's ds is its schedule tick (else now, UTC) and it has no {partition_*} values (using "
            "one fails the run). Default False: everything is passed exactly as written."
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
    resource_gate: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Hold units of named counters and shared/exclusive locks of a resource_gate_resource while this "
            "step runs (several units, several resources, shared vs exclusive -- what `pool` can't express). "
            "{resource_key: resource_gate (default), counters: {db_connections: 3}, locks: {gl_ledger: "
            "exclusive | shared}, timeout_seconds: 3600 (unset waits forever)}. The step waits until everything "
            "is free, then holds it all; a dry run or a closed run window takes nothing. Default: none."
        ),
    )

    @model_validator(mode="after")
    def _validate_resource_gate_field(self):
        _validate_resource_gate(self.resource_gate, type(self).__name__)
        return self

    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")
    timeout_seconds: Optional[float] = Field(default=None, description="Kill spark-submit and fail the asset after this many seconds.")
    pre_commands: Optional[List[str]] = Field(
        default=None,
        description=(
            "Shell commands run in order before spark-submit (Control-M / Hadoop PreCommands, e.g. "
            "`hdfs dfs -rm -r -f /out/{ds}`), each through the system shell (/bin/sh -c; cmd on "
            "Windows) with the same env and working_dir as spark-submit. A nonzero exit fails the "
            "asset and spark-submit is not run. Templated like application_args with template_vars. "
            "Logged, not run, under dry_run."
        ),
    )
    post_commands: Optional[List[str]] = Field(
        default=None,
        description=(
            "Shell commands run in order after spark-submit succeeded (Hadoop PostCommands); not run "
            "when spark-submit fails or times out. A nonzero exit fails the asset. Same shell, env, "
            "working_dir and templating as pre_commands."
        ),
    )
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    on_window_closed: Literal["skip_downstream", "continue"] = Field(
        default="skip_downstream",
        description=(
            "What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does "
            "to the assets after this one. 'skip_downstream' (default): the "
            "asset is not materialized, so Dagster skips every asset that depends on it in the same "
            "run. 'continue': no work is done, but the asset still materializes (an empty result, metadata "
            "`skipped: true`, `skip_reason: window_closed`), so the assets after it run -- RunMyJobs "
            "semantics, where a step whose window is closed is passed over and the chain goes on."
        ),
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "running or failing -- the command does not run, and real downstream dependents "
            "skip too (not fail). Checked once per materialization, before dry_run or the "
            "command itself. A malformed spec fails open (never blocks). Unset (default): "
            "always runs."
        ),
    )
    run_window_exclude_dates: Optional[List[str]] = Field(
        default=None,
        description=(
            "Dates excluded from run_window even if the time-of-day/day-of-week otherwise "
            "matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a "
            "named recurring rule -- 'last_business_day', 'first_business_day', 'month_end', "
            "'month_start', 'weekend', 'business_day', 'holiday', a weekday 'mon'..'sun', or "
            "'day_of_month:N' (1..31, or -1..-31 from the month end; -1 = last day) -- "
            "re-evaluated every run against the current month/week. Matched against "
            "run_window's own timezone; wins over run_window_only_on. Ignored if run_window and "
            "run_window_only_on are both unset."
        ),
    )
    run_window_only_on: Optional[List[str]] = Field(
        default=None,
        description=(
            "Calendar days the asset may run on at all: the date (in run_window's timezone) "
            "must match at least one entry, else the run skips (not fails). Same vocabulary as "
            "run_window_exclude_dates: 'month_start', 'month_end', 'first_business_day', "
            "'last_business_day', 'business_day', 'weekend', 'holiday', 'mon'..'sun', "
            "'day_of_month:N', or a literal ISO date (only that date). Checked first, then "
            "run_window_exclude_dates (exclude wins), then run_window's days/hours. With "
            "run_window unset, this alone implies run_window '00:00-24:00 UTC' (the whole day, "
            "dates judged in UTC) -- set run_window (e.g. '00:00-24:00 Europe/Berlin') to judge "
            "dates in another timezone. E.g. ['last_business_day'] for a month-end close job."
        ),
    )
    run_window_holidays: Optional[List[str]] = Field(
        default=None,
        description=(
            "Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with "
            "run_window_holiday_calendar's dates they make 'business_day', "
            "'first_business_day' and 'last_business_day' skip holidays, and are what the "
            "'holiday' rule matches. Unset (and no calendar) -> business day = Mon-Fri, as "
            "before. Ignored if run_window and run_window_only_on are both unset."
        ),
    )
    run_window_holiday_calendar: Optional[str] = Field(
        default=None,
        description=(
            "Public-holiday calendar by name, from the optional `holidays` package (pip install "
            "holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', "
            "'GB-ENG') or a financial market ('NYSE'). Its dates are added to "
            "run_window_holidays. Checked when the component loads (clear error if the package "
            "is missing or the code is unknown); if it fails at run time, only "
            "run_window_holidays is used."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(
            data,
            lists=("deps", "owners", "kinds", "packages", "exclude_packages", "repositories", "jars", "py_files", "files", "archives"),
            tags=("asset_tags",),
            strs=("conf", "env"),
        )
        if isinstance(data, dict):  # YAML numbers in argument lists ("--days", 7) become strings
            for k in ("application_args", "extra_args"):
                if isinstance(data.get(k), (list, tuple)):
                    data[k] = [str(x).lower() if isinstance(x, bool) else str(x) for x in data[k]]
        return data

    @model_validator(mode="after")
    def _validate(self):
        if self.deploy_mode is not None and self.deploy_mode not in ("client", "cluster"):
            raise ValueError(f"SparkSubmitAssetComponent: deploy_mode must be 'client' or 'cluster', got {self.deploy_mode!r}.")
        if self.proxy_user and (self.principal or self.keytab):
            raise ValueError("SparkSubmitAssetComponent: proxy_user cannot be combined with principal/keytab (spark-submit does not support it).")
        if bool(self.principal) != bool(self.keytab):
            raise ValueError("SparkSubmitAssetComponent: set principal and keytab together.")
        if self.log_tail_lines < 0:
            raise ValueError("SparkSubmitAssetComponent: log_tail_lines must be >= 0.")
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Spark Submit", editable=True)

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
        _has_run_window = bool(component.run_window or component.run_window_only_on)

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
            description=component.description or f"spark-submit {component.application}",
            group_name=component.group_name,
            deps=deps_keys + ([_depends_on_past_dep(dg.AssetKey.from_user_string(component.asset_name), partitions_def)] if component.depends_on_past else []),
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"spark"},
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys={_resource_gate_key(component.resource_gate)} if (component.resource_gate and not component.dry_run) else None,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            freshness_policy=(
                _freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron)
                if component.freshness_max_lag_minutes is not None else None
            ),
            # Only with a window configured: lets on_window_closed='skip_downstream' skip (no
            # materialization, downstream skips). Unset -> required output, as before.
            output_required=not _has_run_window,
        )
        def _spark_submit(context: dg.AssetExecutionContext):
            gate_spec = component.resource_gate
            if not gate_spec or component.dry_run or _run_window_closed(
                _gate_time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                yield from _spark_submit_body(context)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _spark_submit_body(context)

        def _spark_submit_body(context: dg.AssetExecutionContext):
            if _run_window_closed(
                time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={component.run_window!r} run_window_only_on={component.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                if component.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no spark-submit run, so downstream assets run.")
                    yield dg.MaterializeResult(metadata=_window_closed_metadata(component.run_window, component.run_window_only_on))
                return  # skip_downstream: no output -> not materialized, downstream skips
            yield _spark_submit_run(context)

        def _spark_submit_run(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if component.depends_on_past:
                _check_previous_partition(context, dg.AssetKey.from_user_string(component.asset_name), partitions_def)
            run = component
            if component.template_vars:
                tokens = _run_template_vars(context)
                context.log.info(f"template_vars: {tokens}")
                run = component.model_copy(update={
                    f: _render_run_template(getattr(component, f), tokens)
                    for f in ("application", "application_args", "conf", "env", "name", "extra_args", "pre_commands", "post_commands")
                })
            master = component.master
            master_unresolved = None
            if master is None and component.master_env_var:
                master = os.environ.get(component.master_env_var)
                if not master:
                    if not component.dry_run:
                        raise dg.Failure(description=f"Env var {component.master_env_var!r} (master_env_var) is not set.")
                    master_unresolved = component.master_env_var
                    master = None
            cmd = _build_spark_submit_command(run, master)
            shown = _redact(cmd)
            metadata: Dict[str, Any] = {
                "spark_submit_command": dg.MetadataValue.text(shown),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            if master:
                metadata["master"] = dg.MetadataValue.text(master)
            if run.pre_commands:
                metadata["pre_commands"] = dg.MetadataValue.json(list(run.pre_commands))
            if run.post_commands:
                metadata["post_commands"] = dg.MetadataValue.json(list(run.post_commands))
            if component.dry_run:
                if master_unresolved:
                    metadata["master_unresolved"] = dg.MetadataValue.text(master_unresolved)
                    context.log.warning(
                        f"[dry_run] master_env_var {master_unresolved!r} is not set: rendering without --master "
                        "(a real run fails until it is set)."
                    )
                for c in run.pre_commands or []:
                    context.log.info(f"[dry_run] pre_command: $ {c}")
                context.log.info(f"[dry_run] would run: {shown}")
                for c in run.post_commands or []:
                    context.log.info(f"[dry_run] post_command: $ {c}")
                return dg.MaterializeResult(metadata=metadata)

            env = {**os.environ, **{k: str(v) for k, v in (run.env or {}).items()}}
            if component.spark_home:
                env.setdefault("SPARK_HOME", component.spark_home)

            def _shell_commands(commands, label):
                for c in commands or []:
                    context.log.info(f"[{label}] $ {c}")
                    res = _run_subprocess(c, component.working_dir, env, component.timeout_seconds, context.log, shell=True)
                    if res["timed_out"] or res["exit_code"] != 0:
                        what = f"timed out after {component.timeout_seconds}s" if res["timed_out"] else f"exited with code {res['exit_code']}"
                        metadata[f"{label}_failed"] = dg.MetadataValue.text(c)
                        tail = "\n".join(res["lines"][-component.log_tail_lines:]) if component.log_tail_lines else ""
                        if tail:
                            metadata[f"{label}_log_tail"] = dg.MetadataValue.text(tail)
                        raise dg.Failure(description=f"{label} {c!r} {what}.", metadata=metadata)

            _shell_commands(run.pre_commands, "pre_command")
            context.log.info(f"$ {shown}")
            started = time.time()
            outcome = _run_subprocess(cmd, component.working_dir, env, component.timeout_seconds, context.log)
            metadata["exit_code"] = dg.MetadataValue.int(int(outcome["exit_code"] if outcome["exit_code"] is not None else -1))
            metadata["duration_seconds"] = dg.MetadataValue.float(round(time.time() - started, 3))
            tail = "\n".join(outcome["lines"][-component.log_tail_lines:]) if component.log_tail_lines else ""
            if tail:
                metadata["spark_log_tail"] = dg.MetadataValue.text(tail)
            if outcome["timed_out"]:
                raise dg.Failure(description=f"spark-submit timed out after {component.timeout_seconds}s and was killed.", metadata=metadata)
            if outcome["exit_code"] not in ({0} | set(component.success_exit_codes or [])):
                raise dg.Failure(description=f"spark-submit exited with code {outcome['exit_code']}.", metadata=metadata)
            _shell_commands(run.post_commands, "post_command")
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_spark_submit])
