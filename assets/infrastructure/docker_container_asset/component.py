"""DockerContainerAssetComponent.

Wraps `dagster-docker` to run a container per materialization, wait for completion, and stream logs into the Dagster run log. Lighter-weight than k8s for local-dev or single-host pipelines.
"""
import json
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field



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


def _parse_docker_env_vars(env_var_list):
    """Mirror dagster._core.utils.parse_env_var's KEY=value / bare-KEY-from-launcher-env semantics,
    used only by the direct-client path below (the delegate path already gets this from
    dagster_docker itself)."""
    import os
    out = {}
    for item in env_var_list or []:
        if "=" in item:
            k, v = item.split("=", 1)
            out[k] = v
        else:
            out[item] = os.environ.get(item, "")
    return out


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


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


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


class DockerContainerAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Docker container as a Dagster asset via dagster-docker.

    By default this delegates entirely to `dagster_docker.execute_docker_container` (the
    battle-tested, officially-maintained path). Setting `container_name`, `docker_base_url`,
    any `tls_*` field, or `retrieve_output` switches to a "direct" code path that creates and
    drives the container itself -- `execute_docker_container`'s public API has no hook for a
    custom container name or a non-default/TLS daemon connection (confirmed by reading its real
    implementation: the container name is always derived internally via a hash of the run id and
    op name, and its Docker client is always `docker.client.from_env()`), and `retrieve_output`
    needs a container handle after the run to fetch logs, which the delegate path never exposes.
    `force_pull`/`auto_remove`/`mounts`/`ports` work in EITHER path without needing the switch --
    none of them collide with what the delegate path already passes internally.
    """

    asset_name: str = Field(description="Dagster asset name.")
    image: str = Field(description="Docker image.")
    entrypoint: Optional[List[str]] = Field(default=None, description="Override the container ENTRYPOINT (separate from command/CMD).")
    command: Optional[List[str]] = Field(default=None, description="Container command (CMD).")
    env_vars: Optional[Dict[str, str]] = Field(default=None, description="Env vars.")
    network: Optional[str] = Field(default=None, description="Docker network name.")
    registry: Optional[Dict[str, str]] = Field(
        default=None,
        description="Credentials for a non-public Docker registry to pull `image` from. Keys: 'url', 'username', 'password' (dagster-docker's execute_docker_container 'registry' param).",
    )
    container_kwargs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Raw key-value pairs passed straight through to the Docker Python SDK's containers.create() (https://docker-py.readthedocs.io/en/stable/containers.html) -- e.g. volumes, labels, working_dir, user, mem_limit. Not simplified into dedicated fields since the available options vary too much. Do NOT put 'name' here -- dagster-docker's own execute_docker_container always passes its own 'name=' first, so a 'name' key here raises 'got multiple values for keyword argument'; use container_name instead.",
    )
    container_name: Optional[str] = Field(
        default=None,
        description="A fixed container name, instead of dagster-docker's auto-derived hash(run_id + op_name). Not possible via container_kwargs (see its description) -- setting this switches to this component's own direct container-creation path instead of delegating to execute_docker_container.",
    )
    force_pull: bool = Field(
        default=False,
        description="Pull `image` unconditionally before creating the container, even if a (possibly stale) copy is already cached locally. The delegate path only pulls on a cache MISS (docker.errors.ImageNotFound); this explicitly re-pulls every run.",
    )
    auto_remove: bool = Field(
        default=False,
        description="Remove the container automatically once it exits (the real Docker auto_remove flag), instead of leaving a stopped container behind for later inspection.",
    )
    mounts: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Docker volume/bind mounts, as a list of docker.types.Mount constructor kwargs, e.g. [{target: '/data', source: 'my-vol', type: 'volume'}] or [{target: '/host-dir', source: '/local/path', type: 'bind', read_only: true}].",
    )
    ports: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Container->host port publishing, as the real Docker SDK 'ports' dict, e.g. {'8080/tcp': 8080}. Incompatible with network_mode='host' and, per the Docker SDK, with the single `network` field already set here when publishing requires default bridge networking -- test your specific combination.",
    )
    template_vars: bool = Field(
        default=False,
        description='Fill in run-time values written as `{name}` in entrypoint, command, env_vars, mounts and container_kwargs: {partition_key}, {partition_date}, {partition_start}, {partition_end}, {ds}, {ds_nodash}, {ts}, {data_interval_start}, {data_interval_end}, {run_id}. A date also takes a format or an offset: {ts:%H}, {ds:-1d}. Write `{ds}`, not `{{ ds }}`: double braces are filled in when the project loads, not when it runs. Off: only the {partition_...} values are filled in, on a partitioned run.',
    )
    pool: Optional[str] = Field(
        default=None,
        description='Dagster concurrency pool to take a slot from. The number of slots is set on the deployment, not here.',
    )
    timeout_seconds: Optional[int] = Field(
        default=None, gt=0,
        description="Stop the container and fail the step when it runs longer than this many seconds. Empty: no limit.",
    )
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Run the container again when it fails, up to this many times.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between tries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed", description="How the wait between tries grows: 'fixed' (default), 'linear' or 'exponential'.")
    docker_base_url: Optional[str] = Field(
        default=None,
        description="Connect to a non-default Docker daemon (e.g. 'tcp://remote-host:2376') instead of the local daemon resolved by DOCKER_HOST/the default socket. Setting this switches to this component's own direct container-creation path, since dagster_docker.execute_docker_container always uses docker.client.from_env() with no override hook.",
    )
    tls_ca_cert_path: Optional[str] = Field(default=None, description="Path to a CA cert file, for connecting to a TLS-secured Docker daemon (usually set together with docker_base_url). Setting this switches to the direct path.")
    tls_client_cert_path: Optional[str] = Field(default=None, description="Path to a client cert file for TLS client auth. Requires tls_client_key_path too.")
    tls_client_key_path: Optional[str] = Field(default=None, description="Path to a client key file for TLS client auth. Requires tls_client_cert_path too.")
    tls_verify: bool = Field(default=True, description="Verify the Docker daemon's TLS certificate. Only meaningful when docker_base_url/tls_ca_cert_path/tls_client_cert_path are set.")
    retrieve_output: bool = Field(
        default=False,
        description="Capture the container's combined stdout/stderr and attach it as asset metadata ('container_output', truncated to the last 4000 characters), and its last line as 'return_value', read as JSON when it is JSON: the step's value in a task_graph_job (Airflow's XCom). The delegate path only prints container output to the run log, with no way to also hand it back to the caller as a value -- enabling this switches to this component's own direct container-creation path, which keeps a handle to the container after it exits.",
    )
    group_name: str = Field(default="docker", description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description. Defaults to 'Docker container: {image}' when unset.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in entrypoint, command, env_vars and mounts.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'entrypoint', 'command', 'owners'), csv=('partition_values',), tags=('registry', 'asset_tags'), strs=('env_vars',))

    @model_validator(mode="after")
    def _validate_tls_pair(self):
        if self.tls_client_cert_path and not self.tls_client_key_path:
            raise ValueError("tls_client_key_path is required when tls_client_cert_path is set.")
        if self.tls_client_key_path and not self.tls_client_cert_path:
            raise ValueError("tls_client_cert_path is required when tls_client_key_path is set.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Docker Container Asset', editable=True)

    def _needs_direct_client(self) -> bool:
        return bool(
            self.container_name or self.docker_base_url or self.tls_ca_cert_path
            or self.tls_client_cert_path or self.retrieve_output or self.timeout_seconds
        )

    def _make_docker_client(self):
        import docker

        if self.docker_base_url or self.tls_ca_cert_path or self.tls_client_cert_path:
            tls_config = None
            if self.tls_ca_cert_path or self.tls_client_cert_path:
                client_cert = (self.tls_client_cert_path, self.tls_client_key_path) if self.tls_client_cert_path else None
                tls_config = docker.tls.TLSConfig(client_cert=client_cert, ca_cert=self.tls_ca_cert_path, verify=self.tls_verify)
            kwargs: Dict[str, Any] = {}
            if self.docker_base_url:
                kwargs["base_url"] = self.docker_base_url
            if tls_config is not None:
                kwargs["tls"] = tls_config
            return docker.DockerClient(**kwargs)
        return docker.from_env()

    def _execute_direct(self, image, entrypoint, cmd, env_var_list, network_list, registry, container_kwargs, mounts=None):
        import docker
        import docker.errors
        from docker.types import Mount

        client = self._make_docker_client()
        if registry:
            client.login(registry=registry["url"], username=registry["username"], password=registry["password"])

        merged_kwargs = dict(container_kwargs or {})
        if self.mounts:
            merged_kwargs["mounts"] = [Mount(**m) for m in (mounts or self.mounts)]
        if self.ports:
            merged_kwargs["ports"] = self.ports
        if self.auto_remove:
            merged_kwargs["auto_remove"] = True

        create_kwargs: Dict[str, Any] = dict(
            name=self.container_name,
            detach=True,
            network=network_list[0] if network_list else None,
            entrypoint=entrypoint,
            command=cmd,
            environment=_parse_docker_env_vars(env_var_list),
            **merged_kwargs,
        )

        if self.force_pull:
            client.images.pull(image)
        try:
            container = client.containers.create(image, **create_kwargs)
        except docker.errors.ImageNotFound:
            client.images.pull(image)
            container = client.containers.create(image, **create_kwargs)

        if network_list and len(network_list) > 1:
            for network_name in network_list[1:]:
                client.networks.get(network_name).connect(container)

        container.start()
        import threading

        stopped = threading.Event()

        def _stop():
            stopped.set()
            container.kill()

        timer = threading.Timer(self.timeout_seconds, _stop) if self.timeout_seconds else None
        if timer:
            timer.daemon = True
            timer.start()
        try:
            return self._follow(container, stopped)
        finally:
            if timer:
                timer.cancel()

    def _follow(self, container, stopped):
        """Show the container's log until it ends; raises when it failed or was stopped for running too long."""
        collected = [] if self.retrieve_output else None
        for line in container.logs(stdout=True, stderr=True, stream=True, follow=True):
            text = line.decode("utf-8", errors="replace") if isinstance(line, (bytes, bytearray)) else str(line)
            print(text, end="")  # noqa: T201
            if collected is not None:
                collected.append(text)

        too_long = f"Docker container was stopped after {self.timeout_seconds} seconds (timeout_seconds)"
        try:
            exit_status = container.wait()["StatusCode"]
        except Exception:
            if stopped.is_set():  # with auto_remove a stopped container is gone at once
                raise Exception(too_long) from None
            raise
        if stopped.is_set():
            raise Exception(too_long)
        if exit_status != 0:
            raise Exception(f"Docker container returned exit code {exit_status}")
        return exit_status, ("".join(collected) if collected is not None else None)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (self.deps or [])]
        image = self.image; entrypoint = self.entrypoint; cmd = self.command
        env_vars = self.env_vars; network = self.network
        registry = self.registry; container_kwargs = self.container_kwargs
        needs_direct = self._needs_direct_client()

        # execute_docker_container's env_vars is List[str] of "KEY=value" (DockerContainerContext
        # treats a bare "KEY" entry with no "=" as "read this var name from the LAUNCHER's own
        # environment"), NOT a dict -- passing a dict directly iterates its KEYS only, each one
        # a bare var name, which silently pulls from the launcher's environment instead of the
        # user-configured value. Same real bug class fixed in k8s_job_asset earlier this session.
        env_var_list = [f"{k}={v}" for k, v in env_vars.items()] if env_vars else None
        network_list = [network] if network else None
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            backoff = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                backoff=None if backoff == "fixed" else dg.Backoff[backoff.upper()])

        @dg.asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=dg.AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Docker container: {image}",
            owners=self.owners or None,
            tags=self.asset_tags or None,
            deps=deps_keys,
            pool=self.pool,
            retry_policy=retry_policy,
        )
        def _docker_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            metadata: Dict[str, Any] = {"image": dg.MetadataValue.text(image)}
            tokens = _partition_vars(context)
            run_entrypoint, run_cmd, run_mounts = _substitute_partition([entrypoint, cmd, self.mounts], tokens)
            run_env = _substitute_partition(list(env_var_list or []), tokens)
            run_kwargs = container_kwargs
            if self.template_vars:
                run_entrypoint, run_cmd, run_mounts, run_env, run_kwargs = _render_run_template(
                    [entrypoint, cmd, self.mounts, list(env_var_list or []), container_kwargs], _run_template_vars(context))
            run_env = run_env + [f"{k}={v}" for k, v in _partition_env(tokens).items()]

            if needs_direct:
                _exit_status, output = self._execute_direct(
                    image, run_entrypoint, run_cmd, run_env or None, network_list, registry, run_kwargs, run_mounts,
                )
                if output is not None:
                    metadata["container_output"] = dg.MetadataValue.text(output[-4000:])
                    last = next((line for line in reversed(output.splitlines()) if line.strip()), None)
                    if last is not None:
                        try:
                            found = json.loads(last)
                            metadata["return_value"] = dg.MetadataValue.json(found) if isinstance(found, (dict, list)) else found
                        except ValueError:
                            metadata["return_value"] = last
                return dg.MaterializeResult(metadata=metadata)

            from dagster_docker import execute_docker_container

            merged_kwargs = dict(run_kwargs or {})
            if self.mounts:
                from docker.types import Mount
                merged_kwargs["mounts"] = [Mount(**m) for m in run_mounts]
            if self.ports:
                merged_kwargs["ports"] = self.ports
            if self.auto_remove:
                merged_kwargs["auto_remove"] = True

            if self.force_pull:
                import docker
                docker.from_env().images.pull(image)

            execute_docker_container(
                context=context, image=image, entrypoint=run_entrypoint or None, command=run_cmd or None,
                env_vars=run_env or None, networks=network_list,
                registry=registry or None, container_kwargs=merged_kwargs or None,
            )
            return dg.MaterializeResult(metadata=metadata)
        return dg.Definitions(assets=[_docker_asset])
