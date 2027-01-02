"""HttpFileDownloadAssetComponent.

Download one URL over HTTP(S) and write the response body, byte for byte, to any fsspec path
(local, s3://, gs://, az:// / abfs://, sftp://, ...) as a Dagster asset -- ADF's Copy activity with an
HttpServer source and a binary sink, Airflow's `HttpToS3Operator` / `HttpToGCSOperator`. The response
is streamed in chunks, never held in memory whole. Method, headers, query parameters, body, timeout
and the server certificate check are fields; auth comes from an optional `http_resource`
(`HTTPResource`: basic / bearer / OAuth2 / Azure managed identity / client certificate / a raw
header), whose base_url also lets `url` be a relative path. `template_vars` puts run-time dates in
the URL, headers, body and destination; `dry_run` sends nothing and writes nothing.
"""
from typing import Any, Dict, List, Literal, Optional, Union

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


def _fsspec_storage_options(options: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Maps a bare top-level `region_name` (silently ignored by s3fs) into
    `client_kwargs.region_name`, without overwriting an explicit one. A no-op for other filesystems."""
    out = dict(options or {})
    region_name = out.pop("region_name", None)
    if region_name is not None:
        client_kwargs = dict(out.get("client_kwargs") or {})
        client_kwargs.setdefault("region_name", region_name)
        out["client_kwargs"] = client_kwargs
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


class HttpFileDownloadAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Download a URL and write the response bytes to an fsspec path, as a Dagster asset."""

    asset_name: str = Field(description="Dagster asset key.")
    url: str = Field(
        description="The URL to download, e.g. 'https://data.example.com/exports/covid.csv'. With resource_key set, a relative path (e.g. '/exports/covid.csv') is joined to the http_resource's base_url.",
    )
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"] = Field(default="GET", description="HTTP method.")
    headers: Optional[Dict[str, str]] = Field(default=None, description="Extra request headers (non-secret; secrets belong on the http_resource's auth fields).")
    query_params: Optional[Dict[str, Any]] = Field(default=None, description="Query-string parameters added to the URL.")
    body: Optional[Union[str, Dict[str, Any], List[Any]]] = Field(
        default=None,
        description="Request body: a mapping or list is sent as JSON (Content-Type: application/json); a string is sent as-is (set Content-Type in headers). Unset: no body.",
    )
    timeout_seconds: float = Field(default=60, description="Seconds to wait for the server to connect and for each read of the response (requests' timeout). The whole download is not bounded by this; see max_duration_seconds.")
    max_duration_seconds: Optional[float] = Field(
        default=None,
        description="Fail the step if the whole download hasn't finished after this many seconds (a background-thread bound on the step's wait, as on object_store_copy_asset's timeout_seconds). Unset: no overall limit.",
    )
    verify_ssl: bool = Field(
        default=True,
        description="Check the server's TLS certificate (default true). false turns the check off -- ADF's enableServerCertificateValidation: false; only for a trusted server with a self-signed certificate.",
    )
    ca_bundle_path: Optional[str] = Field(
        default=None,
        description="verify_ssl true only: path to a PEM CA bundle to check the server certificate against (a private CA) instead of the default bundle.",
    )
    success_status_codes: Optional[List[int]] = Field(
        default=None,
        description="Status codes that count as success. Unset: any 2xx. Any other status fails the run and nothing is written.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Optional key of an http_resource (HTTPResource) whose session supplies auth (basic / bearer / OAuth2 / Azure managed identity / client certificate / raw header) and whose base_url resolves a relative `url`. Unset: a plain request with only `headers`.",
    )

    dest_url: str = Field(description="Where the response bytes are written: any fsspec URL or local path, e.g. 's3://landing/covid/{ds}/cases.csv' or '/data/in/cases.csv'. Parent directories are created on a local filesystem.")
    dest_storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Non-secret fsspec storage_options for dest_url (endpoint_url, client_kwargs, ...). A bare region_name is mapped into client_kwargs.region_name.",
    )
    dest_storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="Destination credentials without putting them in YAML: maps a storage_option key to the NAME of the env var holding its value, e.g. {'key': 'AWS_ACCESS_KEY_ID', 'secret': 'AWS_SECRET_ACCESS_KEY'} (same as object_store_copy_asset's). Read at run time; merged over dest_storage_options.",
    )
    overwrite: bool = Field(default=True, description="If false, fail (before any request is sent) when a file already exists at dest_url.")
    chunk_size_bytes: int = Field(default=1024 * 1024, description="Streaming chunk size (default 1 MiB).")
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` (shell_command_asset's names: {ds}, {ds_nodash}, "
            "{ts}, {logical_date}, {data_interval_start}, {data_interval_end}, {prev_ds}, {next_ds}, {partition_key}, "
            "{partition_date}, {run_id}, ... and {name:strftime}) into url, headers values, query_params values, a "
            "string or JSON body and dest_url. Default False: used as written."
        ),
    )
    dry_run: bool = Field(default=False, description="Log the request and destination and materialize with dry_run: true -- no request is sent, no auth resource is used, nothing is written.")

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in url, dest_url, headers, query_params and body.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Default ['http'].")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The slot count is configured at the deployment level, not here.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags', 'dest_storage_options_env_vars'), strs=('headers',))

    @model_validator(mode="after")
    def _validate(self):
        if not self.resource_key and not self.url.startswith(("http://", "https://")) and not self.template_vars:
            raise ValueError("HttpFileDownloadAssetComponent: url must be an absolute http(s):// URL unless resource_key names an http_resource with a base_url.")
        if self.chunk_size_bytes <= 0:
            raise ValueError("HttpFileDownloadAssetComponent: chunk_size_bytes must be > 0.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="HTTP File Download Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        @dg.asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"Download {component.url} -> {component.dest_url}",
            group_name=component.group_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (component.deps or [])],
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=set(component.kinds or ["http"]),
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys={component.resource_key} if (component.resource_key and not component.dry_run) else set(),
        )
        def _http_file_download(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = component.model_copy(update=_substitute_partition(
                {f: getattr(component, f) for f in ('url', 'dest_url', 'headers', 'query_params', 'body')}, _partition_vars(context)))
            req = _render(run_config, context) if run_config.template_vars else _plain(run_config)
            if run_config.dry_run:
                context.log.info(f"[dry_run] would {run_config.method} {req['url']} -> {req['dest_url']} -- nothing sent or written.")
                return dg.MaterializeResult(metadata={
                    "url": dg.MetadataValue.text(req["url"]),
                    "method": dg.MetadataValue.text(run_config.method),
                    "destination": dg.MetadataValue.text(req["dest_url"]),
                    "dry_run": dg.MetadataValue.bool(True),
                })
            resource = getattr(context.resources, run_config.resource_key) if run_config.resource_key else None
            return _run_with_timeout(_download, run_config.max_duration_seconds, run_config, req, resource, context)

        return dg.Definitions(assets=[_http_file_download])


def _plain(component) -> Dict[str, Any]:
    return {"url": component.url, "headers": dict(component.headers or {}), "query_params": component.query_params,
            "body": component.body, "dest_url": component.dest_url}


def _render(component, context) -> Dict[str, Any]:
    return _render_run_template(_plain(component), _run_template_vars(context))


def _dest_storage_options(component) -> Dict[str, Any]:
    import os

    options = dict(component.dest_storage_options or {})
    for key, env_var in (component.dest_storage_options_env_vars or {}).items():
        value = os.environ.get(env_var)
        if value is None:
            raise dg.Failure(description=f"HttpFileDownloadAssetComponent: dest_storage_options_env_vars[{key!r}] names env var {env_var!r}, which is not set.")
        options[key] = value
    return _fsspec_storage_options(options)


def _download(component, req: Dict[str, Any], resource, context) -> "dg.MaterializeResult":
    import posixpath

    import fsspec
    import requests

    dst_fs, dst_path = fsspec.core.url_to_fs(req["dest_url"], **_dest_storage_options(component))
    if not component.overwrite and dst_fs.exists(dst_path):
        raise dg.Failure(description=f"HttpFileDownloadAssetComponent: overwrite=false and a file already exists at {req['dest_url']!r}.")

    if resource is not None:
        session = resource.get_session()
        url = resource._resolve_url(req["url"])
    else:
        session = requests.Session()
        url = req["url"]

    kwargs: Dict[str, Any] = {
        "headers": req["headers"] or None,
        "params": req["query_params"] or None,
        "timeout": component.timeout_seconds,
        "stream": True,
        "verify": (component.ca_bundle_path or True) if component.verify_ssl else False,
    }
    body = req["body"]
    if isinstance(body, (dict, list)):
        kwargs["json"] = body
    elif body is not None:
        kwargs["data"] = body.encode("utf-8")

    context.log.info(f"{component.method} {url}")
    try:
        response = session.request(component.method, url, **kwargs)
    except requests.RequestException as exc:
        raise dg.Failure(description=f"HttpFileDownloadAssetComponent: {component.method} {url} failed: {type(exc).__name__}: {exc}") from exc
    with response:
        ok = (response.status_code in component.success_status_codes) if component.success_status_codes else (200 <= response.status_code < 300)
        if not ok:
            preview = response.text[:500] if component.method != "HEAD" else ""
            raise dg.Failure(
                description=f"HttpFileDownloadAssetComponent: {component.method} {url} returned HTTP {response.status_code}; nothing written. {preview}",
                metadata={"status_code": dg.MetadataValue.int(response.status_code)},
            )
        parent = posixpath.dirname(dst_path)
        if parent:
            try:
                dst_fs.makedirs(parent, exist_ok=True)
            except NotImplementedError:
                pass
        total = 0
        with dst_fs.open(dst_path, "wb") as fh:
            for chunk in response.iter_content(chunk_size=component.chunk_size_bytes):
                if chunk:
                    fh.write(chunk)
                    total += len(chunk)
        content_type = response.headers.get("Content-Type", "")
        status = response.status_code
    context.log.info(f"Wrote {total} bytes to {req['dest_url']}")
    metadata = {
        "url": dg.MetadataValue.url(url) if url.startswith(("http://", "https://")) else dg.MetadataValue.text(url),
        "method": dg.MetadataValue.text(component.method),
        "status_code": dg.MetadataValue.int(status),
        "destination": dg.MetadataValue.text(req["dest_url"]),
        "bytes_written": dg.MetadataValue.int(total),
        "dry_run": dg.MetadataValue.bool(False),
    }
    if content_type:
        metadata["content_type"] = dg.MetadataValue.text(content_type)
    return dg.MaterializeResult(metadata=metadata)
