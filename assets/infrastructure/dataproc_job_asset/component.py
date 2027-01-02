"""DataprocJobAssetComponent.

Run one Google Cloud Dataproc job as a Dagster asset -- the Airflow `DataprocSubmitJobOperator` (PySpark, Spark,
Spark SQL, Hive or Pig job on a cluster) and `DataprocCreateBatchOperator` (Dataproc Serverless batch) equivalents.

The Google calls go through the `DataprocResource` registered by `resources/dataproc_resource` (looked up by
`resource_key`), so credentials live in one place:
  - `mode: cluster` submits to an existing `cluster_name` and polls the job to a terminal state
    (`submit_job_and_wait`); with `ephemeral_cluster: true` it creates the cluster first and always deletes it
    afterwards (`run_on_ephemeral_cluster`), the create / submit / delete-with-all_done Airflow pattern.
  - `mode: serverless` creates a Dataproc Serverless batch and waits for it (`create_batch_and_wait`).
A failed, cancelled or timed-out job fails the asset. Job id, state, driver output URI and a console link are
recorded as metadata. `dry_run` records the job request without calling Google.
"""
import re
from typing import Any, Dict, List, Optional, Union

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


_TEMPLATED_FIELDS = (
    "args", "query_list", "script_variables", "properties", "labels",
    "main_python_file_uri", "main_jar_file_uri", "query_file_uri",
)
_CLUSTER_JOB_TYPES = ("pyspark", "spark", "spark_sql", "hive", "pig")
_SERVERLESS_JOB_TYPES = ("pyspark", "spark", "spark_sql")


def _deep_merge(base: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge overrides onto base (dicts merge, anything else is replaced)."""
    merged = dict(base)
    for key, value in overrides.items():
        if isinstance(merged.get(key), dict) and isinstance(value, dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def _resource_id(prefix: str, run_id: str) -> str:
    """A Dataproc batch / cluster id: lowercase letters, digits and hyphens, starting with a letter, <= 50 chars,
    ending in the first 8 characters of the run id so each run gets its own."""
    base = re.sub(r"[^a-z0-9-]+", "-", prefix.lower()).strip("-") or "dagster"
    if not base[0].isalpha():
        base = "d-" + base
    return f"{base[:40].rstrip('-')}-{run_id[:8].lower()}"


def build_job_config(component) -> Dict[str, Any]:
    """The job_config dict DataprocResource.submit_job_and_wait takes for component.job_type."""
    cfg: Dict[str, Any] = {}
    for key in ("main_python_file_uri", "main_jar_file_uri", "main_class", "query_file_uri"):
        value = getattr(component, key)
        if value:
            cfg[key] = value
    for key in ("args", "python_file_uris", "jar_file_uris", "file_uris", "archive_uris", "query_list"):
        value = getattr(component, key)
        if value:
            cfg[key] = list(value)
    for key in ("properties", "labels", "script_variables"):
        value = getattr(component, key)
        if value:
            cfg[key] = dict(value)
    if component.continue_on_failure:
        cfg["continue_on_failure"] = True
    return cfg


def build_batch_config(component) -> Dict[str, Any]:
    """The google.cloud.dataproc_v1.Batch dict for a serverless batch, with batch_overrides deep-merged on top."""
    batch: Dict[str, Any] = {}
    if component.job_type == "pyspark":
        body: Dict[str, Any] = {"main_python_file_uri": component.main_python_file_uri}
        for key in ("args", "python_file_uris", "jar_file_uris", "file_uris", "archive_uris"):
            if getattr(component, key):
                body[key] = list(getattr(component, key))
        batch["pyspark_batch"] = body
    elif component.job_type == "spark":
        body = {"main_jar_file_uri": component.main_jar_file_uri} if component.main_jar_file_uri else {"main_class": component.main_class}
        for key in ("args", "jar_file_uris", "file_uris", "archive_uris"):
            if getattr(component, key):
                body[key] = list(getattr(component, key))
        batch["spark_batch"] = body
    else:  # spark_sql
        body = {"query_file_uri": component.query_file_uri}
        if component.script_variables:
            body["query_variables"] = dict(component.script_variables)
        if component.jar_file_uris:
            body["jar_file_uris"] = list(component.jar_file_uris)
        batch["spark_sql_batch"] = body
    runtime: Dict[str, Any] = {}
    if component.runtime_version:
        runtime["version"] = component.runtime_version
    if component.properties:
        runtime["properties"] = dict(component.properties)
    if runtime:
        batch["runtime_config"] = runtime
    if component.labels:
        batch["labels"] = dict(component.labels)
    if component.batch_overrides:
        batch = _deep_merge(batch, component.batch_overrides)
    return batch


class DataprocJobAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Submit a Dataproc job (PySpark, Spark, Spark SQL, Hive, Pig) to a cluster -- existing or ephemeral -- or run
    a Dataproc Serverless batch, and wait for it, as a Dagster asset. Uses the DataprocResource at resource_key.

    ```yaml
    type: dagster_community_components.DataprocJobAssetComponent
    attributes:
      asset_name: sessions_pyspark
      project_id: my-gcp-project
      region: us-central1
      cluster_name: etl-cluster
      job_type: pyspark
      main_python_file_uri: gs://my-bucket/jobs/sessions.py
      args: ["--date", "2026-12-12"]
    ```
    """

    asset_name: str = Field(description="Dagster asset key for the Dataproc job.")
    resource_key: str = Field(default="dataproc_resource", description="Key of the DataprocResource (resources/dataproc_resource) that makes the Google calls.")
    project_id: str = Field(description="GCP project id.")
    region: str = Field(description="Dataproc region, e.g. 'us-central1'.")
    mode: str = Field(default="cluster", description="'cluster' (submit a job to a Dataproc cluster) or 'serverless' (a Dataproc Serverless batch).")
    cluster_name: Optional[str] = Field(default=None, description="mode cluster: the cluster to run on. Required unless ephemeral_cluster is true (then it defaults to the asset name plus the run id).")
    job_type: str = Field(default="pyspark", description="pyspark, spark, spark_sql, hive or pig (serverless: pyspark, spark or spark_sql).")

    main_python_file_uri: Optional[str] = Field(default=None, description="pyspark: the driver .py file, e.g. gs://bucket/job.py.")
    main_jar_file_uri: Optional[str] = Field(default=None, description="spark: jar containing the main class.")
    main_class: Optional[str] = Field(default=None, description="spark: main class (in main_jar_file_uri or jar_file_uris).")
    args: Optional[List[str]] = Field(default=None, description="pyspark/spark: arguments passed to the driver.")
    python_file_uris: Optional[List[str]] = Field(default=None, description="pyspark: extra .py/.zip/.egg files for the PYTHONPATH.")
    jar_file_uris: Optional[List[str]] = Field(default=None, description="Jars for the driver and executor classpaths (all job types).")
    file_uris: Optional[List[str]] = Field(default=None, description="pyspark/spark: files copied into each executor's working directory.")
    archive_uris: Optional[List[str]] = Field(default=None, description="pyspark/spark: archives extracted into each executor's working directory.")
    query_file_uri: Optional[str] = Field(default=None, description="spark_sql/hive/pig: a script in Cloud Storage. Serverless spark_sql needs this.")
    query_list: Optional[List[str]] = Field(default=None, description="spark_sql/hive/pig (cluster mode): inline queries, run in order, instead of query_file_uri.")
    script_variables: Optional[Dict[str, str]] = Field(default=None, description="spark_sql/hive/pig: script variables (SET name=\"value\"); serverless spark_sql query_variables.")
    continue_on_failure: bool = Field(default=False, description="hive/pig: keep running later queries after one fails.")
    properties: Optional[Dict[str, str]] = Field(default=None, description="Job properties (e.g. spark.executor.memory); serverless: runtime_config.properties.")
    labels: Optional[Dict[str, str]] = Field(default=None, description="Labels on the job or batch.")

    ephemeral_cluster: bool = Field(default=False, description="mode cluster: create the cluster before the job and always delete it afterwards (a cluster that already existed is left in place unless keep_preexisting_cluster is false).")
    cluster_config: Optional[Dict[str, Any]] = Field(default=None, description="ephemeral_cluster: the resource's convenience cluster settings (master_machine_type, worker_machine_type, num_workers, image_version, zone, service_account, idle_delete_ttl_seconds, ...).")
    cluster_config_overrides: Optional[Dict[str, Any]] = Field(default=None, description="ephemeral_cluster: real Dataproc ClusterConfig fields deep-merged over cluster_config (autoscaling_config, initialization_actions, ...).")
    keep_preexisting_cluster: bool = Field(default=True, description="ephemeral_cluster: leave a cluster that already existed before the run in place (never delete someone else's cluster).")

    batch_id: Optional[str] = Field(default=None, description="mode serverless: batch id prefix; the run id is appended so every run is unique (default: the asset name).")
    runtime_version: Optional[str] = Field(default=None, description="mode serverless: Dataproc Serverless runtime version, e.g. '2.2'.")
    batch_overrides: Optional[Dict[str, Any]] = Field(default=None, description="mode serverless: real Batch fields deep-merged over the generated batch (environment_config.execution_config.subnetwork_uri / service_account, ...).")

    poll_interval_seconds: float = Field(default=10.0, description="mode cluster: seconds between job status polls.")
    timeout_seconds: int = Field(default=3600, description="Fail the asset if the job or batch hasn't finished after this many seconds.")
    dry_run: bool = Field(default=False, description="Record the job request (job_config or batch) as metadata without calling Dataproc.")

    group_name: str = Field(default="dataproc", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this job waits for.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['dataproc', 'spark'] or ['dataproc', 'hive']).")

    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into args, query_list, "
            "script_variables values, properties values, labels values, main_python_file_uri, "
            "main_jar_file_uri and query_file_uri when the run starts: {partition_key}, "
            "{partition_date}, {partition_start}, {partition_end}, {partition_<dimension>}, {ds}, "
            "{ds_nodash}, {ts}, {ts_nodash}, {logical_date}, {data_interval_start}, "
            "{data_interval_end}, {prev_ds}, {next_ds}, {prev_ds_nodash}, {next_ds_nodash}, {run_id}; "
            "a date/time name also takes a strftime format, e.g. {ts:%H} or {logical_date:%Y/%m/%d}. "
            "Write `{ds}`, not `{{ ds }}` (double braces are rendered by Dagster when the YAML loads, "
            "not at run time). Only these names are replaced; `${VAR}` is left alone. An "
            "unpartitioned run's ds is its schedule tick (else now, UTC) and it has no {partition_*} "
            "values (using one fails the run). Default False: everything is passed exactly as "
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(
            data,
            lists=("deps", "owners", "kinds", "python_file_uris", "jar_file_uris", "file_uris", "archive_uris"),
            tags=("asset_tags", "labels"),
            strs=("properties", "script_variables"),
        )
        if isinstance(data, dict):
            if isinstance(data.get("args"), (list, tuple)):  # YAML numbers in args become strings
                data["args"] = [str(x).lower() if isinstance(x, bool) else str(x) for x in data["args"]]
            for k in ("mode", "job_type"):
                if isinstance(data.get(k), str):
                    data[k] = data[k].strip().lower().replace("sparksql", "spark_sql").replace("spark-sql", "spark_sql")
        return data

    @model_validator(mode="after")
    def _validate(self):
        name = "DataprocJobAssetComponent"
        if self.mode not in ("cluster", "serverless"):
            raise ValueError(f"{name}: mode must be 'cluster' or 'serverless'; got {self.mode!r}.")
        allowed = _CLUSTER_JOB_TYPES if self.mode == "cluster" else _SERVERLESS_JOB_TYPES
        if self.job_type not in allowed:
            raise ValueError(f"{name}: job_type for mode {self.mode!r} must be one of {', '.join(allowed)}; got {self.job_type!r}.")
        if self.mode == "cluster" and not self.cluster_name and not self.ephemeral_cluster:
            raise ValueError(f"{name}: mode 'cluster' needs cluster_name (or ephemeral_cluster: true).")
        if self.mode == "serverless" and self.ephemeral_cluster:
            raise ValueError(f"{name}: ephemeral_cluster only applies to mode 'cluster'.")
        if self.job_type == "pyspark" and not self.main_python_file_uri:
            raise ValueError(f"{name}: job_type 'pyspark' needs main_python_file_uri.")
        if self.job_type == "spark" and not (self.main_jar_file_uri or self.main_class):
            raise ValueError(f"{name}: job_type 'spark' needs main_jar_file_uri or main_class.")
        if self.job_type in ("spark_sql", "hive", "pig"):
            if self.mode == "serverless" and not self.query_file_uri:
                raise ValueError(f"{name}: serverless spark_sql needs query_file_uri.")
            if not (self.query_file_uri or self.query_list):
                raise ValueError(f"{name}: job_type {self.job_type!r} needs query_file_uri or query_list.")
            if self.query_file_uri and self.query_list:
                raise ValueError(f"{name}: set query_file_uri or query_list, not both.")
        if self.timeout_seconds <= 0 or self.poll_interval_seconds <= 0:
            raise ValueError(f"{name}: timeout_seconds and poll_interval_seconds must be positive.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Dataproc Job", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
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

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )
        default_kinds = {"dataproc", "hive" if component.job_type == "hive" else "pig" if component.job_type == "pig" else "spark"}

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"Dataproc {component.job_type} job ({component.mode})",
            group_name=component.group_name,
            deps=deps_keys + ([_depends_on_past_dep(dg.AssetKey.from_user_string(component.asset_name), partitions_def)] if component.depends_on_past else []),
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else default_kinds,
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys={component.resource_key},
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _dataproc_job(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if component.depends_on_past:
                _check_previous_partition(context, dg.AssetKey.from_user_string(component.asset_name), partitions_def)
            run_id = context.run.run_id if context.run else "00000000"
            run = component
            if component.template_vars:
                tokens = _run_template_vars(context)
                context.log.info(f"template_vars: {tokens}")
                run = component.model_copy(update={
                    f: _render_run_template(getattr(component, f), tokens) for f in _TEMPLATED_FIELDS
                })
            metadata: Dict[str, Any] = {
                "mode": dg.MetadataValue.text(component.mode),
                "job_type": dg.MetadataValue.text(component.job_type),
                "project_id": dg.MetadataValue.text(component.project_id),
                "region": dg.MetadataValue.text(component.region),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            dataproc = getattr(context.resources, component.resource_key)

            if component.mode == "serverless":
                batch_id = _resource_id(component.batch_id or component.asset_name, run_id)
                batch = build_batch_config(run)
                metadata["batch_id"] = dg.MetadataValue.text(batch_id)
                if component.dry_run:
                    metadata["batch"] = dg.MetadataValue.json(batch)
                    context.log.info(f"[dry_run] would create batch {batch_id}: {batch}")
                    return dg.MaterializeResult(metadata=metadata)
                try:
                    result = dataproc.create_batch_and_wait(
                        component.project_id, component.region, batch_id, batch,
                        timeout_seconds=component.timeout_seconds, log=context.log,
                    )
                except (RuntimeError, TimeoutError) as exc:
                    raise dg.Failure(description=str(exc), metadata=metadata) from exc
                metadata["state"] = dg.MetadataValue.text(str(result.get("state")))
                metadata["console_url"] = dg.MetadataValue.url(
                    f"https://console.cloud.google.com/dataproc/batches/{component.region}/{batch_id}?project={component.project_id}"
                )
                return dg.MaterializeResult(metadata=metadata)

            cluster_name = component.cluster_name or _resource_id(component.asset_name, run_id)
            job_config = build_job_config(run)
            metadata["cluster_name"] = dg.MetadataValue.text(cluster_name)
            if component.dry_run:
                metadata["job_config"] = dg.MetadataValue.json(job_config)
                if component.ephemeral_cluster:
                    metadata["cluster_config"] = dg.MetadataValue.json(component.cluster_config or {})
                context.log.info(f"[dry_run] would submit {component.job_type} job to {cluster_name}: {job_config}")
                return dg.MaterializeResult(metadata=metadata)
            try:
                if component.ephemeral_cluster:
                    result = dataproc.run_on_ephemeral_cluster(
                        component.project_id, component.region, cluster_name, component.job_type, job_config,
                        cluster_config=component.cluster_config,
                        cluster_config_overrides=component.cluster_config_overrides,
                        poll_interval_seconds=component.poll_interval_seconds,
                        timeout_seconds=component.timeout_seconds,
                        keep_preexisting=component.keep_preexisting_cluster,
                        log=context.log,
                    )
                else:
                    result = dataproc.submit_job_and_wait(
                        component.project_id, component.region, cluster_name, component.job_type, job_config,
                        poll_interval_seconds=component.poll_interval_seconds,
                        timeout_seconds=component.timeout_seconds,
                        log=context.log,
                    )
            except (RuntimeError, TimeoutError) as exc:
                raise dg.Failure(description=str(exc), metadata=metadata) from exc
            job_id = str(result.get("job_id"))
            metadata["job_id"] = dg.MetadataValue.text(job_id)
            metadata["job_status"] = dg.MetadataValue.text(str(result.get("job_status")))
            if result.get("driver_output_uri"):
                metadata["driver_output_uri"] = dg.MetadataValue.text(str(result["driver_output_uri"]))
            if result.get("cluster_action"):
                metadata["cluster_action"] = dg.MetadataValue.text(str(result["cluster_action"]))
            metadata["console_url"] = dg.MetadataValue.url(
                f"https://console.cloud.google.com/dataproc/jobs/{job_id}?project={component.project_id}&region={component.region}"
            )
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_dataproc_job])
