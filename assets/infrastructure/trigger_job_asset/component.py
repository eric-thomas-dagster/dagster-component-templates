"""TriggerJobAssetComponent.

An asset that launches another Dagster job (or an ad-hoc asset-selection job) with config, and
waits for it to finish -- the Airflow `TriggerDagRunOperator` equivalent, but Dagster-to-Dagster
rather than Dagster-to-Airflow (`jobs/airflow_trigger_job` already covers triggering an external
Airflow DAG; `sensors/asset_to_job_trigger_sensor` already covers the REACTIVE case -- a sensor
firing a job when an asset materializes. Neither covers "an asset that synchronously launches
another job", which is the gap this component fills).

Verified against this repo's own `assets/ai/dagster_workflow_tools` component before writing
anything: `dagster.execute_job` (a real, documented, synchronous, out-of-process execution
entrypoint) with a `ReconstructableJob` built via `dagster._core.definitions.reconstruct.
build_reconstructable_job` is the correct mechanism -- `instance.submit_run` (the only other
synchronous-looking candidate) needs a live `BaseWorkspaceRequestContext` that a running op does
not have; that's a confirmed architectural gap in dagster itself, documented in
dagster_workflow_tools's own docstring, not something this component works around.

`wait=False` (fire-and-forget, Airflow's `TriggerDagRunOperator(wait_for_completion=False)`):
confirmed live, not guessed, that `execute_job` itself is just
`instance.create_run_for_job(...)` (synchronous, returns a real run_id immediately) followed by
`dagster._core.execution.api.execute_run(...)` (the actual, slower execution). Splitting those
two steps -- create synchronously, execute in a background thread -- gives a real run_id back
immediately without needing `instance.submit_run`'s workspace context at all.
"""
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


def load_definitions(spec: str) -> "dg.Definitions":
    """'pkg.module' or 'pkg.module:attr' (default attr 'defs'; a callable is called). Same
    convention as dagster_workflow_tools' own load_definitions (duplicated, not imported --
    components are self-contained, no shared helper modules)."""
    import importlib
    mod_name, _, attr = spec.partition(":")
    obj = getattr(importlib.import_module(mod_name), attr or "defs")
    if callable(obj) and not isinstance(obj, dg.Definitions):
        obj = obj()
    if not isinstance(obj, dg.Definitions):
        raise ValueError(f"{spec!r} did not resolve to dagster.Definitions (got {type(obj).__name__})")
    return obj


def _reconstruct_job(definitions_module: str, job_name: Optional[str], asset_keys: Optional[List[str]]) -> "dg.JobDefinition":
    """The reconstruction target for `build_reconstructable_job` -- re-imported fresh in the
    executing process, never called directly by this component's own code. Exactly one of
    job_name/asset_keys is set (validated by the caller)."""
    defs = load_definitions(definitions_module)
    if job_name:
        return defs.resolve_job_def(job_name)
    keys = [dg.AssetKey.from_user_string(k) for k in (asset_keys or [])]
    # NOT Definitions.resolve_implicit_job_def_def_for_assets: that returns a job named
    # __ASSET_JOB, dagster's reserved name for the implicit per-repo asset job, which raises
    # DagsterInvalidDefinitionError ("... reserved name") when wrapped standalone like this.
    job_def = dg.define_asset_job(name="trigger_job_asset_ad_hoc", selection=dg.AssetSelection.assets(*keys))
    return job_def.resolve(asset_graph=defs.resolve_asset_graph())


def _apply_conf(job_def, run_config, conf, conf_to):
    """Airflow's `conf` (TriggerDagRunOperator(conf=...), read in the target as dag_run.conf): put
    `conf` under `ops: {<node>: {config: ...}}` of each node named in `conf_to` (an op name, or an
    asset key whose op is named key.to_python_identifier()), merged over any config run_config
    already gives that node, then validate the whole run_config against the target job so a key
    the target does not accept fails here, before any run is launched. Returns the new run_config."""
    import copy

    out = copy.deepcopy(run_config or {})
    ops = out.setdefault("ops", {})
    for name in conf_to:
        node = name
        if not job_def.graph.has_node_named(node):
            node = dg.AssetKey.from_user_string(name).to_python_identifier()
        if not job_def.graph.has_node_named(node):
            known = sorted(n.name for n in job_def.graph.nodes)
            raise dg.Failure(description=f"conf_to: {name!r} is not an op or asset in job {job_def.name!r} (ops: {known}).")
        entry = ops.setdefault(node, {})
        entry["config"] = {**(entry.get("config") or {}), **conf}
    dg.validate_run_config(job_def, out)  # raises DagsterInvalidConfigError on a key the target rejects
    return out


def _this_module_name() -> str:
    """The module name `build_reconstructable_job` needs to re-import this file in the
    executing process. `__spec__.name` holds the real dotted path under a normal import --
    `dagster_community_components.assets.infrastructure.trigger_job_asset.component` in a real
    pip install (confirmed: this is exactly the dotted path dagster_community_components'
    own lazy __init__.py uses to import every component) -- and under this repo's own test
    convention (`importlib.util.spec_from_file_location` + `module_from_spec` also sets
    `__spec__.name` to the loader's synthetic name). Only a truly bare `python component.py`
    run leaves `__spec__` None, which doesn't apply here (components are always loaded via
    import, never executed as a script)."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "TriggerJobAssetComponent could not determine its own importable module name "
        "(__spec__ is None) -- this should not happen for a component loaded via Dagster's "
        "normal component-loading machinery."
    )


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


class TriggerJobAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """An asset that launches another Dagster job (or ad-hoc asset selection) with config --
    the Airflow `TriggerDagRunOperator` equivalent. `wait=True` (default) waits for it to
    finish; `wait=False` fires it in the background and returns immediately."""

    asset_key: str = Field(description="Dagster asset key for this trigger asset, slash-delimited (e.g. 'pipeline/trigger_downstream').")
    definitions_module: str = Field(description="'pkg.module' or 'pkg.module:attr' (default attr 'defs') pointing at the target Definitions containing the job/assets to run.")
    job_name: Optional[str] = Field(default=None, description="Name of an existing job in definitions_module to run. Set this or asset_keys, not both.")
    asset_keys: Optional[List[str]] = Field(default=None, description="Asset keys in definitions_module to run as an ad-hoc selection job. Set this or job_name, not both.")
    run_config: Optional[Dict[str, Any]] = Field(default=None, description="Run config passed to the triggered run.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra tags on the triggered run (in addition to dagster-community/triggered-by).")
    conf: Optional[Dict[str, Any]] = Field(default=None, description="A dict passed to the triggered run as config of every op or asset named in conf_to (ops: {<op>: {config: conf}}, merged over run_config), and recorded on the run as the tag dagster-community/conf (JSON). The merged run_config is validated against the target job before it is launched, so a conf key the target's config schema does not accept fails this step instead of the triggered run. With template_vars, string values are rendered like run_config.")
    conf_to: Optional[List[str]] = Field(default=None, description="Ops or asset keys (slash-delimited; the op is key.to_python_identifier()) in the target job that receive conf as their config. Required with conf; a name that is not in the target job fails the step before launching.")
    partition_key: Optional[str] = Field(default=None, description="Partition key for the triggered run, if the target job/assets are partitioned. With template_vars it can be computed from this run at run time, e.g. '{partition_key}' (the same key), '{prev_ds}' (the previous day) or '{ds_nodash}'.")
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into partition_key, "
            "run_config (string values, recursively) and tags when the job is triggered: "
            "{partition_key}, {partition_date}, {partition_start}, {partition_end}, "
            "{partition_<dimension>}, {ds}, {ds_nodash}, {ts}, {ts_nodash}, {logical_date}, "
            "{data_interval_start}, {data_interval_end}, {prev_ds}, {next_ds}, "
            "{prev_ds_nodash}, {next_ds_nodash}, {run_id} (a date/time name also takes a "
            "strftime format: {ts:%H}, {logical_date:%Y/%m/%d}) -- write `{ds}`, not `{{ ds "
            "}}` (double braces are rendered by Dagster when the YAML loads, not at run "
            "time). The values come from the run: this asset's own partition when "
            "partition_type is set; else, inside a partitioned run they are that run's "
            "partition; otherwise ds is the schedule tick (else now, UTC) and {partition_*} "
            "fails the run. Only these names are replaced. Default False: partition_key, "
            "run_config and tags are used exactly as written."
        ),
    )
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for this trigger asset's own lineage (in this component's own pipeline, separate from definitions_module's graph).")
    wait: bool = Field(
        default=True,
        description=(
            "True (default): wait synchronously for the triggered job to finish. False: "
            "fire-and-forget -- create the run (a real run_id is returned immediately) and "
            "return, without waiting for it. The triggered run keeps executing in a "
            "background thread; this asset has no way to report its eventual success/failure "
            "(look it up by `triggered_run_id` in the Dagster UI/API). Mutually exclusive "
            "with `timeout_seconds` (nothing to time out if not waiting)."
        ),
    )

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog (distinct from `tags`, which land on the triggered RUN).")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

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
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on THIS trigger asset's own step if it fails. Defines a RetryPolicy -- re-triggers the downstream job again on retry (dagster.execute_job has no built-in retry of its own).")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed number of slots shared "
            "across every asset/op using the same pool name). The pool's own slot count "
            "is configured at the deployment level (dagster.yaml's concurrency: pools:, "
            "or the Dagster+ UI), not here."
        ),
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Fail this trigger asset if the triggered job hasn't finished after this many seconds. Enforced via a background-thread wrapper -- dagster.execute_job has no native timeout, and the triggered run is NOT terminated on timeout (Python threads can't be forcibly killed, and execute_job gives no run_id back until it returns); this only bounds how long the TRIGGERING step waits.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        if not isinstance(data, dict):
            return data
        out = dict(data)
        for k in ("deps", "owners", "kinds", "asset_keys"):
            v = out.get(k)
            if isinstance(v, str):
                out[k] = [x.strip() for x in v.split(",") if x.strip()]
        for k in ("tags", "asset_tags"):
            v = out.get(k)
            if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
                v = [x if "=" in x or ":" in x else x + "=" for x in v]
            if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
                out[k] = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        return out

    @model_validator(mode="after")
    def _validate_target(self):
        if bool(self.job_name) == bool(self.asset_keys):
            raise ValueError("TriggerJobAssetComponent: set exactly one of `job_name` or `asset_keys`.")
        if bool(self.conf is not None) != bool(self.conf_to):
            raise ValueError("TriggerJobAssetComponent: `conf` and `conf_to` go together -- conf_to names the target ops/assets that receive conf as config.")
        if not self.wait and self.timeout_seconds:
            raise ValueError("TriggerJobAssetComponent: `timeout_seconds` has nothing to bound when `wait=False` (fire-and-forget) -- unset one of them.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Trigger Job Asset", editable=True)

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
        deps_keys = [dg.AssetKey(d.split("/")) for d in (component.deps or [])]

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

        @dg.asset(
            key=dg.AssetKey(component.asset_key.split("/")),
            deps=deps_keys + ([_depends_on_past_dep(dg.AssetKey(component.asset_key.split("/")), partitions_def)] if component.depends_on_past else []),
            group_name=component.group_name,
            description=component.description,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            retry_policy=_retry_policy,
            pool=component.pool,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _trigger(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if component.depends_on_past:
                _check_previous_partition(context, dg.AssetKey(component.asset_key.split("/")), partitions_def)
            from dagster._core.definitions.reconstruct import build_reconstructable_job

            reconstructable_job = build_reconstructable_job(
                _this_module_name(),
                "_reconstruct_job",
                reconstructable_kwargs={
                    "definitions_module": component.definitions_module,
                    "job_name": component.job_name,
                    "asset_keys": component.asset_keys,
                },
            )
            run_config = component.run_config
            extra_tags = dict(component.tags or {})
            partition_key = component.partition_key
            conf = component.conf
            if component.template_vars:
                tokens = _run_template_vars(context)
                partition_key, run_config, extra_tags, conf = _render_run_template([partition_key, run_config, extra_tags, conf], tokens)
                context.log.info(f"template_vars: partition_key={partition_key!r}")
            run_tags = {"dagster-community/triggered-by": str(context.asset_key), **extra_tags}
            if conf is not None:
                import json as _json

                run_config = _apply_conf(reconstructable_job.get_definition(), run_config, conf, component.conf_to)
                run_tags["dagster-community/conf"] = _json.dumps(conf, sort_keys=True, default=str)
                context.log.info(f"conf -> {component.conf_to}: {conf}")
            if partition_key:
                run_tags["dagster/partition"] = partition_key
            context.log.info(
                f"Triggering {'job ' + component.job_name if component.job_name else 'asset selection ' + str(component.asset_keys)} "
                f"from {component.definitions_module!r} (wait={component.wait})..."
            )

            if not component.wait:
                import threading

                from dagster._core.execution.api import execute_run

                job_def = reconstructable_job.get_definition()
                dagster_run = context.instance.create_run_for_job(
                    job_def=job_def,
                    run_config=run_config,
                    tags=run_tags,
                    job_code_origin=reconstructable_job.get_python_origin(),
                )
                threading.Thread(
                    target=execute_run,
                    args=(reconstructable_job, dagster_run, context.instance),
                    kwargs={"raise_on_error": False},
                    daemon=True,
                ).start()
                context.log.info(f"Fired run {dagster_run.run_id} in the background (wait=False) -- not waiting for it to finish.")
                return dg.MaterializeResult(metadata={
                    "triggered_partition_key": dg.MetadataValue.text(partition_key) if partition_key else dg.MetadataValue.null(),
                    "triggered_run_id": dg.MetadataValue.text(dagster_run.run_id),
                    "triggered_job_name": dg.MetadataValue.text(component.job_name or "trigger_job_asset_ad_hoc"),
                    "waited": dg.MetadataValue.bool(False),
                })

            def _do_trigger():
                return dg.execute_job(reconstructable_job, instance=context.instance, run_config=run_config, tags=run_tags)

            result = _run_with_timeout(_do_trigger, component.timeout_seconds)
            if not result.success:
                raise dg.Failure(
                    description=f"Triggered job failed (run_id={result.run_id}).",
                    metadata={"triggered_run_id": dg.MetadataValue.text(result.run_id)},
                )
            return dg.MaterializeResult(metadata={
                "triggered_partition_key": dg.MetadataValue.text(partition_key) if partition_key else dg.MetadataValue.null(),
                "triggered_run_id": dg.MetadataValue.text(result.run_id),
                "triggered_job_name": dg.MetadataValue.text(component.job_name or "trigger_job_asset_ad_hoc"),
                "success": dg.MetadataValue.bool(result.success),
                "waited": dg.MetadataValue.bool(True),
            })

        return dg.Definitions(assets=[_trigger])
