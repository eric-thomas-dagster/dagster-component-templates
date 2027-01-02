"""K8sJobAssetComponent.

Wraps `dagster-k8s`'s `execute_k8s_job` to launch a Kubernetes Job on materialization, wait for
completion, and surface stdout/stderr in the Dagster run log. Useful for compute that needs to
run in-cluster (training jobs, batch jobs, anything containerized) -- the Airflow
`KubernetesPodOperator` equivalent.
"""
import time
import functools
import contextvars
import contextlib
import uuid
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field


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


_POD_LIMITS: contextvars.ContextVar = contextvars.ContextVar("k8s_job_asset_pod_limits", default=None)


def _why_waiting(pod) -> str:
    """What holds a pod that hasn't started: no room in the cluster, an image still being fetched, a missing volume."""
    status = pod.status
    said = [f"{c.reason}: {c.message}" for c in status.conditions or [] if c.status != "True" and c.message]
    for box in [*(status.init_container_statuses or []), *(status.container_statuses or [])]:
        waiting = box.state.waiting if box.state else None
        if waiting and waiting.reason:
            said.append(waiting.reason + (f": {waiting.message}" if waiting.message else ""))
    return "; ".join(dict.fromkeys(said)) or "the cluster gave no reason"


@contextlib.contextmanager
def _pod_has_to_start(startup_seconds, timeout_seconds):
    """Give up on a pod that doesn't start. dagster-k8s looks at its timeout only once the pod has a place in the cluster, so
    a pod no node has room for keeps the step waiting for a day."""
    from dagster_k8s.client import DagsterKubernetesClient

    original = DagsterKubernetesClient.wait_for_pod
    if not getattr(original, "_waits_for_start", False):

        @functools.wraps(original)
        def wait_for_pod(self, pod_name, namespace, *args, **kwargs):
            limits = _POD_LIMITS.get()
            while limits:
                pods = self.core_api.list_namespaced_pod(namespace=namespace, field_selector=f"metadata.name={pod_name}").items
                if pods and pods[0].status.phase != "Pending":
                    break
                waited = time.monotonic() - limits["since"]
                for name, seconds in limits["seconds"].items():
                    if waited > seconds:
                        why = _why_waiting(pods[0]) if pods else "the pod is gone"
                        raise dg.Failure(description=f"Pod {pod_name} didn't start within {name}={seconds:g}: {why}")
                if pods and any(b.state and b.state.waiting and b.state.waiting.reason in ("ErrImagePull", "ImagePullBackOff")
                                for b in [*(pods[0].status.init_container_statuses or []), *(pods[0].status.container_statuses or [])]):
                    break  # dagster-k8s reports a failed image at once
                time.sleep(2)
            return original(self, pod_name, namespace, *args, **kwargs)

        wait_for_pod._waits_for_start = True
        DagsterKubernetesClient.wait_for_pod = wait_for_pod
    seconds = {n: float(v) for n, v in (("startup_timeout_seconds", startup_seconds), ("timeout_seconds", timeout_seconds)) if v}
    token = _POD_LIMITS.set({"since": time.monotonic(), "seconds": seconds} if seconds else None)
    try:
        yield
    finally:
        _POD_LIMITS.reset(token)


def _last_log_line(namespace: str, job_name: str):
    """What the job's pod printed last; JSON is read as JSON. dagster-k8s has signed in to the cluster by now."""
    import json

    import kubernetes

    api = kubernetes.client.CoreV1Api()
    pods = api.list_namespaced_pod(namespace, label_selector=f"job-name={job_name}").items
    pod = max(pods, key=lambda p: p.metadata.creation_timestamp) if pods else None
    if pod is None:
        raise dg.Failure(description=f"return_last_log_line: the pod of the job {job_name} is gone, so its log can't be read.")
    log = api.read_namespaced_pod_log(pod.metadata.name, namespace, container=pod.spec.containers[0].name, tail_lines=20)
    lines = [line for line in log.splitlines() if line.strip()]
    if not lines:
        return None
    try:
        return json.loads(lines[-1])
    except ValueError:
        return lines[-1]



class K8sJobAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Kubernetes Job as a Dagster asset via dagster-k8s's `execute_k8s_job` -- the Airflow
    `KubernetesPodOperator` equivalent."""

    asset_name: str = Field(description="Dagster asset name.")
    image: str = Field(description="Container image (e.g. 'my-registry/my-job:v1').")
    command: Optional[List[str]] = Field(default=None, description="Override container command.")
    namespace: str = Field(default="default", description="Kubernetes namespace.")
    env_vars: Optional[Dict[str, str]] = Field(default=None, description="Env vars to inject into the container.")
    cpu_limit: Optional[str] = Field(default=None, description="CPU limit (e.g. '1000m').")
    memory_limit: Optional[str] = Field(default=None, description="Memory limit (e.g. '2Gi').")
    cpu_request: Optional[str] = Field(default=None, description="CPU request (e.g. '500m') -- the guaranteed minimum, as distinct from cpu_limit's ceiling.")
    memory_request: Optional[str] = Field(default=None, description="Memory request (e.g. '1Gi') -- the guaranteed minimum, as distinct from memory_limit's ceiling.")
    image_pull_policy: Optional[str] = Field(
        default=None,
        description="Override the image pull policy (e.g. 'Always', 'IfNotPresent', 'Never') -- useful for local testing with kind. Dagster-k8s default: 'Always'.",
    )
    image_pull_secrets: Optional[List[str]] = Field(
        default=None,
        description="Names of Kubernetes imagePullSecrets to use for this Job's Pod (e.g. ['my-registry-secret']).",
    )
    service_account_name: Optional[str] = Field(
        default=None,
        description="Kubernetes service account under which to run the Job. Defaults to the cluster's 'default' service account.",
    )
    volumes: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Raw Kubernetes Volume specs for the Job's Pod (https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.18/#volume-v1-core). Pass straight through -- not simplified, since volume types vary too much (hostPath, configMap, secret, PVC, ...).",
    )
    volume_mounts: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Raw Kubernetes VolumeMount specs for the Job's container (https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.18/#volumemount-v1-core). Pass straight through.",
    )
    return_last_log_line: bool = Field(default=False, description="Keep the last line the container prints, as JSON when it is JSON, as `return_value` in the asset's metadata. In a task_graph_job step it is the step's value, for the steps after it (Airflow's do_xcom_push: print the JSON instead of writing /airflow/xcom/return.json). Not with use_pipes.")
    startup_timeout_seconds: Optional[int] = Field(
        default=None,
        description="Fail the step when the pod hasn't started after this many seconds, and say what it was waiting for, such as room in the cluster or its image (Airflow's startup_timeout_seconds). The time it then runs is for timeout_seconds.",
    )
    timeout_seconds: Optional[int] = Field(
        default=None,
        description="Raise if the Job takes longer than this many seconds -- enforced natively by dagster-k8s's execute_k8s_job (timeout=) or PipesK8sClient (pod_wait_timeout=, use_pipes=True), not a client-side watchdog.",
    )
    args: Optional[List[str]] = Field(
        default=None,
        description="Container args, appended after the resolved command (not a replacement for it) -- Kubernetes' args field.",
    )
    labels: Optional[Dict[str, str]] = Field(
        default=None,
        description="Kubernetes labels applied to the Job's Pod metadata.",
    )
    node_selector: Optional[Dict[str, str]] = Field(
        default=None,
        description="Kubernetes nodeSelector for the Pod (e.g. {'disktype': 'ssd'}) -- constrains scheduling to nodes with matching labels.",
    )
    tolerations: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Raw Kubernetes Toleration specs for the Pod (https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.18/#toleration-v1-core), e.g. [{'key': 'dedicated', 'operator': 'Equal', 'value': 'ml', 'effect': 'NoSchedule'}]. Pass straight through.",
    )
    affinity: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Raw Kubernetes Affinity spec for the Pod (https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.18/#affinity-v1-core), e.g. node/pod affinity or anti-affinity rules. Pass straight through -- not simplified, since affinity shapes vary too much.",
    )
    env_from_config_maps: Optional[List[Union[str, Dict[str, Any]]]] = Field(
        default=None,
        description="Kubernetes ConfigMaps whose contents are injected as env vars into the container. Each entry is either a plain ConfigMap name (string), or a dict {name, prefix, optional} for a prefixed (every key gets 'prefix' prepended) and/or optional (pod doesn't fail to schedule if the ConfigMap is missing) reference. Plain-name-only lists still go through dagster-k8s execute_k8s_job's simplified 'env_config_maps'; any entry using prefix/optional is built as a raw envFrom.configMapRef instead.",
    )
    env_from_secrets: Optional[List[Union[str, Dict[str, Any]]]] = Field(
        default=None,
        description="Kubernetes Secrets whose contents are injected as env vars into the container. Same shape as env_from_config_maps (plain name, or {name, prefix, optional}).",
    )
    annotations: Optional[Dict[str, str]] = Field(
        default=None,
        description="Kubernetes annotations on the Job's Pod, e.g. {'iam.amazonaws.com/role': 'ml-runner'}.",
    )
    env_from_secret_keys: Optional[Dict[str, Dict[str, str]]] = Field(
        default=None,
        description="Variables filled from ONE key of a Kubernetes Secret: {DB_PASSWORD: {secret: 'warehouse-creds', key: 'password'}}. Use env_from_secrets to load a whole Secret.",
    )
    resource_limits: Optional[Dict[str, str]] = Field(
        default=None,
        description="Any other resource limits, e.g. {'nvidia.com/gpu': '1', 'ephemeral-storage': '10Gi'}. Added to cpu_limit and memory_limit.",
    )
    resource_requests: Optional[Dict[str, str]] = Field(
        default=None,
        description="Any other resource requests, e.g. {'ephemeral-storage': '5Gi'}. Added to cpu_request and memory_request.",
    )
    pod_spec_config: Optional[Dict[str, Any]] = Field(
        default=None,
        description='Raw Kubernetes PodSpec settings this component has no field for, e.g. {init_containers: [...], security_context: {...}}. They win over the fields here.',
    )
    container_config: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Raw Kubernetes Container settings this component has no field for, e.g. {security_context: {...}, working_dir: '/app'}. They win over the fields here; env and env_from are added to them.",
    )
    template_vars: bool = Field(
        default=False,
        description='Fill in run-time values written as `{name}` in image, command, args, env_vars, labels, annotations, volumes, volume_mounts and the raw configs: {partition_key}, {partition_date}, {partition_start}, {partition_end}, {ds}, {ds_nodash}, {ts}, {data_interval_start}, {data_interval_end}, {run_id}. A date also takes a format or an offset: {ts:%H}, {ds:-1d}. Write `{ds}`, not `{{ ds }}`: double braces are filled in when the project loads, not when it runs. Off: only {partition_key} is filled in, on a partitioned run.',
    )
    pool: Optional[str] = Field(
        default=None,
        description='Dagster concurrency pool to take a slot from. The number of slots is set on the deployment, not here.',
    )
    kubeconfig_file: Optional[str] = Field(
        default=None,
        description="Path to a kubeconfig file for out-of-cluster execution (e.g. a local dev machine or a CI runner outside the target cluster). When set, in-cluster config loading is disabled in favor of this file.",
    )
    in_cluster: Optional[bool] = Field(
        default=None,
        description="Force in-cluster service-account config (True) or the default local kubeconfig discovery -- ~/.kube/config or $KUBECONFIG (False) -- when kubeconfig_file is unset. Ignored when kubeconfig_file is set (that file is always used). Leave unset to keep this component's historical default (assumes in-cluster on the execute_k8s_job path; auto-detects on the use_pipes=True path) -- set False explicitly to run against a remote cluster from a machine that is not itself in that cluster, without pointing at an explicit kubeconfig file.",
    )
    kube_context: Optional[str] = Field(
        default=None,
        description="Select a specific context within kubeconfig_file (for a kubeconfig with multiple cluster contexts). Ignored if kubeconfig_file is unset (in-cluster config has no notion of contexts). Defaults to the kubeconfig's own current-context.",
    )
    k8s_job_name: Optional[str] = Field(
        default=None,
        description="Override the Kubernetes Job name. Leave unset (recommended): dagster-k8s then derives a name that is already unique per run AND per op/asset. Setting this explicitly is only for when you need a fixed, predictable name -- be aware two steps sharing the same explicit name in the same run will collide.",
    )
    delete_failed_k8s_jobs: Optional[bool] = Field(
        default=None,
        description="Whether to immediately delete a failed Kubernetes Job object (dagster-k8s's own default: True). Set False to leave failed Jobs/Pods in the cluster for inspection -- pair with ttl_seconds_after_finished for automatic cleanup instead of leaving them forever. Only applies to the execute_k8s_job path (use_pipes=False); PipesK8sClient manages bare Pods, not Jobs, and always deletes its Pod on completion regardless of this field.",
    )
    ttl_seconds_after_finished: Optional[int] = Field(
        default=None,
        description="Sets the Job's native Kubernetes .spec.ttlSecondsAfterFinished -- the cluster's own TTL controller deletes the finished Job (success OR failure) after this many seconds, regardless of delete_failed_k8s_jobs. Only applies to the execute_k8s_job path (use_pipes=False).",
    )
    use_pipes: bool = Field(
        default=False,
        description=(
            "Use dagster-k8s's PipesK8sClient instead of execute_k8s_job -- runs the pod "
            "WITH the Dagster Pipes protocol: the pod streams logs AND structured "
            "messages (custom metadata, asset checks, a real materialized value) back "
            "live, instead of execute_k8s_job's plain log tailing + a fixed metadata dict "
            "after the fact. Requires the container's entrypoint to use the "
            "`dagster-pipes` package itself (`with dagster_pipes.open_dagster_pipes() as "
            "context: ...`) -- a plain, Pipes-unaware image works with execute_k8s_job "
            "(use_pipes=False, the default) but not here."
        ),
    )
    pipes_extras: Optional[Dict[str, Any]] = Field(
        default=None,
        description="use_pipes=True only: extra key-value data passed to the pod's PipesContext (read inside the container via `context.get_extra(key)`).",
    )
    group_name: str = Field(default="k8s", description="Asset group.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys.")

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
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    description: Optional[str] = Field(default=None, description="Asset description. Defaults to 'Kubernetes Job: {image}' when unset.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-inferred from component name when unset.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(
            data,
            lists=('deps', 'owners', 'kinds', 'image_pull_secrets', 'args', 'env_from_config_maps', 'env_from_secrets'),
            csv=('partition_values',),
            tags=('asset_tags', 'labels', 'node_selector', 'annotations', 'resource_limits', 'resource_requests'),
            strs=('env_vars',),
        )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='K8s Job Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (self.deps or [])]
        cpu = self.cpu_limit
        mem = self.memory_limit
        cpu_request = self.cpu_request
        mem_request = self.memory_request
        ns = self.namespace
        image_pull_policy = self.image_pull_policy
        image_pull_secrets = [{"name": s} for s in (self.image_pull_secrets or [])] or None
        service_account_name = self.service_account_name
        timeout_seconds = self.timeout_seconds
        startup_timeout = self.startup_timeout_seconds
        use_pipes = self.use_pipes
        node_selector = self.node_selector
        tolerations = self.tolerations
        affinity = self.affinity
        env_from_config_maps = self.env_from_config_maps
        env_from_secrets = self.env_from_secrets
        kubeconfig_file = self.kubeconfig_file
        kube_context = self.kube_context
        in_cluster = self.in_cluster
        k8s_job_name = self.k8s_job_name
        delete_failed_k8s_jobs = self.delete_failed_k8s_jobs
        ttl_seconds_after_finished = self.ttl_seconds_after_finished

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

        def _normalize_env_from_entry(e):
            return {"name": e} if isinstance(e, str) else dict(e)

        def _build_env_from_list(entries, ref_key):
            out = []
            for e in entries:
                ref = {"name": e["name"]}
                if e.get("optional") is not None:
                    ref["optional"] = e["optional"]
                item = {ref_key: ref}
                if e.get("prefix"):
                    item["prefix"] = e["prefix"]
                out.append(item)
            return out

        def _merge_raw(config, raw):
            for name, value in raw.items():
                both_lists = name in ("env", "env_from") and config.get(name)
                config[name] = [*config[name], *value] if both_lists else value

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Kubernetes Job: {self.image}",
            deps=deps_keys,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            freshness_policy=_freshness_policy_obj,
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else None,
            pool=self.pool,
        )
        def _k8s_asset(context: dg.AssetExecutionContext):
            if self.template_vars:
                tokens = _run_template_vars(context)
            else:
                tokens = {"partition_key": context.partition_key} if context.has_partition_key else {}
            (image, cmd, args, env_vars, labels, annotations, volumes, volume_mounts, pipes_extras, pod_spec_config,
             container_config) = _render_run_template(
                [self.image, self.command, self.args, self.env_vars or {}, self.labels, self.annotations, self.volumes,
                 self.volume_mounts, self.pipes_extras, self.pod_spec_config or {}, self.container_config or {}], tokens)
            secret_key_env = [
                {"name": name, "value_from": {"secret_key_ref": {"name": ref["secret"], "key": ref["key"]}}}
                for name, ref in (self.env_from_secret_keys or {}).items()
            ]
            resources = None
            _limits = {k: v for k, v in {"cpu": cpu, "memory": mem, **(self.resource_limits or {})}.items() if v}
            _requests = {k: v for k, v in {"cpu": cpu_request, "memory": mem_request, **(self.resource_requests or {})}.items() if v}
            if _limits or _requests:
                resources = {}
                if _limits:
                    resources["limits"] = _limits
                if _requests:
                    resources["requests"] = _requests

            _cm_entries = [_normalize_env_from_entry(e) for e in (env_from_config_maps or [])]
            _secret_entries = [_normalize_env_from_entry(e) for e in (env_from_secrets or [])]
            _needs_raw_env_from = any(e.get("prefix") or e.get("optional") is not None for e in _cm_entries + _secret_entries)

            if use_pipes:
                from dagster_k8s import PipesK8sClient

                # PipesK8sClient has no dedicated resources/volumes/service_account/
                # image_pull_policy kwargs (unlike execute_k8s_job) -- those go through the raw
                # base_pod_spec dict instead (container[0] overrides + pod-level fields).
                container_overrides: Dict[str, Any] = {}
                if resources:
                    container_overrides["resources"] = resources
                if volume_mounts:
                    container_overrides["volume_mounts"] = volume_mounts
                if image_pull_policy:
                    container_overrides["image_pull_policy"] = image_pull_policy
                if args:
                    container_overrides["args"] = args
                if _cm_entries or _secret_entries:
                    container_overrides["env_from"] = (
                        _build_env_from_list(_cm_entries, "config_map_ref")
                        + _build_env_from_list(_secret_entries, "secret_ref")
                    )

                if secret_key_env:
                    container_overrides["env"] = secret_key_env
                _merge_raw(container_overrides, container_config)
                base_pod_spec: Dict[str, Any] = {}
                if container_overrides:
                    base_pod_spec["containers"] = [container_overrides]
                if volumes:
                    base_pod_spec["volumes"] = volumes
                if service_account_name:
                    base_pod_spec["service_account_name"] = service_account_name
                if image_pull_secrets:
                    base_pod_spec["image_pull_secrets"] = image_pull_secrets
                if node_selector:
                    base_pod_spec["node_selector"] = node_selector
                if tolerations:
                    base_pod_spec["tolerations"] = tolerations
                if affinity:
                    base_pod_spec["affinity"] = affinity
                base_pod_spec.update(pod_spec_config)

                base_pod_meta = {k: v for k, v in {"labels": labels, "annotations": annotations}.items() if v} or None

                client = PipesK8sClient(
                    load_incluster_config=(
                        False if kubeconfig_file
                        else (in_cluster if in_cluster is not None else None)
                    ),
                    kubeconfig_file=kubeconfig_file,
                    kube_context=kube_context,
                )
                with _pod_has_to_start(startup_timeout, timeout_seconds):
                    return client.run(
                        context=context,
                        image=image,
                        command=cmd,
                        namespace=ns,
                        env=env_vars or None,
                        extras=pipes_extras,
                        base_pod_meta=base_pod_meta,
                        base_pod_spec=base_pod_spec or None,
                        pod_wait_timeout=float(timeout_seconds) if timeout_seconds else 86400.0,
                    ).get_materialize_result()

            from dagster_k8s import execute_k8s_job

            # execute_k8s_job's `env_vars` is a List[str] of "KEY=value" (parsed via
            # dagster._core.utils.parse_env_var) -- NOT a dict. Passing a dict here (as this
            # component did before) iterates its KEYS only, each treated as a bare var name to
            # read from the LAUNCHER's own environment, not the literal value the user configured.
            env_var_list = [f"{k}={v}" for k, v in env_vars.items()] or None

            _pod_spec_config: Dict[str, Any] = {}
            if node_selector:
                _pod_spec_config["node_selector"] = node_selector
            if tolerations:
                _pod_spec_config["tolerations"] = tolerations
            if affinity:
                _pod_spec_config["affinity"] = affinity
            _pod_spec_config.update(pod_spec_config)

            _job_spec_config: Dict[str, Any] = {}
            if ttl_seconds_after_finished is not None:
                _job_spec_config["ttl_seconds_after_finished"] = ttl_seconds_after_finished

            if timeout_seconds:
                _job_spec_config["active_deadline_seconds"] = int(timeout_seconds)  # the cluster stops the pod; dagster-k8s only stops waiting

            _execute_kwargs: Dict[str, Any] = {}
            if delete_failed_k8s_jobs is not None:
                _execute_kwargs["delete_failed_k8s_jobs"] = delete_failed_k8s_jobs

            # dagster-k8s's own env_config_maps/env_secrets params only take plain names (no
            # prefix/optional) -- when any entry needs that richness, build the real envFrom
            # list by hand and merge it in via container_config instead, rather than double-
            # injecting through both paths.
            _env_config_maps_arg = None
            _env_secrets_arg = None
            _container_config = None
            if _needs_raw_env_from:
                _container_config = {
                    "env_from": (
                        _build_env_from_list(_cm_entries, "config_map_ref")
                        + _build_env_from_list(_secret_entries, "secret_ref")
                    )
                }
            else:
                _env_config_maps_arg = [e["name"] for e in _cm_entries] or None
                _env_secrets_arg = [e["name"] for e in _secret_entries] or None

            if secret_key_env or container_config:
                _container_config = _container_config or {}
                if secret_key_env:
                    _container_config["env"] = secret_key_env
                _merge_raw(_container_config, container_config)
            if annotations:
                _execute_kwargs["pod_template_spec_metadata"] = {"annotations": annotations}

            # kubeconfig_file always wins when set. Otherwise: in_cluster explicitly set wins;
            # unset preserves this component's historical default (assume in-cluster), so
            # existing deployments keep working unchanged.
            _load_incluster_execute = (
                False if kubeconfig_file
                else (in_cluster if in_cluster is not None else True)
            )

            job_name = k8s_job_name
            if self.return_last_log_line and not job_name:
                job_name = f"dagster-{context.run_id[:8]}-{uuid.uuid4().hex[:12]}"  # known here, so that its pod can be found

            with _pod_has_to_start(startup_timeout, timeout_seconds):
                execute_k8s_job(
                    context=context,
                    image=image,
                    command=cmd,
                    args=args,
                    # No k8s_job_name override by default: dagster-k8s derives a name that's already
                    # unique per run AND per op/asset. The previous `run_id[:32]` override discarded
                    # that uniqueness -- run_id is shared by every step in a run, so two k8s_job_asset
                    # steps (or two ops) in the same run collided on the identical Job name.
                    k8s_job_name=job_name,
                    namespace=ns,
                    resources=resources,
                    env_vars=env_var_list,
                    env_config_maps=_env_config_maps_arg,
                    env_secrets=_env_secrets_arg,
                    container_config=_container_config,
                    image_pull_policy=image_pull_policy,
                    image_pull_secrets=image_pull_secrets,
                    service_account_name=service_account_name,
                    volumes=volumes,
                    volume_mounts=volume_mounts,
                    labels=labels,
                    timeout=timeout_seconds,
                    pod_spec_config=_pod_spec_config or None,
                    job_spec_config=_job_spec_config or None,
                    kubeconfig_file=kubeconfig_file,
                    load_incluster_config=_load_incluster_execute,
                    _kubeconfig_file_context=kube_context,
                    **_execute_kwargs,
                )
            metadata = {"image": dg.MetadataValue.text(image), "namespace": dg.MetadataValue.text(ns)}
            if self.return_last_log_line:
                value = _last_log_line(ns, f"{job_name}-{context.retry_number}" if context.retry_number else job_name)
                metadata["return_value"] = dg.MetadataValue.json(value) if isinstance(value, (dict, list)) else value
            return dg.MaterializeResult(metadata=metadata)
        return dg.Definitions(assets=[_k8s_asset])
