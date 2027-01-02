"""PythonCallableJobComponent.

Run an arbitrary Python callable as a Dagster job — Airflow PythonOperator equivalent.
"""

import os
import re
from typing import Optional

import dagster as dg
from pydantic import Field, field_validator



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


# retry_policy_backoff -> dagster Backoff; 'fixed' is backoff=None, which Dagster's calculate_delay()
# turns into the same base delay before every retry.
_RETRY_BACKOFFS = {"fixed": None, "linear": dg.Backoff.LINEAR, "exponential": dg.Backoff.EXPONENTIAL}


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


# BEGIN job partition helpers (inlined in task_graph_job and python_callable_job; keep copies identical)
def _job_partitions_def(c):
    return _build_partitions_def(
        c.partition_type, c.partition_start, c.partition_values, c.dynamic_partition_name, c.partition_dimensions,
        cron_schedule=c.partition_cron_schedule, cron_fmt=c.partition_cron_fmt or "%Y-%m-%d",
        end_offset=c.partition_end_offset or 0, timezone=c.partition_timezone,
    )


def _job_schedule(name, cron_schedule, job, partitions_def, execution_timezone, default_status):
    """A plain cron schedule; on a time-partitioned job each tick runs the newest partition that has ended by then
    (Airflow's data interval ending at the tick)."""
    if partitions_def is None:
        return dg.ScheduleDefinition(
            name=name, cron_schedule=cron_schedule, job=job,
            execution_timezone=execution_timezone, default_status=default_status,
        )
    if not isinstance(partitions_def, dg.TimeWindowPartitionsDefinition):
        raise ValueError(
            "a cron schedule needs time-based partitions (daily, weekly, monthly, hourly or cron) to know which "
            "partition a tick runs; for static, dynamic or multi partitions use a sensor instead."
        )

    @dg.schedule(name=name, cron_schedule=cron_schedule, job=job,
                 execution_timezone=execution_timezone, default_status=default_status)
    def _partition_schedule(context):
        keys = partitions_def.get_partition_keys(current_time=context.scheduled_execution_time)
        if not keys:
            return dg.SkipReason("no partition has ended yet")
        return dg.RunRequest(run_key=keys[-1], partition_key=keys[-1])

    return _partition_schedule


def _run_partition(context):
    """(partition key, time window or None) of the run; (None, None) when it has no partition."""
    try:
        if not context.has_partition_key:
            return None, None
        key = str(context.partition_key)
    except Exception:
        return None, None
    try:
        window = context.partition_time_window
    except Exception:
        window = None
    return key, window
# END job partition helpers


# BEGIN connection object (inlined per component; keep copies identical, see tests/test_connection_objects.py)
def _connection_object(context, key):
    """The connection itself, as an asset with a typed parameter gets it. `context.resources.<key>` is the bare client for
    Dagster's own S3, Cloud Storage and BigQuery connections, without `.get_client()`."""
    kept = getattr(context.resources, "original_resource_dict", None) or {}
    return kept[key] if key in kept else getattr(context.resources, key)
# END connection object


class PythonCallableJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an arbitrary Python callable as a Dagster job — Airflow PythonOperator equivalent."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition the job: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic' or 'multi'. "
            "Unset: not partitioned. Each run is then for one partition key (the launchpad asks for it)."
        ),
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="First partition, ISO date (e.g. '2024-01-01'). Required for the time-based types.",
    )
    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description="With partition_type 'cron': the cron expression of the partition windows, e.g. '0 0 * * 1' for weeks starting Monday.",
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="With partition_type 'cron': strftime format of the partition keys, e.g. '%Y-%m-%dT%H:%M:%S'.",
    )
    partition_end_offset: int = Field(
        default=0,
        description="Time-based types: 0 holds only finished windows (today's daily partition appears tomorrow); 1 adds the current one.",
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="Time-based types: IANA timezone of the windows (default UTC).",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="With partition_type 'static' (or 'multi'): the keys, as a list or a comma-separated string.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="With partition_type 'dynamic': the name of the dynamic partition set, e.g. 'regions'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Several axes instead of the flat fields: a list of {name, type, start, values, dynamic_partition_name, cron_schedule, fmt}.",
    )
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    callable_path: str = Field(description="'module.path:function_name' (e.g. 'mypkg.cleanup:run')")
    kwargs: Optional[dict] = Field(default=None, description="Keyword arguments passed to the callable")
    resources: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Shared connections to hand to the callable: {argument: resource key}, e.g. {redis: redis_resource}. The "
            "argument gets the resource object, such as the project's Redis, Kafka or Postgres connection, so the "
            "callable needs no address or password of its own."
        ),
    )
    op_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of the job's single op (letters, digits and underscores, e.g. 'extract_orders'). "
            "Unset (default): '<job_name>_op', as before."
        ),
    )

    params: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Default params for the callable. The callable receives them as the keyword argument "
            "`params` (a dict), next to `kwargs`, if its signature declares `params` or "
            "`**kwargs`. Override them per run in the launchpad or run config: `ops: {<op name>: "
            "{config: {params: {...}}}}` -- run values replace the same keys, other keys keep "
            "these defaults. Unset and no run params: `params` is not passed, as before."
        ),
    )
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries when the callable raises. Defines a RetryPolicy on the op. Unset: no retries.",
    )
    retry_policy_delay_seconds: Optional[float] = Field(
        default=None,
        description="Seconds to wait before each retry (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "How the delay grows between retries: 'fixed' (default -- the same delay every retry), "
            "'linear', or 'exponential'. Any other value is rejected."
        ),
    )
    retry_policy_jitter: Optional[str] = Field(
        default=None,
        description=(
            "Random jitter added to each retry delay: 'full' or 'plus_minus' (Dagster's Jitter). "
            "Unset: no jitter."
        ),
    )

    @field_validator("retry_policy_backoff", mode="before")
    @classmethod
    def _validate_retry_backoff(cls, v):
        name = "fixed" if v is None else str(v).strip().lower()
        if name not in _RETRY_BACKOFFS:
            raise ValueError(f"retry_policy_backoff must be one of {sorted(_RETRY_BACKOFFS)}, got {v!r}.")
        return name

    @field_validator("retry_policy_jitter", mode="before")
    @classmethod
    def _validate_retry_jitter(cls, v):
        if v is None:
            return None
        name = str(v).strip().lower()
        if name not in ("full", "plus_minus"):
            raise ValueError(f"retry_policy_jitter must be 'full' or 'plus_minus', got {v!r}.")
        return name

    @field_validator("op_name")
    @classmethod
    def _validate_op_name(cls, v):
        if v is not None and not re.fullmatch(r"[A-Za-z0-9_]+", v):
            raise ValueError(
                f"op_name {v!r} is not a valid Dagster name: use only letters, digits and underscores "
                "(e.g. replace '-' and '.' in an Airflow task_id with '_')."
            )
        return v

    @model_validator(mode="after")
    def _validate_resources(self):
        for name, key in (self.resources or {}).items():
            if not name.isidentifier() or not key.isidentifier():
                raise ValueError(f"resources: {{{name!r}: {key!r}}} must be an argument name and a resource key")
            if name in (self.kwargs or {}):
                raise ValueError(f"resources: {name!r} is given twice: here and in kwargs")
        return self

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Python Callable Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds if self.retry_policy_delay_seconds is not None else 1,
                backoff=_RETRY_BACKOFFS[self.retry_policy_backoff],
                jitter=dg.Jitter[self.retry_policy_jitter.upper()] if self.retry_policy_jitter else None,
            )

        @dg.op(
            name=self.op_name or f"{self.job_name}_op",
            retry_policy=retry_policy,
            # Permissive: any params, set per run in the launchpad (Airflow `dag_run.conf`).
            config_schema={"params": dg.Field(dg.Permissive(), is_required=False)},
            required_resource_keys=set((self.resources or {}).values()),
        )
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            import importlib
            import inspect
            mod_path, fn_name = self.callable_path.split(":")
            mod = importlib.import_module(mod_path)
            fn = getattr(mod, fn_name)
            call_kwargs = dict(self.kwargs or {})
            run_params = (context.op_config or {}).get("params")
            if self.params is not None or run_params is not None:
                params = {**(self.params or {}), **(run_params or {})}
                try:
                    sig = inspect.signature(fn).parameters
                    accepts = "params" in sig or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.values())
                except (TypeError, ValueError):  # builtins without a signature
                    accepts = True
                if not accepts:
                    raise dg.Failure(
                        description=(
                            f"{self.callable_path} takes no `params` argument, but params are set "
                            f"({sorted(params)}). Add `params=None` (or `**kwargs`) to its signature, "
                            "or remove params."
                        )
                    )
                call_kwargs["params"] = params
            try:
                sig = inspect.signature(fn).parameters
            except (TypeError, ValueError):
                sig = {}
            partition_key = _run_partition(context)[0]
            if "partition_key" in sig or (partition_key is not None and any(
                    p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.values())):
                call_kwargs.setdefault("partition_key", partition_key)  # the run's partition key (None: unpartitioned)
            context.log.info(f"calling {self.callable_path}({call_kwargs})")
            # After the log line: a connection's text can hold its password.
            result = fn(**call_kwargs, **{name: _connection_object(context, key) for name, key in (self.resources or {}).items()})
            context.log.info(f"returned: {result!r}"[:500])

        @dg.job(name=self.job_name, tags=self.tags or None, partitions_def=_job_partitions_def(self))
        def _the_job():
            _the_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = _job_schedule(
                f"{self.job_name}_schedule", self.schedule, _the_job, _the_job.partitions_def, None,
                dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)
