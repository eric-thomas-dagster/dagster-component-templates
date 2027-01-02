"""Precisely Connect ETL — trigger a job-run from Dagster.

Materializes by POSTing a run request to Precisely Connect ETL's
``/runtask`` endpoint. Pairs with ``precisely_job_sensor`` (in
``asset_event_type='observation'`` mode) for the submit-then-watch
pattern.

## Two ways to model a Precisely job in Dagster — pick ONE

| Case | Who owns the schedule | Components | What lights up materialization |
|---|---|---|---|
| **A. Observe-only** | Precisely | ``external_precisely_job`` (declare-only) + ``precisely_job_sensor`` (asset_event_type=materialization) | Sensor emits AssetMaterialization on terminal SUCCESS |
| **B. Dagster-triggered** | Dagster | ``precisely_connect_job_trigger`` (this component) + optional ``precisely_job_sensor`` (asset_event_type=observation) | Trigger emits materialization on /runtask submit; sensor emits AssetObservation when Precisely confirms terminal SUCCESS |

**Do NOT mix ``external_precisely_job`` and ``precisely_connect_job_trigger``
on the same asset_key** — they're alternatives. The trigger IS the
Precisely-job asset; the external asset is the declare-only sibling for
the other case. Same ``asset_key`` value across the components in your
chosen Case is the glue.

## /runtask response shape

Unlike the Job Status endpoint (which is the single fully-documented
public REST surface), ``/runtask`` is documented in the Connect ETL
admin REST API but the response payload shape varies by Connect ETL
version (4.x returns plain text jobRunId; 5.x returns JSON with
``{ jobRunId: ... }``). This component handles both shapes.

Validation level: **code** — YAML loads, build_defs returns an
@asset, runtime path requires a real Connect ETL server. Promote to
``live`` with a customer pilot.

Docs: https://help.precisely.com/r/Connect-ETL/pub/Latest/en-US/Connect-ETL-Rest-API-Reference
"""
import os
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


class PreciselyConnectJobTriggerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Precisely Connect ETL job-run via the ``/runtask`` endpoint.

    Example:
        ```yaml
        type: dagster_community_components.PreciselyConnectJobTriggerComponent
        attributes:
          asset_name: precisely_load_customers_run
          job_id: "abc-123-xyz"
          host_env_var: PRECISELY_HOST
          api_token_env_var: PRECISELY_API_TOKEN
          parameters:
            INPUT_FILE: /data/customers.csv
            BATCH_DATE: "2026-05-27"
        ```

    The returned jobRunId is captured as asset metadata so a paired
    ``precisely_job_sensor`` can read it from the latest materialization
    and watch for terminal SUCCESS — closing the submit + watch loop.
    """

    asset_key: str = Field(
        description=(
            "Dagster asset key for the Precisely job (e.g. "
            "'precisely/etl/load_customers'). Use '/' separators for nested "
            "keys. Same value an ``external_precisely_job`` would use — but "
            "do NOT use both components on the same key; pick the Case "
            "(A or B in the module docstring) that matches your schedule "
            "ownership."
        ),
    )
    job_id: str = Field(
        description="Precisely Connect ETL stable job id (the job to trigger).",
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Precisely Connect connection in this project. Its login is used instead of the connection settings here.")
    host_env_var: str = Field(
        default="PRECISELY_HOST",
        description="Env var with Precisely Connect ETL host URL.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_token_env_var: str = Field(
        default="PRECISELY_API_TOKEN",
        description="Env var with Precisely API bearer token.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    parameters: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Optional Connect ETL task parameters passed as JSON body to "
            "/runtask. Shape is job-specific (defined in DMExpress / Connect "
            "ETL UI); examples include INPUT_FILE, BATCH_DATE, etc."
        ),
    )
    timeout_seconds: int = Field(
        default=60,
        ge=1,
        description="HTTP timeout for the submit POST.",
    )
    group_name: Optional[str] = Field(default="precisely", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in parameters.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'precisely', 'etl').")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Precisely Connect Job Trigger', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("precisely")
        kinds.add("etl")

        @dg.asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=dg.AssetKey(_self.asset_key.split("/")),
            group_name=_self.group_name,
            kinds=kinds,
            owners=_self.owners,
            tags=_self.asset_tags,
            description=_self.description or (
                f"Trigger Precisely Connect ETL job {_self.job_id}. "
                f"Pairs with precisely_job_sensor (asset_event_type=observation) "
                f"to record terminal status on the same asset."
            ),
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
            required_resource_keys={_self.resource_key} if _self.resource_key else None,
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = _self.model_copy(update=_substitute_partition(
                {f: getattr(_self, f) for f in ('parameters',)}, _partition_vars(context)))
            try:
                import requests
            except ImportError:
                raise ImportError("precisely_connect_job_trigger requires `requests`: pip install requests")

            if run_config.resource_key:
                connection = getattr(context.resources, run_config.resource_key)
                host, token = connection.host.rstrip("/"), connection.api_token
            else:
                host = os.environ.get(run_config.host_env_var, "").rstrip("/")
                token = os.environ.get(run_config.api_token_env_var, "")
            if not host or not token:
                raise RuntimeError(
                    f"Precisely creds missing: set {run_config.host_env_var} and {run_config.api_token_env_var}."
                )

            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "Content-Type": "application/json",
            }
            url = f"{host}/projects/{run_config.job_id}/runtask"
            body: Dict[str, Any] = {"taskName": run_config.job_id}
            if run_config.parameters:
                body["parameters"] = dict(run_config.parameters)

            context.log.info(f"Triggering Precisely Connect ETL job: POST {url}")
            resp = requests.post(url, headers=headers, json=body, timeout=run_config.timeout_seconds)
            resp.raise_for_status()

            # 5.x returns JSON {"jobRunId": "..."}; 4.x returns plain-text jobRunId.
            text = resp.text.strip()
            job_run_id: Optional[str] = None
            try:
                body_json = resp.json()
                job_run_id = body_json.get("jobRunId") or body_json.get("runId") or body_json.get("id")
            except Exception:
                job_run_id = text or None

            if not job_run_id:
                # Don't fail the materialization — the trigger went out, the response
                # parse fell through. Customers can correlate by timestamp.
                context.log.warning(
                    f"Precisely /runtask returned no parseable jobRunId. "
                    f"Raw body: {text[:200]!r}"
                )

            metadata: Dict[str, Any] = {
                "precisely_job_id": run_config.job_id,
                "precisely_host": dg.MetadataValue.url(host),
            }
            if job_run_id:
                metadata["precisely_job_run_id"] = job_run_id
            if run_config.parameters:
                metadata["precisely_parameters"] = dg.MetadataValue.json(dict(run_config.parameters))

            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_asset])
