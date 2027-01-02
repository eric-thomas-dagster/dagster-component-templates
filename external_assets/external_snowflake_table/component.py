"""External Snowflake Table Asset Component.

Set `create_observation_sensor: true` to also get the polling sensor that
`snowflake_table_observation_sensor` provides standalone -- one component,
one YAML, asset + sensor wired together automatically. The standalone
sensor component is unaffected and still exists for cases where the
sensor needs to observe an asset_key defined elsewhere.
"""
import contextlib
import re
from typing import Any, Dict, List, Optional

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


class ExternalSnowflakeTableAsset(dg.Component, dg.Model, dg.Resolvable):
    """Declare a Snowflake table as an observable external asset.

    Supports partitioning — useful when the Snowflake table is itself
    partitioned (date-partitioned tables, multi-tenant warehouses) and
    downstream Dagster assets need to materialize one partition at a time.

    Example (multi-tenant):
        ```yaml
        type: dagster_community_components.ExternalSnowflakeTableAsset
        attributes:
          asset_key: snowflake/raw/tenant_orders
          account: myorg-us-east-1
          database: RAW
          schema_name: PUBLIC
          table_name: TENANT_ORDERS
          partition_type: dynamic
          dynamic_partition_name: tenants
          group_name: snowflake_sources
        ```
    """
    asset_key: str = Field(description="Dagster asset key")
    account: str = Field(default="", description="Snowflake account identifier (e.g. myorg-us-east-1)")
    database: str = Field(description="Snowflake database name")
    schema_name: str = Field(description="Snowflake schema name")
    table_name: str = Field(description="Snowflake table name")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    description: Optional[str] = Field(default=None, description="Human-readable description")
    deps: Optional[List[str]] = Field(
        default=None,
        description=(
            "Upstream asset keys this external table depends on (e.g. the exports that feed it). "
            "Accepts a comma-separated string or a list, same as other components in this registry."
        ),
    )

    create_observation_sensor: bool = Field(
        default=False,
        description=(
            "Also create the polling sensor that keeps this external asset's health/data-version "
            "current (same logic as the standalone snowflake_table_observation_sensor component). "
            "When False (default), this component only declares the AssetSpec -- pair it with a "
            "separate snowflake_table_observation_sensor component yourself if you want observation."
        ),
    )
    sensor_name: Optional[str] = Field(
        default=None,
        description="Unique sensor name. Defaults to '{asset_key}__observation_sensor'. Only used when create_observation_sensor=True.",
    )
    username_env_var: str = Field(
        default="",
        description="Env var with Snowflake username. Only used when create_observation_sensor=True.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var with password. Only used when create_observation_sensor=True.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    authenticator: Optional[str] = Field(
        default=None,
        description=(
            "Snowflake authenticator: 'SNOWFLAKE_JWT' (keypair), 'externalbrowser' (SSO), 'oauth', etc. "
            "Only used when create_observation_sensor=True."
        ),
    )
    private_key_file_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding the path to a PEM RSA private key file (for authenticator='SNOWFLAKE_JWT'). "
            "Only used when create_observation_sensor=True."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    private_key_file_pwd_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding the passphrase for an encrypted private key file (optional). "
            "Only used when create_observation_sensor=True."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    token_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding an OAuth / PAT token (with authenticator='oauth' or PAT). "
            "Only used when create_observation_sensor=True."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    warehouse: Optional[str] = Field(
        default=None,
        description="Snowflake warehouse to use. Only used when create_observation_sensor=True.",
    )
    check_interval_seconds: int = Field(
        default=300,
        description="Seconds between health checks. Only used when create_observation_sensor=True.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Snowflake connection in this project. Its login is used instead of the "
            "connection settings here. A resource written in Python with .observe(source) -> "
            "{'data_version': ..., **metadata} also works, and is asked instead."
        ),
    )
    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Run an extra `SELECT * LIMIT preview_rows` against the table and include the result as a "
            "markdown preview on the AssetObservation. Only used when create_observation_sensor=True."
        ),
    )
    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description="Rows in the preview SELECT when include_preview_metadata=True.",
    )
    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), the sensor emits AssetMaterialization (asset shows healthy/green, "
            "downstream AutomationCondition.eager() fires on parent updates). When False, emits "
            "AssetObservation instead (no Dagster+ credit charge, but eager()-style conditions won't "
            "fire). Only used when create_observation_sensor=True."
        ),
    )

    # ── Partition fields (canonical shape across the registry) ──────────
    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition type: 'daily' | 'weekly' | 'monthly' | 'hourly' | 'static' | "
            "'dynamic' | 'multi' (legacy date×static), or None for unpartitioned. "
            "For richer multi-axis combinations, use partition_dimensions."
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
        description="ISO start date for time-based partition types (e.g. '2024-01-01'). Required for daily/weekly/monthly/hourly.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static / multi partition types (e.g. 'us,eu,apac').",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description=(
            "Name argument for DynamicPartitionsDefinition (when partition_type='dynamic'). "
            "Runtime tooling uses this to register/read keys, e.g. 'tenants'."
        ),
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Multi-axis partition spec. List of dim dicts: "
            "[{name, type: daily|weekly|monthly|hourly|static|dynamic, start, values, dynamic_partition_name}]. "
            "Overrides the flat fields when set. Use this for (tenant, date), "
            "(static, static), (dynamic, date), etc."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps',), csv=('partition_values',), tags=())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='External Snowflake Table Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.resource_key or self.account):
            raise ValueError("external_snowflake_table: choose a connection (resource_key) or fill in account.")
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        spec = dg.AssetSpec(
            key=dg.AssetKey.from_user_string(self.asset_key),
            group_name=self.group_name,
            description=self.description or f"Snowflake {self.database}.{self.schema_name}.{self.table_name}",
            kinds={"snowflake", "sql", "table"},
            metadata={
                "account": self.account,
                "database": self.database,
                "schema": self.schema_name,
                "table": self.table_name,
                "dagster/uri": f"snowflake://{self.account}/{self.database}/{self.schema_name}/{self.table_name}",
                "dagster.observability_type": "external",
            },
            partitions_def=partitions_def,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
        )

        if not self.create_observation_sensor:
            return dg.Definitions(assets=[spec])

        _self = self
        sensor_name = self.sensor_name or f"{re.sub(r'[^A-Za-z0-9_]+', '_', self.asset_key).strip('_')}__observation_sensor"
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()

        @dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=self.check_interval_seconds,
            required_resource_keys=required_resource_keys,
            asset_selection=dg.AssetSelection.keys(dg.AssetKey.from_user_string(self.asset_key)),
        )
        def _sf_obs(context: dg.SensorEvaluationContext, **_resources):
            import os
            from dagster._core.definitions.data_version import DATA_VERSION_TAG
            _event_cls = dg.AssetMaterialization if _self.emit_materialization else dg.AssetObservation

            # ── Resource-backed path ────────────────────────────────────────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return dg.SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    source = f"{_self.database}.{_self.schema_name}.{_self.table_name}"
                    observed: dict[str, Any] = dict(client.observe(source))
                except Exception as e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {e}")
                    return dg.SensorResult(skip_reason=f"resource observe failed: {e}")
                data_version = str(observed.pop("data_version", ""))
                return dg.SensorResult(asset_events=[_event_cls(
                    asset_key=dg.AssetKey.from_user_string(_self.asset_key),
                    metadata=observed,
                    tags={DATA_VERSION_TAG: data_version} if data_version else None,
                )])

            # ── Native snowflake-connector-python path ──────────────────────
            try:
                import snowflake.connector
            except ImportError:
                return dg.SensorResult(skip_reason="snowflake-connector-python not installed")

            username = os.environ.get(_self.username_env_var, "")
            password = os.environ.get(_self.password_env_var, "") if _self.password_env_var else ""
            opened = contextlib.ExitStack()  # closes the connection, however it was opened
            try:
                conn_kwargs = {
                    "account": _self.account,
                    "user": username,
                    "database": _self.database,
                    "schema": _self.schema_name,
                }
                if _self.warehouse:
                    conn_kwargs["warehouse"] = _self.warehouse
                if _self.authenticator:
                    conn_kwargs["authenticator"] = _self.authenticator
                    if _self.private_key_file_env_var:
                        pk_path = os.environ.get(_self.private_key_file_env_var)
                        if pk_path:
                            conn_kwargs["private_key_file"] = pk_path
                        if _self.private_key_file_pwd_env_var:
                            pk_pwd = os.environ.get(_self.private_key_file_pwd_env_var)
                            if pk_pwd:
                                conn_kwargs["private_key_file_pwd"] = pk_pwd
                    elif _self.token_env_var:
                        tok = os.environ.get(_self.token_env_var)
                        if tok:
                            conn_kwargs["token"] = tok
                elif password:
                    conn_kwargs["password"] = password
                if connection is not None:
                    conn = opened.enter_context(connection.get_connection())
                else:
                    conn = snowflake.connector.connect(**conn_kwargs)
                    opened.callback(conn.close)
                cursor = conn.cursor()
            except Exception as e:
                return dg.SensorResult(skip_reason=f"Connect failed: {e}")

            try:
                # Row count via direct COUNT(*) on the table — works for any
                # role with SELECT.
                cursor.execute(f"SELECT COUNT(*) FROM {_self.database}.{_self.schema_name}.{_self.table_name}")
                row_count = cursor.fetchone()[0]
                # Table info via SHOW TABLES — works for any role with USAGE on
                # the schema; INFORMATION_SCHEMA.TABLES can be invisible to
                # least-privilege roles.
                cursor.execute(f"SHOW TABLES LIKE '{_self.table_name}' IN SCHEMA {_self.database}.{_self.schema_name}")
                info = cursor.fetchone()
                info_cols = [c[0].lower() for c in cursor.description] if info else []
                info_dict = dict(zip(info_cols, info)) if info else {}
            except Exception as e:
                opened.close()
                return dg.SensorResult(skip_reason=f"Query failed: {e}")

            created_on = str(info_dict.get("created_on", "")) if info_dict else ""
            data_version = f"{row_count}-{created_on}"
            metadata: dict[str, Any] = {
                "dagster/row_count": row_count,
                "row_count": row_count,
                "database": _self.database,
                "schema": _self.schema_name,
                "table": _self.table_name,
            }
            if info_dict:
                # Surface the SHOW TABLES fields that are universally useful
                # (works for any role that could see the table at all).
                metadata.update({
                    k: info_dict[k] for k in ("bytes", "owner", "kind") if k in info_dict
                })
                if created_on:
                    metadata["created_on"] = created_on
            if _self.include_preview_metadata and row_count > 0:
                try:
                    fqn = f"{_self.database}.{_self.schema_name}.{_self.table_name}"
                    cursor.execute(f"SELECT * FROM {fqn} LIMIT {_self.preview_rows}")
                    cols = [d[0] for d in cursor.description]
                    rows = cursor.fetchall()
                    if rows:
                        import pandas as pd
                        df = pd.DataFrame(rows, columns=cols)
                        metadata["preview"] = dg.MetadataValue.md(df.to_markdown(index=False))
                except Exception as e:
                    context.log.warning(f"Preview query failed: {e}")
            opened.close()
            return dg.SensorResult(asset_events=[_event_cls(
                asset_key=dg.AssetKey.from_user_string(_self.asset_key),
                metadata=metadata,
                tags={DATA_VERSION_TAG: data_version},
            )])

        return dg.Definitions(assets=[spec], sensors=[_sf_obs])
