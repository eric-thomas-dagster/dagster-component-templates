"""Snowflake OpenFlow status sensor.

Polls ``SNOWFLAKE.TELEMETRY.EVENTS`` for openflow_metric rows belonging
to a named flow (process_group_name) and emits ``AssetMaterialization``
when the flow's most recent activity timestamp advances beyond the
sensor cursor. Optionally fires a ``RunRequest`` for downstream Dagster
work.

OpenFlow owns the schedule; Dagster surfaces its activity in the catalog.
Pair with ``external_snowflake_openflow_flow`` (same ``asset_key``) for
the catalog node + materialization history pattern.
"""
from typing import Any, Dict, Optional

import dagster as dg
from dagster import (
    AssetMaterialization,
    Component,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field


# BEGIN run settings helper (inlined per sensor; keep copies identical, see tests/test_sensor_starts_any_job.py)
def _for_any_job(request):
    """The run request, with settings any job can take.

    Without an op_name, what happened was put on an op called "config". Dagster allows no op of that name, so every such
    run failed before it started. The run gets the same values as JSON in its tag "sensor/event" instead. A tag has to be
    short, so past 4,000 characters the longest values are left out and named in "left_out"."""
    import json

    settings = dict(request.run_config or {})
    ops = dict(settings.get("ops") or {})
    if "config" not in ops:
        return request
    event = ops.pop("config")
    event = event.get("config", event) if isinstance(event, dict) else event
    settings = {**settings, "ops": ops} if ops else {k: v for k, v in settings.items() if k != "ops"}
    text, left_out = json.dumps(event, default=str), []
    while len(text) > 4000 and isinstance(event, dict) and event:
        longest = max(event, key=lambda name: len(json.dumps(event[name], default=str)))
        event = {name: value for name, value in event.items() if name != longest}
        left_out.append(longest)
        text = json.dumps({**event, "left_out": left_out}, default=str)
    return type(request)(
        run_key=request.run_key,
        run_config=settings,
        tags={**request.tags, "sensor/event": text[:4000]},
        job_name=request.job_name,
        partition_key=request.partition_key,
    )
# END run settings helper


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value



class SnowflakeOpenflowStatusSensorComponent(Component, Model, Resolvable):
    """Emit AssetMaterialization on each new OpenFlow telemetry activity for a named flow.

    Example:
        ```yaml
        type: dagster_community_components.SnowflakeOpenflowStatusSensorComponent
        attributes:
          sensor_name: customer_sync_done
          flow_name: customer_sync
          asset_key: snowflake/openflow/customer_sync
          account_env_var: SNOWFLAKE_ACCOUNT
          user_env_var: SNOWFLAKE_USER
          password_env_var: SNOWFLAKE_PASSWORD
          warehouse_env_var: SNOWFLAKE_WAREHOUSE
        ```
    """

    sensor_name: str = Field(description="Unique sensor name.")
    flow_name: str = Field(description="OpenFlow process-group name.")
    asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional Dagster asset key. When set, the sensor yields "
            "AssetMaterialization(asset_key=...) when the flow's most recent "
            "activity timestamp advances past the cursor."
        ),
    )
    job_name: Optional[str] = Field(
        default=None,
        description="Optional Dagster job to trigger via RunRequest on each activity advance.",
    )

    account_env_var: str = Field(default="SNOWFLAKE_ACCOUNT", description="Env var with Snowflake account.", json_schema_extra={"ui:widget": "env_var"})
    user_env_var: str = Field(default="SNOWFLAKE_USER", description="Env var with Snowflake username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake password.", json_schema_extra={"ui:widget": "env_var"})
    pat_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake PAT.", json_schema_extra={"ui:widget": "env_var"})
    private_key_path_env_var: Optional[str] = Field(default=None, description="Env var with RSA private key path.", json_schema_extra={"ui:widget": "env_var"})
    private_key_passphrase_env_var: Optional[str] = Field(default=None, description="Env var with private-key passphrase.", json_schema_extra={"ui:widget": "env_var"})
    warehouse_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake warehouse.", json_schema_extra={"ui:widget": "env_var"})
    role_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake role.", json_schema_extra={"ui:widget": "env_var"})

    minimum_interval_seconds: int = Field(default=120, description="Seconds between Telemetry polls.")
    lookback_minutes: int = Field(default=15, description="How far back to query TELEMETRY each tick.")
    default_status: str = Field(default="running", description="'running' or 'stopped'.")

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SnowflakeResourceComponent (resources/snowflake_resource). When set, "
            "connection credentials are read from that resource at run time instead of the inline "
            "account_env_var/user_env_var/password_env_var/etc. fields -- lets one credential serve this sensor and "
            "other components without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged; also leaves the _connect() demo/test override seam intact)."
        ),
    )

    def _connection_kwargs(self) -> Dict[str, Any]:
        import os
        kwargs: Dict[str, Any] = {
            "account": _require_env(self.account_env_var),
            "user": _require_env(self.user_env_var),
        }
        if self.warehouse_env_var:
            kwargs["warehouse"] = os.environ.get(self.warehouse_env_var, "")
        if self.role_env_var:
            kwargs["role"] = os.environ.get(self.role_env_var, "")
        if self.pat_env_var and os.environ.get(self.pat_env_var):
            kwargs["password"] = _require_env(self.pat_env_var)
        elif self.private_key_path_env_var and os.environ.get(self.private_key_path_env_var):
            kwargs["private_key_file"] = _require_env(self.private_key_path_env_var)
            if self.private_key_passphrase_env_var:
                kwargs["private_key_file_pwd"] = os.environ.get(self.private_key_passphrase_env_var, "")
            kwargs["authenticator"] = "snowflake_jwt"
        elif self.password_env_var:
            kwargs["password"] = os.environ.get(self.password_env_var, "")
        return kwargs

    def _connect(self):
        """Single seam point for the Snowflake connection -- a demo/test subclass can
        override just this method to return a fake connection, instead of needing real
        Snowflake credentials just to exercise the sensor's query/cursor logic."""
        import snowflake.connector

        return snowflake.connector.connect(**self._connection_kwargs())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Snowflake Openflow Status Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _self = self
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name,
            required_resource_keys=required_resource_keys,
        )
        def snowflake_openflow_status_sensor(context: SensorEvaluationContext, **_resources):
            try:
                import snowflake.connector  # noqa: F401
            except ImportError:
                return SensorResult(skip_reason="snowflake-connector-python not installed")

            import contextlib

            _snow_stack = contextlib.ExitStack()
            try:
                if resource_key:
                    # Credentials/account/warehouse come from the registered dagster-snowflake
                    # SnowflakeResource; its get_connection() context manager yields the connection.
                    conn = _snow_stack.enter_context(getattr(context.resources, resource_key).get_connection())
                else:
                    conn = _self._connect()
            except Exception as e:
                _snow_stack.close()
                return SensorResult(skip_reason=f"Snowflake connect failed: {e}")

            cursor = conn.cursor()
            try:
                cursor.execute(f"""
                    SELECT MAX(TIMESTAMP) AS latest_activity,
                           COUNT(*) AS event_count,
                           MAX(RECORD['runtime_id']::STRING) AS runtime_id
                    FROM SNOWFLAKE.TELEMETRY.EVENTS
                    WHERE RECORD_TYPE = 'openflow_metric'
                      AND RECORD['process_group_name']::STRING = '{_self.flow_name}'
                      AND TIMESTAMP >=
                          DATEADD('minute', -{_self.lookback_minutes}, CURRENT_TIMESTAMP())
                """)
                row = cursor.fetchone()
            except Exception as e:
                cursor.close()
                conn.close()
                _snow_stack.close()
                return SensorResult(skip_reason=f"OpenFlow TELEMETRY query failed: {e}")

            cursor.close()
            conn.close()
            _snow_stack.close()

            if not row or row[0] is None:
                return SensorResult(skip_reason=f"No telemetry for OpenFlow flow {_self.flow_name}")

            latest_activity, event_count, runtime_id = row
            cursor_key = str(latest_activity)
            prev_cursor = context.cursor or ""

            if cursor_key == prev_cursor:
                return SensorResult(skip_reason=f"No new telemetry since {prev_cursor}")

            asset_events = []
            if _self.asset_key:
                asset_events.append(AssetMaterialization(
                    asset_key=dg.AssetKey(_self.asset_key.split("/")),
                    description=f"OpenFlow flow {_self.flow_name} activity",
                    metadata={
                        "openflow_flow_name": _self.flow_name,
                        "openflow_runtime_id": runtime_id,
                        "latest_activity": cursor_key,
                        "event_count_in_window": int(event_count or 0),
                        "lookback_minutes": _self.lookback_minutes,
                    },
                ))

            run_requests = []
            if _self.job_name:
                run_requests.append(_for_any_job(RunRequest(
                    run_key=cursor_key,
                    run_config={"ops": {"config": {
                        "openflow_flow_name": _self.flow_name,
                        "openflow_runtime_id": runtime_id,
                        "openflow_latest_activity": cursor_key,
                    }}},
                )))

            return SensorResult(
                asset_events=asset_events or None,
                run_requests=run_requests or None,
                cursor=cursor_key,
            )

        return Definitions(sensors=[snowflake_openflow_status_sensor])
