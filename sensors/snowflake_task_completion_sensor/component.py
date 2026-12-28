"""Snowflake task completion sensor.

Polls ``INFORMATION_SCHEMA.TASK_HISTORY`` for a named task and emits
``AssetMaterialization`` for the matching asset_key on each new SUCCESS
row. Optionally fires a ``RunRequest`` for a downstream Dagster job.

Snowflake owns the task's cron schedule; Dagster surfaces those
autonomous runs in the catalog. Pair with
``snowflake_task_execute_asset`` (use the same ``asset_key``) so both
on-demand materializations AND scheduler-fired runs land on the same
catalog asset.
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



class SnowflakeTaskCompletionSensorComponent(Component, Model, Resolvable):
    """Emit AssetMaterialization on each new Snowflake task SUCCESS.

    Example:
        ```yaml
        type: dagster_community_components.SnowflakeTaskCompletionSensorComponent
        attributes:
          sensor_name: refresh_orders_done
          task_name: DAILY_REFRESH_ORDERS
          database: DAGSTER_DEMO
          schema: RAW
          asset_key: snowflake/tasks/refresh_orders   # pair with execute asset
          account_env_var: SNOWFLAKE_ACCOUNT
          user_env_var: SNOWFLAKE_USER
          password_env_var: SNOWFLAKE_PASSWORD
          warehouse_env_var: SNOWFLAKE_WAREHOUSE
        ```
    """

    sensor_name: str = Field(description="Unique sensor name.")
    task_name: str = Field(description="Snowflake task to watch.")
    database: str = Field(description="Snowflake database holding the task.")
    schema_name: str = Field(description="Snowflake schema holding the task.", alias="schema")
    asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional Dagster asset key. When set, the sensor yields "
            "AssetMaterialization(asset_key=...) on each new SUCCESS row "
            "in TASK_HISTORY. Use '/' separators for nested keys."
        ),
    )
    job_name: Optional[str] = Field(
        default=None,
        description=(
            "Optional Dagster job to trigger via RunRequest on each new SUCCESS. "
            "When unset, the sensor is observe-only (AssetMaterialization "
            "without RunRequest)."
        ),
    )

    account_env_var: str = Field(description="Env var with Snowflake account.", json_schema_extra={"ui:widget": "env_var"})
    user_env_var: str = Field(description="Env var with Snowflake username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake password.", json_schema_extra={"ui:widget": "env_var"})
    pat_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake PAT.", json_schema_extra={"ui:widget": "env_var"})
    private_key_path_env_var: Optional[str] = Field(default=None, description="Env var with RSA private key path.", json_schema_extra={"ui:widget": "env_var"})
    private_key_passphrase_env_var: Optional[str] = Field(default=None, description="Env var with private-key passphrase.", json_schema_extra={"ui:widget": "env_var"})
    warehouse_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake warehouse.", json_schema_extra={"ui:widget": "env_var"})
    role_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake role.", json_schema_extra={"ui:widget": "env_var"})

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SnowflakeResourceComponent (resources/snowflake_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "account_env_var/user_env_var/password_env_var/pat_env_var/private_key_path_env_var/warehouse_env_var/role_env_var "
            "fields -- lets one credential serve this component and other components "
            "without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )

    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls.")
    lookback_minutes: int = Field(
        default=10,
        description="How far back to query TASK_HISTORY each tick. Should be ≥ poll interval.",
    )
    default_status: str = Field(default="running", description="'running' or 'stopped'.")

    model_config = {"populate_by_name": True}

    def _connection_kwargs(self) -> Dict[str, Any]:
        import os
        kwargs: Dict[str, Any] = {
            "account": _require_env(self.account_env_var),
            "user": _require_env(self.user_env_var),
            "database": self.database,
            "schema": self.schema_name,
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

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Snowflake Task Completion Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _self = self
        resource_key = self.resource_key
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name,
            required_resource_keys=({resource_key} if resource_key else None),
        )
        def snowflake_task_completion_sensor(context: SensorEvaluationContext, **_resources):
            import contextlib

            _snow_stack = contextlib.ExitStack()
            if resource_key:
                # Credentials/account/warehouse come from the registered dagster-snowflake
                # SnowflakeResource; its get_connection() context manager yields the connection.
                conn = _snow_stack.enter_context(getattr(context.resources, resource_key).get_connection())
            else:
                try:
                    import snowflake.connector
                except ImportError:
                    return SensorResult(skip_reason="snowflake-connector-python not installed")

                try:
                    conn = snowflake.connector.connect(**_self._connection_kwargs())
                except Exception as e:
                    return SensorResult(skip_reason=f"Snowflake connect failed: {e}")

            cursor = conn.cursor()
            try:
                cursor.execute(f"""
                    SELECT query_id, state, scheduled_time, completed_time,
                           error_code, error_message
                    FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
                        TASK_NAME => '{_self.task_name}',
                        SCHEDULED_TIME_RANGE_START =>
                            DATEADD('minute', -{_self.lookback_minutes}, CURRENT_TIMESTAMP())
                    ))
                    WHERE state = 'SUCCEEDED'
                    ORDER BY scheduled_time DESC
                """)
                rows = cursor.fetchall()
            except Exception as e:
                cursor.close()
                conn.close()
                _snow_stack.close()
                # Least-privilege roles (e.g. DAGSTER_RUNNER without MONITOR on
                # the task) may not be able to read INFORMATION_SCHEMA.TASK_HISTORY
                # even if they can EXECUTE TASK. To unblock, grant MONITOR on the
                # task to the role, or use a role with broader privileges for the
                # sensor's connection.
                return SensorResult(
                    skip_reason=(
                        f"Snowflake TASK_HISTORY query failed: {e}. If this is "
                        f"a permission error, grant MONITOR on the task to the "
                        f"role (or use a role with broader privileges for the sensor)."
                    )
                )
            finally:
                pass

            cursor_state = context.cursor or ""
            new_rows = []
            for row in rows:
                qid = row[0]
                if qid == cursor_state:
                    break  # we've already processed this and everything older
                new_rows.append(row)

            cursor.close()
            conn.close()
            _snow_stack.close()

            if not new_rows:
                return SensorResult(skip_reason=f"No new SUCCEEDED rows for {_self.task_name}")

            asset_events = []
            run_requests = []
            for row in reversed(new_rows):  # emit oldest-first for chronological order
                qid, state, sched_t, comp_t, err_code, err_msg = row
                if _self.asset_key:
                    asset_events.append(AssetMaterialization(
                        asset_key=dg.AssetKey(_self.asset_key.split("/")),
                        description=f"Snowflake task {_self.task_name} → {state}",
                        metadata={
                            "task_name": _self.task_name,
                            "database": _self.database,
                            "schema": _self.schema_name,
                            "query_id": qid,
                            "state": state,
                            "scheduled_time": str(sched_t) if sched_t else None,
                            "completed_time": str(comp_t) if comp_t else None,
                        },
                    ))
                if _self.job_name:
                    run_requests.append(_for_any_job(RunRequest(
                        run_key=qid,
                        run_config={"ops": {"config": {
                            "snowflake_task_name": _self.task_name,
                            "snowflake_query_id": qid,
                        }}},
                    )))

            # Latest query_id becomes the new cursor.
            newest_qid = new_rows[0][0]
            return SensorResult(
                asset_events=asset_events or None,
                run_requests=run_requests or None,
                cursor=newest_qid,
            )

        return Definitions(sensors=[snowflake_task_completion_sensor])
