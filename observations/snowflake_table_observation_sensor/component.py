"""Snowflake Table Observation Sensor Component.

Polls a Snowflake table on a schedule and emits an AssetObservation tagged
with a DataVersion (`f"{row_count}-{created_on}"`). Downstream
AutomationCondition.newly_updated() / .eager() fires when the DataVersion
changes.

When resource_key is set, `.observe(source)` is called (source is
`"database.schema.table"`) and the resource controls DataVersion + metadata.
"""
import contextlib
from typing import Any, Optional
import dagster as dg
from dagster import AssetKey, AssetMaterialization, AssetObservation, MetadataValue, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from pydantic import Field

class SnowflakeTableObservationSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Emit health observations for an external Snowflake table."""
    sensor_name: str = Field(description="Unique sensor name")
    asset_key: str = Field(description="Asset key of the ExternalSnowflakeTableAsset to observe")
    account: str = Field(default="", description="Snowflake account identifier")
    database: str = Field(description="Snowflake database")
    schema_name: str = Field(description="Snowflake schema")
    table_name: str = Field(description="Snowflake table")
    username_env_var: str = Field(default="", description="Env var with Snowflake username", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with password", json_schema_extra={"ui:widget": "env_var"})
    # SSO / keypair / PAT alternatives — for accounts where password auth is
    # disabled. Leave password_env_var unset and use one of these.
    authenticator: Optional[str] = Field(
        default=None,
        description="Snowflake authenticator: 'SNOWFLAKE_JWT' (keypair), 'externalbrowser' (SSO), 'oauth', etc.",
    )
    private_key_file_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the path to a PEM RSA private key file (for authenticator='SNOWFLAKE_JWT').",
        json_schema_extra={"ui:widget": "env_var"},
    )
    private_key_file_pwd_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the passphrase for an encrypted private key file (optional).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding an OAuth / PAT token (with authenticator='oauth' or PAT).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    warehouse: Optional[str] = Field(default=None, description="Snowflake warehouse to use")
    check_interval_seconds: int = Field(default=300, description="Seconds between health checks")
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
            "Run an extra `SELECT * LIMIT preview_rows` against the table and "
            "include the result as a markdown preview on the AssetObservation."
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
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster UI "
            "and downstream AutomationCondition.eager() fires naturally on "
            "parent updates. When False, emit AssetObservation — free of "
            "Dagster+ credit charges, but the target asset renders as "
            "observed-external (dashed border, gray) and downstream "
            "conditions that gate on ~any_deps_missing() (including "
            "eager()) will not fire. Both event types carry the same "
            "dagster/data_version tag."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Snowflake Table Observation Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.resource_key or self.account):
            raise ValueError("snowflake_table_observation_sensor: choose a connection (resource_key) or fill in account.")
        _self = self
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.check_interval_seconds,
            required_resource_keys=required_resource_keys,
            asset_selection=dg.AssetSelection.keys(
                dg.AssetKey.from_user_string(_self.asset_key)
            ),
        )
        def _sf_obs(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if _self.emit_materialization else AssetObservation
            # ── Resource-backed path ────────────────────────────────────────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    source = f"{_self.database}.{_self.schema_name}.{_self.table_name}"
                    observed: dict[str, Any] = dict(client.observe(source))
                except Exception as e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {e}")
                    return SensorResult(skip_reason=f"resource observe failed: {e}")
                data_version = str(observed.pop("data_version", ""))
                return SensorResult(asset_events=[_event_cls(
                    asset_key=AssetKey.from_user_string(_self.asset_key),
                    metadata=observed,
                    tags={DATA_VERSION_TAG: data_version} if data_version else None,
                )])

            # ── Native snowflake-connector-python path ──────────────────────
            import os
            try:
                import snowflake.connector
            except ImportError:
                return SensorResult(skip_reason="snowflake-connector-python not installed")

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
                return SensorResult(skip_reason=f"Connect failed: {e}")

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
                return SensorResult(skip_reason=f"Query failed: {e}")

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
                        metadata["preview"] = MetadataValue.md(df.to_markdown(index=False))
                except Exception as e:
                    context.log.warning(f"Preview query failed: {e}")
            opened.close()
            return SensorResult(asset_events=[_event_cls(
                asset_key=AssetKey.from_user_string(_self.asset_key),
                metadata=metadata,
                tags={DATA_VERSION_TAG: data_version},
            )])

        return dg.Definitions(sensors=[_sf_obs])
