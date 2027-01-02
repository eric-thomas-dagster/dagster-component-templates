"""Snowflake Dynamic Table — refresh asset.

Materializes by calling ``ALTER DYNAMIC TABLE <db>.<schema>.<name> REFRESH``
on a named, existing Snowflake dynamic table. Pulls scheduling_state +
last_refresh_status into materialization metadata.

Single-entity counterpart to the auto-discovered dynamic-table assets in
``snowflake_workspace``.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from dagster import (
    AssetExecutionContext,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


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



def _emit_query_perf(cursor, query_id) -> dict:
    """Per-query Snowflake perf metrics as plottable MetadataValue.int/float fields.

    Dagster auto-plots numeric metadata on each asset's Plots tab; calling
    this after every ``cursor.execute()`` adds a time-series of duration,
    rows produced, bytes scanned, credits used, partition pruning.
    """
    if not query_id:
        return {}
    try:
        cursor.execute(
            "SELECT total_elapsed_time, rows_produced, bytes_scanned, "
            "       bytes_spilled_to_local_storage, "
            "       credits_used_cloud_services, "
            "       partitions_scanned, partitions_total "
            f"FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_QUERY_ID('{query_id}'))"
        )
        row = cursor.fetchone()
        if not row:
            return {}
        return {
            "snowflake/query_duration_ms":   MetadataValue.int(int(row[0] or 0)),
            "snowflake/rows_produced":       MetadataValue.int(int(row[1] or 0)),
            "snowflake/bytes_scanned":       MetadataValue.int(int(row[2] or 0)),
            "snowflake/bytes_spilled_local": MetadataValue.int(int(row[3] or 0)),
            "snowflake/credits_used":        MetadataValue.float(float(row[4] or 0.0)),
            "snowflake/partitions_scanned":  MetadataValue.int(int(row[5] or 0)),
            "snowflake/partitions_total":    MetadataValue.int(int(row[6] or 0)),
        }
    except Exception:
        return {}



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


class SnowflakeDynamicTableRefreshAssetComponent(Component, Model, Resolvable):
    """Materialize by ALTER DYNAMIC TABLE ... REFRESH on a named dynamic table.

    Example:
        ```yaml
        type: dagster_community_components.SnowflakeDynamicTableRefreshAssetComponent
        attributes:
          asset_key: snowflake/dt/customer_summary
          dynamic_table_name: CUSTOMER_SUMMARY
          database: DAGSTER_DEMO
          schema: ANALYTICS
          account_env_var: SNOWFLAKE_ACCOUNT
          user_env_var: SNOWFLAKE_USER
          password_env_var: SNOWFLAKE_PASSWORD
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'snowflake/dt/customer_summary').")
    dynamic_table_name: str = Field(description="Name of the dynamic table.")
    database: str = Field(description="Snowflake database holding the DT.")
    schema_name: str = Field(description="Snowflake schema holding the DT.", alias="schema")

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

    group_name: Optional[str] = Field(default="snowflake", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'snowflake').")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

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
        return ComponentFormConfig(label='Snowflake Dynamic Table Refresh Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("snowflake")

        resource_key = self.resource_key

        @asset(
            key=dg.AssetKey(self.asset_key.split("/")),
            description=self.description or (
                f"Snowflake dynamic table: "
                f"{self.database}.{self.schema_name}.{self.dynamic_table_name}"
            ),
            group_name=self.group_name,
            kinds=kinds,
            owners=self.owners,
            tags=self.asset_tags,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=({resource_key} if resource_key else None),
        )
        def snowflake_dynamic_table_refresh_asset(context: AssetExecutionContext) -> MaterializeResult:
            try:
                import snowflake.connector
            except ImportError:
                raise ImportError(
                    "snowflake_dynamic_table_refresh_asset requires "
                    "'snowflake-connector-python'. Install with: "
                    "pip install snowflake-connector-python"
                )

            import contextlib

            fqn = f"{_self.database}.{_self.schema_name}.{_self.dynamic_table_name}"
            _snow_stack = contextlib.ExitStack()
            if resource_key:
                # Credentials/account/warehouse come from the registered dagster-snowflake
                # SnowflakeResource; its get_connection() context manager yields the connection.
                conn = _snow_stack.enter_context(getattr(context.resources, resource_key).get_connection())
            else:
                conn = snowflake.connector.connect(**_self._connection_kwargs())
            cursor = conn.cursor()
            try:
                context.log.info(f"ALTER DYNAMIC TABLE {fqn} REFRESH")
                cursor.execute(f"ALTER DYNAMIC TABLE {fqn} REFRESH")
                refresh_sfqid = cursor.sfqid

                metadata: Dict[str, Any] = {
                    "dynamic_table_fqn": fqn,
                    "dynamic_table_name": _self.dynamic_table_name,
                    "database": _self.database,
                    "schema": _self.schema_name,
                }
                # Per-run numeric perf trace (auto-plots on Plots tab).
                metadata.update(_emit_query_perf(cursor, refresh_sfqid))

                # SHOW DYNAMIC TABLES (not INFORMATION_SCHEMA.DYNAMIC_TABLES) —
                # INFORMATION_SCHEMA can be invisible to least-privilege roles
                # (e.g. DAGSTER_RUNNER) even with USAGE on the database. SHOW
                # only requires USAGE on the schema + any privilege on the DT.
                # Wrap in try/except so refresh still wins even if SHOW fails.
                try:
                    cursor.execute(
                        f"SHOW DYNAMIC TABLES LIKE '{_self.dynamic_table_name}' "
                        f"IN SCHEMA {_self.database}.{_self.schema_name}"
                    )
                    row = cursor.fetchone()
                    if row:
                        columns = [c[0].lower() for c in cursor.description]
                        rd = dict(zip(columns, row))
                        metadata.update({
                            "scheduling_state": rd.get("scheduling_state"),
                            "last_refresh_status": rd.get("last_refresh_state"),
                            "target_lag": rd.get("target_lag"),
                            "refresh_mode": rd.get("refresh_mode"),
                            "owner": rd.get("owner"),
                        })
                        # Numeric fields → plottable.
                        if rd.get("rows") is not None:
                            metadata["snowflake/rows"] = MetadataValue.int(int(rd["rows"]))
                        if rd.get("bytes") is not None:
                            metadata["snowflake/bytes"] = MetadataValue.int(int(rd["bytes"]))
                except Exception as exc:
                    context.log.warning(
                        f"Could not read DT metadata for {_self.dynamic_table_name}: {exc}. "
                        f"Refresh succeeded; emitting asset without enriched metadata."
                    )
                return MaterializeResult(metadata=metadata)
            finally:
                cursor.close()
                conn.close()
                _snow_stack.close()

        return Definitions(assets=[snowflake_dynamic_table_refresh_asset])
