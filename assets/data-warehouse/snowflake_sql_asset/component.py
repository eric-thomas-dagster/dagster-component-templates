"""SnowflakeSqlAssetComponent (deprecated: use sql_asset).

sql_asset now runs on snowflake_resource and has everything this component had:
`num_statements: 0` is the Snowflake connector's multi-statement switch, the session_* fields
are `pre_sql` USE statements, and `parameters` / retries / pool / timeout_seconds are the same.
This class keeps its fields so existing YAML loads, and builds its asset by delegating to
SqlAssetComponent (with an inline-credentials connection resource bound to the asset when the
*_env_var fields are used instead of resource_key).
"""
import importlib.util
import warnings
from pathlib import Path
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


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset. Same
    helper as snowflake_stored_procedure_call_asset (duplicated, not imported -- components are
    self-contained)."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _connection_kwargs(cfg) -> Dict[str, Any]:
    """snowflake.connector.connect() kwargs from the *_env_var fields of `cfg` (the component or
    the inline resource below), read at run time."""
    import os
    kwargs: Dict[str, Any] = {
        "account": _require_env(cfg.account_env_var),
        "user": _require_env(cfg.user_env_var),
    }
    if cfg.warehouse_env_var:
        kwargs["warehouse"] = os.environ.get(cfg.warehouse_env_var, "")
    if cfg.role_env_var:
        kwargs["role"] = os.environ.get(cfg.role_env_var, "")
    if cfg.pat_env_var and os.environ.get(cfg.pat_env_var):
        kwargs["password"] = _require_env(cfg.pat_env_var)
    elif cfg.private_key_path_env_var and os.environ.get(cfg.private_key_path_env_var):
        kwargs["private_key_file"] = _require_env(cfg.private_key_path_env_var)
        if cfg.private_key_passphrase_env_var:
            kwargs["private_key_file_pwd"] = os.environ.get(cfg.private_key_passphrase_env_var, "")
        kwargs["authenticator"] = "snowflake_jwt"
    elif cfg.password_env_var:
        kwargs["password"] = os.environ.get(cfg.password_env_var, "")
    return kwargs


class _InlineSnowflakeConnection(dg.ConfigurableResource):
    """The connection the inline *_env_var fields describe, in the shape sql_asset reads:
    get_connection() returns a raw snowflake.connector connection (sql_asset closes it)."""

    account_env_var: str
    user_env_var: str
    password_env_var: Optional[str] = None
    pat_env_var: Optional[str] = None
    private_key_path_env_var: Optional[str] = None
    private_key_passphrase_env_var: Optional[str] = None
    warehouse_env_var: Optional[str] = None
    role_env_var: Optional[str] = None

    def get_connection(self):
        import snowflake.connector
        return snowflake.connector.connect(**_connection_kwargs(self))


_SQL_ASSET_CACHE: Dict[str, Any] = {}


def _sql_asset_component_class():
    """SqlAssetComponent from the sibling sql_asset/component.py (both ship side by side under
    assets/data-warehouse/), else from the installed dagster_community_components package."""
    cls = _SQL_ASSET_CACHE.get("cls")
    if cls is not None:
        return cls
    path = Path(__file__).resolve().parent.parent / "sql_asset" / "component.py"
    if path.exists():
        spec = importlib.util.spec_from_file_location("_snowflake_sql_asset_delegate_sql_asset", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        cls = mod.SqlAssetComponent
    else:
        from dagster_community_components import SqlAssetComponent as cls
    _SQL_ASSET_CACHE["cls"] = cls
    return cls


class SnowflakeSqlAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use `sql_asset` (SqlAssetComponent) with `resource_key` pointing at a
    snowflake_resource. Runs one or more SQL statements against Snowflake as a Dagster asset."""

    asset_key: str = Field(description="Dagster asset key (e.g. 'snowflake/transforms/rollup').")

    sql: Optional[str] = Field(default=None, description="SQL text. May contain multiple ;-separated statements -- executed via Snowflake's real num_statements mechanism, not naive string splitting. Set exactly one of sql / sql_file / sql_statements.")
    sql_file: Optional[str] = Field(default=None, description="Path (relative to the Dagster process working directory) to a .sql file, read and treated the same as `sql`. Set exactly one of sql / sql_file / sql_statements.")
    sql_statements: Optional[List[str]] = Field(default=None, description="Explicit list of statements, each run as its own cursor.execute() call -- no splitting ambiguity. Set exactly one of sql / sql_file / sql_statements.")
    parameters: Optional[Dict[str, Any]] = Field(default=None, description="Bind parameters applied to every statement (cursor.execute(stmt, parameters)), pyformat style (e.g. a statement containing %(my_param)s).")

    session_warehouse: Optional[str] = Field(default=None, description="If set, runs 'USE WAREHOUSE <value>' before the main SQL -- a per-run override, distinct from warehouse_env_var (used when first connecting).")
    session_database: Optional[str] = Field(default=None, description="If set, runs 'USE DATABASE <value>' before the main SQL.")
    session_schema: Optional[str] = Field(default=None, description="If set, runs 'USE SCHEMA <value>' before the main SQL.")
    session_role: Optional[str] = Field(default=None, description="If set, runs 'USE ROLE <value>' before the main SQL.")

    account_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake account. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    user_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake username. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake password.", json_schema_extra={"ui:widget": "env_var"})
    pat_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake PAT.", json_schema_extra={"ui:widget": "env_var"})
    private_key_path_env_var: Optional[str] = Field(default=None, description="Env var with RSA private key path.", json_schema_extra={"ui:widget": "env_var"})
    private_key_passphrase_env_var: Optional[str] = Field(default=None, description="Env var with private-key passphrase.", json_schema_extra={"ui:widget": "env_var"})
    warehouse_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake warehouse (used when first connecting).", json_schema_extra={"ui:widget": "env_var"})
    role_env_var: Optional[str] = Field(default=None, description="Env var with Snowflake role (used when first connecting).", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SnowflakeResourceComponent (resources/snowflake_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "account_env_var/user_env_var/password_env_var/pat_env_var/private_key_path_env_var/warehouse_env_var/role_env_var "
            "fields -- lets one credential serve this component and other components without configuring it twice."
        ),
    )

    group_name: str = Field(default="snowflake", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'snowflake').")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient connection failures, warehouse resume delays, etc.")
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
            "Dagster's native named concurrency pool (a fixed number of slots shared across "
            "every asset/op using the same pool name, e.g. warehouse concurrency limits). "
            "The pool's own slot count is configured at the deployment level "
            "(dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Kill the wait and fail the run if the SQL hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying Snowflake call may continue running past the deadline (Python threads can't be forcibly killed, and this does not cancel the query server-side); this bounds the step's wait, not the call itself.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds', 'sql_statements'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_sql_source_and_connection(self):
        sources = [s for s in (self.sql, self.sql_file, self.sql_statements) if s]
        if len(sources) != 1:
            raise ValueError("SnowflakeSqlAssetComponent: set exactly one of `sql`, `sql_file`, `sql_statements`.")
        if not self.resource_key and not (self.account_env_var and self.user_env_var):
            raise ValueError("SnowflakeSqlAssetComponent: set `resource_key`, or both `account_env_var` and `user_env_var`.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Snowflake SQL Asset", editable=True)

    def sql_asset_attributes(self) -> Dict[str, Any]:
        """The equivalent SqlAssetComponent attributes (resource_key is None on the inline
        *_env_var path; build_defs fills in a per-asset key bound to the inline connection)."""
        pre_sql = [
            stmt for stmt in (
                (f"USE WAREHOUSE {self.session_warehouse}" if self.session_warehouse else None),
                (f"USE DATABASE {self.session_database}" if self.session_database else None),
                (f"USE SCHEMA {self.session_schema}" if self.session_schema else None),
                (f"USE ROLE {self.session_role}" if self.session_role else None),
            ) if stmt
        ]
        attrs: Dict[str, Any] = {
            "asset_key": self.asset_key,
            "resource_key": self.resource_key,
            "pre_sql": pre_sql or None,
            "parameters": self.parameters,
            "group_name": self.group_name,
            "description": self.description or "Snowflake SQL statement(s)",
            "deps": self.deps,
            "owners": self.owners,
            "asset_tags": self.asset_tags,
            "kinds": sorted(set(self.kinds or []) | {"snowflake"}),
            "retry_policy_max_retries": self.retry_policy_max_retries,
            "retry_policy_delay_seconds": self.retry_policy_delay_seconds,
            "retry_policy_backoff": self.retry_policy_backoff,
            "pool": self.pool,
            "timeout_seconds": self.timeout_seconds,
        }
        if self.sql_statements:
            attrs["sql_statements"] = list(self.sql_statements)
        else:
            # num_statements=0: the Snowflake connector itself splits and runs every statement of the text
            attrs["sql" if self.sql else "sql_file"] = self.sql or self.sql_file
            attrs["num_statements"] = 0
        return attrs

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        warnings.warn(
            "snowflake_sql_asset is deprecated: use sql_asset (resource_key: a snowflake_resource; "
            "session_* fields become pre_sql 'USE ...' statements; num_statements: 0 for multi-statement sql).",
            DeprecationWarning, stacklevel=2,
        )
        attrs = self.sql_asset_attributes()
        inline = None
        if not self.resource_key:
            attrs["resource_key"] = "snowflake_sql_asset__" + dg.AssetKey(self.asset_key.split("/")).to_python_identifier()
            inline = _InlineSnowflakeConnection(
                account_env_var=self.account_env_var,
                user_env_var=self.user_env_var,
                password_env_var=self.password_env_var,
                pat_env_var=self.pat_env_var,
                private_key_path_env_var=self.private_key_path_env_var,
                private_key_passphrase_env_var=self.private_key_passphrase_env_var,
                warehouse_env_var=self.warehouse_env_var,
                role_env_var=self.role_env_var,
            )
        defs = _sql_asset_component_class()(**attrs).build_defs(context)
        if inline is None:
            return defs
        # bound to this asset only, under a key derived from its asset key: nothing to register project-wide
        return dg.Definitions(assets=dg.with_resources(list(defs.assets), {attrs["resource_key"]: inline}))
