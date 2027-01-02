"""SQL Server Stored Procedure Workspace Component.

Wraps plain T-SQL stored procedures on an on-prem SQL Server estate as
Dagster assets -- the T-SQL equivalent of `ssis_workspace` (SSISDB packages)
for shops that run ETL directly out of stored procedures, not SSIS. Many
SQL Server estates have both; this component and `ssis_workspace` are
siblings, not alternatives.

Verified shape, mirroring `ssis_workspace`'s own conventions in this
registry (StateBackedComponent caching, `can_subset` multi-asset,
`assets_by_*` overrides, `demo_mode`):

    SELECT s.name, p.name FROM sys.procedures p
      JOIN sys.schemas s ON p.schema_id = s.schema_id      -- discovery
    EXEC [schema].[procedure] @Param = :value               -- execute (parameterized)
    SELECT ... FROM msdb.dbo.sysjobhistory jh
      JOIN msdb.dbo.sysjobs j ON jh.job_id = j.job_id        -- observe SQL-Agent-triggered runs
      WHERE j.name = :job_name AND jh.step_id = 0

A stored procedure has no catalog of its own run history the way SSISDB
does -- the only way to see a run SQL Agent (not Dagster) triggered is via
the job that wraps it, hence `sql_agent_job_name` on `assets_by_procedure`:
without it, a procedure's polling-sensor coverage is simply skipped (no
error -- most procedures aren't wrapped in a SQL Agent job at all).
"""
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator
from typing_extensions import Annotated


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


try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import (
        DefsStateConfig,
        DefsStateConfigArgs,
        ResolvedDefsStateConfig,
    )
    _HAS_STATE_BACKED = True
except ImportError:
    StateBackedComponent = dg.Component
    _HAS_STATE_BACKED = False


def _topological_order(specs: List[dg.AssetSpec], selected_keys) -> List[dg.AssetSpec]:
    """Order `specs` (already filtered to the selected subset) so a procedure
    depending on another SELECTED procedure (via assets_by_procedure's deps:)
    always runs after it. Deps pointing outside the selected subset are left
    to Dagster's own execution ordering -- this only orders execution WITHIN
    one multi_asset invocation. Identical helper to ssis_workspace's own
    (duplicated, not imported -- components in this registry are
    self-contained, see tests/test_self_contained.py)."""
    by_key = {s.key: s for s in specs}
    order: List[dg.AssetSpec] = []
    visited: set = set()
    in_progress: set = set()

    def visit(spec: dg.AssetSpec) -> None:
        if spec.key in visited:
            return
        if spec.key in in_progress:
            raise ValueError(
                f"circular dependency detected among selected procedures involving "
                f"{spec.key.to_user_string()!r} -- check assets_by_procedure deps: for a cycle."
            )
        in_progress.add(spec.key)
        for dep in (spec.deps or []):
            dep_key = getattr(dep, "asset_key", dep)
            dep_spec = by_key.get(dep_key)
            if dep_spec is not None:
                visit(dep_spec)
        in_progress.discard(spec.key)
        visited.add(spec.key)
        order.append(spec)

    for s in specs:
        visit(s)
    return order


class SqlServerConnectionConfig(dg.Model):
    """Connection to the SQL Server instance. Supply EITHER
    `connection_string_env_var` (opaque SQLAlchemy URL) OR the flat fields --
    not both. Flat fields build a pyodbc URL."""

    connection_string_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var containing a full SQLAlchemy URL. Takes precedence over the flat fields. "
            "Example value: `mssql+pyodbc://svc:pw@sql-01/Canvas?driver=ODBC+Driver+18+for+SQL+Server`."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    connection_string_by_partition: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Route a partition value to one of several connection strings -- for N parallel SQL "
            "Server instances/databases holding the SAME stored procedures, one per partition value "
            "(e.g. one site per partition_type='static'/'dynamic' value), instead of needing one "
            "component instance per site. Shape: {dimension: '<optional label, for field-shape "
            "parity with dlt_load_collection's own connection_string_by_partition>', values: "
            "{'<partition value>': '<ENV_VAR_NAME>', ...}}. This component only supports single-axis "
            "partitioning (no MultiPartitionsDefinition/partition_dimensions), so every partition key "
            "IS already the site value directly -- 'dimension' is accepted but ignored, there is no "
            "combined multi-partition key to extract one dimension out of (unlike dlt_load_collection, "
            "which needs 'dimension' + 'partition_static_dimension' to disambiguate a MultiPartitionKey). "
            "Each value in `values` names an env var holding THAT site's own full SQLAlchemy URL "
            "(same shape as connection_string_env_var above), resolved the same way -- never a raw "
            "connection string literal. A partition value with no entry in `values` falls back to "
            "connection_string_env_var / the flat server+user+password fields if set, else raises."
        ),
    )
    server: Optional[str] = Field(default=None, description="SQL Server host / instance (e.g. `sql-01.corp` or `sql-01\\INST1`).")
    database: Optional[str] = Field(default=None, description="Database hosting the stored procedures.")
    user: Optional[str] = Field(default=None, description="SQL login username (basic auth).")
    password: Optional[str] = Field(default=None, description="SQL login password (basic auth).")
    driver: str = Field(default="ODBC Driver 18 for SQL Server", description="ODBC driver name for the mssql+pyodbc dialect.")
    trust_server_certificate: bool = Field(
        default=False,
        description="Passes `TrustServerCertificate=yes` on the connection -- needed for lab SQL Servers with self-signed TLS.",
    )


class SqlServerProcedureDeclaration(dg.Model):
    """One explicitly declared stored procedure -- set `procedures:` on the component to
    use this list instead of querying sys.procedures/sys.schemas for discovery. No state
    file is written or read at all in this mode (build_defs bypasses StateBackedComponent's
    cache round-trip entirely, same convention as ssis_workspace's own `packages:` field) --
    useful for a converter-generated static definition (e.g. migrating a known set of ADF/
    SSIS-adjacent stored procedures) where the deploy pipeline already knows exactly which
    procedures exist and doesn't want a live SQL Server connection just to list them."""

    schema_name: str = Field(description="SQL Server schema (e.g. 'dbo').")
    procedure_name: str = Field(description="Procedure name, without the schema prefix.")


class SqlServerProcedureOverride(dg.Model, dg.Resolvable):
    """One `assets_by_procedure` entry -- per-procedure overrides keyed by qualified name
    ('<schema>.<procedure>') on the parent component. See `params`'s own description for why
    this is an explicit model (not a loose `Dict[str, Any]`, which `params` used to live inside):
    only an explicit field can carry a `dg.Resolver`, and `params` needs `Resolver.passthrough()`
    to avoid Dagster's own Jinja2/NativeTemplate re-parsing of numeric-looking parameter text."""

    key: Optional[str] = Field(default=None, description="Override the emitted asset key (e.g. 'silver/claims').")
    group_name: Optional[str] = Field(default=None, description="Override this procedure's asset group.")
    description: Optional[str] = Field(default=None, description="Override this procedure's asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Extra upstream asset keys, merged with the default (none).")
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="Extra metadata, merged into the default.")
    tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra asset tags, merged into the default.")
    kinds: Optional[List[str]] = Field(default=None, description="Replaces the default asset kinds badge for this procedure.")
    owners: Optional[List[str]] = Field(default=None, description="Replaces the default asset owners for this procedure.")
    sql_agent_job_name: Optional[str] = Field(
        default=None,
        description="The SQL Agent job wrapping this procedure, if any -- required for polling_sensor "
                    "coverage of this procedure; procedures without it are simply skipped by the sensor, not an error.",
    )
    params: Annotated[Optional[Dict[str, Any]], dg.Resolver.passthrough(
        description=(
            "EXEC parameter name -> value, bound natively via SQLAlchemy's named-parameter binding "
            "(so the driver gets a real int/float/bool/str/date, not always a string). `{partition_key}`/"
            "`{run_id}` inside a string value are substituted via plain Python string replacement at "
            "execute time -- not Jinja -- unaffected by anything below. "
            "FIXED (was a known limitation): this field uses Resolver.passthrough(), so Dagster's own "
            "Jinja2 NativeTemplate re-parsing -- which otherwise runs on EVERY string value it resolves, "
            "quoted or not, converting rendered text back into a Python literal via ast.literal_eval -- "
            "is skipped entirely for params. A value like `rate: \"1.50\"` now arrives as the exact string "
            "'1.50' (not the float 1.5, silently losing the trailing zero, which is what happened before "
            "this fix and is still how every OTHER string-shaped field in this registry behaves). An "
            "unquoted YAML scalar (e.g. `count: 5`) is still parsed natively by YAML itself (int 5), since "
            "that happens before Dagster's resolver ever sees it -- only EXPLICIT Jinja2 NativeTemplate "
            "re-parsing of an already-string value is skipped. "
            "TRADEOFF: `{{ env.XXX }}`-style Jinja templating inside a params value is no longer processed "
            "(passthrough skips ALL template resolution, not just the native-literal part) -- put a secret "
            "in `connection`'s own `_env_var` fields instead, never in params."
        ),
    )] = None


class SqlServerProcedureSelector(dg.Model):
    """Filter which stored procedures become Dagster assets. Omit for every procedure in every schema."""

    include_schemas: Optional[List[str]] = Field(default=None, description="Only import procedures from these schemas. Omit for all schemas.")
    exclude_schemas: Optional[List[str]] = Field(default=None, description="Never import procedures from these schemas (e.g. ['sys']).")
    include: Optional[List[str]] = Field(default=None, description="fnmatch pattern(s) a procedure name must match (e.g. ['Load*', 'Sync*']).")
    exclude: Optional[List[str]] = Field(default=None, description="fnmatch pattern(s) that veto a procedure regardless of include.")


def _raise_late_errors(engine):
    """SQL Server drivers report an error in a later statement of a procedure or batch only when the cursor is read past
    the results before it; otherwise a procedure that failed half-way looks like a success. Reads each call's cursor up to
    its first result set, so those errors raise. Does nothing on other databases."""
    if getattr(getattr(engine, "dialect", None), "name", "") == "mssql":
        from sqlalchemy import event

        @event.listens_for(engine, "after_cursor_execute")
        def _read_on(conn, cursor, statement, parameters, context, executemany):
            if executemany or cursor.description is not None or not hasattr(cursor, "nextset"):
                return
            if context is not None and getattr(context, "_rowcount", 0) is None:
                context._rowcount = cursor.rowcount        # keep the first statement's count
            while cursor.description is None and cursor.nextset():
                pass
    return engine


class SqlServerStoredProcedureWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Plain T-SQL stored procedures on SQL Server as Dagster assets.

    Example:
        ```yaml
        type: dagster_community_components.SqlServerStoredProcedureWorkspaceComponent
        attributes:
          connection:
            server: "{{ env.SQL_SERVER }}"
            database: Canvas
            user: "{{ env.SQL_USER }}"
            password: "{{ env.SQL_PASSWORD }}"
          action: execute
          assets_by_procedure:
            dbo.LoadSilverClaims:
              key: silver/claims
              params:
                BusinessDate: "{partition_key}"
              sql_agent_job_name: "Nightly - Load Silver Claims"
            dbo.LoadGoldClaims:
              key: gold/claims
              deps: [silver/claims]
          polling_sensor: true
          partition_type: daily
          partition_start: "2024-01-01"
        ```
    """

    connection: SqlServerConnectionConfig = Field(description="Connection to the SQL Server instance.")
    demo_mode: bool = Field(
        default=False,
        description=(
            "Skip the real SQL Server connection entirely. Discovery returns a small synthetic "
            "procedure catalog (2 procedures); execute, the polling sensor, all log a simulated "
            "lifecycle instead of running real T-SQL. Use to smoke-test the whole shape -- "
            "can_subset, assets_by_procedure, the sensor -- with no real SQL Server available."
        ),
    )
    procedure_selector: Optional[SqlServerProcedureSelector] = Field(default=None, description="Filter which procedures become assets. Omit for every procedure.")
    procedures: Optional[List[SqlServerProcedureDeclaration]] = Field(
        default=None,
        description=(
            "Explicitly declare procedures (name only) instead of discovering them from "
            "sys.procedures/sys.schemas -- skips the whole StateBackedComponent cache "
            "round-trip (no state file read or written), so a generated/offline project can "
            "load, be `dg check`'d, and dry-run without ever hitting a real SQL Server. Same "
            "convention as ssis_workspace's own `packages:` field."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Log the `EXEC [schema].[procedure] @p = :p` statement each execute-mode "
            "procedure would run (same SQLAlchemy named-parameter binding the real path "
            "uses) and skip the real SQL Server connection entirely -- same convention as "
            "ssis_workspace/sql_to_database_asset/adls_to_database_asset's own dry_run flag. "
            "Only affects action='execute'; action='noop' never executes anything either way."
        ),
    )
    capture_result_set: bool = Field(
        default=False,
        description=(
            "If true, a procedure call that returns rows (a SELECT inside the proc, not just "
            "DML) has every result set it produces captured and attached to the "
            "materialization, in addition to rows_affected: 'sqlserver/result_set' (the FIRST "
            "result set only, JSON list of row dicts -- kept for backward compatibility with "
            "configs/dashboards written against the single-result-set shape) AND "
            "'sqlserver/result_sets' (JSON list of result sets, each a list of row dicts -- ALL "
            "result sets a multi-SELECT procedure produces, walked via the DBAPI cursor's "
            "nextset(), e.g. pyodbc's for mssql+pyodbc). A procedure with only one result set "
            "has result_sets == [result_set]. Default false: rows_affected alone, unchanged."
        ),
    )
    assets_by_procedure: Optional[Dict[str, SqlServerProcedureOverride]] = Field(
        default=None,
        description=(
            "Per-procedure overrides keyed by qualified name ('<schema>.<procedure>'). Mirrors "
            "the official dagster-databricks DatabricksWorkspaceComponent.assets_by_task_key "
            "shape. Per-procedure keys (all optional): key, group_name, description, deps "
            "(merged), metadata (merged), tags (merged), kinds (replaces), owners (replaces), "
            "params (dict of EXEC parameter name -> value, passed through unmodified -- see "
            "params' own description), sql_agent_job_name (the SQL Agent job wrapping this "
            "procedure, if any -- required for polling_sensor coverage of this procedure; "
            "procedures without it are simply skipped by the sensor, not an error)."
        ),
    )
    action: str = Field(
        default="noop",
        description=(
            "noop (default) = external asset, declare-only, materialize does nothing. execute = "
            "materialize runs EXEC [schema].[procedure] (with assets_by_procedure.params bound as "
            "parameters, never string-interpolated). Subsettable (can_subset=true): selecting one "
            "procedure runs only that procedure, in assets_by_procedure dependency order, not "
            "every discovered procedure."
        ),
    )
    polling_sensor: bool = Field(
        default=False,
        description=(
            "If true, adds ONE sensor (not one per procedure) that polls msdb.dbo.sysjobhistory "
            "for completions of each procedure's sql_agent_job_name (set via assets_by_procedure) "
            "and emits AssetObservation for runs Dagster did not itself trigger -- how a SQL-Agent"
            "-triggered run shows up in the same asset graph. Procedures with no sql_agent_job_name "
            "set are skipped (not every stored procedure is wrapped in a SQL Agent job)."
        ),
    )
    observation_interval_seconds: int = Field(default=300, description="Seconds between sensor polls. Only used when polling_sensor=True.")
    group_name: Optional[str] = Field(default="sql_server", description="Dagster asset group.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds badge. Default: ['sqlserver', 'tsql'].")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional asset tags.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team names / email addresses).")
    asset_key_prefix: Optional[List[str]] = Field(default=None, description="Prefix for every emitted asset key. Default: ['sqlserver', <server-host>].")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'cron'|'static'|'dynamic', or None for unpartitioned. Applies the SAME partitions_def to every imported procedure.")
    partition_start: Optional[str] = Field(default=None, description="ISO start date for time-based partition types (e.g. '2024-01-01').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for partition_type='static'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")

    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    def _instance_prefix(self) -> List[str]:
        """The per-instance asset key prefix -- used to build every emitted asset key (see
        _get_asset_spec), the @multi_asset node name (see _multi_asset_node_name), AND (below)
        the defs_state key. Reusing the SAME value for all three means any two instances that
        already produce disjoint asset keys (the normal way to run two instances of this
        component) also get disjoint node names and disjoint state keys, for the same reason --
        one signal, three places it mattered. Before this fix, defs_state_config derived its
        key from connection.server alone, which collided across two instances pointed at the
        same SQL Server host/demo_mode but configured with different asset_key_prefix (real bug,
        confirmed via DuplicateDefsStateKeyWarning on two-instance runs)."""
        return self.asset_key_prefix or ["sqlserver", self.connection.server or "demo"]

    @property
    def defs_state_config(self) -> "DefsStateConfig":
        composite = "/".join(str(p) for p in self._instance_prefix())
        return DefsStateConfig.from_args(
            self.defs_state, default_key=f"SqlServerStoredProcedureWorkspaceComponent[{composite}]"
        )

    @staticmethod
    def _resolve_env_var(name: str, field_name: str) -> str:
        """`os.environ.get()` silently returns None for an unset var, which would otherwise flow
        into a connection string as the literal string "None" instead of failing -- confusing at
        best, a silent wrong-database bug at worst. Raise immediately with the var name and the
        field that referenced it instead. Same shape as dlt_load_collection's own `_resolve_env_var`."""
        import os

        val = os.environ.get(name)
        if not val:
            raise ValueError(
                f"SqlServerStoredProcedureWorkspaceComponent: {field_name}={name!r} references an "
                f"environment variable that is not set (or is empty). Set it before materializing, "
                f"or configure the non-'_env_var' sibling field directly instead."
            )
        return val

    def _resolve_connection_url(self, context=None) -> Optional[str]:
        """Checks `connection.connection_string_by_partition` FIRST (only when the current run has
        a partition key), falling back to `connection.connection_string_env_var`. Returns None if
        neither resolves anything (caller then falls back further, to the flat server/user/password
        fields)."""
        cfg = self.connection
        if cfg.connection_string_by_partition and context is not None and getattr(context, "has_partition_key", False):
            values = cfg.connection_string_by_partition.get("values") or {}
            partition_key = context.partition_key
            # 'dimension' is accepted for field-shape parity with dlt_load_collection but unused
            # here -- this component has no MultiPartitionsDefinition/partition_dimensions support,
            # so partition_key is already the bare site value, never a combined multi-axis key.
            env_var_name = values.get(str(partition_key))
            if env_var_name:
                return self._resolve_env_var(
                    env_var_name, f"connection.connection_string_by_partition.values[{str(partition_key)!r}]"
                )
            log = getattr(context, "log", None)
            if log is not None:
                log.warning(
                    f"connection.connection_string_by_partition has no entry for partition value "
                    f"{str(partition_key)!r} -- falling back to connection_string_env_var / flat fields."
                )
        if cfg.connection_string_env_var:
            return self._resolve_env_var(cfg.connection_string_env_var, "connection.connection_string_env_var")
        return None

    def _build_engine(self, context=None):
        """Return a SQLAlchemy engine. Every real caller already guards on
        demo_mode before reaching here -- defensive backstop, not the primary
        demo_mode seam, same shape as ssis_workspace's own."""
        if self.demo_mode:
            raise RuntimeError(
                "_build_engine() called while demo_mode=true -- this is a bug in the component "
                "(a real SQL path was reached that should have branched to a simulated one first)."
            )
        from sqlalchemy import create_engine

        cfg = self.connection
        url = self._resolve_connection_url(context)
        if url:
            return _raise_late_errors(create_engine(url))
        if not (cfg.server and cfg.user and cfg.password):
            raise ValueError("connection: supply either connection_string_env_var OR the {server, user, password} flat fields.")
        from urllib.parse import quote_plus

        driver = quote_plus(cfg.driver)
        params = f"driver={driver}"
        if cfg.trust_server_certificate:
            params += "&TrustServerCertificate=yes"
        return _raise_late_errors(create_engine(f"mssql+pyodbc://{cfg.user}:{quote_plus(cfg.password)}@{cfg.server}/{cfg.database}?{params}"))

    def _demo_procedures(self) -> List[Dict[str, Any]]:
        return [
            {"schema_name": "dbo", "procedure_name": "LoadSilverClaims"},
            {"schema_name": "dbo", "procedure_name": "LoadGoldClaims"},
        ]

    def _apply_selector(self, procedures: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        sel = self.procedure_selector
        if not sel:
            return procedures
        out = []
        for p in procedures:
            schema, name = p["schema_name"], p["procedure_name"]
            if sel.include_schemas and schema not in sel.include_schemas:
                continue
            if sel.exclude_schemas and schema in sel.exclude_schemas:
                continue
            if sel.exclude and any(re_fnmatch(name, pat) for pat in sel.exclude):
                continue
            if sel.include and not any(re_fnmatch(name, pat) for pat in sel.include):
                continue
            out.append(p)
        return out

    def _discover_procedures(self, engine) -> List[Dict[str, Any]]:
        if self.demo_mode:
            return self._apply_selector(self._demo_procedures())
        from sqlalchemy import text

        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT s.name AS schema_name, p.name AS procedure_name "
                "FROM sys.procedures p JOIN sys.schemas s ON p.schema_id = s.schema_id "
                "ORDER BY s.name, p.name"
            )).mappings().all()
        return self._apply_selector([dict(r) for r in rows])

    async def write_state_to_path(self, state_path: Path) -> None:
        if self.demo_mode:
            procedures = self._discover_procedures(None)
        else:
            try:
                engine = self._build_engine()
                procedures = self._discover_procedures(engine)
            except Exception:
                procedures = []
        import json

        state_path.write_text(json.dumps({"server_host": self.connection.server or "", "procedures": procedures}), encoding="utf-8")

    def _apply_asset_overrides(self, qualified_name: str, base_kwargs: dict) -> dict:
        """Merge per-procedure overrides from `assets_by_procedure`. Mirrors
        snowflake_workspace / ssis_workspace's own `_apply_asset_overrides` exactly,
        modulo `override` being a `SqlServerProcedureOverride` model (attribute access)
        rather than a loose dict -- see `SqlServerProcedureOverride`'s docstring for why."""
        if not self.assets_by_procedure:
            return base_kwargs
        override = self.assets_by_procedure.get(qualified_name)
        if override is None:
            return base_kwargs
        result = dict(base_kwargs)
        if override.key is not None:
            result.pop("key", None)
            result["key"] = dg.AssetKey.from_user_string(str(override.key))
        if override.group_name is not None:
            result["group_name"] = override.group_name
        if override.description is not None:
            result["description"] = override.description
        if override.deps is not None:
            existing = list(result.get("deps") or [])
            existing.extend(dg.AssetKey.from_user_string(d) for d in override.deps)
            result["deps"] = existing
        if override.metadata is not None:
            existing = dict(result.get("metadata") or {})
            existing.update(override.metadata)
            result["metadata"] = existing
        if override.tags is not None:
            existing = dict(result.get("tags") or {})
            existing.update(override.tags)
            result["tags"] = existing
        if override.kinds is not None:
            result["kinds"] = set(override.kinds)
        if override.owners is not None:
            result["owners"] = override.owners
        return result

    def _get_asset_spec(self, proc: Dict[str, Any], partitions_def) -> dg.AssetSpec:
        qualified_name = f"{proc['schema_name']}.{proc['procedure_name']}"
        prefix = self._instance_prefix()
        base_kwargs: Dict[str, Any] = dict(
            key=dg.AssetKey([*prefix, proc["schema_name"], proc["procedure_name"]]),
            group_name=self.group_name,
            description=f"SQL Server stored procedure {qualified_name}",
            deps=[],
            metadata={"sqlserver/schema": proc["schema_name"], "sqlserver/procedure": proc["procedure_name"]},
            tags=dict(self.tags or {}) if isinstance(self.tags, dict) else {},
            owners=self.owners,
            kinds=set(self.kinds) if self.kinds else {"sqlserver", "tsql"},
            partitions_def=partitions_def,
        )
        return dg.AssetSpec(**self._apply_asset_overrides(qualified_name, base_kwargs))

    def _execute_procedure_demo(self, qualified_name: str, context) -> Dict[str, Any]:
        import random

        rng = random.Random(qualified_name)
        context.log.info(f"[SQL SERVER DEMO] EXEC {qualified_name} -> Succeeded")
        result_set = None
        result_sets = None
        if self.capture_result_set:
            result_set = [{"id": i, "value": rng.randint(1, 100)} for i in range(1, 4)]
            result_sets = [result_set]
        return {
            "status": "Succeeded", "rows_affected": rng.randint(10, 5000),
            "result_set": result_set, "result_sets": result_sets,
        }

    @staticmethod
    def _walk_all_result_sets(raw_cursor) -> List[List[Dict[str, Any]]]:
        """Collect EVERY result set a multi-SELECT stored procedure call produced, via the raw
        DBAPI cursor's (optional, PEP 249) `nextset()` -- pyodbc implements this for
        mssql+pyodbc, which is how a proc wrapping more than one SELECT surfaces its later
        result sets at all. Confirmed live: SQLAlchemy's `CursorResult.cursor` IS the raw DBAPI
        cursor (`self.cursor = context.cursor` in sqlalchemy.engine.cursor.CursorResult), but
        calling any SQLAlchemy-level fetch (`.mappings().all()`, `.fetchall()`, etc.) on the
        CursorResult triggers its own "soft close" once the first result set is exhausted,
        which sets `CursorResult.cursor = None` -- so `raw_cursor` must be captured by the
        caller BEFORE any such call, and every result set (including the first) must be read
        off `raw_cursor` directly (`.description` + `.fetchall()`), never via the SQLAlchemy
        wrapper, or the cursor reference needed for the nextset() walk is already gone."""
        result_sets: List[List[Dict[str, Any]]] = []
        if raw_cursor is None or raw_cursor.description is None:
            return result_sets
        cols = [c[0] for c in raw_cursor.description]
        result_sets.append([dict(zip(cols, row)) for row in raw_cursor.fetchall()])
        if not hasattr(raw_cursor, "nextset"):
            return result_sets  # driver doesn't implement the optional DB-API 2.0 method at all
        while True:
            try:
                has_more = raw_cursor.nextset()
            except Exception:
                # pyodbc and pymssql raise here for an error in a later statement of the procedure: that is a failure.
                # Some other drivers raise (rather than return falsy) once there's truly nothing left.
                if type(raw_cursor).__module__.split(".")[0] in ("pyodbc", "pymssql"):
                    raise
                break
            if not has_more:
                break
            if raw_cursor.description is None:
                continue  # a non-row-returning statement between SELECTs (e.g. an interim UPDATE)
            cols = [c[0] for c in raw_cursor.description]
            result_sets.append([dict(zip(cols, row)) for row in raw_cursor.fetchall()])
        return result_sets

    def _execute_procedure(self, engine, proc: Dict[str, Any], params: Dict[str, Any], context) -> Dict[str, Any]:
        qualified_name = f"[{proc['schema_name']}].[{proc['procedure_name']}]"
        param_sql = ", ".join(f"@{name} = :{name}" for name in params)
        exec_sql = f"EXEC {qualified_name}" + (f" {param_sql}" if param_sql else "")
        if self.demo_mode:
            return self._execute_procedure_demo(f"{proc['schema_name']}.{proc['procedure_name']}", context)
        if self.dry_run:
            context.log.info(f"[DRY RUN] {exec_sql}" + (f"  -- params={params}" if params else ""))
            return {"status": "dry_run — not executed", "rows_affected": None, "result_set": None, "result_sets": None}
        from sqlalchemy import text

        with engine.connect() as conn:
            # `params` carries each value through with its real Python type (int/float/bool/
            # date/str/...) -- SQLAlchemy's `text()` binds named parameters via the DBAPI
            # (pyodbc for mssql+pyodbc), which does native parameter binding for these types
            # itself; nothing here needs to pre-stringify them (see the caller in
            # _build_defs_from_procedures, which used to blanket-`str()` every value).
            result = conn.execute(text(exec_sql), params)
            # DBAPI rowcount is -1 when the driver can't determine it (e.g. no DML ran) --
            # normalize that to None rather than reporting a nonsensical negative count.
            rows_affected = result.rowcount if result.rowcount is not None and result.rowcount >= 0 else None
            result_set = None
            result_sets = None
            if self.capture_result_set and result.returns_rows:
                # Grab the raw DBAPI cursor BEFORE any SQLAlchemy-level fetch -- see
                # _walk_all_result_sets's docstring for why the order here matters.
                result_sets = self._walk_all_result_sets(result.cursor)
                result_set = result_sets[0] if result_sets else None
            elif result.returns_rows:                       # not captured: still run the procedure to its end
                self._walk_all_result_sets(result.cursor)
            conn.commit()
        return {
            "status": "Succeeded", "rows_affected": rows_affected,
            "result_set": result_set, "result_sets": result_sets,
        }

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="SQL Server Stored Procedure Workspace", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Bypass StateBackedComponent's whole state-file cache round-trip when
        `procedures:` is set explicitly -- there's no external-system state worth caching
        when the caller already told us exactly which procedures exist, so
        write_state_to_path/build_defs_from_state (and the state file they'd otherwise
        read/write) are skipped entirely. Same convention as ssis_workspace's own
        `packages:` bypass."""
        if self.procedures is not None:
            declared = self._apply_selector([
                {"schema_name": p.schema_name, "procedure_name": p.procedure_name}
                for p in self.procedures
            ])
            return self._build_defs_from_procedures(declared)
        return super().build_defs(context)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        if state_path is None or not state_path.exists():
            return dg.Definitions()
        import json

        state = json.loads(state_path.read_text(encoding="utf-8"))
        procedures = state.get("procedures", [])
        if not procedures:
            return dg.Definitions()
        return self._build_defs_from_procedures(procedures)

    def _validate_connection_string_by_partition(self) -> None:
        cbp = self.connection.connection_string_by_partition
        if cbp is None:
            return
        if not isinstance(cbp, dict):
            raise ValueError(
                f"SqlServerStoredProcedureWorkspaceComponent: connection.connection_string_by_partition "
                f"must be a mapping (dict), got {type(cbp).__name__}."
            )
        if not cbp.get("values"):
            raise ValueError(
                "SqlServerStoredProcedureWorkspaceComponent: connection.connection_string_by_partition "
                "requires a 'values' mapping."
            )

    def _multi_asset_node_name(self) -> str:
        """Derive the `@multi_asset`'s node name from this instance's own asset key
        prefix -- the same value already used to build every emitted asset key (see
        _get_asset_spec), so two instances of this component in one code location
        either already produce disjoint asset keys (and now disjoint node names too)
        or collide on both for the same reason. A bare hardcoded literal here collided
        across ANY two instances regardless of their asset keys (real bug, confirmed
        via DagsterInvalidDefinitionError on two-instance runs)."""
        prefix = self._instance_prefix()
        raw = "sql_server_procedures_" + "_".join(str(p) for p in prefix)
        return re.sub(r"[^a-zA-Z0-9_]", "_", raw.lower())

    def _build_defs_from_procedures(self, procedures: List[Dict[str, Any]]) -> dg.Definitions:
        self._validate_connection_string_by_partition()
        partitions_def = _build_sql_server_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
        )
        specs = [self._get_asset_spec(p, partitions_def) for p in procedures]
        procs_by_qualified_name = {f"{p['schema_name']}.{p['procedure_name']}": p for p in procedures}
        specs_by_qualified_name = {f"{p['schema_name']}.{p['procedure_name']}": s for p, s in zip(procedures, specs)}
        node_name = self._multi_asset_node_name()

        action = self.action
        if action == "noop":
            @dg.multi_asset(specs=specs, name=node_name)
            def _noop(context: dg.AssetExecutionContext):
                for spec in specs:
                    yield dg.MaterializeResult(asset_key=spec.key)

            assets = [_noop]
        elif action == "execute":
            _self = self

            @dg.multi_asset(specs=specs, can_subset=True, name=node_name)
            def _execute(context: dg.AssetExecutionContext):
                exec_engine = None if (_self.demo_mode or _self.dry_run) else _self._build_engine(context)
                selected = context.selected_asset_keys
                selected_specs = [s for s in specs if s.key in selected]
                key_to_qualified = {s.key: qn for qn, s in specs_by_qualified_name.items()}
                for spec in _topological_order(selected_specs, selected):
                    qualified_name = key_to_qualified[spec.key]
                    proc = procs_by_qualified_name[qualified_name]
                    override = (_self.assets_by_procedure or {}).get(qualified_name)
                    raw_params = dict((override.params if override is not None else None) or {})
                    resolved_params = {}
                    for k, v in raw_params.items():
                        # Only a string containing one of the two template placeholders gets
                        # substituted; every other value (including a plain string with no
                        # placeholder) passes through with its real YAML/JSON type so the
                        # driver can bind it natively instead of always receiving str(v).
                        if isinstance(v, str) and ("{partition_key}" in v or "{run_id}" in v):
                            v = v.replace(
                                "{partition_key}", str(context.partition_key) if context.has_partition_key else ""
                            ).replace("{run_id}", context.run.run_id)
                        resolved_params[k] = v
                    result = _self._execute_procedure(exec_engine, proc, resolved_params, context)
                    metadata: Dict[str, Any] = {
                        "sqlserver/status": result["status"],
                        "sqlserver/rows_affected": result.get("rows_affected"),
                    }
                    if _self.capture_result_set and result.get("result_set") is not None:
                        metadata["sqlserver/result_set"] = dg.MetadataValue.json(result["result_set"])
                    if _self.capture_result_set and result.get("result_sets") is not None:
                        metadata["sqlserver/result_sets"] = dg.MetadataValue.json(result["result_sets"])
                    yield dg.MaterializeResult(asset_key=spec.key, metadata=metadata)

            assets = [_execute]
        else:
            raise ValueError(f"SqlServerStoredProcedureWorkspaceComponent.action={action!r} not supported. Use 'noop' or 'execute'.")

        sensors: List[Any] = []
        if self.polling_sensor:
            sensors.append(self._build_observation_sensor(specs_by_qualified_name))

        return dg.Definitions(assets=assets, sensors=sensors)

    def _build_observation_sensor(self, specs_by_qualified_name: Dict[str, dg.AssetSpec]):
        _self = self
        watched = {
            qn: ((self.assets_by_procedure or {}).get(qn).sql_agent_job_name
                 if (self.assets_by_procedure or {}).get(qn) is not None else None)
            for qn in specs_by_qualified_name
        }
        watched = {qn: job for qn, job in watched.items() if job}
        asset_keys = [specs_by_qualified_name[qn].key for qn in watched]

        @dg.sensor(
            name="sql_server_stored_procedure_sql_agent_observer",
            minimum_interval_seconds=self.observation_interval_seconds,
            asset_selection=dg.AssetSelection.assets(*asset_keys) if asset_keys else dg.AssetSelection.assets(),
        )
        def _observation_sensor(context: dg.SensorEvaluationContext):
            import json as _json

            if not watched:
                return dg.SensorResult(skip_reason="no procedure has an assets_by_procedure.sql_agent_job_name set")

            last_seen: Dict[str, int] = _json.loads(context.cursor) if context.cursor else {}
            new_seen = dict(last_seen)
            events = []

            if _self.demo_mode:
                import random

                tick = int(last_seen.get("__tick", 0)) + 1
                for qn, job_name in watched.items():
                    instance_id = tick * 1000 + abs(hash(qn)) % 1000
                    key_str = f"{qn}::{job_name}"
                    if last_seen.get(key_str) == instance_id:
                        continue
                    new_seen[key_str] = instance_id
                    events.append(dg.AssetObservation(
                        asset_key=specs_by_qualified_name[qn].key,
                        metadata={"sqlserver/sql_agent_job": job_name, "sqlserver/instance_id": instance_id},
                    ))
                new_seen["__tick"] = tick
                cursor = _json.dumps(new_seen)
                return dg.SensorResult(asset_events=events, cursor=cursor) if events else dg.SensorResult(cursor=cursor, skip_reason="no new demo run")

            from sqlalchemy import text

            engine = _self._build_engine()
            with engine.connect() as conn:
                for qn, job_name in watched.items():
                    key_str = f"{qn}::{job_name}"
                    last_instance_id = last_seen.get(key_str, 0)
                    try:
                        rows = conn.execute(
                            text(
                                "SELECT TOP 5 jh.instance_id, jh.run_status "
                                "FROM msdb.dbo.sysjobhistory jh "
                                "JOIN msdb.dbo.sysjobs j ON jh.job_id = j.job_id "
                                "WHERE j.name = :job_name AND jh.step_id = 0 AND jh.instance_id > :last_id "
                                "ORDER BY jh.instance_id DESC"
                            ),
                            {"job_name": job_name, "last_id": last_instance_id},
                        ).mappings().all()
                    except Exception as e:
                        context.log.error(f"sysjobhistory query failed for job {job_name!r}: {e}")
                        continue
                    for row in rows:
                        new_seen[key_str] = max(new_seen.get(key_str, 0), row["instance_id"])
                        if row["run_status"] != 1:  # 1 = Succeeded
                            continue
                        events.append(dg.AssetObservation(
                            asset_key=specs_by_qualified_name[qn].key,
                            metadata={"sqlserver/sql_agent_job": job_name, "sqlserver/instance_id": row["instance_id"]},
                        ))

            cursor = _json.dumps(new_seen)
            if events:
                return dg.SensorResult(asset_events=events, cursor=cursor)
            return dg.SensorResult(cursor=cursor, skip_reason="no new SQL Agent job completions since last tick")

        return _observation_sensor


def re_fnmatch(name: str, pattern: str) -> bool:
    import fnmatch

    return fnmatch.fnmatch(name, pattern)


def _build_sql_server_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name, cron_schedule, cron_fmt):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition, MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition, StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start)
    if partition_type == "cron":
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires partition_cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule)
    if partition_type == "static":
        if isinstance(partition_values, (list, tuple)):
            values = [str(v).strip() for v in partition_values if str(v).strip()]
        else:
            values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
        if not values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")
