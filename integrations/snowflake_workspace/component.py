"""Snowflake Workspace Component.

Import Snowflake tasks, stored procedures, dynamic tables, and streams
as Dagster assets with automatic observation and orchestration.
"""

import json
import logging
import re
from pathlib import Path
from typing import Annotated, Any, Dict, Iterator, List, Optional
from datetime import datetime

import snowflake.connector
from snowflake.connector import SnowflakeConnection

import dagster as dg
from dagster import (
    AssetKey,
    AssetSpec,
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    observable_source_asset,
    sensor,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    AssetMaterialization,
    AssetObservation,
    AssetCheckEvaluation,
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    multi_asset_check,
    DataVersion,
    MaterializeResult,
    ObserveResult,
    Resolvable,
    Resolver,
    Model,
    MetadataValue,
)
from dagster._annotations import public
from dagster.components.component.state_backed_component import StateBackedComponent
from dagster.components.resolved.base import resolve_fields
from dagster.components.utils.defs_state import (
    DefsStateConfig,
    DefsStateConfigArgs,
    ResolvedDefsStateConfig,
)
from dagster.components.utils.translation import (
    ComponentTranslator,
    TranslationFn,
    TranslationFnResolver,
    create_component_translator_cls,
)
from dagster_shared.record import record
from pydantic import ConfigDict, Field

# Canonical pattern (`workspace:` block) — mirrors dagster-databricks's
# DatabricksWorkspaceComponent, which uses `workspace: DatabricksWorkspace`
# (a ConfigurableResource). We accept a `workspace:` block that IS a
# dagster_snowflake.SnowflakeResource — password / SSO / keypair / OAuth /
# SQLAlchemy support all come for free. Legacy flat fields still accepted
# for backward compat; mutually exclusive with `workspace:`.
from dagster_snowflake import SnowflakeResource


# Entity-type import flags demo_mode does NOT cover -- see the component's
# demo_mode field and the guard at the top of write_state_to_path. Stored
# procedures, tasks, and dynamic tables ARE covered (see _DemoSnowflakeCursor);
# the rest still require a real Snowflake connection.
_DEMO_MODE_UNSUPPORTED_IMPORT_FLAGS = [
    "import_streams", "import_snowpipes",
    "import_stages", "import_materialized_views", "import_external_tables",
    "import_alerts", "import_openflow_flows", "import_tables", "import_views",
]


def _build_single_partitions_def(spec: Dict[str, Any]):
    """One axis of a partitions_def from a declarative dict. See
    _build_partitions_def_from_dict for the full `partitions:` shape."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    ptype = spec.get("type")
    if not ptype:
        raise ValueError("partitions: entry requires 'type'.")
    start = spec.get("start")
    if ptype in ("daily", "weekly", "monthly", "hourly", "cron") and not start:
        raise ValueError(f"partitions: type={ptype!r} requires 'start' (ISO date, e.g. '2024-01-01').")
    # timezone/end_offset apply to every time-window axis (daily/weekly/monthly/hourly/cron) --
    # same fields cron_schedule-type partition dimensions elsewhere in this repo already accept
    # (e.g. dataframe_to_csv's _build_partitions_def), so a `partitions:` axis here can be made to
    # line up with a non-UTC-timezone date axis used elsewhere in the same project.
    timezone = spec.get("timezone")
    end_offset = spec.get("end_offset", 0)
    if ptype == "daily":
        return DailyPartitionsDefinition(start_date=start, timezone=timezone, end_offset=end_offset)
    if ptype == "weekly":
        return WeeklyPartitionsDefinition(start_date=start, timezone=timezone, end_offset=end_offset)
    if ptype == "monthly":
        return MonthlyPartitionsDefinition(start_date=start, timezone=timezone, end_offset=end_offset)
    if ptype == "hourly":
        return HourlyPartitionsDefinition(start_date=start, timezone=timezone, end_offset=end_offset)
    if ptype == "cron":
        cron_schedule = spec.get("cron_schedule")
        if not cron_schedule:
            raise ValueError("partitions: type='cron' requires 'cron_schedule', e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=start, fmt=spec.get("fmt", "%Y-%m-%d"), cron_schedule=cron_schedule, timezone=timezone, end_offset=end_offset)
    if ptype == "static":
        values = spec.get("values")
        if not values:
            raise ValueError("partitions: type='static' requires 'values' (a list).")
        return StaticPartitionsDefinition([str(v) for v in values])
    if ptype == "dynamic":
        name = spec.get("dynamic_partition_name") or spec.get("name")
        if not name:
            raise ValueError("partitions: type='dynamic' requires 'dynamic_partition_name' (or 'name').")
        return DynamicPartitionsDefinition(name=name)
    raise ValueError(f"partitions: unknown type {ptype!r}.")


def _build_partitions_def_from_dict(spec: Dict[str, Any]):
    """Build a Dagster PartitionsDefinition from a declarative `partitions:`
    override under `assets_by_name.<entity>`. Generalizes the single uniform
    shape other workspace components (e.g. ssis_workspace) apply to every
    asset into a per-entity choice -- different procedures/tables can have
    different partition shapes from the same component instance.

    Shapes:
      {type: daily|weekly|monthly|hourly, start: "2024-01-01", timezone: "Europe/Copenhagen", end_offset: 0}
      {type: cron, start: "2024-01-01", cron_schedule: "0 0 * * 1-5", fmt: "%Y-%m-%d", timezone: "Europe/Copenhagen"}
      {type: static, values: [a, b, c]}
      {type: dynamic, dynamic_partition_name: my_axis}
      {type: multi, dimensions: [{name: date, type: daily, start: ...}, {name: region, type: static, values: [...]}]}

    `timezone` (IANA name, defaults to UTC like Dagster's own time-window partitions) and
    `end_offset` (defaults to 0) apply to every time-window axis (daily/weekly/monthly/hourly/
    cron) -- set them so this per-entity axis can line up with a non-UTC date axis used
    elsewhere in the same project.
    """
    if spec.get("type") == "multi":
        from dagster import MultiPartitionsDefinition

        dimensions = spec.get("dimensions")
        if not dimensions:
            raise ValueError("partitions: type='multi' requires 'dimensions' (a list of named single-axis specs).")
        axes = {}
        for dim in dimensions:
            name = dim.get("name")
            if not name:
                raise ValueError("partitions: each entry under 'dimensions' requires 'name'.")
            axes[name] = _build_single_partitions_def(dim)
        return MultiPartitionsDefinition(axes)
    return _build_single_partitions_def(spec)


def _render_partition_placeholders(value: Any, context: Any) -> Any:
    """Substitute {partition_key} / {partition.<dim>} into a CALL arg or EXECUTE TASK USING
    CONFIG value -- recurses into dicts/lists so a partitioned proc/task can be told which
    partition to (re)compute instead of always recomputing the whole table. No-op when the
    asset isn't partitioned, or the run has no partition_key (e.g. a non-partitioned asset_check
    context)."""
    if not getattr(context, "has_partition_key", False):
        return value
    pk = context.partition_key
    if isinstance(value, str):
        rendered = value.replace("{partition_key}", pk)
        keys_by_dimension = getattr(pk, "keys_by_dimension", None)
        if keys_by_dimension:
            for dim_name, dim_val in keys_by_dimension.items():
                rendered = rendered.replace("{partition." + dim_name + "}", dim_val)
        return rendered
    if isinstance(value, dict):
        return {k: _render_partition_placeholders(v, context) for k, v in value.items()}
    if isinstance(value, list):
        return [_render_partition_placeholders(v, context) for v in value]
    return value


def _demo_extract_like_name(text: str) -> Optional[str]:
    """Pull the quoted literal out of a `... LIKE '<name>' ...` clause, as
    used by both `SHOW TASKS LIKE '<name>' IN SCHEMA ...` (per-task metadata
    enrichment) and `SHOW DYNAMIC TABLES LIKE '<name>' IN SCHEMA ...`
    (per-DT metadata enrichment). Returns None for the plain
    `SHOW ... IN SCHEMA ...` discovery shape (no LIKE clause), in which case
    the caller should return every tracked object instead of just one."""
    m = re.search(r"LIKE\s+'([^']+)'", text, re.IGNORECASE)
    return m.group(1) if m else None


class _DemoSnowflakeCursor:
    """Answers the exact SQL shapes demo_mode needs to fake for stored
    procedures, tasks, and dynamic tables (see the `demo_mode` field's own
    description and the guard in write_state_to_path for exactly which
    entity types that covers):

      - SHOW PROCEDURES / CALL <proc>(...)
      - SHOW TASKS [LIKE '<name>'] IN SCHEMA ... / EXECUTE TASK ... /
        the TASK_HISTORY table function
      - SHOW DYNAMIC TABLES [LIKE '<name>'] IN SCHEMA ... /
        ALTER DYNAMIC TABLE ... REFRESH / the
        DYNAMIC_TABLE_REFRESH_HISTORY table function

    Any other query (e.g. the perf-trace QUERY_HISTORY_BY_QUERY_ID lookup)
    returns an empty result rather than raising -- the callers of those
    already tolerate that and just omit the optional enrichment."""

    def __init__(self, object_names: List[str], database: str, schema: str) -> None:
        self._object_names = object_names
        self._database = database
        self._schema = schema
        self._rows: List[tuple] = []
        self.description: Optional[List[tuple]] = None
        self.sfqid: Optional[str] = None

    def execute(self, sql: str, *_args: Any) -> "_DemoSnowflakeCursor":
        text = " ".join(str(sql).split())
        upper = text.upper()
        self.description, self._rows = None, []

        if upper.startswith("SHOW PROCEDURES"):
            self.description = [(c,) for c in ("NAME", "SCHEMA_NAME", "ARGUMENTS")]
            self._rows = [(name, self._schema, f"{name} () RETURN VARCHAR") for name in self._object_names]

        elif upper.startswith("CALL "):
            proc_name = text[len("CALL "):].split("(", 1)[0].rsplit(".", 1)[-1]
            self.sfqid = f"demo-{proc_name.lower()}"
            self._rows = [(f"{proc_name} completed successfully",)]

        elif upper.startswith("SHOW TASKS"):
            # Matches both the plain discovery shape (write_state_to_path)
            # and the `LIKE '<name>'` per-task enrichment shape
            # (_run_task_body) -- same column set either way; real
            # Snowflake's SHOW TASKS returns these uppercase column names.
            self.description = [
                (c,) for c in (
                    "NAME", "DATABASE_NAME", "SCHEMA_NAME", "STATE", "SCHEDULE",
                    "WAREHOUSE", "OWNER", "COMMENT", "DEFINITION",
                )
            ]
            like_name = _demo_extract_like_name(text)
            names = [like_name] if like_name else self._object_names
            self._rows = [
                (name, self._database, self._schema, "started", None, "DEMO_WH", "DEMO_ROLE", None, f"-- demo task {name}")
                for name in names
            ]

        elif upper.startswith("EXECUTE TASK"):
            self.sfqid = "demo-execute-task"
            self._rows = []

        elif "TASK_HISTORY(" in upper:
            self.description = [
                (c,) for c in (
                    "QUERY_ID", "STATE", "SCHEDULED_TIME", "QUERY_START_TIME",
                    "COMPLETED_TIME", "RETURN_VALUE", "ERROR_MESSAGE",
                )
            ]
            self._rows = [("demo-query-id", "SUCCEEDED", None, None, None, "Demo run completed successfully", None)]

        elif upper.startswith("SHOW DYNAMIC TABLES"):
            # Matches the plain discovery/sensor shape (write_state_to_path,
            # snowflake_dt_refresh_sensor) and the `LIKE '<name>'` per-DT
            # enrichment shape (_make_dynamic_table_asset) -- same column
            # set either way; real Snowflake's SHOW DYNAMIC TABLES returns
            # these uppercase column names.
            self.description = [
                (c,) for c in (
                    "NAME", "DATABASE_NAME", "SCHEMA_NAME", "TARGET_LAG", "REFRESH_MODE",
                    "SCHEDULING_STATE", "ROWS", "BYTES", "DATA_TIMESTAMP", "LAST_COMPLETED_REFRESH_STATUS",
                )
            ]
            like_name = _demo_extract_like_name(text)
            names = [like_name] if like_name else self._object_names
            self._rows = [
                (name, self._database, self._schema, "1 minute", "INCREMENTAL", "ACTIVE", 100, 2048, "2026-01-01T00:00:00Z", "SUCCEEDED")
                for name in names
            ]

        elif upper.startswith("ALTER DYNAMIC TABLE"):
            self.sfqid = "demo-dt-refresh"
            self._rows = []

        elif "DYNAMIC_TABLE_REFRESH_HISTORY(" in upper:
            self.description = [(c,) for c in ("NAME", "REFRESH_ACTION")]
            self._rows = [(name, "INCREMENTAL") for name in self._object_names]

        return self

    def fetchone(self) -> Optional[tuple]:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> List[tuple]:
        return list(self._rows)

    def __iter__(self) -> Iterator[tuple]:
        return iter(self._rows)

    def close(self) -> None:
        return None


class _DemoSnowflakeConnection:
    def __init__(self, object_names: List[str], database: str, schema: str) -> None:
        self._object_names, self._database, self._schema = object_names, database, schema

    def cursor(self) -> _DemoSnowflakeCursor:
        return _DemoSnowflakeCursor(self._object_names, self._database, self._schema)

    def close(self) -> None:
        return None


@record
class SnowflakeObjectProps:
    """Data passed to translation callables for each imported Snowflake object.

    Mirrors the shape of `FivetranConnectorTableProps` / `PowerBITranslatorData`
    in the official workspace components — a single record describing the
    object plus its parent context so `translation:` callables can filter,
    rename, add tags, etc.

    Attributes:
        object_kind: One of 'task' / 'stored_procedure' / 'dynamic_table' /
            'stream' / 'snowpipe' / 'stage' / 'materialized_view' /
            'external_table' / 'alert' / 'openflow_flow' / 'table' / 'view'.
        object_name: The Snowflake object's unqualified name.
        database: The database the object lives in.
        schema: The schema the object lives in.
        extra: Kind-specific metadata (task warehouse, DT target_lag, stream
            source_table, etc.) — captured as-is from Snowflake's SHOW output.
    """
    object_kind: str
    object_name: str
    database: str
    schema: str
    extra: Optional[Dict[str, Any]] = None

_logger = logging.getLogger(__name__)


_CONFIG_SCHEMA_TYPE_MAP = {
    "int": int,
    "str": str,
    "string": str,
    "float": float,
    "bool": bool,
    "boolean": bool,
}


def _build_task_config_class(task_name: str, schema: Dict[str, Any]):
    """Build a ``dg.Config`` subclass from a YAML config_schema dict.

    Each field is a dict of ``{type, default, description}``. The supported
    type strings are int / str / float / bool — the minimum-viable set for
    the `EXECUTE TASK ... USING CONFIG = '<json>'` pattern. Anything else
    raises ValueError at component build_defs time (loudly, not silently).

    Defaults are required when the YAML supplies a `default:` key, optional
    otherwise — in which case the field is required at launchpad time.
    """
    from pydantic import create_model
    import dagster as _dg

    sane_name = re.sub(r"[^A-Za-z0-9]+", "_", task_name).strip("_") or "Task"
    fields: Dict[str, Any] = {}
    for field_name, spec in schema.items():
        if not isinstance(spec, dict):
            raise ValueError(
                f"config_schema['{field_name}'] must be a dict with "
                f"`type:` (int/str/float/bool); got {type(spec).__name__}."
            )
        type_str = str(spec.get("type", "")).lower()
        if type_str not in _CONFIG_SCHEMA_TYPE_MAP:
            raise ValueError(
                f"config_schema['{field_name}'].type must be one of "
                f"{sorted(_CONFIG_SCHEMA_TYPE_MAP)}; got {spec.get('type')!r}."
            )
        py_type = _CONFIG_SCHEMA_TYPE_MAP[type_str]
        if "default" in spec:
            fields[field_name] = (
                py_type,
                Field(default=spec["default"], description=spec.get("description")),
            )
        else:
            fields[field_name] = (
                py_type,
                Field(..., description=spec.get("description")),
            )
    return create_model(f"{sane_name}Config", __base__=_dg.Config, **fields)


def _serialize_proc_arg(a):
    """Convert a Python value to a SQL literal for CALL <proc>(args...).

    NULL / TRUE / FALSE / numbers inlined as-is; strings single-quoted with
    embedded-quote escaping. Used by the stored-procedure asset path so
    customers can wire literal args (or per-instance args under
    ``assets_by_name.<proc>.instances[].args``) without writing SQL.
    """
    if a is None:
        return "NULL"
    if isinstance(a, bool):
        return "TRUE" if a else "FALSE"
    if isinstance(a, (int, float)):
        return str(a)
    return "'" + str(a).replace("'", "''") + "'"


def _emit_query_perf(cursor, query_id) -> dict:
    """Return Dagster MetadataValue.int/float fields from QUERY_HISTORY for a
    Snowflake query, keyed by a stable ``snowflake/*`` namespace.

    Dagster's catalog auto-plots ``MetadataValue.int`` / ``MetadataValue.float``
    fields over time on each asset's ``Plots`` tab — so wiring this after
    every ``cursor.execute()`` turns each materialization into a per-run
    perf trace (duration, rows produced, bytes scanned, credits used,
    partition pruning ratio, spill bytes).

    ``cursor.sfqid`` exposed by snowflake-connector returns the most-recent
    query id; pass that as ``query_id``. Returns an empty dict on any
    failure so callers can blindly ``metadata.update(...)`` without
    risking the materialization itself.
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


@public
class SnowflakeWorkspaceComponent(StateBackedComponent, Model, Resolvable):
    """Component for importing Snowflake workspace entities as Dagster assets.

    Supports importing:
    - Tasks (scheduled SQL/stored procedure executions)
    - Stored Procedures (callable routines)
    - Dynamic Tables (materialized views with automatic refresh)
    - Materialized Views (traditional MVs with manual refresh)
    - Streams (change data capture)
    - Snowpipe (continuous data ingestion pipes)
    - Stages (internal/external file stages)
    - External Tables (monitor external data sources)
    - Alerts (Snowflake native alerts on conditions)
    - OpenFlow Flows (data integration flows via Apache NiFi)

    Example (canonical `workspace:` block, mirrors dagster-databricks):
        ```yaml
        type: dagster_community_components.SnowflakeWorkspaceComponent
        attributes:
          workspace:
            account: {env: SNOWFLAKE_ACCOUNT}
            user: {env: SNOWFLAKE_USER}
            password: {env: SNOWFLAKE_PASSWORD}
            warehouse: COMPUTE_WH
            database: ANALYTICS
            schema: PUBLIC
            role: SYSADMIN
          import_tasks: true
          import_dynamic_tables: true
        ```

    Example (legacy flat fields — still accepted, mutually exclusive with `workspace:`):
        ```yaml
        type: dagster_community_components.SnowflakeWorkspaceComponent
        attributes:
          account: {env: SNOWFLAKE_ACCOUNT}
          user: {env: SNOWFLAKE_USER}
          password: {env: SNOWFLAKE_PASSWORD}
          warehouse: COMPUTE_WH
          database: ANALYTICS
          schema: PUBLIC
          import_tasks: true
        ```
    """

    # Internal field is `schema_name` (avoids shadowing BaseModel.schema()).
    # YAML still accepts the Snowflake-native `schema:` key via the alias +
    # populate_by_name. Both names work; emit either in defs.yaml.
    model_config = ConfigDict(populate_by_name=True, arbitrary_types_allowed=True)

    # ── Connection: workspace: block IS a SnowflakeResource ───────────
    # Canonical shape — mirrors dagster-databricks / dagster-fivetran /
    # dagster-powerbi workspace components (all have `workspace: <Resource>`).
    # Password / SSO / keypair / OAuth / SQLAlchemy engine / connection
    # pooling are all supported via the official dagster-snowflake
    # SnowflakeResource. New auth modes Dagster adds upstream light up
    # here with no component change.
    workspace: Annotated[
        SnowflakeResource,
        Resolver(
            lambda context, model: SnowflakeResource(
                **resolve_fields(model, SnowflakeResource, context)  # ty: ignore[invalid-argument-type]
            ),
        ),
    ] = Field(
        description=(
            "Snowflake connection as a dagster_snowflake.SnowflakeResource. "
            "All resource fields supported: account, user, password, "
            "authenticator (SNOWFLAKE_JWT / externalbrowser / oauth), "
            "private_key_path, private_key_password, warehouse, database, "
            "schema, role, plus everything the official resource carries "
            "(SQLAlchemy engine via `connector: sqlalchemy`, connection "
            "pooling, etc.)."
        ),
    )

    # Optional user-side customization hook. Matches the convention used by
    # FivetranAccountComponent / PowerBIWorkspaceComponent — a callable that
    # takes (base_spec, props) and returns a modified AssetSpec. Applied to
    # each imported Snowflake object; wired via `SnowflakeComponentTranslator`.
    translation: Annotated[
        Optional[TranslationFn[SnowflakeObjectProps]],
        TranslationFnResolver(template_vars_for_translation_fn=lambda data: {"props": data}),
    ] = Field(
        default=None,
        description=(
            "Function used to translate Snowflake object properties into "
            "Dagster asset specs. Called for each imported task / procedure / "
            "dynamic table / stream / snowpipe / etc. If unset, the base "
            "translator's default AssetSpec is used."
        ),
    )

    import_tasks: bool = Field(
        default=True,
        description="Import Snowflake tasks as materializable assets"
    )

    import_stored_procedures: bool = Field(
        default=False,
        description="Import stored procedures as materializable assets"
    )

    import_dynamic_tables: bool = Field(
        default=False,
        description="Import dynamic tables as observable assets"
    )

    dt_modeling: str = Field(
        default="external",
        description=(
            "How imported dynamic tables are emitted: 'external' (default; "
            "AssetSpec — no manual refresh from Dagster, sensor owns "
            "materialization events) or 'asset' (legacy @asset with manual "
            "ALTER ... REFRESH — sensor still runs, so manual materializations "
            "and auto-refreshes can both emit materialization events for the "
            "same DT)."
        ),
    )

    dt_refresh_sensor_interval_seconds: int = Field(
        default=60,
        description=(
            "Polling interval (seconds) for the DT-refresh detection sensor. "
            "The sensor runs whenever import_dynamic_tables=True regardless of "
            "dt_modeling, so Snowflake's TARGET_LAG-driven auto-refreshes "
            "propagate to downstream Dagster consumers."
        ),
    )

    import_streams: bool = Field(
        default=False,
        description=(
            "Import streams as external assets. The observation sensor "
            "probes SYSTEM$STREAM_HAS_DATA + INFORMATION_SCHEMA.QUERY_HISTORY "
            "and emits AssetMaterialization when the CDC state advances "
            "(rows actually flow through the stream). Tiles go green on new "
            "consumption; downstream `AutomationCondition.eager()` fires."
        )
    )

    import_snowpipes: bool = Field(
        default=False,
        description="Import Snowpipe continuous ingestion pipes as materializable assets"
    )

    import_stages: bool = Field(
        default=False,
        description=(
            "Import internal and external stages as external assets. The "
            "observation sensor runs LIST @stage and emits "
            "AssetMaterialization when file_count or total_bytes changes."
        )
    )

    import_materialized_views: bool = Field(
        default=False,
        description="Import materialized views as materializable assets (trigger refresh)"
    )

    import_external_tables: bool = Field(
        default=False,
        description="Import external tables as materializable assets (trigger refresh)"
    )

    import_alerts: bool = Field(
        default=False,
        description=(
            "Import Snowflake alerts as external assets. The observation "
            "sensor runs SHOW ALERTS + ALERT_HISTORY and emits "
            "AssetMaterialization when a new evaluation is recorded."
        )
    )

    import_openflow_flows: bool = Field(
        default=False,
        description=(
            "Import OpenFlow data integration flows as external assets. "
            "The observation sensor queries SNOWFLAKE.TELEMETRY.EVENTS "
            "and emits AssetMaterialization when new metrics land."
        )
    )

    import_tables: bool = Field(
        default=False,
        description=(
            "Import tables as Dagster assets. **NOT recommended for most cases** — regular tables "
            "aren't orchestration primitives (no EXECUTE / REFRESH / server-side event), so the "
            "best Dagster can do is poll INFORMATION_SCHEMA.TABLES.ROW_COUNT on a schedule, which "
            "is a lot of API traffic for a lineage node that mostly just sits there. Observable "
            "source assets belong at the **edges** of a pipeline (a landing table you don't own, "
            "or a sink someone else consumes) — not the middle of a graph you already control via "
            "tasks + dynamic tables + Snowpipes. For a specific handful of tables you DO want as "
            "observable sources or virtual lineage nodes, prefer the single-object components "
            "(`snowflake_iceberg_table`, `snowflake_time_travel_asset`, `external_snowflake_table`) "
            "over bulk enumeration.\n\n"
            "Covers every table-shaped object that doesn't have its own dedicated import_* flag: "
            "regular base tables (BASE TABLE — permanent / transient / temporary), Iceberg "
            "tables, Hybrid tables (Unistore), and Event tables. External / materialized / "
            "dynamic tables have their own flags and are not included here."
        ),
    )

    table_modeling: str = Field(
        default="observable",
        description=(
            "How imported tables are emitted. One of:\n"
            "  'observable' (default) — @observable_source_asset polling row_count + "
            "last_altered via INFORMATION_SCHEMA. No click-to-materialize.\n"
            "  'asset' — @asset that runs CREATE OR REPLACE TABLE <name> AS <materialize_sql>. "
            "Requires per-table `materialize_sql:` in `assets_by_name`; ValueError at "
            "component build time if any imported table is missing the SQL. Snowflake doesn't "
            "store the SELECT used at CTAS time — so the customer must supply it, same as a "
            "dbt model file.\n"
            "  'virtual' — AssetSpec(is_virtual=True). No execution, no observation polling, "
            "no Dagster credits. Status inherits from upstream via "
            "AutomationCondition.eager().resolve_through_virtual(). Useful when the table is "
            "written by a Dagster asset upstream and you just want it in the lineage graph; "
            "wire `assets_by_name.<TABLE>.deps:` to that upstream asset.\n"
            "  'external' — a plain external AssetSpec. The table is listed and nothing else: "
            "no polling, no queries, no warehouse use, and it isn't tied to upstream status. "
            "Use it for tables something outside Dagster fills, when you want them in the "
            "catalog and asset checks can be attached to them."
        ),
    )

    import_views: bool = Field(
        default=False,
        description=(
            "Import non-materialized views (TABLE_TYPE='VIEW') as Dagster assets. **NOT "
            "recommended for most cases** — same reasoning as `import_tables`. Views have no "
            "server-side event Dagster can key off; the best we can do is observation polling or "
            "a manual CREATE OR REPLACE VIEW on materialize, neither of which is real "
            "orchestration. Prefer targeted single-view components at the edges of your DAG. "
            "Default behavior when enabled is materializable — re-runs the view's stored "
            "definition via CREATE OR REPLACE VIEW (recompiles against current upstream schema, "
            "catches schema drift). Opt back into observation-only via `view_modeling: "
            "observable`. Materialized views are a separate concept; use `import_materialized_views`."
        ),
    )

    view_modeling: str = Field(
        default="virtual",
        description=(
            "How imported views are emitted. One of:\n"
            "  'virtual' (default) — AssetSpec(is_virtual=True). Views have no state of their "
            "own (Snowflake reads the underlying tables live on every query) and "
            "INFORMATION_SCHEMA.TABLES.ROW_COUNT for views is mostly NULL anyway — so observation "
            "is uninformative and materialization (CREATE OR REPLACE VIEW) doesn't actually "
            "produce data. Virtual gives lineage display with zero Dagster overhead. Status "
            "inherits from upstream via AutomationCondition.eager().resolve_through_virtual().\n"
            "  'asset' — @asset that runs CREATE OR REPLACE VIEW <name> AS <VIEW_DEFINITION>. "
            "Use when you want click-to-materialize as a force-recompile / schema-drift check.\n"
            "  'observable' — @observable_source_asset polling row_count + last_altered. "
            "Rarely useful for views; included for symmetry with table_modeling.\n"
            "  'external' — a plain external AssetSpec: listed in the catalog, nothing polled "
            "or run, and asset checks can be attached to it. Unlike 'virtual', its status "
            "isn't derived from upstream."
        ),
    )

    filter_by_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to filter entities by name"
    )

    exclude_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to exclude entities by name"
    )

    include_names: Optional[List[str]] = Field(
        default=None,
        description=(
            "Explicit, exact-match allow-list of entity names (case-insensitive) -- "
            "bypasses filter_by_name_pattern entirely when set, the same way an "
            "explicit key list works ahead of a selection DSL elsewhere in this "
            "catalog. Use this when you know the real list of names and don't want "
            "to guess at (or wait on confirmation of) a naming convention a regex "
            "would have to match. exclude_name_pattern still applies on top, as a "
            "safety veto."
        ),
    )

    filter_by_comment_pattern: Optional[str] = Field(
        default=None,
        description=(
            "Regex pattern to filter pipes by their real Snowflake COMMENT field "
            "(already returned by SHOW PIPES, just not previously used as a filter). "
            "A deterministic alternative to filter_by_name_pattern for teams that "
            "annotate cadence/ownership/tier via comments rather than naming "
            "convention. Currently applied to pipe discovery only."
        ),
    )

    task_filter_by_state: Optional[str] = Field(
        default=None,
        description="Filter tasks by state (STARTED, SUSPENDED). If not specified, imports all tasks."
    )

    poll_interval_seconds: int = Field(
        default=60,
        description="How often (in seconds) the sensor should check for completed runs"
    )

    polling_sensor: bool = Field(
        default=True,
        description=(
            "If true, create the observation sensor. It polls Snowflake and "
            "emits AssetMaterialization for: task runs (TASK_HISTORY), "
            "Snowpipe loads (COPY_HISTORY), stream CDC advances "
            "(SYSTEM$STREAM_HAS_DATA + QUERY_HISTORY), stage file movement "
            "(LIST @stage), alert evaluations (ALERT_HISTORY), and OpenFlow "
            "telemetry (SNOWFLAKE.TELEMETRY.EVENTS). Dynamic-table refreshes "
            "get a dedicated sensor. Matches the `polling_sensor` convention "
            "on FivetranAccountComponent."
        ),
        alias="generate_sensor",  # backward-compat: old YAML still resolves
    )

    group_name: Optional[str] = Field(
        default="snowflake",
        description="Group name for all imported assets"
    )

    description: Optional[str] = Field(
        default=None,
        description="Description for the Snowflake workspace component"
    )

    # State-backed defs_state config — used when the component's internal
    # discovery is restructured onto StateBackedComponent (planned follow-up).
    # Declared now so the field shape is stable in defs.yaml.
    defs_state: ResolvedDefsStateConfig = Field(
        default_factory=DefsStateConfigArgs.local_filesystem,
        description=(
            "State backend for cached workspace discovery. Local filesystem by "
            "default. Overridden per-deploy for prod runs against Dagster Cloud."
        ),
    )

    @public
    def get_asset_spec(self, props: SnowflakeObjectProps) -> AssetSpec:
        """Generates an AssetSpec for a given Snowflake object.

        This method can be overridden in a subclass to customize how Snowflake
        objects are converted to Dagster asset specs. By default, it delegates
        to the configured translator (which respects the `translation:` field).

        Args:
            props: The SnowflakeObjectProps carrying object kind, name, database,
                schema, and any kind-specific metadata.

        Returns:
            An AssetSpec that represents the Snowflake object as a Dagster asset.

        Example:
            Override this method to add custom tags based on the object kind:

            .. code-block:: python

                from dagster_snowflake import SnowflakeWorkspaceComponent
                import dagster as dg

                class CustomSnowflakeWorkspaceComponent(SnowflakeWorkspaceComponent):
                    def get_asset_spec(self, props):
                        base_spec = super().get_asset_spec(props)
                        return base_spec.replace_attributes(
                            tags={
                                **base_spec.tags,
                                "snowflake_object_kind": props.object_kind,
                                "snowflake_database": props.database,
                            }
                        )
        """
        return self._base_translator.get_asset_spec(props)

    @property
    def _base_translator(self) -> "SnowflakeComponentTranslator":
        # Cached lazily so subclasses can still override get_asset_spec cleanly.
        cached = getattr(self, "__base_translator_cached", None)
        if cached is None:
            cached = SnowflakeComponentTranslator(self)
            object.__setattr__(self, "__base_translator_cached", cached)
        return cached

    @property
    def defs_state_config(self) -> DefsStateConfig:
        # Key on account + database so multiple workspaces don't collide.
        default_key = f"{self.__class__.__name__}[{self.workspace.account}]"
        return DefsStateConfig.from_args(self.defs_state, default_key=default_key)

    def _create_connection(self) -> SnowflakeConnection:
        """Return a raw Snowflake connection (or, in demo_mode, the synthetic
        stand-in scoped to stored procedures -- see the demo_mode field).

        Delegates to dagster-snowflake's SnowflakeResource.get_connection()
        which is a context manager yielding a raw
        `snowflake.connector.SnowflakeConnection`. We unwrap it and patch
        `.close()` to also __exit__ the CM so downstream code that manages
        its own try/finally still works cleanly.
        """
        if self.demo_mode:
            return _DemoSnowflakeConnection(
                sorted(self.assets_by_name or {}),
                self.workspace.database or "DEMO_DB",
                self.workspace.schema_ or "PUBLIC",
            )  # type: ignore[return-value]
        cm = self.workspace.get_connection()
        conn = cm.__enter__()
        original_close = conn.close

        def _patched_close(*args, **kwargs):
            try:
                original_close(*args, **kwargs)
            finally:
                try:
                    cm.__exit__(None, None, None)
                except Exception:
                    pass

        conn.close = _patched_close  # type: ignore[method-assign]
        return conn

    def _should_include_entity(self, name: str, comment: Optional[str] = None) -> bool:
        """Check if an entity should be included based on filters.

        Precedence: exclude_name_pattern always vetoes, regardless of any
        other match. Then: include_names (explicit, exact allow-list -- no
        guessing at a naming convention) OR filter_by_name_pattern OR
        filter_by_comment_pattern (only meaningful when `comment` is passed,
        today just pipe discovery) -- an entity is included if it satisfies
        ANY configured inclusion criterion, same union/OR semantics as the
        selection DSLs elsewhere in this catalog.
        """
        # Check name exclusion pattern -- always wins, even over an explicit
        # include_names entry.
        if self.exclude_name_pattern:
            if re.search(self.exclude_name_pattern, name, re.IGNORECASE):
                return False

        has_inclusion_criteria = bool(
            self.include_names or self.filter_by_name_pattern or self.filter_by_comment_pattern
        )
        if not has_inclusion_criteria:
            return True

        if self.include_names:
            if name.upper() in {n.upper() for n in self.include_names}:
                return True

        if self.filter_by_name_pattern:
            if re.search(self.filter_by_name_pattern, name, re.IGNORECASE):
                return True

        if self.filter_by_comment_pattern and comment:
            if re.search(self.filter_by_comment_pattern, comment, re.IGNORECASE):
                return True

        return False

    def _execute_query(self, conn: SnowflakeConnection, query: str) -> List[Dict[str, Any]]:
        """Execute a query and return results as list of dictionaries."""
        cursor = conn.cursor()
        try:
            cursor.execute(query)
            # Uppercase column names — lets the rest of the code use dict['NAME']
            # whether the source is INFORMATION_SCHEMA (uppercase) or SHOW (lowercase).
            columns = [col[0].upper() for col in cursor.description] if cursor.description else []
            results = []
            for row in cursor:
                results.append(dict(zip(columns, row)))
            return results
        finally:
            cursor.close()

    def _procedure_asset_key(self, proc_name: str) -> AssetKey:
        """Resolve a stored procedure's asset key using the exact same
        default-vs-override logic the main import loop uses, so
        procedure_row_count_checks can bind to it without re-running discovery."""
        override = (self.assets_by_name or {}).get(proc_name) or {}
        if isinstance(override, dict) and "key" in override:
            return AssetKey.from_user_string(str(override["key"]))
        return AssetKey(f"proc_{re.sub(r'[^a-zA-Z0-9_]', '_', proc_name.lower())}")

    def _build_procedure_row_count_checks(self) -> List[Any]:
        """One subsettable multi_asset_check verifying each mapped stored
        procedure's output table actually received rows -- a CALL that
        "succeeds" (no SQL error) can still write zero rows on a bad run, and
        nothing else here would catch that."""
        if not self.procedure_row_count_checks:
            return []
        specs: List[AssetCheckSpec] = []
        by_check: Dict[Any, Dict[str, Any]] = {}
        for entry in self.procedure_row_count_checks:
            asset_key = self._procedure_asset_key(entry["procedure"])
            spec = AssetCheckSpec(
                name=entry.get("name", "row_count_nonzero"),
                asset=asset_key,
                blocking=entry.get("blocking", False),
                description=entry.get("description"),
            )
            specs.append(spec)
            by_check[spec.key] = entry
        if not specs:
            return []
        component = self

        @multi_asset_check(specs=specs, can_subset=True, name="snowflake_procedure_row_count_checks")
        def _checks(context: AssetCheckExecutionContext) -> Iterator[AssetCheckResult]:
            for key in context.selected_asset_check_keys:
                entry = by_check[key]
                table = entry["table"]
                if component.demo_mode:
                    rows = (abs(hash(entry["procedure"])) % 500) + 1  # deterministic, always nonzero
                else:
                    conn = component._create_connection()
                    try:
                        result = component._execute_query(conn, f"SELECT COUNT(*) AS CNT FROM {table}")
                        rows = int(result[0]["CNT"]) if result else 0
                    finally:
                        conn.close()
                yield AssetCheckResult(
                    asset_key=key.asset_key,
                    check_name=key.name,
                    passed=rows > 0,
                    metadata={"rows_in_output_table": rows, "table": table},
                    severity=AssetCheckSeverity.ERROR if entry.get("blocking", False) else AssetCheckSeverity.WARN,
                )

        return [_checks]

    def _build_sql_checks(self) -> List[Any]:
        """One subsettable multi_asset_check running arbitrary user SQL against any entity's
        asset -- generalizes procedure_row_count_checks' fixed row-count shape to any assertion
        expressible as a query whose result exposes a `passed` boolean."""
        if not self.sql_checks:
            return []
        specs: List[AssetCheckSpec] = []
        by_check: Dict[Any, Dict[str, Any]] = {}
        for entry in self.sql_checks:
            asset_key = AssetKey.from_user_string(str(entry["asset"]))
            spec = AssetCheckSpec(
                name=entry.get("name", "sql_check"),
                asset=asset_key,
                blocking=entry.get("blocking", False),
                description=entry.get("description"),
            )
            specs.append(spec)
            by_check[spec.key] = entry
        if not specs:
            return []
        component = self

        @multi_asset_check(specs=specs, can_subset=True, name="snowflake_sql_checks")
        def _sql_checks(context: AssetCheckExecutionContext) -> Iterator[AssetCheckResult]:
            for key in context.selected_asset_check_keys:
                entry = by_check[key]
                sql = entry["sql"]
                if component.demo_mode:
                    # Arbitrary SQL can't be simulated generically -- demo_mode always reports
                    # passed=true, same transparency trade-off as the rest of this component's
                    # demo_mode (see the field's own description).
                    passed = True
                    raw_value: Any = True
                else:
                    conn = component._create_connection()
                    try:
                        result = component._execute_query(conn, sql)
                        if not result:
                            raw_value = None
                            passed = False
                        else:
                            first_row = result[0]
                            raw_value = first_row.get("PASSED") if "PASSED" in first_row else next(iter(first_row.values()), None)
                            passed = bool(raw_value)
                    finally:
                        conn.close()
                yield AssetCheckResult(
                    asset_key=key.asset_key,
                    check_name=key.name,
                    passed=passed,
                    metadata={"sql": sql, "result": str(raw_value)},
                    severity=AssetCheckSeverity.ERROR if entry.get("blocking", False) else AssetCheckSeverity.WARN,
                )

        return [_sql_checks]

    def _apply_asset_overrides(self, entity_name: str, base_kwargs: dict) -> dict:
        """Merge per-entity overrides from `assets_by_name` into @asset kwargs.

        Mirrors the official DatabricksWorkspaceComponent.assets_by_task_key
        pattern. Keyed by the Snowflake entity name (task / dynamic table /
        stored procedure / etc.). Each override is itself a dict; supported
        keys: key, group_name, description, deps, metadata, tags, kinds, owners,
        partitions.

        - `key` replaces `name=<asset_key>` with `key=AssetKey(...)` (slash-separated
          paths become AssetKey prefixes).
        - `deps` is merged with any deps already set on the base.
        - `metadata` and `tags` are dict-merged (override wins on conflicts).
        - `group_name` / `description` / `kinds` / `owners` straight-replace.
        - `partitions` builds a per-entity `partitions_def` from a declarative
          dict (see `_build_partitions_def_from_dict`) -- different entities
          from the same component instance can have different partition
          shapes (e.g. one table daily, another monthly, another multi-axis).
        """
        if not self.assets_by_name:
            return base_kwargs
        override = self.assets_by_name.get(entity_name)
        if not override:
            return base_kwargs
        result = dict(base_kwargs)
        if "key" in override:
            result.pop("name", None)
            result["key"] = AssetKey.from_user_string(str(override["key"]))
        if "group_name" in override:
            result["group_name"] = override["group_name"]
        if "description" in override:
            result["description"] = override["description"]
        if "deps" in override:
            existing = list(result.get("deps") or [])
            existing.extend(AssetKey.from_user_string(d) for d in override["deps"])
            result["deps"] = existing
        if "metadata" in override:
            existing = dict(result.get("metadata") or {})
            existing.update(override["metadata"])
            result["metadata"] = existing
        if "tags" in override:
            existing = dict(result.get("tags") or {})
            existing.update(override["tags"])
            result["tags"] = existing
        if "kinds" in override:
            result["kinds"] = set(override["kinds"])
        if "owners" in override:
            result["owners"] = override["owners"]
        if "partitions" in override:
            result["partitions_def"] = _build_partitions_def_from_dict(override["partitions"])
        return result

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

    )

    retry_policy_delay_seconds: Optional[int] = Field(

        default=None,

        description="Seconds between retries (default 1).",

    )

    assets_by_name: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Override the AssetSpec for specific imported entities (Tasks, "
            "Dynamic Tables, Stored Procedures, Streams, Snowpipes, etc.) "
            "by their Snowflake name. Mirrors the official dagster-databricks "
            "`DatabricksWorkspaceComponent.assets_by_task_key` shape.\n\n"
            "Per-entity keys (all optional):\n"
            "  key:          renames the Dagster asset key (slash-separated → AssetKey)\n"
            "  group_name:   overrides the group\n"
            "  description:  overrides the description\n"
            "  deps:         list of upstream asset keys (slash-separated). "
            "                Merged with whatever the component infers.\n"
            "  metadata:     dict merged into the auto-emitted metadata\n"
            "  tags:         dict merged into asset tags\n"
            "  kinds:        list of kind strings (overrides inference)\n"
            "  owners:       list of owners\n"
            "  partitions:   declarative partitions_def for this entity only -- "
            "see _build_partitions_def_from_dict; different entities can have "
            "different shapes from the same component instance\n\n"
            "Example — wire cross-engine lineage from the Snowflake side:\n"
            "  assets_by_name:\n"
            "    CUSTOMER_METRICS:\n"
            "      key: silver/customer_metrics\n"
            "      group_name: silver\n"
            "      deps: [raw/orders, raw/customers]\n"
            "      metadata:\n"
            "        domain: analytics\n"
            "      partitions:\n"
            "        type: daily\n"
            "        start: '2024-01-01'\n"
        ),
    )

    demo_mode: bool = Field(
        default=False,
        description=(
            "Skip the real Snowflake connection for stored procedures, tasks, and "
            "dynamic tables: discovery returns a synthetic catalog (one entry per "
            "assets_by_name key, reused across every enabled entity kind) instead "
            "of running real SQL -- CALL / EXECUTE TASK / ALTER DYNAMIC TABLE ... "
            "REFRESH always 'succeed', and SHOW TASKS / TASK_HISTORY / SHOW DYNAMIC "
            "TABLES / DYNAMIC_TABLE_REFRESH_HISTORY all answer with synthetic rows. "
            "Scoped to import_stored_procedures, import_tasks, and "
            "import_dynamic_tables -- raises a clear error at state-write time if "
            "any OTHER import_* flag (streams, snowpipes, stages, materialized "
            "views, external tables, alerts, OpenFlow flows, tables, views) is also "
            "enabled. Use to smoke-test the shape (assets_by_name overrides, "
            "procedure_row_count_checks, task/DT asset materialization) with no "
            "real Snowflake account available."
        ),
    )
    procedure_row_count_checks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Attach a row-count asset_check to specific stored procedures, "
            "evaluated against each procedure's output table (SELECT COUNT(*)) "
            "after it runs -- catches a CALL that 'succeeds' but writes zero rows, "
            "which nothing else here detects. One subsettable multi_asset_check, "
            "not one job per check.\n\n"
            "Each entry: {procedure: <name, matching an assets_by_name key>, "
            "table: <fully-qualified output table>, name: (default "
            "'row_count_nonzero'), blocking: (default false), description}.\n\n"
            "Example:\n"
            "  procedure_row_count_checks:\n"
            "    - procedure: LOAD_CUSTOMER_METRICS\n"
            "      table: ANALYTICS.SILVER.CUSTOMER_METRICS\n"
            "      blocking: true\n"
        ),
    )
    sql_checks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Generic SQL-assertion asset_checks, beyond procedure_row_count_checks' fixed "
            "row-count shape -- run arbitrary `sql` against any entity's asset (not just "
            "procedures), expect the result to expose a `passed` boolean column/value, and fail "
            "(or warn, per `blocking`) when it isn't truthy. One subsettable multi_asset_check, "
            "not one job per check. demo_mode always reports passed=true (arbitrary SQL can't be "
            "simulated generically).\n\n"
            "Each entry: {asset: <Dagster asset key, slash-separated for nested keys>, "
            "sql: <query whose first row exposes a PASSED column, or any single truthy/falsy "
            "value as the first column>, name: (default 'sql_check'), blocking: (default false), "
            "description}.\n\n"
            "Example:\n"
            "  sql_checks:\n"
            "    - asset: proc_load_customer_metrics\n"
            "      name: no_null_customer_ids\n"
            "      sql: \"SELECT COUNT(*) = 0 AS passed FROM ANALYTICS.SILVER.CUSTOMER_METRICS WHERE customer_id IS NULL\"\n"
            "      blocking: true\n"
        ),
    )

    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )


    async def refresh_state(self, project_root: Path) -> str:
        """Refresh LOCAL_FILESYSTEM state atomically.

        The stock ``StateBackedComponent.refresh_state`` does ``shutil.rmtree(state_path)`` and only then
        runs ``write_state_to_path`` (network calls, seconds long), so for the whole fetch -- and again
        while the file is half-written -- a concurrent reader (run worker, step subprocess, ``dg list defs``;
        every ``dg`` command refreshes in dev mode) sees missing/partial state: empty Definitions or a
        JSONDecodeError. Here the new state is built beside the old and swapped in with a rename, so the
        previous state stays readable until the new one is complete (and survives a failed refresh)."""
        import os
        import shutil
        import uuid

        from dagster._core.storage.defs_state.base import DefsStateStorage
        from dagster.components.utils.project_paths import get_local_state_path
        from dagster_shared.serdes.objects.models.defs_state_info import (
            LOCAL_STATE_VERSION,
            DefsStateManagementType,
        )

        config = self.defs_state_config
        if config.management_type != DefsStateManagementType.LOCAL_FILESYSTEM:
            return await super().refresh_state(project_root)
        state_path = get_local_state_path(config.key, project_root)
        state_path.parent.mkdir(parents=True, exist_ok=True)
        token = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
        work = state_path.parent / f".{state_path.name}.refresh-{token}"
        old = state_path.parent / f".{state_path.name}.old-{token}"
        try:
            await self._write_state_to_path_async(work)
            if work.exists():
                if work.is_dir() and state_path.is_dir():
                    try:
                        os.rename(state_path, old)
                        os.rename(work, state_path)
                    except OSError:  # e.g. Windows: directory held open by another process
                        shutil.rmtree(state_path, ignore_errors=True)
                        os.rename(work, state_path)
                else:
                    if state_path.is_dir():
                        shutil.rmtree(state_path, ignore_errors=True)
                    elif work.is_dir() and state_path.exists():
                        state_path.unlink()
                    os.replace(work, state_path)
        finally:
            for _p in (work, old):
                if _p.is_dir():
                    shutil.rmtree(_p, ignore_errors=True)
                else:
                    _p.unlink(missing_ok=True)
        state_storage = DefsStateStorage.get()
        if state_storage:
            state_storage.set_latest_version(config.key, LOCAL_STATE_VERSION)
        return LOCAL_STATE_VERSION

    async def write_state_to_path(self, state_path: Path) -> None:
        """Enumerate the Snowflake workspace and cache the discovery output.

        Runs every SHOW / INFORMATION_SCHEMA query that ``build_defs_from_state``
        needs to know which tasks / dynamic tables / streams / snowpipes /
        stages / materialized views / external tables / alerts / OpenFlow
        flows / tables / views to import. Applies the same ``filter_by_name_pattern``
        / ``exclude_name_pattern`` / ``task_filter_by_state`` filters that the
        legacy in-line discovery used, then writes the surviving rows to
        ``state_path`` as a JSON dict keyed by object kind.

        Only kinds whose corresponding ``import_*`` flag is true are queried
        and included in state. ``build_defs_from_state`` gates the same way,
        so the state file only carries what the current YAML asked for.
        """
        if self.demo_mode:
            unsupported = [f for f in _DEMO_MODE_UNSUPPORTED_IMPORT_FLAGS if getattr(self, f)]
            if unsupported:
                raise ValueError(
                    "demo_mode is currently scoped to import_stored_procedures, "
                    "import_tasks, and import_dynamic_tables -- "
                    f"disable {', '.join(unsupported)} to use it, or turn demo_mode "
                    "off for a real Snowflake connection covering those entity types too."
                )
        state: Dict[str, Any] = {}
        conn = self._create_connection()
        try:
            db = self.workspace.database
            schema_ = self.workspace.schema_

            # Tasks
            if self.import_tasks:
                try:
                    tasks = self._execute_query(
                        conn, f"SHOW TASKS IN SCHEMA {db}.{schema_}"
                    )
                    if self.task_filter_by_state:
                        tasks = [t for t in tasks if t.get("STATE") == self.task_filter_by_state]
                    state["tasks"] = [
                        t for t in tasks
                        if self._should_include_entity(t.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake tasks: {e}")
                    state["tasks"] = []

            # Stored Procedures
            if self.import_stored_procedures:
                try:
                    procs = self._execute_query(
                        conn, f"SHOW PROCEDURES IN SCHEMA {db}.{schema_}"
                    )
                    state["stored_procedures"] = [
                        p for p in procs
                        if not p.get("NAME", "").startswith("SYSTEM$")
                        and self._should_include_entity(p.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake stored procedures: {e}")
                    state["stored_procedures"] = []

            # Dynamic Tables
            if self.import_dynamic_tables:
                try:
                    dts = self._execute_query(
                        conn, f"SHOW DYNAMIC TABLES IN SCHEMA {db}.{schema_}"
                    )
                    state["dynamic_tables"] = [
                        d for d in dts
                        if self._should_include_entity(d.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake dynamic tables: {e}")
                    state["dynamic_tables"] = []

            # Streams
            if self.import_streams:
                try:
                    streams = self._execute_query(
                        conn, f"SHOW STREAMS IN SCHEMA {db}.{schema_}"
                    )
                    state["streams"] = [
                        s for s in streams
                        if self._should_include_entity(s.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake streams: {e}")
                    state["streams"] = []

            # Snowpipes
            if self.import_snowpipes:
                try:
                    pipes = self._execute_query(
                        conn, f"SHOW PIPES IN SCHEMA {db}.{schema_}"
                    )
                    state["snowpipes"] = [
                        p for p in pipes
                        if self._should_include_entity(p.get("NAME", ""), comment=p.get("COMMENT"))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake pipes: {e}")
                    state["snowpipes"] = []

            # Stages
            if self.import_stages:
                try:
                    stages = self._execute_query(
                        conn, f"SHOW STAGES IN SCHEMA {db}.{schema_}"
                    )
                    state["stages"] = [
                        s for s in stages
                        if self._should_include_entity(s.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake stages: {e}")
                    state["stages"] = []

            # Materialized Views
            if self.import_materialized_views:
                try:
                    mvs = self._execute_query(
                        conn, f"SHOW MATERIALIZED VIEWS IN SCHEMA {db}.{schema_}"
                    )
                    state["materialized_views"] = [
                        m for m in mvs
                        if self._should_include_entity(m.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake materialized views: {e}")
                    state["materialized_views"] = []

            # External Tables
            if self.import_external_tables:
                try:
                    ext = self._execute_query(
                        conn, f"SHOW EXTERNAL TABLES IN SCHEMA {db}.{schema_}"
                    )
                    state["external_tables"] = [
                        e for e in ext
                        if self._should_include_entity(e.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake external tables: {e}")
                    state["external_tables"] = []

            # Alerts
            if self.import_alerts:
                try:
                    alerts = self._execute_query(
                        conn, f"SHOW ALERTS IN SCHEMA {db}.{schema_}"
                    )
                    state["alerts"] = [
                        a for a in alerts
                        if self._should_include_entity(a.get("NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake alerts: {e}")
                    state["alerts"] = []

            # OpenFlow Flows
            if self.import_openflow_flows:
                try:
                    flows = self._execute_query(
                        conn,
                        """
                        SELECT DISTINCT
                            RECORD['process_group_name']::STRING AS flow_name,
                            RECORD['runtime_id']::STRING AS runtime_id
                        FROM SNOWFLAKE.TELEMETRY.EVENTS
                        WHERE RECORD_TYPE = 'openflow_metric'
                          AND RECORD['metric_name']::STRING = 'process_group_input_bytes'
                          AND TIMESTAMP >= DATEADD('day', -7, CURRENT_TIMESTAMP())
                        ORDER BY flow_name
                        """,
                    )
                    state["openflow_flows"] = [
                        f for f in flows
                        if f.get("FLOW_NAME")
                        and self._should_include_entity(f.get("FLOW_NAME", ""))
                    ]
                except Exception as e:
                    _logger.error(f"Error enumerating OpenFlow flows: {e}")
                    state["openflow_flows"] = []

            # Tables + Views (INFORMATION_SCHEMA-driven)
            if self.import_tables or self.import_views:
                wanted_types: list = []
                if self.import_tables:
                    wanted_types.extend(["BASE TABLE", "ICEBERG TABLE", "HYBRID TABLE", "EVENT TABLE"])
                if self.import_views:
                    wanted_types.append("VIEW")
                wanted_types_sql = ", ".join(f"'{t}'" for t in wanted_types)

                # VIEW_DEFINITION lookup is separate — INFORMATION_SCHEMA.VIEWS
                # projection. Fetched only when views are requested.
                view_definitions: Dict[str, str] = {}
                if self.import_views:
                    try:
                        vd_query = (
                            f"SELECT TABLE_NAME, VIEW_DEFINITION "
                            f"FROM {db}.INFORMATION_SCHEMA.VIEWS "
                            f"WHERE TABLE_SCHEMA = '{schema_}'"
                        )
                        for vrow in self._execute_query(conn, vd_query):
                            if vrow.get("VIEW_DEFINITION"):
                                view_definitions[vrow["TABLE_NAME"]] = vrow["VIEW_DEFINITION"]
                    except Exception as exc:
                        _logger.warning(
                            f"Could not read INFORMATION_SCHEMA.VIEWS for VIEW_DEFINITION: {exc}. "
                            f"Views will fall back to observable mode."
                        )

                try:
                    query = (
                        f"SELECT TABLE_NAME, TABLE_TYPE, ROW_COUNT, BYTES, "
                        f"LAST_ALTERED, CREATED, COMMENT "
                        f"FROM {db}.INFORMATION_SCHEMA.TABLES "
                        f"WHERE TABLE_SCHEMA = '{schema_}' "
                        f"AND TABLE_TYPE IN ({wanted_types_sql})"
                    )
                    table_rows = self._execute_query(conn, query)
                    filtered = [
                        r for r in table_rows
                        if r.get("TABLE_NAME")
                        and self._should_include_entity(r.get("TABLE_NAME", ""))
                    ]
                    state["tables"] = [r for r in filtered if r.get("TABLE_TYPE") != "VIEW"]
                    state["views"] = [r for r in filtered if r.get("TABLE_TYPE") == "VIEW"]
                    state["view_definitions"] = view_definitions
                except Exception as e:
                    _logger.error(f"Error enumerating Snowflake tables/views: {e}")
                    state["tables"] = []
                    state["views"] = []
                    state["view_definitions"] = {}
        finally:
            conn.close()

        state_path.write_text(json.dumps(state, indent=2, default=str), encoding="utf-8")

    def _apply_translation(
        self,
        kwargs: Dict[str, Any],
        kind: str,
        name: str,
        database: str,
        schema_: str,
        extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Fold the translation callable into per-asset kwargs.

        Builds a ``SnowflakeObjectProps`` and calls ``self.get_asset_spec(props)``,
        which delegates to ``SnowflakeComponentTranslator`` (base spec + optional
        user ``translation:`` callable).

        Backward-compat: when no ``translation:`` callable is set, the base
        translator returns the default AssetSpec and this method is a no-op —
        all pre-existing per-asset kwargs (name, key, group_name, metadata,
        tags, kinds, deps) win. When a ``translation:`` callable IS set, its
        AssetSpec's key / tags / metadata / kinds / owners flow into the
        kwargs (translation-provided values win over inferred ones).
        """
        if self.translation is None:
            # No user callable → base translator's spec is not consumed. Keep
            # the historical per-asset kwargs as-is so asset keys don't move.
            return kwargs

        props = SnowflakeObjectProps(
            object_kind=kind,
            object_name=name,
            database=database,
            schema=schema_,
            extra=extra,
        )
        base_spec = self.get_asset_spec(props)
        merged = dict(kwargs)
        # Translation callable can rename the key. Drop `name=` when key is
        # supplied so `@asset` doesn't reject the double-declaration.
        merged.pop("name", None)
        merged["key"] = base_spec.key
        if base_spec.metadata:
            existing_meta = dict(merged.get("metadata") or {})
            existing_meta.update(base_spec.metadata)
            merged["metadata"] = existing_meta
        if base_spec.tags:
            existing_tags = dict(merged.get("tags") or {})
            existing_tags.update(base_spec.tags)
            merged["tags"] = existing_tags
        if base_spec.kinds:
            existing_kinds = set(merged.get("kinds") or set())
            existing_kinds.update(base_spec.kinds)
            merged["kinds"] = existing_kinds
        if base_spec.owners:
            merged["owners"] = list(base_spec.owners)
        if base_spec.group_name and "group_name" not in kwargs:
            merged["group_name"] = base_spec.group_name
        return merged

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Snowflake Workspace", editable=True)

    def build_defs_from_state(
        self, context: ComponentLoadContext, state_path: Optional[Path]
    ) -> Definitions:
        """Build Dagster definitions from cached Snowflake workspace state.

        Reads the JSON dict written by ``write_state_to_path`` and turns each
        object list into the appropriate ``@asset`` / ``AssetSpec`` (with the
        observation sensor emitting the materialization events for external
        assets) — plus the observation and DT-refresh sensors. Zero Snowflake
        queries fire at load time; every SHOW / INFORMATION_SCHEMA query
        lives in ``write_state_to_path``.
        """
        if state_path is None:
            return Definitions()
        state: Dict[str, Any] = json.loads(state_path.read_text(encoding="utf-8"))

        assets_list = []
        sensors_list = []

        # Track task and snowpipe metadata for the observation sensor.
        # Dynamic-table refreshes are owned by the dedicated DT-refresh sensor
        # below (wired in unconditionally when import_dynamic_tables=True).
        task_metadata = {}
        snowpipe_metadata = {}
        # As of the observable-asset → external-asset conversion, the following
        # entity types also register as AssetSpec (external, no compute) and
        # rely on the observation sensor to emit AssetMaterialization events
        # so their tiles go green when the Snowflake-side state advances.
        # Same pattern as tasks/snowpipes/DTs — consistent across the component.
        stream_metadata: Dict[str, dict] = {}
        stage_metadata: Dict[str, dict] = {}
        alert_metadata: Dict[str, dict] = {}
        openflow_metadata: Dict[str, dict] = {}

        # Collected during the DT import loop and consumed by the dedicated
        # DT-refresh sensor below. Hoisted out of the try-block so the sensor
        # block can read them even if an earlier import path raised. Values
        # are the FINAL, override-resolved AssetKey each DT actually got (not
        # the default dynamic_table_<name> shape) -- see the key-override fix
        # in the import loop below for why that distinction matters.
        dt_asset_keys: List[AssetKey] = []
        dt_name_to_asset_key: Dict[str, AssetKey] = {}

        # The try/finally shape below is retained from the original build_defs
        # so per-kind error handling reads the same. The outer conn = ... is
        # gone — each asset compute function opens its own connection, and
        # discovery now lives entirely in write_state_to_path.
        if True:
            # Import Tasks
            if self.import_tasks:
                try:
                    # Discovery ran in write_state_to_path; filtering (state +
                    # name/exclude regex) already applied there. Consume the
                    # cached list.
                    tasks = state.get("tasks", [])

                    # Factory pattern: capture loop variables in a closure
                    # WITHOUT using default args. Dagster's @asset decorator
                    # treats non-context function parameters as upstream
                    # asset inputs; default args here caused
                    # DagsterInvalidDefinitionError: Input asset "['task_name']"
                    # Defined once before the per-task loop so both
                    # multi-instance and single-instance paths can call it.
                    #
                    # Two execution-shape variants:
                    #   - No config_schema → @asset(context) with hardcoded
                    #     `config_v` baked into the EXECUTE TASK USING CONFIG
                    #     (current behavior; backwards-compatible).
                    #   - config_schema set → @asset(context, config:
                    #     <generated dg.Config subclass>) so Dagster renders
                    #     the launchpad form. Values resolved at materialize
                    #     time; `config_v` is ignored on this path.
                    def _run_task_body(context, self_v, task_name_v, db_v, schema_v, config_dict):
                        """Shared body: execute the task, gather metadata, return it."""
                        conn = self_v._create_connection()
                        cursor = conn.cursor()
                        try:
                            if config_dict:
                                import json as _json
                                # {partition_key} / {partition.<dim>} substitution -- lets a
                                # partitioned task recompute just its own partition instead of
                                # the whole table every run.
                                config_dict = _render_partition_placeholders(config_dict, context)
                                config_json = _json.dumps(config_dict).replace("'", "''")
                                # NB: `USING CONFIG = '<json>'` (equals) — NOT
                                # `WITH CONFIG => '<json>'` (arrow). The arrow
                                # syntax is for table-function args; EXECUTE
                                # TASK uses the SQL clause syntax. Snowflake
                                # compile-errors on the arrow form with
                                # "unexpected 'WITH'".
                                execute_query = (
                                    f"EXECUTE TASK {db_v}.{schema_v}.{task_name_v} "
                                    f"USING CONFIG = '{config_json}'"
                                )
                            else:
                                execute_query = f"EXECUTE TASK {db_v}.{schema_v}.{task_name_v}"
                            exec_sfqid = None
                            try:
                                cursor.execute(execute_query)
                                exec_sfqid = cursor.sfqid
                                context.log.info(
                                    f"Executed Snowflake task: {task_name_v}"
                                    + (f" USING CONFIG = {config_dict}" if config_dict else "")
                                )
                            except Exception as exc:
                                if "non-root task" in str(exc).lower():
                                    context.log.info(
                                        f"{task_name_v} is a child task — skipping direct EXECUTE TASK "
                                        f"(parent triggers it). Run the parent task asset (or wait for "
                                        f"its schedule) to actually exercise this asset."
                                    )
                                else:
                                    raise

                            metadata = {
                                "task_name": task_name_v,
                                "database": db_v,
                                "schema": schema_v,
                                "snowflake_task_config": config_dict or {},
                            }
                            # Per-run numeric perf trace (auto-plots on Plots tab).
                            metadata.update(_emit_query_perf(cursor, exec_sfqid))

                            # SHOW TASKS first — works for least-privilege roles where
                            # INFORMATION_SCHEMA may be invisible. Pulls schedule + state.
                            try:
                                cursor.execute(
                                    f"SHOW TASKS LIKE '{task_name_v}' "
                                    f"IN SCHEMA {db_v}.{schema_v}"
                                )
                                info = cursor.fetchone()
                                if info:
                                    columns = [col[0].lower() for col in cursor.description]
                                    info_dict = dict(zip(columns, info))
                                    metadata.update({
                                        "task_state": info_dict.get("state"),
                                        "task_schedule": info_dict.get("schedule"),
                                        "warehouse": info_dict.get("warehouse"),
                                        "owner": info_dict.get("owner"),
                                    })
                            except Exception as exc:
                                context.log.warning(
                                    f"Could not read task metadata for {task_name_v}: {exc}. "
                                    f"Execute succeeded; emitting asset without enriched metadata."
                                )

                            # TASK_HISTORY is a table function (not a view) — Snowflake
                            # serves it via the ACCOUNT_USAGE / INFORMATION_SCHEMA function
                            # surface. Wrap in try/except so EXECUTE TASK still wins even
                            # if the role can't read history.
                            history_state = None
                            history_return_value = None
                            try:
                                history_query = f"""
                                SELECT
                                    query_id,
                                    state,
                                    scheduled_time,
                                    query_start_time,
                                    completed_time,
                                    return_value,
                                    error_message
                                FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
                                    TASK_NAME => '{task_name_v}',
                                    SCHEDULED_TIME_RANGE_START => DATEADD('hour', -1, CURRENT_TIMESTAMP())
                                ))
                                ORDER BY scheduled_time DESC
                                LIMIT 1
                                """
                                cursor.execute(history_query)
                                history = cursor.fetchone()
                                if history:
                                    columns = [col[0] for col in cursor.description]
                                    history_dict = dict(zip(columns, history))
                                    history_state = history_dict.get('STATE')
                                    history_return_value = history_dict.get('RETURN_VALUE')
                                    metadata.update({
                                        "query_id": history_dict.get('QUERY_ID'),
                                        "state": history_state,
                                        "scheduled_time": str(history_dict.get('SCHEDULED_TIME')) if history_dict.get('SCHEDULED_TIME') else None,
                                        "return_value": history_return_value,
                                    })
                            except Exception as exc:
                                context.log.warning(
                                    f"Could not read TASK_HISTORY for {task_name_v}: {exc}. "
                                    f"Execute succeeded; emitting asset without history metadata."
                                )

                            # Stable signature: state + return_value. Tasks whose
                            # body is idempotent (proc returns same string when input
                            # data hasn't changed — e.g. "Recomputed 0 tiers") get
                            # the same data_version across runs, so downstream
                            # AutomationCondition.eager() treats them as no-ops.
                            signature = f"{history_state}:{history_return_value}"
                            return MaterializeResult(
                                data_version=DataVersion(signature),
                                metadata=metadata,
                            )
                        finally:
                            cursor.close()
                            conn.close()

                    def _make_task_asset(task_name_v, db_v, schema_v, task_kwargs_v, self_v, config_v, config_schema_v=None):
                        if config_schema_v:
                            # Launchpad-overridable path: build a dg.Config
                            # subclass from the YAML config_schema dict.
                            # Dagster's @asset introspects the function
                            # signature; a parameter typed as a dg.Config
                            # subclass triggers automatic form rendering.
                            ConfigClass = _build_task_config_class(task_name_v, config_schema_v)

                            @asset(**task_kwargs_v)
                            def _task_asset(context: AssetExecutionContext, config: ConfigClass):  # type: ignore[valid-type]
                                """Materialize by executing Snowflake task (config from launchpad)."""
                                return _run_task_body(
                                    context, self_v, task_name_v, db_v, schema_v,
                                    config.model_dump(),
                                )
                            return _task_asset

                        # Hardcoded-config (or no-config) path: legacy behavior.
                        @asset(**task_kwargs_v)
                        def _task_asset(context: AssetExecutionContext):
                            """Materialize by executing Snowflake task (with optional config)."""
                            return _run_task_body(
                                context, self_v, task_name_v, db_v, schema_v,
                                config_v or {},
                            )
                        return _task_asset

                    for task in tasks:
                        task_name = task['NAME']

                        if not self._should_include_entity(task_name):
                            continue

                        override = (self.assets_by_name or {}).get(task_name) or {}

                        # Build retry policy once per task (shared across single + multi-instance).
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

                        # Multi-instance mode: one task → N Dagster assets, each
                        # with its own EXECUTE TASK USING CONFIG = '<json>' + optional
                        # key / deps / kinds / tags / owners overrides.
                        if isinstance(override, dict) and override.get("instances"):
                            for inst in override["instances"]:
                                inst_name = inst.get("asset_name") or inst.get("key")
                                if not inst_name:
                                    _logger.warning(
                                        f"{task_name}.instances entry missing "
                                        f"'asset_name' or 'key'; skipping"
                                    )
                                    continue
                                inst_config = inst.get("config", {})
                                inst_config_schema = inst.get("config_schema")
                                if inst_config and inst_config_schema:
                                    raise ValueError(
                                        f"assets_by_name.{task_name}.instances[{inst_name}]: "
                                        f"can't mix hardcoded `config:` with overridable "
                                        f"`config_schema:` on the same asset — pick one. "
                                        f"`config_schema:` exposes a launchpad form so "
                                        f"customers override at materialize time; `config:` "
                                        f"bakes the values in."
                                    )
                                inst_kwargs: dict = dict(
                                    retry_policy=_retry_policy,
                                    name=re.sub(r'[^a-zA-Z0-9_]', '_', inst_name.lower()),
                                    group_name=inst.get("group_name", self.group_name),
                                    description=inst.get(
                                        "description",
                                        f"Snowflake task: {task_name}"
                                        + (f" (config={inst_config})" if inst_config else "")
                                        + (" (launchpad config_schema)" if inst_config_schema else ""),
                                    ),
                                    metadata={
                                        "snowflake_task_name": task_name,
                                        "snowflake_database": task['DATABASE_NAME'],
                                        "snowflake_schema": task['SCHEMA_NAME'],
                                        "snowflake_state": task['STATE'],
                                        "snowflake_schedule": task.get('SCHEDULE'),
                                        "snowflake_task_config": inst_config,
                                        "snowflake_task_config_schema": list((inst_config_schema or {}).keys()),
                                        "entity_type": "task",
                                    },
                                )
                                if "key" in inst:
                                    inst_kwargs.pop("name", None)
                                    inst_kwargs["key"] = AssetKey.from_user_string(str(inst["key"]))
                                if "deps" in inst:
                                    inst_kwargs["deps"] = [
                                        AssetKey.from_user_string(d) for d in inst["deps"]
                                    ]
                                if "kinds" in inst:
                                    inst_kwargs["kinds"] = set(inst["kinds"])
                                if "tags" in inst:
                                    inst_kwargs["tags"] = dict(inst["tags"])
                                if "owners" in inst:
                                    inst_kwargs["owners"] = inst["owners"]
                                # Per-instance sensor metadata bucket so the
                                # observation sensor can match against either
                                # the proc-style asset_key or the explicit key.
                                inst_asset_key_str = inst_kwargs.get("name") or str(inst_kwargs.get("key"))
                                task_metadata[inst_asset_key_str] = {
                                    'task_name': task_name,
                                    'database': task['DATABASE_NAME'],
                                    'schema': task['SCHEMA_NAME'],
                                    'state': task['STATE'],
                                }
                                # Route each per-instance task through the translator.
                                inst_kwargs = self._apply_translation(
                                    inst_kwargs, "task", task_name,
                                    task['DATABASE_NAME'], task['SCHEMA_NAME'],
                                )
                                assets_list.append(_make_task_asset(
                                    task_name, task['DATABASE_NAME'], task['SCHEMA_NAME'],
                                    inst_kwargs, self, inst_config, inst_config_schema,
                                ))
                            continue  # skip single-instance path

                        # Single-instance mode (default): one Dagster asset per
                        # task, with optional `config:` (hardcoded) OR
                        # `config_schema:` (launchpad-overridable) override.
                        task_config = override.get("config", {}) if isinstance(override, dict) else {}
                        task_config_schema = override.get("config_schema") if isinstance(override, dict) else None
                        if task_config and task_config_schema:
                            raise ValueError(
                                f"assets_by_name.{task_name}: can't mix hardcoded "
                                f"`config:` with overridable `config_schema:` on "
                                f"the same asset — pick one. `config_schema:` "
                                f"exposes a launchpad form so customers override at "
                                f"materialize time; `config:` bakes the values in."
                            )
                        asset_key = f"task_{re.sub(r'[^a-zA-Z0-9_]', '_', task_name.lower())}"
                        task_metadata[asset_key] = {
                            'task_name': task_name,
                            'database': task['DATABASE_NAME'],
                            'schema': task['SCHEMA_NAME'],
                            'state': task['STATE'],
                        }
                        _task_kwargs = self._apply_asset_overrides(task_name, dict(
                            retry_policy=_retry_policy,
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake task: {task_name}",
                            metadata={
                                "snowflake_task_name": task_name,
                                "snowflake_database": task['DATABASE_NAME'],
                                "snowflake_schema": task['SCHEMA_NAME'],
                                "snowflake_state": task['STATE'],
                                "snowflake_schedule": task.get('SCHEDULE'),
                                "snowflake_task_config": task_config,
                                "snowflake_task_config_schema": list((task_config_schema or {}).keys()),
                                "entity_type": "task",
                            },
                        ))
                        _task_kwargs = self._apply_translation(
                            _task_kwargs, "task", task_name,
                            task['DATABASE_NAME'], task['SCHEMA_NAME'],
                        )
                        assets_list.append(_make_task_asset(
                            task_name, task['DATABASE_NAME'], task['SCHEMA_NAME'],
                            _task_kwargs, self, task_config, task_config_schema,
                        ))

                except Exception as e:
                    _logger.error(f"Error importing Snowflake tasks: {e}")

            # Import Stored Procedures
            if self.import_stored_procedures:
                try:
                    # Discovery + SYSTEM$ filter + name-regex filter already
                    # applied in write_state_to_path. Runtime-only dedup of
                    # overloaded signatures stays here (below).
                    procedures = state.get("stored_procedures", [])

                    # Dedupe overloaded procedure signatures (Snowflake returns
                    # one SHOW row per (name, argument_signature) pair, so a
                    # proc like SYSTEM$SEND_EMAIL with 1-arg / 2-arg / 3-arg
                    # variants shows up 3 times — all hashing to the same
                    # asset_key. Keep the first signature; log the rest.
                    _seen_proc_names: set[str] = set()

                    for proc in procedures:
                        # SHOW PROCEDURES returns NAME (no PROCEDURE_NAME) and
                        # has no CATALOG column — we already know the database
                        # from self.workspace.database.
                        proc_name = proc['NAME']

                        # SYSTEM$* procedures are Snowflake-managed (e.g.
                        # SYSTEM$SEND_EMAIL, SYSTEM$WAIT). They're not
                        # user-managed assets and shouldn't be auto-imported
                        # into the workspace asset graph.
                        if proc_name.startswith("SYSTEM$"):
                            continue

                        if proc_name in _seen_proc_names:
                            _logger.info(
                                f"Skipping overloaded signature for procedure "
                                f"{proc_name} (signature={proc.get('ARGUMENTS')!r}) — "
                                f"first signature already imported."
                            )
                            continue
                        _seen_proc_names.add(proc_name)

                        if not self._should_include_entity(proc_name):
                            continue

                        # Shared CALL body — same dual-shape pattern as
                        # _run_task_body. Accepts a list of already-resolved
                        # positional args (either the YAML `args:` list or the
                        # config_schema values pulled out in YAML insertion
                        # order, in which case Python's preserved dict ordering
                        # gives us positional CALL semantics for free).
                        def _run_proc_body(context, self_v, proc_name_v, db_v, schema_v, args_list):
                            conn = self_v._create_connection()
                            cursor = conn.cursor()
                            try:
                                # {partition_key} / {partition.<dim>} substitution -- lets a
                                # partitioned proc recompute just its own partition instead of
                                # the whole table every run.
                                args_list = _render_partition_placeholders(list(args_list or []), context)
                                args_sql = ", ".join(
                                    _serialize_proc_arg(a) for a in (args_list or [])
                                )
                                call_query = f"CALL {db_v}.{schema_v}.{proc_name_v}({args_sql})"
                                cursor.execute(call_query)
                                call_sfqid = cursor.sfqid
                                result = cursor.fetchone()
                                context.log.info(
                                    f"Called {proc_name_v}({args_sql}) → {result}"
                                )
                                metadata = {
                                    "procedure_name": proc_name_v,
                                    "database": db_v,
                                    "schema": schema_v,
                                    "args": list(args_list or []),
                                    "result": str(result) if result else None,
                                }
                                # Per-run numeric perf trace (auto-plots).
                                metadata.update(_emit_query_perf(cursor, call_sfqid))
                                return metadata
                            finally:
                                cursor.close()
                                conn.close()

                        # Factory pattern: capture loop variables in a closure
                        # WITHOUT using default args. Dagster's @asset decorator
                        # treats non-context function parameters as upstream
                        # asset inputs; default args here caused
                        # DagsterInvalidDefinitionError: Input asset "['proc_name']"
                        # Defined here (before the dispatch) so both multi-instance
                        # and single-instance paths can call it.
                        def _make_proc_asset(proc_name_v, db_v, schema_v, proc_kwargs_v, self_v, args_v, config_schema_v=None):
                            if config_schema_v:
                                # Launchpad-overridable path: build a dg.Config
                                # subclass from the YAML config_schema dict (the
                                # builder is generic over entity name — fine to
                                # reuse from the task path). Field values become
                                # positional args to CALL in YAML insertion order
                                # (Python preserves dict order).
                                ConfigClass = _build_task_config_class(proc_name_v, config_schema_v)
                                field_order = list(config_schema_v.keys())

                                @asset(**proc_kwargs_v)
                                def _procedure_asset(context: AssetExecutionContext, config: ConfigClass):  # type: ignore[valid-type]
                                    """Materialize by calling stored procedure (args from launchpad)."""
                                    cfg = config.model_dump()
                                    args_list = [cfg[k] for k in field_order]
                                    return _run_proc_body(
                                        context, self_v, proc_name_v, db_v, schema_v, args_list,
                                    )
                                return _procedure_asset

                            # Hardcoded-args (or no-args) path: legacy behavior.
                            @asset(**proc_kwargs_v)
                            def _procedure_asset(context: AssetExecutionContext):
                                """Materialize by calling stored procedure (with optional args)."""
                                return _run_proc_body(
                                    context, self_v, proc_name_v, db_v, schema_v, args_v,
                                )
                            return _procedure_asset

                        override = (self.assets_by_name or {}).get(proc_name) or {}

                        # Multi-instance mode: one proc → N Dagster assets, each
                        # with its own arg set + (optional) key / deps / kinds /
                        # tags / owners overrides.
                        if isinstance(override, dict) and override.get("instances"):
                            for inst in override["instances"]:
                                inst_name = inst.get("asset_name") or inst.get("key")
                                if not inst_name:
                                    _logger.warning(
                                        f"{proc_name}.instances entry missing "
                                        f"'asset_name' or 'key'; skipping"
                                    )
                                    continue
                                inst_args = inst.get("args", [])
                                inst_config_schema = inst.get("config_schema")
                                if inst_args and inst_config_schema:
                                    raise ValueError(
                                        f"assets_by_name.{proc_name}.instances[{inst_name}]: "
                                        f"can't mix hardcoded `args:` with overridable "
                                        f"`config_schema:` on the same asset — pick one. "
                                        f"`config_schema:` exposes a launchpad form so "
                                        f"customers override at materialize time; `args:` "
                                        f"bakes the values in."
                                    )
                                inst_kwargs: dict = dict(
                                    name=re.sub(r'[^a-zA-Z0-9_]', '_', inst_name.lower()),
                                    group_name=inst.get("group_name", self.group_name),
                                    description=inst.get(
                                        "description",
                                        f"Snowflake stored procedure: "
                                        f"{proc_name}({', '.join(map(str, inst_args))})"
                                        + (" (launchpad config_schema)" if inst_config_schema else ""),
                                    ),
                                    metadata={
                                        "snowflake_procedure_name": proc_name,
                                        "snowflake_database": self.workspace.database,
                                        "snowflake_schema": proc.get("SCHEMA_NAME", self.workspace.schema_),
                                        "snowflake_signature": proc.get("ARGUMENTS"),
                                        "snowflake_call_args": inst_args,
                                        "snowflake_proc_config_schema": list((inst_config_schema or {}).keys()),
                                        "entity_type": "stored_procedure",
                                    },
                                )
                                if "key" in inst:
                                    inst_kwargs.pop("name", None)
                                    inst_kwargs["key"] = AssetKey.from_user_string(str(inst["key"]))
                                if "deps" in inst:
                                    inst_kwargs["deps"] = [
                                        AssetKey.from_user_string(d) for d in inst["deps"]
                                    ]
                                if "kinds" in inst:
                                    inst_kwargs["kinds"] = set(inst["kinds"])
                                if "tags" in inst:
                                    inst_kwargs["tags"] = dict(inst["tags"])
                                if "owners" in inst:
                                    inst_kwargs["owners"] = inst["owners"]
                                # Route each per-instance procedure through the translator.
                                inst_kwargs = self._apply_translation(
                                    inst_kwargs, "stored_procedure", proc_name,
                                    self.workspace.database or "",
                                    proc.get("SCHEMA_NAME") or self.workspace.schema_ or "",
                                )
                                assets_list.append(_make_proc_asset(
                                    proc_name, self.workspace.database,
                                    proc.get("SCHEMA_NAME", self.workspace.schema_),
                                    inst_kwargs, self, inst_args, inst_config_schema,
                                ))
                            continue  # skip the single-instance path

                        # Single-instance mode (default): one Dagster asset per
                        # proc, with optional `args:` (hardcoded) OR
                        # `config_schema:` (launchpad-overridable) override.
                        proc_args = override.get("args", []) if isinstance(override, dict) else []
                        proc_config_schema = override.get("config_schema") if isinstance(override, dict) else None
                        if proc_args and proc_config_schema:
                            raise ValueError(
                                f"assets_by_name.{proc_name}: can't mix hardcoded "
                                f"`args:` with overridable `config_schema:` on the "
                                f"same asset — pick one. `config_schema:` exposes a "
                                f"launchpad form so customers override at materialize "
                                f"time; `args:` bakes the values in."
                            )
                        asset_key = f"proc_{re.sub(r'[^a-zA-Z0-9_]', '_', proc_name.lower())}"
                        _proc_kwargs = self._apply_asset_overrides(proc_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake stored procedure: {proc_name}"
                            + (" (launchpad config_schema)" if proc_config_schema else ""),
                            metadata={
                                "snowflake_procedure_name": proc_name,
                                "snowflake_database": self.workspace.database,
                                "snowflake_schema": proc.get('SCHEMA_NAME', self.workspace.schema_),
                                "snowflake_signature": proc.get('ARGUMENTS'),
                                "snowflake_call_args": proc_args,
                                "snowflake_proc_config_schema": list((proc_config_schema or {}).keys()),
                                "entity_type": "stored_procedure",
                            },
                        ))
                        _proc_kwargs = self._apply_translation(
                            _proc_kwargs, "stored_procedure", proc_name,
                            self.workspace.database,
                            proc.get('SCHEMA_NAME', self.workspace.schema_),
                        )
                        assets_list.append(_make_proc_asset(
                            proc_name, self.workspace.database,
                            proc.get('SCHEMA_NAME', self.workspace.schema_),
                            _proc_kwargs, self, proc_args, proc_config_schema,
                        ))

                except Exception as e:
                    _logger.error(f"Error importing Snowflake stored procedures: {e}")

            # Import Dynamic Tables
            # All imported DTs land at asset_key dynamic_table_<lower> regardless
            # of dt_modeling, so downstream `deps:` references stay stable across
            # mode flips. dt_asset_keys + dt_name_to_asset_key are hoisted to
            # the top of build_defs so the dedicated DT-refresh sensor can
            # read them even if an earlier import path raised.
            if self.import_dynamic_tables:
                try:
                    dynamic_tables = state.get("dynamic_tables", [])

                    # Factory for the legacy @asset (dt_modeling="asset") path.
                    def _make_dynamic_table_asset(dt_name_v, db_v, schema_v, dt_kwargs_v, self_v):
                        @asset(**dt_kwargs_v)
                        def _dynamic_table_asset(context: AssetExecutionContext):
                            """Materialize by triggering dynamic table refresh."""
                            conn = self_v._create_connection()
                            cursor = conn.cursor()
                            try:
                                refresh_query = f"ALTER DYNAMIC TABLE {db_v}.{schema_v}.{dt_name_v} REFRESH"
                                cursor.execute(refresh_query)
                                refresh_sfqid = cursor.sfqid
                                context.log.info(f"Triggered refresh for dynamic table: {dt_name_v}")

                                metadata = {
                                    "table_name": dt_name_v,
                                    "database": db_v,
                                    "schema": schema_v,
                                }
                                metadata.update(_emit_query_perf(cursor, refresh_sfqid))

                                try:
                                    cursor.execute(
                                        f"SHOW DYNAMIC TABLES LIKE '{dt_name_v}' "
                                        f"IN SCHEMA {db_v}.{schema_v}"
                                    )
                                    info = cursor.fetchone()
                                    if info:
                                        columns = [col[0].lower() for col in cursor.description]
                                        info_dict = dict(zip(columns, info))
                                        metadata.update({
                                            "refresh_mode": info_dict.get("refresh_mode"),
                                            "scheduling_state": info_dict.get("scheduling_state"),
                                            "target_lag": info_dict.get("target_lag"),
                                        })
                                        if info_dict.get("rows") is not None:
                                            metadata["snowflake/rows"] = MetadataValue.int(int(info_dict["rows"]))
                                        if info_dict.get("bytes") is not None:
                                            metadata["snowflake/bytes"] = MetadataValue.int(int(info_dict["bytes"]))
                                except Exception as exc:
                                    context.log.warning(
                                        f"Could not read DT metadata for {dt_name_v}: {exc}. "
                                        f"Refresh succeeded; emitting asset without enriched metadata."
                                    )
                                return metadata
                            finally:
                                cursor.close()
                                conn.close()
                        return _dynamic_table_asset

                    for dt in dynamic_tables:
                        dt_name = dt['NAME']

                        if not self._should_include_entity(dt_name):
                            continue

                        # Asset key shape is identical across both modes so
                        # downstream `deps:` references don't break on flip.
                        # NOTE: this is only the DEFAULT shape -- the actual
                        # key each DT ends up with may be overridden below
                        # (assets_by_name.<name>.key, or a translation:
                        # callable); dt_asset_keys/dt_name_to_asset_key are
                        # populated with the FINAL resolved key further down,
                        # once both branches have applied overrides/translation.
                        asset_key = f"dynamic_table_{re.sub(r'[^a-zA-Z0-9_]', '_', dt_name.lower())}"

                        base_metadata = {
                            "snowflake_table_name": dt_name,
                            "snowflake_database": dt['DATABASE_NAME'],
                            "snowflake_schema": dt['SCHEMA_NAME'],
                            "snowflake_target_lag": dt.get('TARGET_LAG'),
                            "snowflake_refresh_mode": dt.get('REFRESH_MODE'),
                            "entity_type": "dynamic_table",
                        }

                        if self.dt_modeling == "external":
                            # Declare-only AssetSpec — no compute. Materialization
                            # events come exclusively from the DT-refresh sensor
                            # below, which catches Snowflake's TARGET_LAG-driven
                            # auto-refreshes too.
                            base_metadata["dagster.observability_type"] = "external"
                            _dt_ext_kwargs = self._apply_asset_overrides(dt_name, dict(
                                name=asset_key,
                                group_name=self.group_name,
                                description=f"Snowflake dynamic table: {dt_name}",
                                kinds={"snowflake", "dynamic_table"},
                                metadata=base_metadata,
                            ))
                            _dt_ext_kwargs = self._apply_translation(
                                _dt_ext_kwargs, "dynamic_table", dt_name,
                                dt['DATABASE_NAME'], dt['SCHEMA_NAME'],
                            )
                            # Convert kwargs → AssetSpec (name → key, drop @asset-only fields).
                            _spec_kwargs = {
                                k: v for k, v in _dt_ext_kwargs.items()
                                if k in ("group_name", "description", "kinds", "metadata", "tags", "owners", "deps")
                            }
                            # An override/translation may have already supplied
                            # `key` directly (in which case `name` was popped by
                            # _apply_asset_overrides/_apply_translation) -- only
                            # fall back to building one from `name` when neither
                            # resolved a key.
                            _resolved_key = _dt_ext_kwargs.get("key") or AssetKey([_dt_ext_kwargs["name"]])
                            _spec_kwargs["key"] = _resolved_key
                            assets_list.append(AssetSpec(**_spec_kwargs))
                            dt_asset_keys.append(_resolved_key)
                            dt_name_to_asset_key[dt_name] = _resolved_key
                        else:
                            # Legacy @asset path: manual REFRESH from Dagster.
                            # NOTE: the DT-refresh sensor still runs, so manual
                            # materializations and auto-refreshes can both emit
                            # materialization events for the same DT (accepted
                            # double-count — see component docstring).
                            _dt_kwargs = self._apply_asset_overrides(dt_name, dict(
                                name=asset_key,
                                group_name=self.group_name,
                                description=f"Snowflake dynamic table: {dt_name}",
                                metadata=base_metadata,
                            ))
                            _dt_kwargs = self._apply_translation(
                                _dt_kwargs, "dynamic_table", dt_name,
                                dt['DATABASE_NAME'], dt['SCHEMA_NAME'],
                            )
                            assets_list.append(_make_dynamic_table_asset(
                                dt_name, dt['DATABASE_NAME'], dt['SCHEMA_NAME'], _dt_kwargs, self,
                            ))
                            # Dagster's @asset accepts either name= or key= directly, so this
                            # branch never crashes on a key override -- but we still need the
                            # FINAL resolved key (not the pre-override default) for the sensor.
                            _resolved_key = _dt_kwargs.get("key") or AssetKey([_dt_kwargs["name"]])
                            dt_asset_keys.append(_resolved_key)
                            dt_name_to_asset_key[dt_name] = _resolved_key

                except Exception as e:
                    _logger.error(f"Error importing Snowflake dynamic tables: {e}")

            # Import Streams
            if self.import_streams:
                try:
                    streams = state.get("streams", [])

                    for stream in streams:
                        stream_name = stream['NAME']

                        if not self._should_include_entity(stream_name):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"stream_{re.sub(r'[^a-zA-Z0-9_]', '_', stream_name.lower())}"

                        # Streams are observable (CDC)
                        _stream_kwargs = self._apply_asset_overrides(stream_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake stream: {stream_name}",
                            metadata={
                                "snowflake_stream_name": stream_name,
                                "snowflake_database": stream['DATABASE_NAME'],
                                "snowflake_schema": stream['SCHEMA_NAME'],
                                "snowflake_table": stream.get('TABLE_NAME'),
                                "snowflake_type": stream.get('TYPE'),
                                "entity_type": "stream",
                            },
                        ))
                        _stream_kwargs = self._apply_translation(
                            _stream_kwargs, "stream", stream_name,
                            stream['DATABASE_NAME'], stream['SCHEMA_NAME'],
                        )
                        # External asset (AssetSpec). The observation sensor
                        # below runs SYSTEM$STREAM_HAS_DATA + QUERY_HISTORY
                        # probes and emits AssetMaterialization when the
                        # stream's CDC state advances — so the tile goes
                        # green each time new rows actually pass through.
                        # Matches the tasks/DTs/snowpipes shape in this same
                        # component.
                        _stream_spec_kwargs = {
                            k: v for k, v in _stream_kwargs.items()
                            if k in ("group_name", "description", "kinds", "metadata", "tags", "owners", "deps")
                        }
                        _stream_resolved_key = _stream_kwargs.get("key") or AssetKey([_stream_kwargs["name"]])
                        _stream_spec_kwargs["key"] = _stream_resolved_key
                        assets_list.append(AssetSpec(**_stream_spec_kwargs))
                        # Stash probe context for the observation sensor, keyed by the
                        # FINAL, override-resolved key's user string (not the pre-override
                        # name) -- the sensor's cursor is JSON, so the dict key must stay a
                        # plain string; AssetKey.from_user_string reconstructs multi-segment
                        # keys correctly at emission time (see below), unlike AssetKey([s]).
                        stream_metadata[_stream_resolved_key.to_user_string()] = {
                            "stream_name": stream_name,
                            "database":    stream['DATABASE_NAME'],
                            "schema":      stream['SCHEMA_NAME'],
                        }

                except Exception as e:
                    _logger.error(f"Error importing Snowflake streams: {e}")

            # Import Snowpipes
            if self.import_snowpipes:
                try:
                    pipes = state.get("snowpipes", [])

                    for pipe in pipes:
                        pipe_name = pipe['NAME']

                        if not self._should_include_entity(pipe_name, comment=pipe.get("COMMENT")):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"snowpipe_{re.sub(r'[^a-zA-Z0-9_]', '_', pipe_name.lower())}"

                        # Parse the COPY target table out of the pipe DEFINITION
                        # so the sensor can query COPY_HISTORY against the right
                        # table. COPY_HISTORY's TABLE_NAME parameter wants the
                        # COPY target — passing pipe_name produces a 002003
                        # "Table … does not exist or not authorized" error
                        # spammed once per pipe per sensor tick.
                        # Target can be 1-/2-/3-part; default missing parts to
                        # the pipe's own database/schema.
                        _defn = pipe.get('DEFINITION') or ''
                        _m = re.search(r'COPY\s+INTO\s+([A-Za-z0-9_."]+)', _defn, re.IGNORECASE)
                        if _m:
                            _parts = [p.strip('"') for p in _m.group(1).split('.')]
                            if len(_parts) == 1:
                                _parts = [pipe['DATABASE_NAME'], pipe['SCHEMA_NAME'], _parts[0]]
                            elif len(_parts) == 2:
                                _parts = [pipe['DATABASE_NAME'], _parts[0], _parts[1]]
                            target_table = '.'.join(_parts)
                        else:
                            target_table = None

                        # Store metadata for sensor
                        snowpipe_metadata[asset_key] = {
                            'pipe_name': pipe_name,
                            'database': pipe['DATABASE_NAME'],
                            'schema': pipe['SCHEMA_NAME'],
                            'target_table': target_table,
                        }

                        # Snowpipes are materializable - can trigger refresh
                        _pipe_kwargs_base = self._apply_asset_overrides(pipe_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake pipe: {pipe_name}",
                            metadata={
                                "snowflake_pipe_name": pipe_name,
                                "snowflake_database": pipe['DATABASE_NAME'],
                                "snowflake_schema": pipe['SCHEMA_NAME'],
                                "snowflake_notification_channel": pipe.get('NOTIFICATION_CHANNEL'),
                                "entity_type": "snowpipe",
                            },
                        ))
                        _pipe_kwargs = self._apply_translation(
                            _pipe_kwargs_base, "snowpipe", pipe_name,
                            pipe['DATABASE_NAME'], pipe['SCHEMA_NAME'],
                        )
                        def _make_snowpipe_asset(pipe_name_v, db_v, schema_v, target_table_v, pipe_kwargs_v, self_v):
                            @asset(**pipe_kwargs_v)
                            def _snowpipe_asset(context: AssetExecutionContext):
                                """Materialize by refreshing Snowpipe (loading pending files)."""
                                conn = self_v._create_connection()
                                cursor = conn.cursor()
                                try:
                                    refresh_query = f"ALTER PIPE {db_v}.{schema_v}.{pipe_name_v} REFRESH"
                                    cursor.execute(refresh_query)
                                    refresh_sfqid = cursor.sfqid
                                    context.log.info(f"Refreshed Snowpipe: {pipe_name_v}")

                                    metadata = {
                                        "pipe_name": pipe_name_v,
                                        "database": db_v,
                                        "schema": schema_v,
                                    }
                                    # Per-run numeric perf trace for the REFRESH query.
                                    metadata.update(_emit_query_perf(cursor, refresh_sfqid))

                                    # SYSTEM$PIPE_STATUS — works for any role with USAGE on the pipe.
                                    # Returns a JSON string with numeric fields worth plotting:
                                    # pendingFileCount, lastReceivedMessageTimestamp, executionState, etc.
                                    try:
                                        cursor.execute(
                                            f"SELECT SYSTEM$PIPE_STATUS('{db_v}.{schema_v}.{pipe_name_v}')"
                                        )
                                        status = cursor.fetchone()
                                        if status and status[0]:
                                            status_raw = status[0]
                                            metadata["pipe_status"] = str(status_raw)
                                            # Parse the JSON for numeric plottable fields.
                                            try:
                                                import json as _json
                                                status_json = _json.loads(status_raw) if isinstance(status_raw, str) else status_raw
                                                if isinstance(status_json, dict):
                                                    if "pendingFileCount" in status_json:
                                                        metadata["snowflake/pending_file_count"] = MetadataValue.int(
                                                            int(status_json["pendingFileCount"] or 0)
                                                        )
                                                    if "executionState" in status_json:
                                                        metadata["pipe_execution_state"] = status_json["executionState"]
                                                    if "lastReceivedMessageTimestamp" in status_json:
                                                        metadata["last_received_message_timestamp"] = (
                                                            status_json["lastReceivedMessageTimestamp"]
                                                        )
                                            except Exception:
                                                pass
                                    except Exception as exc:
                                        context.log.warning(
                                            f"Could not read pipe status for {pipe_name_v}: {exc}."
                                        )

                                    # SHOW PIPES picks up notification_channel + owner, which the
                                    # INFORMATION_SCHEMA path doesn't expose. Works for
                                    # least-privilege roles.
                                    try:
                                        cursor.execute(
                                            f"SHOW PIPES LIKE '{pipe_name_v}' "
                                            f"IN SCHEMA {db_v}.{schema_v}"
                                        )
                                        info = cursor.fetchone()
                                        if info:
                                            columns = [col[0].lower() for col in cursor.description]
                                            info_dict = dict(zip(columns, info))
                                            metadata.update({
                                                "owner": info_dict.get("owner"),
                                                "notification_channel": info_dict.get("notification_channel"),
                                                "definition": info_dict.get("definition"),
                                            })
                                    except Exception as exc:
                                        context.log.warning(
                                            f"Could not read pipe metadata for {pipe_name_v}: {exc}."
                                        )

                                    # COPY_HISTORY's TABLE_NAME parameter takes the COPY
                                    # *target* table, NOT the pipe name. The target was
                                    # parsed out of the pipe DEFINITION at import-time and
                                    # captured in this closure as target_table_v; if it's
                                    # None (couldn't parse), skip the query entirely rather
                                    # than running one guaranteed to fail. The
                                    # `pipe_name = ...` filter scopes the result to this
                                    # pipe in case multiple pipes COPY into the same target.
                                    if target_table_v:
                                        try:
                                            qualified_pipe = f"{db_v}.{schema_v}.{pipe_name_v}"
                                            # COPY_HISTORY returns `status` as
                                            # 'Loaded' (mixed-case) and `pipe_name`
                                            # either qualified or unqualified
                                            # depending on the role's schema
                                            # context — so compare case-insensitively
                                            # and accept both forms. TABLE_NAME
                                            # already scopes to one target table,
                                            # so allowing the unqualified pipe
                                            # name can't cross-fire between
                                            # schemas.
                                            # No `status` filter here either —
                                            # same reason as the observation
                                            # sensor's own query: a LOADED-only
                                            # filter would silently hide COPY
                                            # errors from this asset's metadata.
                                            history_query = f"""
                                            SELECT
                                                file_name,
                                                stage_location,
                                                last_load_time,
                                                row_count,
                                                row_parsed,
                                                file_size,
                                                status,
                                                first_error_message,
                                                pipe_name
                                            FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
                                                TABLE_NAME => '{target_table_v}',
                                                START_TIME => DATEADD('hour', -1, CURRENT_TIMESTAMP())
                                            ))
                                            WHERE UPPER(pipe_name) IN (
                                                UPPER('{pipe_name_v}'),
                                                UPPER('{qualified_pipe}')
                                              )
                                            ORDER BY last_load_time DESC
                                            LIMIT 5
                                            """
                                            cursor.execute(history_query)
                                            history_columns = [col[0].lower() for col in cursor.description]
                                            recent_rows = [dict(zip(history_columns, row)) for row in cursor.fetchall()]
                                            errored_rows = [
                                                r for r in recent_rows
                                                if (r.get("status") or "").upper() != "LOADED"
                                            ]
                                            metadata["snowflake/recent_loads"] = MetadataValue.int(
                                                len(recent_rows) - len(errored_rows)
                                            )
                                            metadata["snowflake/recent_errors"] = MetadataValue.int(len(errored_rows))
                                            if errored_rows:
                                                metadata["snowflake/last_error_message"] = MetadataValue.text(
                                                    str(errored_rows[0].get("first_error_message") or "")
                                                )
                                        except Exception as exc:
                                            context.log.warning(
                                                f"Could not read COPY_HISTORY for {pipe_name_v}: {exc}. "
                                                f"Refresh succeeded; emitting asset without load-count metadata."
                                            )
                                    else:
                                        context.log.warning(
                                            f"Skipping COPY_HISTORY for {pipe_name_v}: could "
                                            f"not determine COPY target table from pipe "
                                            f"definition."
                                        )

                                    return metadata
                                finally:
                                    cursor.close()
                                    conn.close()
                            return _snowpipe_asset

                        assets_list.append(_make_snowpipe_asset(
                            pipe_name, pipe['DATABASE_NAME'], pipe['SCHEMA_NAME'],
                            target_table, _pipe_kwargs, self,
                        ))

                except Exception as e:
                    _logger.error(f"Error importing Snowflake pipes: {e}")

            # Import Stages
            if self.import_stages:
                try:
                    stages = state.get("stages", [])

                    for stage in stages:
                        # SHOW STAGES returns NAME (not STAGE_NAME), DATABASE_NAME,
                        # SCHEMA_NAME, URL, TYPE, OWNER — different from
                        # INFORMATION_SCHEMA.STAGES column names.
                        stage_name = stage['NAME']

                        if not self._should_include_entity(stage_name):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"stage_{re.sub(r'[^a-zA-Z0-9_]', '_', stage_name.lower())}"

                        # Stages are observable (monitor files)
                        _stage_kwargs = self._apply_asset_overrides(stage_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake stage: {stage_name}",
                            metadata={
                                "snowflake_stage_name": stage_name,
                                "snowflake_database": stage.get('DATABASE_NAME', self.workspace.database),
                                "snowflake_schema": stage.get('SCHEMA_NAME', self.workspace.schema_),
                                "snowflake_url": stage.get('URL'),
                                "snowflake_type": stage.get('TYPE'),
                                "entity_type": "stage",
                            },
                        ))
                        _stage_kwargs = self._apply_translation(
                            _stage_kwargs, "stage", stage_name,
                            stage.get('DATABASE_NAME', self.workspace.database),
                            stage.get('SCHEMA_NAME', self.workspace.schema_),
                        )
                        # External asset — observation sensor runs LIST @stage
                        # and emits AssetMaterialization when file_count or
                        # total_bytes moves.
                        _stage_spec_kwargs = {
                            k: v for k, v in _stage_kwargs.items()
                            if k in ("group_name", "description", "kinds", "metadata", "tags", "owners", "deps")
                        }
                        _stage_resolved_key = _stage_kwargs.get("key") or AssetKey([_stage_kwargs["name"]])
                        _stage_spec_kwargs["key"] = _stage_resolved_key
                        assets_list.append(AssetSpec(**_stage_spec_kwargs))
                        stage_metadata[_stage_resolved_key.to_user_string()] = {
                            "stage_name": stage_name,
                            "database":   stage.get('DATABASE_NAME', self.workspace.database),
                            "schema":     stage.get('SCHEMA_NAME', self.workspace.schema_),
                        }

                except Exception as e:
                    _logger.error(f"Error importing Snowflake stages: {e}")

            # Import Materialized Views
            if self.import_materialized_views:
                try:
                    mv_list = state.get("materialized_views", [])

                    for mv in mv_list:
                        mv_name = mv['NAME']

                        if not self._should_include_entity(mv_name):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"mv_{re.sub(r'[^a-zA-Z0-9_]', '_', mv_name.lower())}"

                        # Materialized views are materializable
                        _mv_kwargs = self._apply_asset_overrides(mv_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake materialized view: {mv_name}",
                            metadata={
                                "snowflake_view_name": mv_name,
                                "snowflake_database": mv['DATABASE_NAME'],
                                "snowflake_schema": mv['SCHEMA_NAME'],
                                "snowflake_cluster_by": mv.get('CLUSTER_BY'),
                                "entity_type": "materialized_view",
                            },
                        ))
                        _mv_kwargs = self._apply_translation(
                            _mv_kwargs, "materialized_view", mv_name,
                            mv['DATABASE_NAME'], mv['SCHEMA_NAME'],
                        )
                        def _make_mv_asset(mv_name_v, db_v, schema_v, mv_kwargs_v, self_v):
                            @asset(**mv_kwargs_v)
                            def _mv_asset(context: AssetExecutionContext):
                                """Materialize by refreshing materialized view."""
                                conn = self_v._create_connection()
                                cursor = conn.cursor()
                                try:
                                    cursor.execute(f"ALTER MATERIALIZED VIEW {db_v}.{schema_v}.{mv_name_v} SUSPEND")
                                    cursor.execute(f"ALTER MATERIALIZED VIEW {db_v}.{schema_v}.{mv_name_v} RESUME")
                                    resume_sfqid = cursor.sfqid
                                    context.log.info(f"Refreshed materialized view: {mv_name_v}")

                                    metadata = {
                                        "view_name": mv_name_v,
                                        "database": db_v,
                                        "schema": schema_v,
                                    }
                                    # Per-run numeric perf trace for the RESUME query.
                                    metadata.update(_emit_query_perf(cursor, resume_sfqid))

                                    # SHOW MATERIALIZED VIEWS — works for least-privilege roles.
                                    # Provides rows + bytes + cluster_by + behind_by + invalid + owner.
                                    try:
                                        cursor.execute(
                                            f"SHOW MATERIALIZED VIEWS LIKE '{mv_name_v}' "
                                            f"IN SCHEMA {db_v}.{schema_v}"
                                        )
                                        info = cursor.fetchone()
                                        if info:
                                            columns = [col[0].lower() for col in cursor.description]
                                            info_dict = dict(zip(columns, info))
                                            metadata.update({
                                                "cluster_by": info_dict.get("cluster_by"),
                                                "behind_by": info_dict.get("behind_by"),
                                                "invalid": info_dict.get("invalid"),
                                                "owner": info_dict.get("owner"),
                                            })
                                            # Numeric fields → plottable.
                                            if info_dict.get("rows") is not None:
                                                metadata["snowflake/rows"] = MetadataValue.int(int(info_dict["rows"]))
                                            if info_dict.get("bytes") is not None:
                                                metadata["snowflake/bytes"] = MetadataValue.int(int(info_dict["bytes"]))
                                    except Exception as exc:
                                        context.log.warning(
                                            f"Could not read MV metadata for {mv_name_v}: {exc}. "
                                            f"Refresh succeeded; emitting asset without enriched metadata."
                                        )
                                    return metadata
                                finally:
                                    cursor.close()
                                    conn.close()
                            return _mv_asset

                        assets_list.append(_make_mv_asset(
                            mv_name, mv['DATABASE_NAME'], mv['SCHEMA_NAME'], _mv_kwargs, self,
                        ))

                except Exception as e:
                    _logger.error(f"Error importing Snowflake materialized views: {e}")

            # Import External Tables
            if self.import_external_tables:
                try:
                    ext_tables = state.get("external_tables", [])

                    for ext_table in ext_tables:
                        # SHOW EXTERNAL TABLES returns NAME (not TABLE_NAME),
                        # DATABASE_NAME (not TABLE_CATALOG), SCHEMA_NAME (not
                        # TABLE_SCHEMA), plus richer fields (location, owner,
                        # last_refreshed_on, file_format_name, etc.).
                        table_name = ext_table['NAME']

                        if not self._should_include_entity(table_name):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"external_table_{re.sub(r'[^a-zA-Z0-9_]', '_', table_name.lower())}"

                        # External tables can be refreshed
                        _ext_kwargs = self._apply_asset_overrides(table_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake external table: {table_name}",
                            metadata={
                                "snowflake_table_name": table_name,
                                "snowflake_database": ext_table.get('DATABASE_NAME', self.workspace.database),
                                "snowflake_schema": ext_table.get('SCHEMA_NAME', self.workspace.schema_),
                                "entity_type": "external_table",
                            },
                        ))
                        _ext_kwargs = self._apply_translation(
                            _ext_kwargs, "external_table", table_name,
                            ext_table.get('DATABASE_NAME', self.workspace.database),
                            ext_table.get('SCHEMA_NAME', self.workspace.schema_),
                        )
                        def _make_external_table_asset(table_name_v, db_v, schema_v, ext_kwargs_v, self_v):
                            @asset(**ext_kwargs_v)
                            def _external_table_asset(context: AssetExecutionContext):
                                """Materialize by refreshing external table metadata."""
                                conn = self_v._create_connection()
                                cursor = conn.cursor()
                                try:
                                    cursor.execute(f"ALTER EXTERNAL TABLE {db_v}.{schema_v}.{table_name_v} REFRESH")
                                    refresh_sfqid = cursor.sfqid
                                    context.log.info(f"Refreshed external table: {table_name_v}")

                                    metadata = {
                                        "table_name": table_name_v,
                                        "database": db_v,
                                        "schema": schema_v,
                                    }
                                    # Per-run numeric perf trace for the REFRESH query.
                                    metadata.update(_emit_query_perf(cursor, refresh_sfqid))

                                    # SHOW EXTERNAL TABLES — works for least-privilege roles.
                                    # Provides rows + location + file_format_name + last_refreshed.
                                    try:
                                        cursor.execute(
                                            f"SHOW EXTERNAL TABLES LIKE '{table_name_v}' "
                                            f"IN SCHEMA {db_v}.{schema_v}"
                                        )
                                        info = cursor.fetchone()
                                        if info:
                                            columns = [col[0].lower() for col in cursor.description]
                                            info_dict = dict(zip(columns, info))
                                            metadata.update({
                                                "location": info_dict.get("location"),
                                                "file_format_name": info_dict.get("file_format_name"),
                                                "last_refreshed_on": str(info_dict.get("last_refreshed_on"))
                                                    if info_dict.get("last_refreshed_on") else None,
                                                "owner": info_dict.get("owner"),
                                            })
                                            if info_dict.get("rows") is not None:
                                                metadata["snowflake/rows"] = MetadataValue.int(int(info_dict["rows"]))
                                    except Exception as exc:
                                        context.log.warning(
                                            f"Could not read external table metadata for {table_name_v}: {exc}. "
                                            f"Refresh succeeded; emitting asset without enriched metadata."
                                        )
                                    return metadata
                                finally:
                                    cursor.close()
                                    conn.close()
                            return _external_table_asset

                        assets_list.append(_make_external_table_asset(
                            table_name, ext_table.get('DATABASE_NAME', self.workspace.database), ext_table.get('SCHEMA_NAME', self.workspace.schema_), _ext_kwargs, self,
                        ))

                except Exception as e:
                    _logger.error(f"Error importing Snowflake external tables: {e}")

            # Import Alerts
            if self.import_alerts:
                try:
                    alerts = state.get("alerts", [])

                    for alert in alerts:
                        alert_name = alert['NAME']

                        if not self._should_include_entity(alert_name):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"alert_{re.sub(r'[^a-zA-Z0-9_]', '_', alert_name.lower())}"

                        # Alerts are observable
                        _alert_kwargs = self._apply_asset_overrides(alert_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"Snowflake alert: {alert_name}",
                            metadata={
                                "snowflake_alert_name": alert_name,
                                "snowflake_database": alert['DATABASE_NAME'],
                                "snowflake_schema": alert['SCHEMA_NAME'],
                                "snowflake_condition": alert.get('CONDITION'),
                                "entity_type": "alert",
                            },
                        ))
                        _alert_kwargs = self._apply_translation(
                            _alert_kwargs, "alert", alert_name,
                            alert['DATABASE_NAME'], alert['SCHEMA_NAME'],
                        )
                        # External asset — observation sensor runs
                        # SHOW ALERTS + ALERT_HISTORY probes and emits
                        # AssetMaterialization when a new alert evaluation
                        # is recorded.
                        _alert_spec_kwargs = {
                            k: v for k, v in _alert_kwargs.items()
                            if k in ("group_name", "description", "kinds", "metadata", "tags", "owners", "deps")
                        }
                        _alert_resolved_key = _alert_kwargs.get("key") or AssetKey([_alert_kwargs["name"]])
                        _alert_spec_kwargs["key"] = _alert_resolved_key
                        assets_list.append(AssetSpec(**_alert_spec_kwargs))
                        alert_metadata[_alert_resolved_key.to_user_string()] = {
                            "alert_name": alert_name,
                            "database":   alert['DATABASE_NAME'],
                            "schema":     alert['SCHEMA_NAME'],
                        }

                except Exception as e:
                    _logger.error(f"Error importing Snowflake alerts: {e}")

            # Import OpenFlow Flows
            if self.import_openflow_flows:
                try:
                    flows = state.get("openflow_flows", [])

                    for flow in flows:
                        flow_name = flow['FLOW_NAME']
                        runtime_id = flow.get('RUNTIME_ID')

                        if not flow_name or not self._should_include_entity(flow_name):
                            continue

                        # Sanitize name for asset key
                        asset_key = f"openflow_{re.sub(r'[^a-zA-Z0-9_]', '_', flow_name.lower())}"

                        # OpenFlow flows are observable
                        _flow_kwargs = self._apply_asset_overrides(flow_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=f"OpenFlow data integration flow: {flow_name}",
                            metadata={
                                "openflow_flow_name": flow_name,
                                "openflow_runtime_id": runtime_id,
                                "entity_type": "openflow_flow",
                            },
                        ))
                        # OpenFlow flows are account-scoped — no db/schema, pass empty strings.
                        _flow_kwargs = self._apply_translation(
                            _flow_kwargs, "openflow_flow", flow_name, "", "",
                        )
                        # External asset — observation sensor queries
                        # SNOWFLAKE.TELEMETRY.EVENTS and emits
                        # AssetMaterialization when the most-recent metric
                        # timestamp for this flow moves.
                        _flow_spec_kwargs = {
                            k: v for k, v in _flow_kwargs.items()
                            if k in ("group_name", "description", "kinds", "metadata", "tags", "owners", "deps")
                        }
                        _flow_resolved_key = _flow_kwargs.get("key") or AssetKey([_flow_kwargs["name"]])
                        _flow_spec_kwargs["key"] = _flow_resolved_key
                        assets_list.append(AssetSpec(**_flow_spec_kwargs))
                        openflow_metadata[_flow_resolved_key.to_user_string()] = {
                            "flow_name":  flow_name,
                            "runtime_id": runtime_id,
                        }

                except Exception as e:
                    _logger.error(f"Error importing OpenFlow flows: {e}")

            # Import Tables + Views — dual-mode emission.
            #
            # `import_tables` covers every table-shaped object that doesn't
            # have its own dedicated import_* flag: BASE TABLE (permanent /
            # transient / temporary), ICEBERG TABLE, HYBRID TABLE (Unistore),
            # EVENT TABLE. External / materialized / dynamic tables have
            # their own flags. Default behavior: @observable_source_asset.
            # Opt into materializable with `table_modeling: asset` + a
            # per-table `materialize_sql:` in `assets_by_name` (Snowflake
            # doesn't store the SELECT used at CTAS time — the customer
            # supplies it, same as a dbt model file).
            #
            # `import_views` covers TABLE_TYPE='VIEW' (regular views).
            # Default behavior: @asset that runs CREATE OR REPLACE VIEW
            # against the stored VIEW_DEFINITION from INFORMATION_SCHEMA
            # (zero config — Snowflake already has the SELECT). Opt back
            # into observation via `view_modeling: observable`.
            #
            # Both paths emit the same observable shape:
            # data_version = f"{row_count}:{last_altered}" so downstream
            # AutomationCondition.eager() only fires on real change. The
            # `asset` mode emits a MaterializeResult carrying the same
            # metadata after each click-to-materialize.
            if self.import_tables or self.import_views:
                try:
                    # Discovery + name/exclude filter already applied in
                    # write_state_to_path — cached lists are already split
                    # by TABLE_TYPE. Recombine for a single build loop so the
                    # per-entity table_type branching below stays intact.
                    view_definitions: Dict[str, str] = dict(
                        state.get("view_definitions") or {}
                    )
                    table_rows = list(state.get("tables", [])) + list(state.get("views", []))

                    # Shared body: fetch latest row_count + last_altered for
                    # metadata + data_version signature. Used in both
                    # observable and asset modes.
                    def _fetch_table_state(self_v, db_v, schema_v, table_name_v, context):
                        conn = self_v._create_connection()
                        cursor = conn.cursor()
                        row_count = None
                        bytes_val = None
                        last_altered = None
                        try:
                            cursor.execute(
                                f"SELECT ROW_COUNT, BYTES, LAST_ALTERED "
                                f"FROM {db_v}.INFORMATION_SCHEMA.TABLES "
                                f"WHERE TABLE_SCHEMA = '{schema_v}' "
                                f"AND TABLE_NAME = '{table_name_v}'"
                            )
                            row = cursor.fetchone()
                            if row:
                                if row[0] is not None:
                                    try:
                                        row_count = int(row[0])
                                    except (TypeError, ValueError):
                                        pass
                                if row[1] is not None:
                                    try:
                                        bytes_val = int(row[1])
                                    except (TypeError, ValueError):
                                        pass
                                if row[2] is not None:
                                    last_altered = str(row[2])
                        except Exception as exc:
                            context.log.warning(
                                f"Could not read state for {db_v}.{schema_v}.{table_name_v}: {exc}"
                            )
                        finally:
                            cursor.close()
                            conn.close()
                        return row_count, bytes_val, last_altered

                    def _build_metadata(db_v, schema_v, table_name_v, table_type_v, row_count, bytes_val, last_altered):
                        metadata: Dict[str, Any] = {
                            "snowflake_database": db_v,
                            "snowflake_schema": schema_v,
                            "snowflake_table_name": table_name_v,
                            "snowflake_table_type": table_type_v,
                        }
                        if row_count is not None:
                            metadata["snowflake/row_count"] = MetadataValue.int(row_count)
                        if bytes_val is not None:
                            metadata["snowflake/bytes"] = MetadataValue.int(bytes_val)
                        if last_altered is not None:
                            metadata["snowflake/last_altered"] = last_altered
                        return metadata

                    def _make_observable_table_asset(table_name_v, table_type_v, db_v, schema_v, table_kwargs_v, self_v):
                        @observable_source_asset(**table_kwargs_v)
                        def _table_asset(context: AssetExecutionContext) -> ObserveResult:
                            """Observe row count + last_altered against INFORMATION_SCHEMA.TABLES."""
                            row_count, bytes_val, last_altered = _fetch_table_state(
                                self_v, db_v, schema_v, table_name_v, context
                            )
                            metadata = _build_metadata(
                                db_v, schema_v, table_name_v, table_type_v,
                                row_count, bytes_val, last_altered,
                            )
                            signature = f"{row_count}:{last_altered}"
                            return ObserveResult(
                                data_version=DataVersion(signature),
                                metadata=metadata,
                            )
                        return _table_asset

                    def _make_materializable_table_asset(table_name_v, table_type_v, db_v, schema_v, table_kwargs_v, self_v, materialize_sql_v):
                        @asset(**table_kwargs_v)
                        def _table_asset(context: AssetExecutionContext) -> MaterializeResult:
                            """Materialize via CREATE OR REPLACE TABLE <name> AS <materialize_sql>."""
                            conn = self_v._create_connection()
                            cursor = conn.cursor()
                            exec_sfqid = None
                            try:
                                ddl = (
                                    f"CREATE OR REPLACE TABLE {db_v}.{schema_v}.{table_name_v} AS "
                                    f"{materialize_sql_v}"
                                )
                                cursor.execute(ddl)
                                exec_sfqid = cursor.sfqid
                                context.log.info(
                                    f"Rebuilt {db_v}.{schema_v}.{table_name_v} via CREATE OR REPLACE TABLE AS"
                                )
                            finally:
                                cursor.close()
                                conn.close()
                            row_count, bytes_val, last_altered = _fetch_table_state(
                                self_v, db_v, schema_v, table_name_v, context
                            )
                            metadata = _build_metadata(
                                db_v, schema_v, table_name_v, table_type_v,
                                row_count, bytes_val, last_altered,
                            )
                            if exec_sfqid:
                                metadata["snowflake/query_id"] = exec_sfqid
                            signature = f"{row_count}:{last_altered}"
                            return MaterializeResult(
                                data_version=DataVersion(signature),
                                metadata=metadata,
                            )
                        return _table_asset

                    def _make_materializable_view_asset(view_name_v, db_v, schema_v, view_kwargs_v, self_v, view_definition_v):
                        @asset(**view_kwargs_v)
                        def _view_asset(context: AssetExecutionContext) -> MaterializeResult:
                            """Materialize via CREATE OR REPLACE VIEW <name> AS <stored definition>."""
                            conn = self_v._create_connection()
                            cursor = conn.cursor()
                            exec_sfqid = None
                            try:
                                ddl = (
                                    f"CREATE OR REPLACE VIEW {db_v}.{schema_v}.{view_name_v} AS "
                                    f"{view_definition_v}"
                                )
                                cursor.execute(ddl)
                                exec_sfqid = cursor.sfqid
                                context.log.info(
                                    f"Recompiled view {db_v}.{schema_v}.{view_name_v} via CREATE OR REPLACE VIEW"
                                )
                            finally:
                                cursor.close()
                                conn.close()
                            row_count, bytes_val, last_altered = _fetch_table_state(
                                self_v, db_v, schema_v, view_name_v, context
                            )
                            metadata = _build_metadata(
                                db_v, schema_v, view_name_v, "VIEW",
                                row_count, bytes_val, last_altered,
                            )
                            if exec_sfqid:
                                metadata["snowflake/query_id"] = exec_sfqid
                            signature = f"{row_count}:{last_altered}"
                            return MaterializeResult(
                                data_version=DataVersion(signature),
                                metadata=metadata,
                            )
                        return _view_asset

                    # Pre-flight: validate table_modeling='asset' has SQL
                    # for every table that will be imported. Fail loud at
                    # component build time, not at materialize time.
                    if self.import_tables and self.table_modeling == "asset":
                        missing_sql: list = []
                        for tbl in table_rows:
                            tname = tbl["TABLE_NAME"]
                            ttype = tbl["TABLE_TYPE"]
                            if ttype == "VIEW":
                                continue
                            if not tname or not self._should_include_entity(tname):
                                continue
                            tov = (self.assets_by_name or {}).get(tname) or {}
                            if not (isinstance(tov, dict) and tov.get("materialize_sql")):
                                missing_sql.append(tname)
                        if missing_sql:
                            raise ValueError(
                                f"table_modeling='asset' requires a `materialize_sql:` "
                                f"under `assets_by_name.<TABLE>:` for every imported "
                                f"table. Missing for: {', '.join(missing_sql)}. "
                                f"Snowflake doesn't store the SELECT used at CTAS time, "
                                f"so the customer must supply it — same as a dbt model "
                                f"file. Either add the SQL or set `table_modeling: observable`."
                            )

                    for tbl in table_rows:
                        table_name = tbl["TABLE_NAME"]
                        table_type = tbl["TABLE_TYPE"]
                        if not table_name or not self._should_include_entity(table_name):
                            continue
                        is_view = table_type == "VIEW"
                        prefix = "view" if is_view else "table"
                        asset_key = f"{prefix}_{re.sub(r'[^a-zA-Z0-9_]', '_', table_name.lower())}"

                        base_metadata: Dict[str, Any] = {
                            "snowflake_database": self.workspace.database,
                            "snowflake_schema": self.workspace.schema_,
                            "snowflake_table_name": table_name,
                            "snowflake_table_type": table_type,
                            "entity_type": prefix,
                        }
                        if tbl.get("COMMENT"):
                            base_metadata["snowflake/comment"] = tbl["COMMENT"]

                        # Decide modeling per entity. view_def / tbl_sql
                        # initialized here (not inside the branches) so
                        # Pyright's flow analysis sees them bound on both
                        # paths into the use-site below.
                        view_def: Optional[str] = None
                        tbl_sql: Optional[str] = None
                        if is_view:
                            modeling = self.view_modeling
                            override = (self.assets_by_name or {}).get(table_name) or {}
                            # Customer can pin the view definition explicitly
                            # in YAML (overrides what Snowflake has stored).
                            if isinstance(override, dict) and override.get("materialize_sql"):
                                view_def = override["materialize_sql"]
                            elif table_name in view_definitions:
                                view_def = view_definitions[table_name]
                            # No definition available → fall back to observable.
                            if modeling == "asset" and not view_def:
                                _logger.warning(
                                    f"View {table_name}: view_modeling='asset' but no "
                                    f"VIEW_DEFINITION available from INFORMATION_SCHEMA "
                                    f"and no `materialize_sql:` override. Falling back to "
                                    f"observable mode for this view."
                                )
                                modeling = "observable"
                        else:
                            modeling = self.table_modeling
                            override = (self.assets_by_name or {}).get(table_name) or {}
                            if isinstance(override, dict) and override.get("materialize_sql"):
                                tbl_sql = override["materialize_sql"]

                        description_suffix = (
                            " (materializable — re-runs DDL on click)"
                            if modeling == "asset"
                            else ""
                        )
                        _table_kwargs = self._apply_asset_overrides(table_name, dict(
                            name=asset_key,
                            group_name=self.group_name,
                            description=(
                                f"Snowflake {table_type.lower()}: "
                                f"{self.workspace.database}.{self.workspace.schema_}.{table_name}"
                                f"{description_suffix}"
                            ),
                            metadata=base_metadata,
                        ))
                        # Route through translator — "view" if is_view else "table".
                        # Includes external_tables & materialized_views (they enter
                        # this block via table_type detection upstream).
                        _table_kwargs = self._apply_translation(
                            _table_kwargs,
                            "view" if is_view else "table",
                            table_name,
                            self.workspace.database or "",
                            self.workspace.schema_ or "",
                        )

                        if modeling in ("virtual", "external"):
                            # 'external' is the same spec without is_virtual: declared only.
                            # AssetSpec(is_virtual=True) — no execution, no
                            # observation, no Dagster credits. Downstream
                            # eager resolves through via
                            # AutomationCondition.eager().resolve_through_virtual().
                            spec_kwargs = dict(
                                key=_table_kwargs.get("key") or AssetKey([_table_kwargs["name"]]),
                                group_name=_table_kwargs.get("group_name"),
                                description=_table_kwargs.get("description"),
                                metadata=_table_kwargs.get("metadata") or {},
                            )
                            for k in ("deps", "kinds", "tags", "owners"):
                                if k in _table_kwargs:
                                    spec_kwargs[k] = _table_kwargs[k]
                            if modeling == "external":
                                assets_list.append(AssetSpec(**spec_kwargs))
                                continue
                            try:
                                assets_list.append(AssetSpec(is_virtual=True, **spec_kwargs))
                            except TypeError as exc:
                                # AssetSpec(is_virtual=...) requires a newer
                                # Dagster. Fail loud with a hint instead of
                                # silently producing a non-virtual AssetSpec.
                                raise RuntimeError(
                                    f"{prefix}_modeling='virtual' requires a Dagster version "
                                    f"that supports AssetSpec(is_virtual=True). "
                                    f"Upgrade dagster, or set "
                                    f"{prefix}_modeling='observable' (tables) / 'asset' (views). "
                                    f"Original error: {exc}"
                                ) from exc
                        elif is_view:
                            if modeling == "asset":
                                assets_list.append(_make_materializable_view_asset(
                                    table_name, self.workspace.database, self.workspace.schema_,
                                    _table_kwargs, self, view_def,
                                ))
                            else:
                                assets_list.append(_make_observable_table_asset(
                                    table_name, table_type, self.workspace.database,
                                    self.workspace.schema_, _table_kwargs, self,
                                ))
                        else:
                            if modeling == "asset":
                                assets_list.append(_make_materializable_table_asset(
                                    table_name, table_type, self.workspace.database,
                                    self.workspace.schema_, _table_kwargs, self, tbl_sql,
                                ))
                            else:
                                assets_list.append(_make_observable_table_asset(
                                    table_name, table_type, self.workspace.database,
                                    self.workspace.schema_, _table_kwargs, self,
                                ))

                except Exception as e:
                    _logger.error(f"Error importing Snowflake tables/views: {e}")

        # Create observation sensor if requested
        if self.polling_sensor and (
            task_metadata or snowpipe_metadata
            or stream_metadata or stage_metadata
            or alert_metadata or openflow_metadata
        ):
            @sensor(
                name=f"{self.group_name}_observation_sensor",
                minimum_interval_seconds=self.poll_interval_seconds
            )
            def snowflake_observation_sensor(context: SensorEvaluationContext):
                """Sensor to observe Snowflake task runs, Snowpipe loads,
                stream CDC state, stage file movement, alert evaluations,
                and OpenFlow telemetry activity.

                Dynamic-table refreshes are handled by the dedicated
                ``<group>_dt_refresh_sensor`` (see DT-refresh sensor block).

                Streams / stages / alerts / flows are external assets
                (``AssetSpec``) with no compute — this sensor is the sole
                source of their materialization events, so their tiles go
                green whenever the underlying Snowflake state advances.
                Per-entity signature dedup via ``context.cursor`` prevents
                re-emit on unchanged ticks (matches the DT-refresh sensor
                pattern).

                Returns a single ``SensorResult(asset_events=[...])`` —
                Dagster's sensor framework rejects ``yield
                AssetMaterialization(...)`` (list-member-type check
                expects SkipReason/RunRequest/DagsterRunReaction).
                """
                # Cursor: {"streams": {name: sig}, "stages": {...},
                #          "alerts": {...}, "flows": {...}}
                try:
                    prev_state: Dict[str, dict] = json.loads(context.cursor) if context.cursor else {}
                except Exception:
                    prev_state = {}
                prev_streams = dict(prev_state.get("streams") or {})
                prev_stages  = dict(prev_state.get("stages")  or {})
                prev_alerts  = dict(prev_state.get("alerts")  or {})
                prev_flows   = dict(prev_state.get("flows")   or {})
                new_streams  = dict(prev_streams)
                new_stages   = dict(prev_stages)
                new_alerts   = dict(prev_alerts)
                new_flows    = dict(prev_flows)

                conn = self._create_connection()
                cursor = conn.cursor()
                events: list = []

                try:
                    # Check for completed task runs
                    for asset_key, metadata in task_metadata.items():
                        task_name = metadata['task_name']
                        db = metadata['database']
                        schema_name = metadata['schema']

                        try:
                            # Get recent task history
                            history_query = f"""
                            SELECT
                                query_id,
                                state,
                                scheduled_time,
                                query_start_time,
                                completed_time
                            FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
                                TASK_NAME => '{task_name}',
                                SCHEDULED_TIME_RANGE_START => DATEADD('minute', -{self.poll_interval_seconds / 60}, CURRENT_TIMESTAMP())
                            ))
                            WHERE state = 'SUCCEEDED'
                            ORDER BY scheduled_time DESC
                            LIMIT 5
                            """

                            cursor.execute(history_query)

                            for run in cursor:
                                columns = [col[0] for col in cursor.description]
                                run_dict = dict(zip(columns, run))

                                # Stable signature so eager downstream doesn't
                                # re-fire when the sensor's lookback window catches
                                # the same TASK_HISTORY row twice.
                                _sig = f"{run_dict.get('QUERY_ID')}:{run_dict.get('STATE')}"
                                events.append(AssetMaterialization(
                                    asset_key=asset_key,
                                    metadata={
                                        "query_id": run_dict.get('QUERY_ID'),
                                        "state": run_dict.get('STATE'),
                                        "scheduled_time": str(run_dict.get('SCHEDULED_TIME')) if run_dict.get('SCHEDULED_TIME') else None,
                                        "completed_time": str(run_dict.get('COMPLETED_TIME')) if run_dict.get('COMPLETED_TIME') else None,
                                        "source": "snowflake_observation_sensor",
                                        "entity_type": "task",
                                    },
                                    tags={"dagster/data_version": _sig},
                                ))
                        except Exception as e:
                            _logger.error(f"Error checking runs for task {task_name}: {e}")

                    # Check for Snowpipe loads.
                    # COPY_HISTORY's TABLE_NAME parameter takes the COPY
                    # *target* table, NOT the pipe name (passing the pipe
                    # name yields a 002003 "Table does not exist" error
                    # every tick). The target was parsed out of the pipe
                    # DEFINITION at import-time; if parsing failed, skip
                    # the pipe with a one-line warning instead of running
                    # a broken query.
                    #
                    # The pipe_name filter prevents cross-pipe interference
                    # when multiple pipes COPY into the same target table.
                    # Snowflake returns `status` as 'Loaded' (mixed-case)
                    # and `pipe_name` either qualified or unqualified
                    # depending on the role's schema context — so compare
                    # case-insensitively and accept both forms.
                    for asset_key, metadata in snowpipe_metadata.items():
                        pipe_name = metadata['pipe_name']
                        target_table = metadata.get('target_table')
                        if not target_table:
                            _logger.warning(
                                f"Skipping Snowpipe {pipe_name}: could not "
                                f"determine COPY target table from pipe "
                                f"definition."
                            )
                            continue

                        qualified_pipe = (
                            f"{metadata['database']}.{metadata['schema']}.{pipe_name}"
                        )

                        try:
                            # No `status` filter here on purpose — querying only
                            # LOADED rows would silently drop COPY errors
                            # (malformed/schema-changed files), leaving a
                            # SnowPipe-level failure completely invisible to the
                            # orchestrator. Every recent copy attempt is
                            # inspected below instead, branching on its own
                            # per-row status.
                            history_query = f"""
                            SELECT
                                file_name,
                                stage_location,
                                last_load_time,
                                row_count,
                                row_parsed,
                                file_size,
                                status,
                                first_error_message,
                                pipe_name
                            FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
                                TABLE_NAME => '{target_table}',
                                START_TIME => DATEADD('minute',
                                                      -{self.poll_interval_seconds / 60},
                                                      CURRENT_TIMESTAMP())
                            ))
                            WHERE UPPER(pipe_name) IN (
                                UPPER('{pipe_name}'),
                                UPPER('{qualified_pipe}')
                              )
                            ORDER BY last_load_time DESC
                            LIMIT 10
                            """

                            cursor.execute(history_query)

                            for load in cursor:
                                columns = [col[0] for col in cursor.description]
                                load_dict = dict(zip(columns, load))

                                # Stable signature — same copy attempt + load
                                # time means the same event. Prevents double-emit
                                # when the sensor's lookback window catches the
                                # same COPY_HISTORY row twice across ticks.
                                _sig = f"{load_dict.get('FILE_NAME')}:{load_dict.get('LAST_LOAD_TIME')}"
                                row_status = (load_dict.get('STATUS') or "").upper()

                                if row_status == "LOADED":
                                    events.append(AssetMaterialization(
                                        asset_key=asset_key,
                                        metadata={
                                            "pipe_name": pipe_name,
                                            "file_name": load_dict.get('FILE_NAME'),
                                            "last_load_time": str(load_dict.get('LAST_LOAD_TIME')) if load_dict.get('LAST_LOAD_TIME') else None,
                                            "row_count": load_dict.get('ROW_COUNT'),
                                            "file_size": load_dict.get('FILE_SIZE'),
                                            "source": "snowflake_observation_sensor",
                                            "entity_type": "snowpipe",
                                        },
                                        tags={"dagster/data_version": _sig},
                                    ))
                                else:
                                    # LOAD_FAILED / PARTIALLY_LOADED / any
                                    # non-success status. An AssetObservation
                                    # alone makes this visible in the event log
                                    # if someone goes looking, but carries no
                                    # pass/fail signal -- the sensor tick still
                                    # succeeds and nothing alerts by default.
                                    # Also emitting a real failed
                                    # AssetCheckEvaluation is what actually
                                    # makes this alertable: Dagster+'s native
                                    # "Asset" alert policy fires on asset check
                                    # failures, confirmed working with no
                                    # pre-declared AssetCheckSpec required --
                                    # including against this asset_key directly
                                    # even though it's a pure external/observed
                                    # asset with no compute function (confirmed
                                    # directly: report_runless_asset_event
                                    # doesn't care).
                                    #
                                    # Real scoping limitation, confirmed
                                    # against Dagster+'s actual alert-policy
                                    # docs: the "Asset" alert type targets by
                                    # asset key/selection/group, NOT by a
                                    # specific check name. Today this asset
                                    # carries only this one check, so scoping
                                    # an alert to it is unambiguous -- but if
                                    # this same asset ever picks up a second
                                    # check (a dbt test, a different quality
                                    # rule), an alert policy on this asset key
                                    # fires for either one failing, with no way
                                    # to isolate just this check. The only
                                    # workaround is giving a check its own
                                    # dedicated synthetic asset so nothing else
                                    # ever shares it (the same tradeoff
                                    # aggregate_freshness_sensor makes on
                                    # purpose) -- not done here by default,
                                    # since it trades away exactly the "no
                                    # extra assets cluttering the catalog"
                                    # property this fix is otherwise free of.
                                    error_message = load_dict.get('FIRST_ERROR_MESSAGE') or "(no error message returned)"
                                    row_metadata = {
                                        "pipe_name": pipe_name,
                                        "file_name": load_dict.get('FILE_NAME'),
                                        "status": load_dict.get('STATUS'),
                                        "first_error_message": error_message,
                                        "last_load_time": str(load_dict.get('LAST_LOAD_TIME')) if load_dict.get('LAST_LOAD_TIME') else None,
                                        "source": "snowflake_observation_sensor",
                                        "entity_type": "snowpipe",
                                    }
                                    events.append(AssetObservation(
                                        asset_key=asset_key,
                                        metadata=row_metadata,
                                        tags={"dagster/data_version": _sig},
                                    ))
                                    events.append(AssetCheckEvaluation(
                                        asset_key=asset_key,
                                        check_name="snowpipe_copy_status",
                                        passed=False,
                                        severity=AssetCheckSeverity.ERROR,
                                        description=(
                                            f"COPY_HISTORY reported status={load_dict.get('STATUS')!r} "
                                            f"for {load_dict.get('FILE_NAME')!r}: {error_message}"
                                        ),
                                        metadata=row_metadata,
                                    ))
                        except Exception as e:
                            _logger.error(f"Error checking loads for Snowpipe {pipe_name}: {e}")

                    # ── Streams (CDC state) ──────────────────────────
                    # SYSTEM$STREAM_HAS_DATA is point-in-time; QUERY_HISTORY
                    # rows_advanced_7d is the cumulative signal that new rows
                    # actually flowed through the stream. Signature dedups
                    # on (has_data, pending, rows_advanced) so the sensor
                    # only emits when the CDC state genuinely advances.
                    for asset_key, sm in stream_metadata.items():
                        stream_name = sm['stream_name']
                        db = sm['database']
                        schema_name = sm['schema']
                        s_meta: Dict[str, Any] = {
                            "stream_name": stream_name,
                            "database":    db,
                            "schema":      schema_name,
                            "source":      "snowflake_observation_sensor",
                            "entity_type": "stream",
                        }
                        try:
                            cursor.execute(
                                f"SELECT SYSTEM$STREAM_HAS_DATA('{db}.{schema_name}.{stream_name}')"
                            )
                            has_data_bool = str(cursor.fetchone()[0]).lower() == "true"
                            s_meta["snowflake/has_data"] = MetadataValue.int(1 if has_data_bool else 0)
                            if has_data_bool:
                                try:
                                    cursor.execute(
                                        f"SELECT COUNT(*) FROM {db}.{schema_name}.{stream_name}"
                                    )
                                    s_meta["snowflake/pending_rows"] = MetadataValue.int(int(cursor.fetchone()[0] or 0))
                                except Exception as exc:
                                    _logger.warning(
                                        f"Stream {stream_name}: pending_rows probe failed: {exc}"
                                    )
                            # Cumulative consumption metrics from QUERY_HISTORY.
                            # Text-match caveats: INFORMATION_SCHEMA retains
                            # ~7 days (hence _7d); ILIKE '%<name>%' can
                            # false-positive on comments; NOT ILIKE filters
                            # exclude the observer's own probes.
                            try:
                                cursor.execute(f"""
                                    SELECT COALESCE(SUM(ROWS_INSERTED), 0),
                                           MAX(END_TIME)
                                      FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(RESULT_LIMIT => 1000))
                                     WHERE QUERY_TEXT ILIKE '%{stream_name}%'
                                       AND QUERY_TEXT NOT ILIKE '%INFORMATION_SCHEMA%'
                                       AND QUERY_TEXT NOT ILIKE '%SHOW STREAMS%'
                                       AND EXECUTION_STATUS = 'SUCCESS'
                                       AND ROWS_INSERTED > 0
                                """)
                                rows_advanced, last_consumed = cursor.fetchone()
                                s_meta["snowflake/rows_advanced_7d"] = MetadataValue.int(int(rows_advanced))
                                if last_consumed:
                                    s_meta["snowflake/last_consumed_at"] = MetadataValue.timestamp(last_consumed)
                            except Exception as exc:
                                _logger.warning(
                                    f"Stream {stream_name}: consumption history probe failed: {exc}"
                                )
                        except Exception as exc:
                            _logger.warning(f"Stream {stream_name}: could not observe: {exc}")
                            continue

                        _has = s_meta.get("snowflake/has_data")
                        _pending = s_meta.get("snowflake/pending_rows")
                        _rows_adv = s_meta.get("snowflake/rows_advanced_7d")
                        sig = (
                            f"{getattr(_has, 'value', _has)}:"
                            f"{getattr(_pending, 'value', _pending)}:"
                            f"{getattr(_rows_adv, 'value', _rows_adv)}"
                        )
                        if prev_streams.get(asset_key) == sig:
                            continue   # unchanged — don't re-emit
                        new_streams[asset_key] = sig
                        events.append(AssetMaterialization(
                            # asset_key here is the resolved key's user string (see
                            # stream/stage/alert/flow metadata population above) --
                            # from_user_string correctly reconstructs a multi-segment
                            # override key, unlike AssetKey([asset_key]).
                            asset_key=AssetKey.from_user_string(asset_key),
                            metadata=s_meta,
                            tags={"dagster/data_version": sig},
                        ))

                    # ── Stages (file count / bytes) ──────────────────
                    for asset_key, sm in stage_metadata.items():
                        stage_name = sm['stage_name']
                        db = sm['database']
                        schema_name = sm['schema']
                        st_meta: Dict[str, Any] = {
                            "stage_name":  stage_name,
                            "database":    db,
                            "schema":      schema_name,
                            "source":      "snowflake_observation_sensor",
                            "entity_type": "stage",
                        }
                        try:
                            cursor.execute(f"LIST @{db}.{schema_name}.{stage_name}")
                            files = cursor.fetchall() or []
                            file_count = len(files)
                            total_bytes = 0
                            for file_row in files:
                                if len(file_row) > 2 and file_row[2] is not None:
                                    try:
                                        total_bytes += int(file_row[2])
                                    except (TypeError, ValueError):
                                        pass
                            st_meta["snowflake/file_count"]  = MetadataValue.int(file_count)
                            st_meta["snowflake/total_bytes"] = MetadataValue.int(total_bytes)
                        except Exception as exc:
                            _logger.warning(f"Stage {stage_name}: LIST failed: {exc}")
                            continue

                        sig = f"{file_count}:{total_bytes}"
                        if prev_stages.get(asset_key) == sig:
                            continue
                        new_stages[asset_key] = sig
                        events.append(AssetMaterialization(
                            # asset_key here is the resolved key's user string (see
                            # stream/stage/alert/flow metadata population above) --
                            # from_user_string correctly reconstructs a multi-segment
                            # override key, unlike AssetKey([asset_key]).
                            asset_key=AssetKey.from_user_string(asset_key),
                            metadata=st_meta,
                            tags={"dagster/data_version": sig},
                        ))

                    # ── Alerts (evaluation history) ──────────────────
                    for asset_key, am in alert_metadata.items():
                        alert_name = am['alert_name']
                        db = am['database']
                        schema_name = am['schema']
                        a_meta: Dict[str, Any] = {
                            "alert_name":  alert_name,
                            "database":    db,
                            "schema":      schema_name,
                            "source":      "snowflake_observation_sensor",
                            "entity_type": "alert",
                        }
                        # SHOW ALERTS — works for least-privilege roles;
                        # ALERT_HISTORY columns vary across editions.
                        try:
                            cursor.execute(
                                f"SHOW ALERTS LIKE '{alert_name}' "
                                f"IN SCHEMA {db}.{schema_name}"
                            )
                            info = cursor.fetchone()
                            if info:
                                columns = [col[0].lower() for col in cursor.description]
                                info_dict = dict(zip(columns, info))
                                a_meta.update({
                                    "alert_state":     info_dict.get("state"),
                                    "alert_schedule":  info_dict.get("schedule"),
                                    "alert_condition": info_dict.get("condition"),
                                    "alert_action":    info_dict.get("action"),
                                    "alert_owner":     info_dict.get("owner"),
                                })
                        except Exception as exc:
                            _logger.warning(f"Alert {alert_name}: SHOW failed: {exc}")

                        last_state = None
                        last_scheduled = None
                        try:
                            cursor.execute(f"""
                                SELECT *
                                  FROM TABLE(INFORMATION_SCHEMA.ALERT_HISTORY(
                                      SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP())
                                  ))
                                 WHERE name = '{alert_name}'
                                 ORDER BY scheduled_time DESC
                                 LIMIT 1
                            """)
                            history = cursor.fetchone()
                            if history:
                                columns = [col[0].lower() for col in cursor.description]
                                history_dict = dict(zip(columns, history))
                                last_state = history_dict.get("state")
                                a_meta["last_run_state"] = last_state
                                if history_dict.get("scheduled_time") is not None:
                                    last_scheduled = str(history_dict["scheduled_time"])
                                    a_meta["last_run_scheduled_time"] = last_scheduled
                                for opt in ("error_message", "error_code", "query_id",
                                            "duration", "completed_time"):
                                    if history_dict.get(opt) is not None:
                                        a_meta[f"last_run_{opt}"] = history_dict[opt]
                        except Exception as exc:
                            _logger.warning(f"Alert {alert_name}: ALERT_HISTORY failed: {exc}")

                        sig = f"{last_scheduled}:{last_state}"
                        if prev_alerts.get(asset_key) == sig:
                            continue
                        new_alerts[asset_key] = sig
                        events.append(AssetMaterialization(
                            # asset_key here is the resolved key's user string (see
                            # stream/stage/alert/flow metadata population above) --
                            # from_user_string correctly reconstructs a multi-segment
                            # override key, unlike AssetKey([asset_key]).
                            asset_key=AssetKey.from_user_string(asset_key),
                            metadata=a_meta,
                            tags={"dagster/data_version": sig},
                        ))

                    # ── OpenFlow flows (telemetry) ───────────────────
                    for asset_key, fm in openflow_metadata.items():
                        flow_name = fm['flow_name']
                        runtime_id = fm.get('runtime_id')
                        f_meta: Dict[str, Any] = {
                            "openflow_flow_name":  flow_name,
                            "openflow_runtime_id": runtime_id,
                            "source":              "snowflake_observation_sensor",
                            "entity_type":         "openflow_flow",
                        }
                        try:
                            cursor.execute(f"""
                                SELECT TIMESTAMP,
                                       RECORD['metric_name']::STRING  AS metric_name,
                                       RECORD['metric_value']::NUMBER AS metric_value,
                                       RECORD['component_name']::STRING AS component_name
                                  FROM SNOWFLAKE.TELEMETRY.EVENTS
                                 WHERE RECORD_TYPE = 'openflow_metric'
                                   AND RECORD['process_group_name']::STRING = '{flow_name}'
                                   AND TIMESTAMP >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
                                 ORDER BY TIMESTAMP DESC
                                 LIMIT 100
                            """)
                            metrics = cursor.fetchall()
                        except Exception as exc:
                            _logger.warning(
                                f"OpenFlow {flow_name}: TELEMETRY probe failed: {exc} "
                                "(role may lack IMPORT SHARE on SNOWFLAKE database "
                                "or telemetry is disabled on this runtime)"
                            )
                            continue
                        latest_ts = str(metrics[0][0]) if metrics else "none"
                        f_meta["snowflake/openflow_recent_metric_count"] = MetadataValue.int(len(metrics))
                        f_meta["snowflake/openflow_latest_metric_ts"] = latest_ts
                        sig = f"{len(metrics)}:{latest_ts}"
                        if prev_flows.get(asset_key) == sig:
                            continue
                        new_flows[asset_key] = sig
                        events.append(AssetMaterialization(
                            # asset_key here is the resolved key's user string (see
                            # stream/stage/alert/flow metadata population above) --
                            # from_user_string correctly reconstructs a multi-segment
                            # override key, unlike AssetKey([asset_key]).
                            asset_key=AssetKey.from_user_string(asset_key),
                            metadata=f_meta,
                            tags={"dagster/data_version": sig},
                        ))

                finally:
                    cursor.close()
                    conn.close()

                new_cursor = json.dumps({
                    "streams": new_streams,
                    "stages":  new_stages,
                    "alerts":  new_alerts,
                    "flows":   new_flows,
                })
                if events:
                    return SensorResult(asset_events=events, cursor=new_cursor)
                return SensorResult(
                    asset_events=[],
                    cursor=new_cursor,
                    skip_reason=SkipReason(
                        "No new task/pipe activity and no advancing "
                        "stream/stage/alert/flow state in this tick window."
                    ),
                )

            sensors_list.append(snowflake_observation_sensor)

        # Dedicated DT-refresh sensor.
        # Always wired in when import_dynamic_tables=True (regardless of
        # dt_modeling), so Snowflake's TARGET_LAG-driven auto-refreshes
        # propagate as Dagster materialization events for every imported DT.
        # One SHOW DYNAMIC TABLES IN SCHEMA <db>.<schema> per tick + a JSON
        # cursor keyed by DT name stores each DT's previous
        # (last_refresh_action, last_refresh_status, last_refresh_status_timestamp);
        # we emit AssetMaterialization only when that tuple changes AND status
        # is SUCCEEDED. Skips ticks with no change (de-dupe).
        if self.import_dynamic_tables and dt_asset_keys:
            _dt_name_to_asset_key = dict(dt_name_to_asset_key)
            # dt_asset_keys/_dt_name_to_asset_key already hold the FINAL,
            # override-resolved AssetKey objects -- do not re-wrap them in a
            # single-segment AssetKey([...]), which would silently clobber a
            # multi-segment override key.
            _dt_asset_selection = list(dt_asset_keys)
            _self_for_sensor = self

            @sensor(
                name=f"{self.group_name}_dt_refresh_sensor",
                minimum_interval_seconds=self.dt_refresh_sensor_interval_seconds,
                asset_selection=_dt_asset_selection,
            )
            def snowflake_dt_refresh_sensor(context: SensorEvaluationContext):
                """Emit AssetMaterialization for any DT whose latest refresh tuple changed.

                One SHOW DYNAMIC TABLES per tick; per-DT diff against a JSON
                cursor. Catches Snowflake's TARGET_LAG-driven auto-refreshes
                that Dagster never triggered itself, so external assets
                (``dt_modeling='external'``) still get materialization events.
                """
                try:
                    prev_state: Dict[str, list] = json.loads(context.cursor) if context.cursor else {}
                except Exception:
                    prev_state = {}

                new_state: Dict[str, list] = dict(prev_state)
                asset_events: list = []

                conn = _self_for_sensor._create_connection()
                cursor = conn.cursor()
                try:
                    try:
                        cursor.execute(
                            f"SHOW DYNAMIC TABLES IN SCHEMA "
                            f"{_self_for_sensor.workspace.database}.{_self_for_sensor.workspace.schema_}"
                        )
                        rows = cursor.fetchall()
                        columns = [c[0].lower() for c in cursor.description]
                    except Exception as exc:
                        context.log.warning(
                            f"snowflake_dt_refresh_sensor: SHOW DYNAMIC TABLES failed: {exc}"
                        )
                        return SensorResult(asset_events=[], cursor=context.cursor or "{}")

                    # Pre-fetch the latest refresh_action per DT from
                    # DYNAMIC_TABLE_REFRESH_HISTORY so we can skip emission
                    # on NO_DATA heartbeats. Snowflake's lazy refresh
                    # produces a SUCCEEDED row with refresh_action=NO_DATA
                    # every 3–5 minutes on idle DTs (TARGET_LAG heartbeat),
                    # which advances `data_timestamp` even though no rows
                    # changed. Without this filter, the v0.10.7
                    # [rows, bytes, data_timestamp] dedup would emit on
                    # every heartbeat for any DT whose data_timestamp
                    # changed since the previous tick — exactly the
                    # TARGET_LAG-tick storm we were trying to suppress.
                    #
                    # If REFRESH_HISTORY isn't readable (privilege issue,
                    # older Snowflake), `latest_actions` stays empty and
                    # filtering is a no-op — falls back to v0.10.7 behavior.
                    latest_actions: Dict[str, str] = {}
                    try:
                        cursor.execute(f"""
                            SELECT name, refresh_action
                            FROM (
                                SELECT name, refresh_action,
                                       ROW_NUMBER() OVER (PARTITION BY name ORDER BY refresh_end_time DESC) AS rn
                                FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
                                    DATA_TIMESTAMP_START => DATEADD('hour', -6, CURRENT_TIMESTAMP())
                                ))
                                WHERE schema_name = '{_self_for_sensor.workspace.schema_}'
                                  AND state = 'SUCCEEDED'
                            )
                            WHERE rn = 1
                        """)
                        for dt_name_row, action_row in cursor.fetchall():
                            if dt_name_row:
                                latest_actions[dt_name_row] = action_row
                    except Exception as exc:
                        context.log.warning(
                            f"DYNAMIC_TABLE_REFRESH_HISTORY unavailable ({exc}). "
                            f"Falling back to data_timestamp-only dedup — "
                            f"may produce false-positive emissions on NO_DATA heartbeats."
                        )

                    for row in rows:
                        rd = dict(zip(columns, row))
                        dt_name = rd.get("name")
                        if not dt_name or dt_name not in _dt_name_to_asset_key:
                            continue

                        # Skip NO_DATA heartbeat refreshes — Snowflake bumped
                        # data_timestamp without producing any actual change.
                        # Gate is BEFORE the rows/bytes/ts dedup so even
                        # accounts whose previous cursor tuple differs (e.g.
                        # first tick after upgrade) get correctly suppressed.
                        if latest_actions.get(dt_name) == "NO_DATA":
                            continue

                        # Snowflake renamed the SHOW DYNAMIC TABLES refresh
                        # columns to `last_completed_refresh_status` in 2024;
                        # legacy accounts still expose `last_refresh_status`
                        # (and older still `last_refresh_state`). Probe
                        # current name first, fall back to legacy.
                        status = (
                            rd.get("last_completed_refresh_status")
                            or rd.get("last_refresh_status")
                            or rd.get("last_refresh_state")
                        )
                        # Dedup on [rows, bytes, data_timestamp]. `rows`+`bytes`
                        # alone catches DTs whose row count grows on real
                        # change (e.g. PAID_ORDERS_DT), but miss DTs that
                        # GROUP BY a fixed dimension (CUSTOMER_360_DT,
                        # ~1000 rows always; TOP_PRODUCTS_DT, ~7 rows always)
                        # — those refresh by updating column values inside
                        # existing rows, and bytes deltas often fall below
                        # the SHOW DYNAMIC TABLES granularity.
                        #
                        # Adding `data_timestamp` rescues those. Snowflake's
                        # data_timestamp is *lazy* — it only advances when
                        # a refresh ACTUALLY produces new data (verified
                        # against DYNAMIC_TABLE_REFRESH_HISTORY) — so it
                        # doesn't reintroduce the TARGET_LAG-tick noise that
                        # the original [action, status, ts] dedup suffered
                        # from in v0.10.4.
                        _rows_val = None
                        _bytes_val = None
                        if rd.get("rows") is not None:
                            try:
                                _rows_val = int(rd["rows"])
                            except (TypeError, ValueError):
                                pass
                        if rd.get("bytes") is not None:
                            try:
                                _bytes_val = int(rd["bytes"])
                            except (TypeError, ValueError):
                                pass
                        _ts_val = rd.get("data_timestamp")
                        _ts_str = str(_ts_val) if _ts_val is not None else None

                        cur_tuple = [_rows_val, _bytes_val, _ts_str]
                        prev_tuple = prev_state.get(dt_name)

                        if prev_tuple == cur_tuple:
                            # `new_state = dict(prev_state)` at the top of the
                            # sensor already carries the prior tuple forward;
                            # no explicit advance needed.
                            continue
                        # Some Snowflake versions/regions don't expose any
                        # refresh-status column on SHOW DYNAMIC TABLES — only
                        # `data_timestamp`. In that case status is None and
                        # we accept the emission (the rows/bytes change is
                        # the success signal). Accounts that DO expose status
                        # keep the strict 'SUCCEEDED' check so failed refreshes
                        # don't emit.
                        # TODO: refactor to INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY
                        # (stable cross-version columns: state,
                        # refresh_action, data_timestamp).
                        if status is not None and status != "SUCCEEDED":
                            # Don't advance the cursor on a FAILED refresh — that
                            # would poison the baseline. Leave prev_state's last-
                            # known-good tuple in place; if status recovers later,
                            # the next SUCCEEDED tuple will differ from the last
                            # good one and the sensor will emit.
                            continue

                        # Past all skip gates — emit AND advance the cursor.
                        # Strict invariant: new_state[dt_name] always equals the
                        # (rows, bytes, data_timestamp) of the materialization we
                        # ACTUALLY reported to Dagster — never a heartbeat or a
                        # failure.
                        new_state[dt_name] = cur_tuple

                        # Already the final, override-resolved AssetKey -- not a bare string.
                        resolved_asset_key = _dt_name_to_asset_key[dt_name]
                        metadata: Dict[str, Any] = {
                            "last_refresh_status": status,
                            "refresh_mode": rd.get("refresh_mode"),
                            "target_lag": rd.get("target_lag"),
                        }
                        if _rows_val is not None:
                            metadata["rows"] = _rows_val
                        if _bytes_val is not None:
                            metadata["bytes"] = _bytes_val
                        if _ts_str is not None:
                            metadata["data_timestamp"] = _ts_str

                        # data_version tag still useful for the UI's
                        # "current version" panel + manual staleness checks
                        # downstream. The cursor dedup above is what prevents
                        # the eager-cascade storm on TARGET_LAG refreshes.
                        _sig = f"{_rows_val}:{_bytes_val}:{_ts_str}"
                        asset_events.append(AssetMaterialization(
                            asset_key=resolved_asset_key,
                            metadata=metadata,
                            tags={"dagster/data_version": _sig},
                        ))
                finally:
                    cursor.close()
                    conn.close()

                return SensorResult(
                    asset_events=asset_events,
                    cursor=json.dumps(new_state),
                )

            sensors_list.append(snowflake_dt_refresh_sensor)

        return Definitions(
            assets=assets_list,
            sensors=sensors_list if sensors_list else None,
            asset_checks=(self._build_procedure_row_count_checks() + self._build_sql_checks()) or None,
        )


class DagsterSnowflakeTranslator:
    """Base translator for Snowflake workspace objects → AssetSpec.

    Follows the shape of `DagsterFivetranTranslator` and `DagsterPowerBITranslator`.
    Subclass this and override `get_asset_spec()` to fully customize how
    Snowflake objects become Dagster assets — an alternative to the runtime
    `translation:` callable on the component.
    """

    def get_asset_spec(self, props: SnowflakeObjectProps) -> AssetSpec:
        """Default AssetSpec for a Snowflake object.

        Key = [<database>, <schema>, <object_name>] (lowercased for consistency
        with the rest of the Dagster catalog). Kind is set to the Snowflake
        object type. Metadata carries the fully-qualified name + database/schema
        for downstream UI + selection.
        """
        return AssetSpec(
            key=AssetKey(
                [
                    props.database.lower(),
                    props.schema.lower(),
                    props.object_name.lower(),
                ]
            ),
            kinds={"snowflake", props.object_kind},
            metadata={
                "snowflake/database": props.database,
                "snowflake/schema": props.schema,
                "snowflake/object_kind": props.object_kind,
                "snowflake/fqn": (
                    f"{props.database}.{props.schema}.{props.object_name}"
                ),
            },
        )


class SnowflakeComponentTranslator(
    create_component_translator_cls(SnowflakeWorkspaceComponent, DagsterSnowflakeTranslator),  # ty: ignore[unsupported-base]
    ComponentTranslator[SnowflakeWorkspaceComponent],
):
    """Bridges `SnowflakeWorkspaceComponent.translation` (runtime callable)
    with the base `DagsterSnowflakeTranslator` (class-level override).

    Mirrors `FivetranComponentTranslator` / `PowerBIComponentTranslator`.
    """

    def __init__(self, component: "SnowflakeWorkspaceComponent"):
        self._component = component

    def get_asset_spec(self, props: SnowflakeObjectProps) -> AssetSpec:
        base_asset_spec = super().get_asset_spec(props)
        if self.component.translation is None:
            return base_asset_spec
        return self.component.translation(base_asset_spec, props)
