"""DataframeToTable Component.

Write a DataFrame to a database table. Terminal sink component that receives a DataFrame
via Dagster's ins mechanism and persists it to a relational database.
"""
import os
from typing import Any, Dict, List, Optional, Union
from typing import Literal

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    Model,
    Resolvable,
    asset,
    MetadataValue,
)
from pydantic import ConfigDict, Field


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



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



# BEGIN table-write options (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _table_write_options(engine, df, rows=1000):
    """How DataFrame.to_sql should write `df` to this database.

    Every value of a multi-row INSERT is a parameter, and databases take a limited number (SQL Server 2,100, and 1,000
    rows; SQLite and Postgres 32,766). On SQL Server pandas makes VARCHAR columns, which turn letters the server's code
    page lacks into '?', so text goes into NVARCHAR columns. ClickHouse makes no table without a table engine, and its
    columns take no empty values unless told to: a table that isn't there yet becomes a MergeTree of nullable columns."""
    mssql = engine.dialect.name == "mssql"
    if engine.dialect.name.startswith("clickhouse"):
        from sqlalchemy import DDL, event

        kinds = {"big_integer": "Int64", "integer": "Int32", "small_integer": "Int16", "float": "Float64", "boolean": "Bool",
                 "date": "Date32", "datetime": "DateTime64(6)", "TIMESTAMP": "DateTime64(6)"}

        def _clickhouse_table(conn, clause, many, one, *_):
            if getattr(clause, "__visit_name__", "") == "create_table" and getattr(clause.element, "engine", None) is None:
                names = conn.dialect.identifier_preparer
                columns = ", ".join(f"{names.quote_identifier(c.name)} Nullable({kinds.get(c.type.__visit_name__, 'String')})" for c in clause.element.columns)
                clause = DDL(f"CREATE TABLE {names.format_table(clause.element)} ({columns}) ENGINE = MergeTree ORDER BY tuple()".replace("%", "%%"))
            return clause, many, one

        event.listen(engine, "before_execute", _clickhouse_table, retval=True)
    rows = min(rows or 1000, 1000) if mssql else rows or 1000
    options = {"method": "multi", "chunksize": max(1, min(rows, (2000 if mssql else 30000) // max(1, len(df.columns))))}
    if mssql:
        from urllib.parse import unquote

        from sqlalchemy import NVARCHAR, VARCHAR
        from sqlalchemy.dialects.mssql import DATETIME2

        server = unquote(str(getattr(getattr(engine, "engine", engine), "url", ""))).lower()
        fabric = "datawarehouse.fabric.microsoft.com" in server or "datawarehouse.pbidedicated.windows.net" in server
        synapse = "sql.azuresynapse.net" in server
        text = [c for i, c in enumerate(df.columns) if df.iloc[:, i].map(lambda v: isinstance(v, str)).any()]
        # A Fabric warehouse has no NVARCHAR and no DATETIME; its VARCHAR holds every letter.
        options["dtype"] = {c: VARCHAR(None) if fabric else NVARCHAR(4000 if synapse else None) for c in text}
        if fabric:
            options["dtype"].update({c: DATETIME2(6) for i, c in enumerate(df.columns) if str(df.dtypes.iloc[i]).startswith("datetime64")})
        if synapse:  # takes one row per INSERT
            options["method"] = None
    return options
# END table-write options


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


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class DataframeToTableComponent(Component, Model, Resolvable):
    """Write a DataFrame to a database table (terminal sink)."""

    model_config = ConfigDict(populate_by_name=True)
    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    table: str = Field(
        description="Destination database table name",
    )
    database_url: Optional[str] = Field(
        default=None,
        description="SQLAlchemy database URL (e.g. 'postgres://user:pass@host/db'). "
                    "Set this OR database_url_env_var.",
    )
    database_url_env_var: Optional[str] = Field(
        default="DATABASE_URL",
        description="Env var containing the SQLAlchemy database URL. "
                    "Defaults to DATABASE_URL. Set this OR database_url.",
                    json_schema_extra={"ui:widget": "env_var"},
    )
    if_exists: str = Field(
        default="replace",
        description=(
            "Behavior if the table already exists: 'replace' (drop + recreate the WHOLE table "
            "every run -- wipes out every other partition's rows too), 'append' (add rows -- "
            "a rerun of the same partition duplicates it), 'fail', or 'replace_partition' "
            "(partitioned pipelines: deletes just the rows matching this run's partition key, "
            "then inserts, in one transaction -- requires partition_date_column or "
            "partition_static_column set to a column present in the upstream DataFrame)."
        ),
    )
    operation: Literal["insert", "update", "delete", "upsert"] = Field(
        default="insert",
        description=(
            "Row operation. 'insert' (default) writes rows per if_exists, as always. 'update' "
            "updates the existing row matching key_columns (rows with no match are skipped), "
            "'delete' deletes the row(s) matching key_columns, 'upsert' updates the matching row "
            "or inserts it when there is none. update/delete/upsert need key_columns, run in one "
            "transaction, and ignore if_exists (the table is created on the first upsert)."
        ),
    )
    key_columns: Optional[Union[List[str], Literal["auto"]]] = Field(
        default=None,
        description=(
            "Columns identifying a row for operation update/delete/upsert (e.g. [id]). "
            "Non-key DataFrame columns are the ones updated. 'auto' reflects the destination "
            "table's primary key at run time (as a StreamSets JDBC Producer does); the table must "
            "exist and have one."
        ),
    )
    operation_column: Optional[str] = Field(
        default=None,
        description=(
            "Column holding a per-row CDC operation code (e.g. StreamSets sdc.operation.type): "
            "insert rows are inserted, delete rows are deleted by key_columns, update rows update a "
            "matching row only (never inserted), upsert rows update a match or are inserted. Overrides "
            "operation row by row; needs key_columns. Codes are mapped by operation_codes. Use this OR "
            "delete_column."
        ),
    )
    operation_codes: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Code -> operation (insert, delete, update, upsert) for operation_column, merged over the "
            "defaults 1=insert, 2=delete, 3=update, 4=upsert (StreamSets sdc.operation.type), plus the "
            "names themselves and I/D/U (case-insensitive). An unmapped code fails the run."
        ),
    )
    delete_column: Optional[str] = Field(
        default=None,
        description=(
            "Column whose truthy value (True, 1, 'true', 'yes', 'y', 'd', 'delete', 'deleted' -- "
            "case-insensitive) marks a row for DELETE by key_columns; other rows are upserted. Needs "
            "key_columns. Use this OR operation_column."
        ),
    )
    strip_delete_column: bool = Field(
        default=False,
        description=(
            "Don't write delete_column (or operation_column) into the target table: the flag only "
            "drives the CDC apply. Default false keeps it as a column of the table."
        ),
    )
    schema_name: Optional[str] = Field(
        alias="schema",
        default=None, description="Database schema")
    drop_timezone: bool = Field(
        default=True,
        description=(
            "Drop tz from tz-aware datetime columns before INSERT. Default True "
            "because SQLite has no native tz, MySQL silently truncates, and even "
            "Postgres-bound users often want a normalized UTC. Set False to keep "
            "tz info (works on Postgres TIMESTAMPTZ via SQLAlchemy)."
        ),
    )
    chunksize: Optional[int] = Field(
        default=None, description="Rows per batch when writing to the database"
    )
    match_table_columns: bool = Field(
        default=False,
        description=(
            "Auto-detect the destination table's REAL columns via SQLAlchemy reflection "
            "(sqlalchemy.inspect(engine).get_columns) and write only the DataFrame "
            "columns that already exist there, dropping the rest -- matching how a "
            "StreamSets JDBC Producer (and most Copy-activity-style destinations) "
            "silently drops an unmatched field instead of failing the write. Off by "
            "default: today's behavior (every DataFrame column is written; an extra "
            "column with no matching destination column fails) is unchanged unless this "
            "is set. Only takes effect when the table already exists -- a brand-new "
            "table (if_exists='replace', or the first run of 'append'/'replace_partition') "
            "has no columns yet to match against, so every DataFrame column is written, "
            "same as always."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Log the target table and what would be written (row count, columns, operation / if_exists) and write nothing -- no resource is looked up, no SQLAlchemy engine is created, no connection is opened, and database_url / database_url_env_var are never read (so the env var need not be set). Output metadata includes dry_run: true."
        ),
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SQL resource component exposing get_engine() or a SQLAlchemy-URL connection_string (e.g. PostgresResourceComponent, MssqlResourceComponent, ClickHouseResourceComponent). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "database_url/database_url_env_var -- lets one credential serve this sink and other components "
            "without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned",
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
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column used to filter upstream DataFrame to the current date partition key. With "
            "if_exists='replace_partition', this is also the column deleted by before insert."
        ),
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'.",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column used to filter upstream DataFrame to the current static partition dimension "
            "(e.g. 'customer_id'). With if_exists='replace_partition', this is also the column "
            "deleted by before insert."
        ),
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in ONE run: the upstream frame "
            "(loaded once, spanning the whole range) is filtered to every partition "
            "key in the range via partition_date_column/partition_static_column and "
            "written together. 'multi_run' launches one run per partition (optionally "
            "capped via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. Requires a partition-range-aware IO manager "
            "for the upstream asset (e.g. a DB-table IO manager with partition_expr "
            "set) -- a generic filesystem IO manager cannot persist/load a single_run "
            "output spanning multiple partitions and raises a clear error at "
            "materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).",
    )


    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="before")
    @classmethod
    def _stringify_operation_codes(cls, data):
        # YAML reads `1: insert` with an int key; operation_codes is keyed by string.
        if isinstance(data, dict) and isinstance(data.get("operation_codes"), dict):
            data = {**data, "operation_codes": {str(k): v for k, v in data["operation_codes"].items()}}
        return data

    @model_validator(mode="after")
    def _check_operation_keys(self):
        if self.delete_column and self.operation_column:
            raise ValueError("dataframe_to_table: set delete_column OR operation_column, not both.")
        if not self.key_columns:
            if self.operation != "insert":
                raise ValueError(f"dataframe_to_table: operation={self.operation!r} requires key_columns (e.g. [id] or auto).")
            if self.operation_column or self.delete_column:
                raise ValueError("dataframe_to_table: operation_column / delete_column require key_columns (e.g. [id] or auto).")
        return self

    @classmethod
    def get_description(cls) -> str:
        return "Write a DataFrame to a database table (terminal sink)."

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

    )

    retry_policy_delay_seconds: Optional[int] = Field(

        default=None,

        description="Seconds between retries (default 1).",

    )

    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe To Table', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        table_name = self.table
        database_url = self.database_url
        database_url_env_var = self.database_url_env_var
        if_exists = self.if_exists
        schema = self.schema_name
        chunksize = self.chunksize
        match_table_columns = self.match_table_columns
        operation = self.operation
        key_columns = self.key_columns if self.key_columns == "auto" else list(self.key_columns or [])
        operation_column = self.operation_column
        operation_codes = self.operation_codes
        delete_column = self.delete_column
        strip_delete_column = self.strip_delete_column
        drop_timezone = self.drop_timezone
        group_name = self.group_name

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_type = self.partition_type
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        # Infer kinds from component name if not explicitly set
        _comp_name = "dataframe_to_table"  # component directory name
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "s3": "s3", "adls": "azure", "azure": "azure", "gcs": "gcp",
            "google": "gcp", "databricks": "databricks", "dbt": "dbt",
            "kafka": "kafka", "mongodb": "mongodb", "redis": "redis",
            "neo4j": "neo4j", "elasticsearch": "elasticsearch", "pinecone": "pinecone",
            "chromadb": "chromadb", "pgvector": "postgres",
        }
        _inferred_kinds = self.kinds or []
        if not _inferred_kinds:
            _comp_lower = asset_name.lower()
            for keyword, kind in _kind_map.items():
                if keyword in _comp_lower:
                    _inferred_kinds.append(kind)
            if not _inferred_kinds:
                _inferred_kinds = ["python"]

        # Build combined tags: user tags + kind tags
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        # Build freshness policy
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []
        column_lineage = self.column_lineage if hasattr(self, 'column_lineage') else None


        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).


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



        resource_key = self.resource_key
        dry_run = self.dry_run

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @asset(retry_policy=_retry_policy, backfill_policy=_backfill_policy_obj, required_resource_keys=({resource_key} if resource_key and not dry_run else None),
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            description=self.description or (DataframeToTableComponent.get_description()),
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(
            context: AssetExecutionContext, upstream: Any
        ) -> MaterializeResult:
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            # A single_run/multi_run backfill range spans several partition keys:
            # keep rows matching ANY key in the range (one key on a normal run).
            # [{"date": <key>} | {"static": <key>} | {"date": ..., "static": ...}, ...] -- one dict
            # per partition key in the (possibly multi-key backfill) range, used by
            # if_exists='replace_partition' below to delete exactly the rows this run is about
            # to replace. Populated alongside the SAME filtering logic so the two can never
            # disagree on which column/value identifies "this partition".
            _partition_match_keys: List[Dict[str, str]] = []
            if context.has_partition_key or context.has_partition_key_range:
                import numpy as _np
                _keys = [context.partition_key] if context.has_partition_key else list(context.partition_keys)
                _keep = _np.zeros(len(upstream), dtype=bool)
                for _pk in _keys:
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    _m = _np.ones(len(upstream), dtype=bool)
                    _match: Dict[str, str] = {}
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        _m &= _in_dates.to_numpy()
                        _match["date"] = _date_key
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        _m &= (upstream[partition_static_column].astype(str) == _static_key).to_numpy()
                        _match["static"] = _static_key
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        _m &= (upstream[partition_static_column].astype(str) == str(_pk)).to_numpy()
                        _match["static"] = str(_pk)
                    _keep |= _m
                    if _match:
                        _partition_match_keys.append(_match)
                upstream = upstream[_keep]
            if dry_run:
                _target = f"{schema}.{table_name}" if schema else table_name
                _mode = operation if not (operation_column or delete_column) else f"per_row ({operation_column or delete_column})"
                context.log.info(
                    f"[dry_run] would write {len(upstream)} rows to {_target} "
                    f"(operation={_mode}, if_exists={if_exists}); columns: {list(map(str, upstream.columns))}"
                )
                return MaterializeResult(metadata={
                    "dry_run": MetadataValue.bool(True),
                    "target_table": MetadataValue.text(_target),
                    "row_count": len(upstream),
                    "dagster/row_count": MetadataValue.int(len(upstream)),
                })
            if len(upstream) == 0 and (operation != "insert" or operation_column or delete_column):
                # update/delete/upsert (or per-row CDC) on no rows is a no-op. An empty upstream
                # often has none of the key/flag columns either, which used to raise here.
                _mode = operation if not (operation_column or delete_column) else "per_row"
                context.log.info(f"operation={_mode}: upstream DataFrame is empty; nothing to write to {table_name}.")
                return MaterializeResult(metadata={
                    "row_count": 0,
                    "dagster/row_count": MetadataValue.int(0),
                    "operation": _mode,
                    "rows_updated": 0, "rows_inserted": 0, "rows_deleted": 0,
                })
            try:
                import sqlalchemy
            except ImportError:
                raise ImportError("sqlalchemy required: pip install sqlalchemy")

            if resource_key:
                # Engine comes from the registered SQL resource: .get_engine() when it has
                # one, else its SQLAlchemy-URL .connection_string.
                _res = getattr(context.resources, resource_key)
                if hasattr(_res, "get_engine"):
                    engine = _res.get_engine()
                elif isinstance(getattr(_res, "connection_string", None), str) and "://" in _res.connection_string:
                    engine = sqlalchemy.create_engine(_res.connection_string)
                else:
                    raise ValueError(
                        f"resource_key={resource_key!r} resolved to {type(_res).__name__}, which exposes neither "
                        ".get_engine() nor a SQLAlchemy-URL .connection_string; dataframe_to_table needs a SQLAlchemy engine."
                    )
            else:
                if database_url:
                    resolved_url = database_url
                elif database_url_env_var and database_url_env_var in os.environ:
                    resolved_url = _require_env(database_url_env_var)
                else:
                    raise EnvironmentError(
                        f"Set either 'database_url' or env var '{database_url_env_var}'"
                    )
                engine = sqlalchemy.create_engine(resolved_url)

            # Oracle's FLOAT type requires explicit binary_precision; SQLAlchemy
            # refuses to auto-create FLOAT columns against an Oracle dialect.
            # Map pandas float columns to Oracle NUMBER explicitly.
            _to_sql_dtype = None
            if engine.dialect.name == "oracle":
                from sqlalchemy.types import Numeric
                _to_sql_dtype = {
                    c: Numeric(precision=38, scale=10)
                    for c in upstream.columns
                    if str(upstream[c].dtype).startswith("float")
                }

            elif engine.dialect.name == "mssql" or engine.dialect.name.startswith("clickhouse"):
                _to_sql_dtype = _table_write_options(engine, upstream).get("dtype")

            # Strip tz from datetime columns when target backend doesn't support it.
            if drop_timezone:
                _tz_cols = [
                    c for c in upstream.columns
                    if hasattr(upstream[c], "dt") and getattr(upstream[c].dt, "tz", None) is not None
                ]
                if _tz_cols:
                    upstream = upstream.copy()
                    for _c in _tz_cols:
                        upstream[_c] = upstream[_c].dt.tz_convert("UTC").dt.tz_localize(None)
                    context.log.info(f"Stripped tz from columns for SQL compat: {_tz_cols}")

            # Per-row CDC operations are read before match_table_columns can drop the code column.
            _row_ops = None
            if operation_column or delete_column:
                _flag_col = operation_column or delete_column
                if _flag_col not in upstream.columns:
                    raise ValueError(f"dataframe_to_table: {_flag_col!r} is not a column in the upstream DataFrame.")
                if operation_column:
                    _row_ops = _row_operations(upstream[operation_column], operation_codes)
                else:
                    _row_ops = pd.Series(["delete" if _is_delete_flag(v) else "upsert" for v in upstream[delete_column]],
                                         index=upstream.index)
                if strip_delete_column:
                    upstream = upstream.drop(columns=[_flag_col])

            if match_table_columns:
                _inspector = sqlalchemy.inspect(engine)
                if _inspector.has_table(table_name, schema=schema):
                    _real_cols = {c["name"] for c in _inspector.get_columns(table_name, schema=schema)}
                    _matched = [c for c in upstream.columns if c in _real_cols]
                    _dropped = [c for c in upstream.columns if c not in _real_cols]
                    if _dropped:
                        context.log.info(
                            f"match_table_columns: dropping DataFrame column(s) not present in "
                            f"{table_name}: {_dropped}"
                        )
                    upstream = upstream[_matched]
                else:
                    context.log.info(
                        f"match_table_columns: {table_name} doesn't exist yet -- writing every "
                        "DataFrame column (nothing to match against)."
                    )

            row_count = len(upstream)

            context.log.info(
                f"Writing {row_count} rows to {table_name} (if_exists={if_exists})"
            )

            _to_sql_kwargs: Dict[str, Any] = {
                "if_exists": if_exists,
                "index": False,
                "schema": schema,
                "chunksize": chunksize,
            }
            if _to_sql_dtype:
                _to_sql_kwargs["dtype"] = _to_sql_dtype

            if operation != "insert" or _row_ops is not None:
                _counts = _apply_row_operation(engine, upstream, table_name, schema, operation, key_columns,
                                               _to_sql_kwargs, row_ops=_row_ops, log=context.log)
                context.log.info(f"operation={operation if _row_ops is None else operation_column or delete_column} on {table_name}: {_counts}")
                return MaterializeResult(metadata={
                    "row_count": row_count,
                    "dagster/row_count": MetadataValue.int(row_count),
                    "operation": operation if _row_ops is None else "per_row",
                    **{f"rows_{k}": v for k, v in _counts.items()},
                })

            if if_exists == "replace_partition":
                # Delete exactly the rows this run is about to replace, then insert the new
                # ones, in ONE transaction -- a daily pipeline's own "replace just today" need:
                # `replace` would wipe every other day, `append` would duplicate a rerun day.
                if not _partition_match_keys:
                    raise ValueError(
                        "dataframe_to_table: if_exists='replace_partition' requires this asset "
                        "to be partitioned AND partition_date_column or partition_static_column "
                        "set to a column present in the upstream DataFrame -- that's the column "
                        "this deletes by, to find the prior rows this run replaces."
                    )
                quote = engine.dialect.identifier_preparer.quote
                qualified_table = f"{quote(schema)}.{quote(table_name)}" if schema else quote(table_name)
                table_exists = sqlalchemy.inspect(engine).has_table(table_name, schema=schema)
                with engine.begin() as conn:
                    if table_exists:
                        for _match in _partition_match_keys:
                            _conditions = []
                            _params: Dict[str, Any] = {}
                            if "date" in _match:
                                # Half-open range, not equality: the column may carry a time
                                # component (e.g. "2024-01-02 08:00:00") even though the
                                # partition key is just the date -- an exact string match against
                                # _match["date"] (the bare date) would never hit those rows.
                                import datetime as _dt
                                _start = _dt.datetime.strptime(_match["date"], "%Y-%m-%d").date()
                                _end = _start + _dt.timedelta(days=1)
                                _col = quote(str(partition_date_column))
                                _conditions.append(f"{_col} >= :date_start AND {_col} < :date_end")
                                _params["date_start"] = _start.isoformat()
                                _params["date_end"] = _end.isoformat()
                            if "static" in _match:
                                _conditions.append(f"{quote(str(partition_static_column))} = :static_val")
                                _params["static_val"] = _match["static"]
                            conn.execute(
                                sqlalchemy.text(f"DELETE FROM {qualified_table} WHERE " + " AND ".join(_conditions)),
                                _params,
                            )
                    _insert_kwargs = dict(_to_sql_kwargs)
                    _insert_kwargs["if_exists"] = "append"  # table is already there (or to_sql creates it) -- never replace here
                    upstream.to_sql(table_name, conn, **_insert_kwargs)
            else:
                upstream.to_sql(table_name, engine, **_to_sql_kwargs)

            context.log.info(f"Successfully wrote {row_count} rows to {table_name}")
            return MaterializeResult(metadata={
                "row_count": row_count,
                "dagster/row_count": MetadataValue.int(len(upstream)),
            })

        return Definitions(assets=[_asset])


# Truthy delete-flag values (same set as the other sinks' delete_column).
def _is_delete_flag(value) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return bool(value) and value == value  # NaN is not a delete
    return str(value).strip().lower() in ("true", "1", "yes", "y", "d", "delete", "deleted")


_DEFAULT_OPERATION_CODES = {
    "1": "insert", "2": "delete", "3": "update", "4": "upsert",
    "insert": "insert", "delete": "delete", "update": "update", "upsert": "upsert",
    "i": "insert", "d": "delete", "u": "update",
}


def _row_operations(codes, operation_codes=None):
    """Map a column of CDC operation codes (StreamSets sdc.operation.type 1..4, names, I/D/U) to
    'insert' | 'delete' | 'update' | 'upsert'. operation_codes is merged over the defaults;
    an unmapped code raises ValueError."""
    mapping = dict(_DEFAULT_OPERATION_CODES)
    for k, v in (operation_codes or {}).items():
        op = str(v).strip().lower()
        if op not in ("insert", "delete", "update", "upsert"):
            raise ValueError(f"operation_codes: {k!r} maps to {v!r}; use insert, delete, update or upsert.")
        mapping[str(k).strip().lower()] = op

    def _one(value):
        if isinstance(value, float) and value.is_integer():
            value = int(value)
        key = str(value).strip().lower()
        if key not in mapping:
            raise ValueError(f"operation_column: no operation for code {value!r}; add it to operation_codes "
                             f"(known: {sorted(mapping)}).")
        return mapping[key]

    return pd.Series([_one(v) for v in codes], index=codes.index)


def _resolve_key_columns(conn, table_name, schema, key_columns):
    """key_columns as given, or (key_columns='auto') the table's reflected primary key."""
    import sqlalchemy

    if key_columns != "auto":
        return list(key_columns)
    pk = sqlalchemy.inspect(conn).get_pk_constraint(table_name, schema=schema) or {}
    cols = list(pk.get("constrained_columns") or [])
    if not cols:
        raise ValueError(
            f"dataframe_to_table: key_columns='auto' but {table_name} has no primary key; "
            "list the key columns instead (e.g. key_columns: [id])."
        )
    return cols


def _apply_row_operation(engine, df, table_name, schema, operation, key_columns, to_sql_kwargs,
                         row_ops=None, log=None):
    """UPDATE / DELETE / UPSERT / INSERT each DataFrame row by key_columns, in one transaction.

    The operation is `operation` for every row, or the row's entry in row_ops (a Series of
    'insert' | 'delete' | 'update' | 'upsert' aligned with df) when given. key_columns may be
    'auto' (the table's primary key). Portable across SQLAlchemy dialects (no MERGE / ON
    CONFLICT): upsert runs an UPDATE and INSERTs the row when it matched nothing.
    Returns {"updated": n, "inserted": n, "deleted": n}."""
    import sqlalchemy

    counts = {"updated": 0, "inserted": 0, "deleted": 0}
    ops = list(row_ops) if row_ops is not None else [operation] * len(df)
    records = df.astype(object).where(pd.notna(df), None).to_dict(orient="records")
    with engine.begin() as conn:
        if not sqlalchemy.inspect(conn).has_table(table_name, schema=schema):
            if key_columns == "auto":
                raise ValueError(
                    f"dataframe_to_table: key_columns='auto' needs {table_name} to exist with a primary key; "
                    "create it first or list the key columns."
                )
            # Nothing to update or delete yet: insert/upsert rows create the table.
            keep = [i for i, op in enumerate(ops) if op in ("insert", "upsert")]
            if not keep:
                return counts
            create_kwargs = dict(to_sql_kwargs)
            create_kwargs["if_exists"] = "append"
            df.head(0).to_sql(table_name, conn, **create_kwargs)
            records = [records[i] for i in keep]
            ops = [ops[i] for i in keep]
        keys = _resolve_key_columns(conn, table_name, schema, key_columns)
        if log is not None and key_columns == "auto":
            log.info(f"key_columns=auto: using primary key {keys} of {table_name}")
        missing = [k for k in keys if k not in df.columns]
        if missing:
            raise ValueError(f"dataframe_to_table: key_columns {missing} are not columns of the upstream DataFrame.")
        table = sqlalchemy.Table(table_name, sqlalchemy.MetaData(), autoload_with=conn, schema=schema)
        value_cols = [c for c in df.columns if c not in keys]
        # ClickHouse doesn't say how many rows a statement changed and takes an UPDATE only on tables made for it: count
        # first, then change them with ALTER TABLE and wait until that is done.
        clickhouse = engine.dialect.name.startswith("clickhouse")
        for rec, op in zip(records, ops):
            if op == "insert":
                conn.execute(table.insert().values(rec))
                counts["inserted"] += 1
                continue
            where = sqlalchemy.and_(*[table.c[k] == rec[k] for k in keys])
            found = (conn.execute(sqlalchemy.select(sqlalchemy.func.count()).select_from(table).where(where)).scalar() or 0) if clickhouse else None
            if op == "delete":
                done = conn.execute(table.delete().where(where)).rowcount if found != 0 else 0
                counts["deleted"] += (done if found is None else found) or 0
                continue
            n = 0
            if clickhouse:
                n = found
                if n and value_cols:
                    names = conn.dialect.identifier_preparer
                    sets = ", ".join(f"{names.quote_identifier(c)} = :v{i}" for i, c in enumerate(value_cols))
                    match = " AND ".join(f"{names.quote_identifier(k)} = :k{i}" for i, k in enumerate(keys))
                    conn.execute(
                        sqlalchemy.text(f"ALTER TABLE {names.format_table(table)} UPDATE {sets} WHERE {match} SETTINGS mutations_sync = 2"),
                        {**{f"v{i}": rec[c] for i, c in enumerate(value_cols)}, **{f"k{i}": rec[k] for i, k in enumerate(keys)}})
            elif value_cols:
                n = conn.execute(table.update().where(where).values({c: rec[c] for c in value_cols})).rowcount or 0
            else:  # key-only frame: "updated" means "exists"
                n = conn.execute(sqlalchemy.select(sqlalchemy.func.count()).select_from(table).where(where)).scalar() or 0
            if n:
                counts["updated"] += n
            elif op == "upsert":
                conn.execute(table.insert().values(rec))
                counts["inserted"] += 1
    return counts


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper
