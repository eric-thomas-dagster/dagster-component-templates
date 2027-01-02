"""Dataframe To Databricks.

Write a DataFrame to a Databricks Delta Lake table.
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
    MetadataValue,
    Model,
    Resolvable,
    asset,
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


# BEGIN CDC delete-flag coercion (inlined per component; keep copies identical — see tests/test_cdc_delete_semantics.py)
def _is_delete_flag(value) -> bool:
    """True when a delete_column's raw value marks a row for CDC delete. Accepts a real
    bool, a numeric truthy value, or a case-insensitive string marker -- CDC sources vary
    widely in how they encode "this row was deleted" (bool column, 0/1, 'D'/'DELETE', ...)."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() in ("true", "1", "yes", "y", "d", "delete", "deleted")


def _coerce_delete_column(df, delete_column):
    """Returns a copy of df with delete_column coerced to 0/1 ints for the staging
    table's CREATE DDL (this component always types columns via _databricks_type, which
    has no bool-literal special case -- 0/1 ints avoid any TRUE/true literal ambiguity)."""
    df = df.copy()
    df[delete_column] = df[delete_column].apply(_is_delete_flag).astype(int)
    return df
# END CDC delete-flag coercion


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

    import pandas as _pd
    return _pd.Series([_one(v) for v in codes], index=codes.index)


def _databricks_merge_sql(full_table, full_staging, columns, key_columns):
    """Delta MERGE INTO statement moving staged rows into `full_table`, updating matched
    rows by `key_columns` and inserting the rest -- Databricks SQL/Delta's native upsert
    mechanism behind mode='upsert'. Backtick-quoted per Databricks identifier convention;
    `full_table`/`full_staging` are already-qualified catalog.schema.table references, not
    re-quoted here (unlike Snowflake/Redshift's build_merge_sql, which quotes a single
    schema+table pair -- Databricks' 3-part name can't be quoted as one unit)."""
    def q(name):
        return f"`{name}`"

    on_clause = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key_columns)
    non_key_cols = [c for c in columns if c not in key_columns]
    insert_cols = ", ".join(q(c) for c in columns)
    insert_vals = ", ".join(f"s.{q(c)}" for c in columns)
    update_clause = ""
    if non_key_cols:
        set_clause = ", ".join(f"{q(c)} = s.{q(c)}" for c in non_key_cols)
        update_clause = f"WHEN MATCHED THEN UPDATE SET {set_clause} "
    return (
        f"MERGE INTO {full_table} AS t USING {full_staging} AS s ON {on_clause} "
        f"{update_clause}"
        f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
    )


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


class DataframeToDatabricksComponent(Component, Model, Resolvable):
    """Write a DataFrame to a Databricks Delta Lake table."""

    model_config = ConfigDict(populate_by_name=True)
    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    catalog: str = Field(default="main", description="Unity Catalog name")
    schema_name: str = Field(
        alias="schema",
        description="Target schema/database name")
    table: str = Field(description="Target table name")
    host_env_var: str = Field(default="DATABRICKS_HOST", description="Env var containing Databricks workspace URL", json_schema_extra={"ui:widget": "env_var"})
    token_env_var: str = Field(default="DATABRICKS_TOKEN", description="Env var containing Databricks personal access token", json_schema_extra={"ui:widget": "env_var"})
    mode: str = Field(default="overwrite", description="Write mode: 'overwrite', 'append', 'ignore', 'error', or 'upsert' (requires upsert_key_columns)")
    upsert_key_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Key columns identifying a row for mode='upsert' (ADF's SQL sink "
            "writeBehavior='upsert' + upsertSettings.keys). Writes to a staging table "
            "then MERGEs into the target by these keys (Databricks SQL/Delta's native "
            "upsert mechanism); non-key columns are updated on a match and new rows are "
            "inserted. The target table is auto-created on first write."
        ),
    )
    delete_column: Optional[str] = Field(
        default=None,
        description=(
            "Column whose truthy value (True, 1, 'true', 'yes', 'y', 'd', 'delete', "
            "'deleted' -- case-insensitive) marks a row for DELETE by upsert_key_columns, "
            "instead of upsert -- true CDC apply (insert + update + delete), not just "
            "insert+update. Only used with mode='upsert'. A delete-flagged row is removed "
            "from the target if matched, and never inserted if unmatched (e.g. a delete "
            "arriving for a key the target never had, or for a table that doesn't exist "
            "yet -- auto-create then skips it entirely). The column is written into the "
            "target table like any other column (a CDC audit trail), not stripped."
        ),
    )
    strip_delete_column: bool = Field(
        default=False,
        description=(
            "Don't write delete_column (or operation_column) into the target table: the flag only "
            "drives the CDC apply. Default false keeps it as a column of the table (audit trail)."
        ),
    )
    operation_column: Optional[str] = Field(
        default=None,
        description=(
            "Column holding a per-row CDC operation code (e.g. StreamSets sdc.operation.type) for "
            "mode='upsert': delete rows are deleted by upsert_key_columns, update rows update a matching "
            "row only (never inserted), insert and upsert rows are merged (updated on a match, else "
            "inserted). Codes are mapped by operation_codes. Use this OR delete_column."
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
    merge_schema: bool = Field(default=True, description="Schema evolution for append and upsert into an existing table: "
                               "DataFrame columns the table lacks are added (ALTER TABLE ADD COLUMNS). False raises instead. "
                               "Rows are always inserted by column name, so column order doesn't matter.")
    cluster_id: Optional[str] = Field(default=None, description="SQL warehouse or cluster ID (None = auto)")
    drop_timezone: bool = Field(
        default=True,
        description=(
            "Drop tz from tz-aware datetime columns before INSERT. Default True "
            "because the parameterized INSERT path doesn't bind tz cleanly. Set "
            "False if your tables use TIMESTAMP and you've handled tz upstream."
        ),
    )
    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the DataFrame about to be written, in "
            "metadata, so builder UIs can show 'what's being sunk' without "
            "warehouse access."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows in the preview when include_preview_metadata=True. Random "
            "sample if len > 10x preview_rows; else head."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered DatabricksSqlResourceComponent (resources/databricks_sql_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "host_env_var/token_env_var/cluster_id fields -- lets one credential serve this sink and other components "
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
        description="Column used to filter upstream DataFrame to the current date partition key.",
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
        description="Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id').",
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
    def _stringify_operation_codes(cls, data):
        # YAML reads `1: insert` with an int key; operation_codes is keyed by string.
        if isinstance(data, dict) and isinstance(data.get("operation_codes"), dict):
            data = {**data, "operation_codes": {str(k): v for k, v in data["operation_codes"].items()}}
        return data

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_description(cls) -> str:
        return "Write a DataFrame to a Databricks Delta Lake table."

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
        return ComponentFormConfig(label='Dataframe To Databricks', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        catalog = self.catalog
        schema = self.schema_name
        table = self.table
        host_env_var = self.host_env_var
        token_env_var = self.token_env_var
        mode = self.mode
        merge_schema = self.merge_schema
        upsert_key_columns = self.upsert_key_columns
        delete_column = self.delete_column
        strip_delete_column = self.strip_delete_column
        operation_column = self.operation_column
        operation_codes = self.operation_codes
        cluster_id = self.cluster_id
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
        _comp_name = "dataframe_to_databricks"  # component directory name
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

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @asset(retry_policy=_retry_policy, backfill_policy=_backfill_policy_obj, required_resource_keys=({resource_key} if resource_key else None),
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            description=self.description or (DataframeToDatabricksComponent.get_description()),
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> MaterializeResult:
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            # A single_run/multi_run backfill range spans several partition keys:
            # keep rows matching ANY key in the range (one key on a normal run).
            if context.has_partition_key or context.has_partition_key_range:
                import numpy as _np
                _keys = [context.partition_key] if context.has_partition_key else list(context.partition_keys)
                _keep = _np.zeros(len(upstream), dtype=bool)
                for _pk in _keys:
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    _m = _np.ones(len(upstream), dtype=bool)
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        _m &= _in_dates.to_numpy()
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        _m &= (upstream[partition_static_column].astype(str) == _static_key).to_numpy()
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        _m &= (upstream[partition_static_column].astype(str) == str(_pk)).to_numpy()
                    _keep |= _m
                upstream = upstream[_keep]
            if not resource_key:
                try:
                    from databricks import sql as databricks_sql
                except ImportError:
                    raise ImportError(
                        "databricks-sql-connector required: pip install databricks-sql-connector"
                    )

                host = _require_env(host_env_var)
                token = _require_env(token_env_var)
                http_path = f"/sql/1.0/warehouses/{cluster_id or 'auto'}"
            full_table = f"{catalog}.{schema}.{table}"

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
                    context.log.info(f"Stripped tz from columns for Databricks compat: {_tz_cols}")

            # Map pandas dtype → Databricks SQL type for the CREATE DDL. The
            # previous implementation emitted every column as STRING, which
            # silently coerced ints/floats/bools/datetimes to text (worse
            # than the snowflake use_logical_type bug — affects every
            # dtype, not just timestamps). object/category default to
            # STRING which is the right fallback for mixed/string columns.
            def _databricks_type(pd_dtype) -> str:
                dt = str(pd_dtype)
                if dt.startswith("datetime64"):
                    return "TIMESTAMP"
                if dt == "bool":
                    return "BOOLEAN"
                if dt in ("int64", "Int64"):
                    return "BIGINT"
                if dt in ("int32", "Int32"):
                    return "INT"
                if dt in ("int16", "Int16"):
                    return "SMALLINT"
                if dt in ("int8", "Int8"):
                    return "TINYINT"
                if dt in ("float64", "Float64"):
                    return "DOUBLE"
                if dt in ("float32", "Float32"):
                    return "FLOAT"
                return "STRING"

            def _table_exists(cursor) -> bool:
                cursor.execute(
                    f"SELECT COUNT(*) FROM information_schema.tables "
                    f"WHERE table_catalog='{catalog}' AND table_schema='{schema}' AND table_name='{table}'"
                )
                return cursor.fetchone()[0] > 0

            def _evolve_schema(cursor, df) -> List[str]:
                """Columns the DataFrame has and the existing table lacks: added when merge_schema, else an error.
                Databricks column names are case-insensitive, so compare them that way."""
                cursor.execute(
                    f"SELECT column_name FROM information_schema.columns WHERE table_catalog='{catalog}' "
                    f"AND table_schema='{schema}' AND table_name='{table}'"
                )
                have = {str(r[0]).lower() for r in cursor.fetchall()}
                missing = [c for c in df.columns if str(c).lower() not in have]
                if missing and have:
                    if not merge_schema:
                        raise ValueError(f"{full_table} has no column(s) {missing}; set merge_schema: true to add them, "
                                         f"or drop them from the DataFrame.")
                    adds = ", ".join(f"`{c}` {_databricks_type(df[c].dtype)}" for c in missing)
                    cursor.execute(f"ALTER TABLE {full_table} ADD COLUMNS ({adds})")
                    context.log.info(f"merge_schema: added column(s) {missing} to {full_table}")
                return missing if have else []

            def _insert(cursor, target, df) -> int:
                """INSERT by column name, so a table whose columns are in another order (or has extra ones) still lines up."""
                names = ", ".join(f"`{c}`" for c in df.columns)
                n = 0
                for i in range(0, len(df), 1000):
                    batch = df.iloc[i : i + 1000]
                    placeholders = ", ".join(["?" for _ in range(len(batch.columns))])
                    cursor.executemany(f"INSERT INTO {target} ({names}) VALUES ({placeholders})",
                                       [tuple(row) for row in batch.itertuples(index=False)])
                    n += len(batch)
                return n

            if resource_key:
                # Hostname / http_path / token come from the registered DatabricksSqlResource.
                _conn_cm = getattr(context.resources, resource_key).get_connection()
            else:
                _conn_cm = databricks_sql.connect(
                    server_hostname=host,
                    http_path=http_path,
                    access_token=token,
                )
            with _conn_cm as conn:
                with conn.cursor() as cursor:
                    if mode == "upsert":
                        if not upsert_key_columns:
                            raise ValueError("dataframe_to_databricks: mode='upsert' requires upsert_key_columns.")
                        if delete_column and operation_column:
                            raise ValueError("dataframe_to_databricks: set delete_column OR operation_column, not both.")
                        _dcol, _ucol = delete_column, None
                        if delete_column:
                            if delete_column not in upstream.columns:
                                raise ValueError(f"delete_column={delete_column!r} is not a column in the upstream DataFrame.")
                            upstream = _coerce_delete_column(upstream, delete_column)
                        if operation_column:
                            if operation_column not in upstream.columns:
                                raise ValueError(f"operation_column={operation_column!r} is not a column in the upstream DataFrame.")
                            _ops = _row_operations(upstream[operation_column], operation_codes)
                            upstream = upstream.copy()
                            upstream["__dagster_delete"] = (_ops == "delete").astype(int).to_numpy()
                            upstream["__dagster_update"] = (_ops == "update").astype(int).to_numpy()
                            _dcol, _ucol = "__dagster_delete", "__dagster_update"
                        # Columns staged for the CDC apply but never written to the target.
                        _strip = [c for c in ("__dagster_delete", "__dagster_update") if c in upstream.columns]
                        if strip_delete_column:
                            _strip += [c for c in (delete_column, operation_column) if c]
                        stage_table = f"{table}_stage_{context.run.run_id.replace('-', '')[:12]}"
                        full_stage = f"{catalog}.{schema}.{stage_table}"

                        cursor.execute(
                            f"SELECT COUNT(*) FROM information_schema.tables "
                            f"WHERE table_catalog='{catalog}' AND table_schema='{schema}' AND table_name='{table}'"
                        )
                        target_exists = cursor.fetchone()[0] > 0

                        # Auto-create path (target doesn't exist yet): a delete-flagged
                        # row has nothing to delete and must never be inserted -- strip
                        # it before it ever reaches the table that becomes the target
                        # via rename below.
                        stage_df = upstream
                        if not target_exists:
                            if _dcol:
                                stage_df = stage_df[stage_df[_dcol] == 0]
                            if _ucol:  # an update-only row has nothing to update yet
                                stage_df = stage_df[stage_df[_ucol] == 0]
                            stage_df = stage_df[[c for c in stage_df.columns if c not in _strip]]

                        cols = ", ".join(
                            f"`{c}` {_databricks_type(upstream[c].dtype)}"
                            for c in stage_df.columns
                        )
                        cursor.execute(f"CREATE OR REPLACE TABLE {full_stage} ({cols})")
                        _insert(cursor, full_stage, stage_df)

                        if not target_exists:
                            cursor.execute(f"ALTER TABLE {full_stage} RENAME TO {full_table}")
                        else:
                            _evolve_schema(cursor, stage_df[[c for c in stage_df.columns if c != delete_column and c not in _strip]])
                            if _ucol:
                                # Update-only rows whose key isn't in the target: drop them so the merge never inserts them.
                                _on = " AND ".join(f"{full_table}.`{c}` = {full_stage}.`{c}`" for c in upsert_key_columns)
                                cursor.execute(
                                    f"DELETE FROM {full_stage} WHERE `{_ucol}` = 1 AND NOT EXISTS "
                                    f"(SELECT 1 FROM {full_table} WHERE {_on})"
                                )
                            if _dcol:
                                # True CDC apply: delete matched target rows flagged for
                                # delete, then drop those rows from staging so the merge
                                # below never re-inserts them (also covers a delete for a
                                # key the target never had -- simply absent from staging
                                # afterward).
                                on_clause = " AND ".join(
                                    f"{full_table}.`{c}` = {full_stage}.`{c}`" for c in upsert_key_columns
                                )
                                cursor.execute(
                                    f"DELETE FROM {full_table} WHERE EXISTS (SELECT 1 FROM {full_stage} "
                                    f"WHERE {on_clause} AND {full_stage}.`{_dcol}` = 1)"
                                )
                                cursor.execute(f"DELETE FROM {full_stage} WHERE `{_dcol}` = 1")
                            merge_sql = _databricks_merge_sql(
                                full_table, full_stage, [c for c in stage_df.columns if c not in _strip], upsert_key_columns)
                            cursor.execute(merge_sql)
                            cursor.execute(f"DROP TABLE IF EXISTS {full_stage}")
                        total_rows = len(upstream)
                        context.log.info(f"Wrote {total_rows} rows to Databricks table {full_table}")
                        return MaterializeResult(
                            metadata={
                                "row_count": MetadataValue.int(total_rows),
                                "column_count": MetadataValue.int(len(upstream.columns)),
                                "table": MetadataValue.text(full_table),
                                "mode": MetadataValue.text(mode),
                                "dagster/row_count": MetadataValue.int(len(upstream)),
                                **({"preview": MetadataValue.md((upstream.sample(preview_rows) if len(upstream) > preview_rows * 10 else upstream.head(preview_rows)).to_markdown(index=False))} if include_preview and len(upstream) > 0 else {}),
                            }
                        )
                    if mode == "overwrite":
                        cols = ", ".join(
                            f"`{c}` {_databricks_type(upstream[c].dtype)}"
                            for c in upstream.columns
                        )
                        cursor.execute(f"CREATE OR REPLACE TABLE {full_table} ({cols})")
                    elif mode in ("append", "error"):
                        exists = _table_exists(cursor)
                        if exists and mode == "error":
                            raise RuntimeError(
                                f"Table {full_table} already exists and mode='error'"
                            )
                        if not exists:  # first write: create it with the DataFrame's types
                            cols = ", ".join(f"`{c}` {_databricks_type(upstream[c].dtype)}" for c in upstream.columns)
                            cursor.execute(f"CREATE TABLE IF NOT EXISTS {full_table} ({cols})")
                        else:
                            _evolve_schema(cursor, upstream)

                    total_rows = _insert(cursor, full_table, upstream)

            context.log.info(f"Wrote {total_rows} rows to Databricks table {full_table}")
            return MaterializeResult(
                metadata={
                    "row_count": MetadataValue.int(total_rows),
                    "column_count": MetadataValue.int(len(upstream.columns)),
                    "table": MetadataValue.text(full_table),
                    "mode": MetadataValue.text(mode),
                
                    "dagster/row_count": MetadataValue.int(len(upstream)),
                    **({"preview": MetadataValue.md((upstream.sample(preview_rows) if len(upstream) > preview_rows * 10 else upstream.head(preview_rows)).to_markdown(index=False))} if include_preview and len(upstream) > 0 else {}),
                }
            )

        return Definitions(assets=[_asset])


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
