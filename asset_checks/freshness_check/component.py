"""FreshnessCheckComponent — warehouse-agnostic DATA freshness check.

Checks an actual TIMESTAMP COLUMN in the underlying table (`MAX(timestamp_column)`)
against a max-lag threshold, against ANY SQL resource exposing `.get_connection()`
or `.get_engine()` (the same dual-resource convention `resources/*_resource`
components and `ingestion/okta_system_log_ingestion` already use).

This is a DIFFERENT question than "did Dagster run recently" -- it's "is the DATA
itself fresh", which native Dagster `FreshnessPolicy` (`.time_window()`/`.cron()`,
attached via a component's own `freshness_max_lag_minutes`/`freshness_cron` fields,
or generically via any component's `post_processing.attributes.freshness_policy`
YAML block) CANNOT answer -- that native mechanism only tracks the asset's own
last Dagster materialization time, not whether the warehouse table it wrote
actually contains recent rows. A materialization can succeed on-schedule while
writing stale/unchanged data (e.g. an upstream source stopped sending new rows
but the job still "runs" and reports success) -- this check catches exactly that
gap. See the README for the full materialization-freshness-vs-data-freshness
distinction.

This generalizes `bigquery_table_freshness_check`'s query-building/threshold
logic (fetch a raw timestamp, compute age in Python, compare to a threshold --
no dialect-specific date-arithmetic SQL required) to any SQL resource instead of
being BigQuery-specific.
"""

import datetime as dt
import json
import os
from contextlib import nullcontext
from typing import Any, Dict, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator

_DBT_PERIOD_MINUTES = {"minute": 1, "hour": 60, "day": 1440}


def _dbt_threshold_minutes(threshold: Any) -> Optional[int]:
    """dbt's {count: 12, period: hour} -> 720; None / {count: null} -> None."""
    if not isinstance(threshold, dict) or threshold.get("count") in (None, ""):
        return None
    period = str(threshold.get("period") or "hour").lower()
    if period not in _DBT_PERIOD_MINUTES:
        raise ValueError(f"unknown dbt freshness period {period!r} (minute, hour or day)")
    return int(threshold["count"]) * _DBT_PERIOD_MINUTES[period]


def _read_dbt_source_freshness(manifest_path: str, dbt_source: str) -> Dict[str, Any]:
    """From a dbt manifest.json, the freshness settings of source `<source>.<table>`:
    relation_name, loaded_at_field, loaded_at_query, filter, warn_after / error_after in minutes.
    Reads both the top-level keys (dbt <= 1.9) and `config.*` (dbt 1.10+)."""
    if dbt_source.count(".") != 1:
        raise ValueError(f"dbt_source must be '<source>.<table>', got {dbt_source!r}")
    source_name, table = dbt_source.split(".")
    with open(manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    matches = [n for n in (manifest.get("sources") or {}).values()
               if n.get("source_name") == source_name and n.get("name") == table]
    if not matches:
        raise ValueError(f"dbt source {dbt_source!r} not found in {manifest_path}")
    if len(matches) > 1:
        ids = sorted(n.get("unique_id", "?") for n in matches)
        raise ValueError(f"dbt source {dbt_source!r} matches several sources in {manifest_path}: {ids}")
    node = matches[0]
    config = node.get("config") or {}
    freshness = node.get("freshness") or config.get("freshness") or {}
    return {
        "unique_id": node.get("unique_id"),
        "relation_name": node.get("relation_name"),
        "loaded_at_field": node.get("loaded_at_field") or config.get("loaded_at_field"),
        "loaded_at_query": node.get("loaded_at_query") or config.get("loaded_at_query"),
        "filter": freshness.get("filter"),
        "warn_after_minutes": _dbt_threshold_minutes(freshness.get("warn_after")),
        "error_after_minutes": _dbt_threshold_minutes(freshness.get("error_after")),
    }


def _acquire_scalar(resource: Any, resource_key: str, sql: str) -> Any:
    """Run `sql` (expected to return exactly one row, one column) against `resource`
    and return that scalar value (or None if the query returned no rows / NULL).

    Supports the repo's established dual-SQL-resource convention: `.get_connection()`
    (a raw DBAPI connection -- duckdb, psycopg2, etc. -- used as a context manager if
    it supports one, as a bare connection otherwise) or `.get_engine()` (a real
    SQLAlchemy Engine, confirmed across clickhouse/doris/timescaledb/oracle/
    sql_url_resource's own `get_engine()` implementations -- always needs
    `.connect()` + `sqlalchemy.text()`, never a bare string).
    """
    if hasattr(resource, "get_connection"):
        gc = resource.get_connection()
        cm = gc if hasattr(gc, "__enter__") else nullcontext(gc)
        with cm as conn:
            return _fetch_scalar_from_raw_connection(conn, sql)

    if hasattr(resource, "get_engine"):
        from sqlalchemy import text

        engine = resource.get_engine()
        with engine.connect() as conn:
            result = conn.execute(text(sql))
            row = result.fetchone()
            return row[0] if row is not None else None

    raise ValueError(
        f"resource_key {resource_key!r} (resource type {type(resource).__name__}) "
        f"must expose .get_connection() or .get_engine()."
    )


def _fetch_scalar_from_raw_connection(conn: Any, sql: str) -> Any:
    """Handles both shapes a raw DBAPI connection from `.get_connection()` can take:
    duckdb/sqlite3-style connections expose `.execute()` directly (returning a
    cursor-like object with `.fetchone()`); psycopg2/mysql-style connections only
    expose `.cursor()`."""
    if hasattr(conn, "execute"):
        cur = conn.execute(sql)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
    elif hasattr(conn, "cursor"):
        cur = conn.cursor()
        try:
            cur.execute(sql)
            row = cur.fetchone()
        finally:
            cur.close()
    else:
        raise ValueError(
            f"connection object of type {type(conn).__name__} has neither "
            f".execute() nor .cursor() -- can't run the freshness query."
        )
    if row is None:
        return None
    return row[0] if isinstance(row, (list, tuple)) else row


def _coerce_to_utc_datetime(value: Any) -> Optional[dt.datetime]:
    """Normalizes whatever a driver handed back for MAX(timestamp_column) -- a
    native datetime, a bare date, or (sqlite/some drivers) an ISO-ish string --
    into a timezone-aware UTC datetime. A naive value (no tzinfo) is ASSUMED to
    already be UTC -- document this clearly in `timestamp_column`'s own
    description, since a column stored in local time will silently miscompute
    age otherwise."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        value = dt.datetime.fromisoformat(text)
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        value = dt.datetime.combine(value, dt.time.min)
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


class FreshnessCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Asset check that fails if a timestamp column's max value in a warehouse
    table is older than `max_lag_minutes` -- the DATA's own freshness, not just
    "did Dagster materialize recently" (use native `FreshnessPolicy` for that --
    see this component's module docstring and README)."""

    asset_key: str = Field(description="Asset key this check validates.")
    check_name: Optional[str] = Field(
        default=None,
        description="Defaults to '<last asset-key segment>_data_freshness_check'.",
    )

    resource_key: str = Field(
        description="Dagster resource key of a registered SQL resource exposing "
        ".get_connection() or .get_engine() (e.g. duckdb_resource, postgres_resource).",
    )
    table_name: Optional[str] = Field(
        default=None,
        description="Table to check, exactly as it should appear after FROM "
        "(e.g. 'orders' or 'analytics.daily_summary' -- schema-qualify as your "
        "dialect requires). Required unless dbt_source supplies it (the source's relation_name).",
    )
    timestamp_column: Optional[str] = Field(
        default=None,
        description="Column holding each row's own update/event time. A naive "
        "(timezone-less) value is assumed to already be UTC. Required unless dbt_source "
        "supplies it (the source's loaded_at_field or loaded_at_query).",
    )
    where_clause: Optional[str] = Field(
        default=None,
        description="Optional SQL boolean expression (no leading WHERE) to scope "
        "which rows count, e.g. \"status = 'success'\".",
    )

    max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Max allowed age (now - MAX(timestamp_column)) in minutes. "
        "Check fails (with `severity`) if exceeded. Required unless warn_lag_minutes is set "
        "or dbt_source supplies a threshold (error_after).",
    )
    warn_lag_minutes: Optional[int] = Field(
        default=None,
        description="Opt-in lower threshold: an age above this (but not above max_lag_minutes) fails "
        "the check with WARN severity -- dbt's warn_after next to error_after. Default unset: one threshold.",
    )
    dbt_manifest_path: Optional[str] = Field(
        default=None,
        description="Path to a dbt manifest.json (absolute, relative to the working directory, or relative "
        "to this component's folder). Used with dbt_source; read when definitions load.",
    )
    dbt_source: Optional[str] = Field(
        default=None,
        description="A dbt source as '<source>.<table>': its relation_name, loaded_at_field (or "
        "loaded_at_query), freshness filter, warn_after and error_after fill table_name, timestamp_column, "
        "where_clause, warn_lag_minutes and max_lag_minutes. A field set here in YAML wins over the manifest.",
    )

    severity: Literal["ERROR", "WARN"] = Field(default="ERROR")
    blocking: bool = Field(
        default=False,
        description="Default False -- freshness checks usually alert, not block "
        "downstream materializations.",
    )

    @model_validator(mode="after")
    def _validate_sources(self):
        if bool(self.dbt_source) != bool(self.dbt_manifest_path):
            raise ValueError("FreshnessCheckComponent: set dbt_source and dbt_manifest_path together.")
        if not self.dbt_source:
            missing = [f for f in ("table_name", "timestamp_column") if not getattr(self, f)]
            if missing:
                raise ValueError(f"FreshnessCheckComponent: missing {missing} (or set dbt_source + dbt_manifest_path).")
            if self.max_lag_minutes is None and self.warn_lag_minutes is None:
                raise ValueError("FreshnessCheckComponent: set max_lag_minutes (and/or warn_lag_minutes).")
        return self

    def _resolved_settings(self, context) -> Dict[str, Any]:
        """table / timestamp column / filter / thresholds / SQL, filled from the dbt manifest when dbt_source is set."""
        settings: Dict[str, Any] = {
            "table_name": self.table_name, "timestamp_column": self.timestamp_column,
            "where_clause": self.where_clause, "max_lag_minutes": self.max_lag_minutes,
            "warn_lag_minutes": self.warn_lag_minutes, "loaded_at_query": None, "dbt_unique_id": None,
        }
        if self.dbt_source:
            path = self.dbt_manifest_path
            if not os.path.isabs(path) and not os.path.exists(path) and getattr(context, "path", None) is not None:
                path = os.path.join(str(context.path), path)
            src = _read_dbt_source_freshness(path, self.dbt_source)
            settings["dbt_unique_id"] = src["unique_id"]
            settings["table_name"] = self.table_name or src["relation_name"]
            settings["where_clause"] = self.where_clause or src["filter"]
            if self.max_lag_minutes is None and self.warn_lag_minutes is None:
                settings["max_lag_minutes"] = src["error_after_minutes"]
                settings["warn_lag_minutes"] = src["warn_after_minutes"]
            if not self.timestamp_column:
                settings["timestamp_column"] = src["loaded_at_field"]
                if not src["loaded_at_field"]:
                    settings["loaded_at_query"] = src["loaded_at_query"]
            if not settings["timestamp_column"] and not settings["loaded_at_query"]:
                raise ValueError(f"FreshnessCheckComponent: dbt source {self.dbt_source!r} has no loaded_at_field "
                                 "or loaded_at_query; set timestamp_column.")
            if settings["loaded_at_query"] and "{{" in settings["loaded_at_query"]:
                raise ValueError(f"FreshnessCheckComponent: dbt source {self.dbt_source!r}'s loaded_at_query uses Jinja, "
                                 "which this check does not render; set timestamp_column (and where_clause) instead.")
            if not settings["table_name"] and not settings["loaded_at_query"]:
                raise ValueError(f"FreshnessCheckComponent: dbt source {self.dbt_source!r} has no relation_name; set table_name.")
            if settings["max_lag_minutes"] is None and settings["warn_lag_minutes"] is None:
                raise ValueError(f"FreshnessCheckComponent: dbt source {self.dbt_source!r} has no warn_after / error_after; "
                                 "set max_lag_minutes.")
        if settings["loaded_at_query"]:
            settings["sql"] = settings["loaded_at_query"].strip().rstrip(";")
        else:
            settings["sql"] = f"SELECT MAX({settings['timestamp_column']}) FROM {settings['table_name']}"
            if settings["where_clause"]:
                settings["sql"] += f" WHERE {settings['where_clause']}"
        return settings

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Freshness Check", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = dg.AssetKey.from_user_string(self.asset_key)
        resource_key = self.resource_key
        settings = self._resolved_settings(context)
        table_name = settings["table_name"] or "(loaded_at_query)"
        timestamp_column = settings["timestamp_column"] or "loaded_at"
        max_lag_minutes = settings["max_lag_minutes"]
        warn_lag_minutes = settings["warn_lag_minutes"]
        dbt_unique_id = settings["dbt_unique_id"]
        severity = dg.AssetCheckSeverity[self.severity]
        check_name = self.check_name or f"{asset_key.path[-1]}_data_freshness_check"
        sql = settings["sql"]
        thresholds = " / ".join(
            t for t in (f"warn {warn_lag_minutes}m" if warn_lag_minutes is not None else "",
                        f"max lag {max_lag_minutes}m" if max_lag_minutes is not None else "") if t)

        @dg.asset_check(
            asset=asset_key,
            name=check_name,
            blocking=self.blocking,
            required_resource_keys={resource_key},
            description=(
                f"Data freshness check on `{table_name}.{timestamp_column}` "
                f"({thresholds})."
            ),
        )
        def _check(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
            resource = getattr(context.resources, resource_key)

            try:
                raw_value = _acquire_scalar(resource, resource_key, sql)
            except Exception as e:
                return dg.AssetCheckResult(
                    passed=False,
                    severity=severity,
                    metadata={
                        "error": dg.MetadataValue.text(f"freshness query failed: {e}"),
                        "sql": dg.MetadataValue.text(sql),
                    },
                )

            last_ts = _coerce_to_utc_datetime(raw_value)
            if last_ts is None:
                return dg.AssetCheckResult(
                    passed=False,
                    severity=severity,
                    metadata={
                        "error": dg.MetadataValue.text(
                            f"MAX({timestamp_column}) returned NULL/no rows -- "
                            f"table empty, filtered to nothing, or all-NULL column."
                        ),
                        "table_name": dg.MetadataValue.text(table_name),
                        "sql": dg.MetadataValue.text(sql),
                    },
                )

            now = dt.datetime.now(dt.timezone.utc)
            age_minutes = (now - last_ts).total_seconds() / 60.0
            if max_lag_minutes is not None and age_minutes > max_lag_minutes:
                passed, result_severity = False, severity
            elif warn_lag_minutes is not None and age_minutes > warn_lag_minutes:
                passed, result_severity = False, dg.AssetCheckSeverity.WARN
            else:
                passed, result_severity = True, dg.AssetCheckSeverity.WARN

            metadata = {
                "table_name": dg.MetadataValue.text(table_name),
                "timestamp_column": dg.MetadataValue.text(timestamp_column),
                "last_timestamp": dg.MetadataValue.text(last_ts.isoformat()),
                "age_minutes": dg.MetadataValue.float(round(age_minutes, 2)),
            }
            if max_lag_minutes is not None:
                metadata["max_lag_minutes"] = dg.MetadataValue.int(max_lag_minutes)
            if warn_lag_minutes is not None:
                metadata["warn_lag_minutes"] = dg.MetadataValue.int(warn_lag_minutes)
            if dbt_unique_id:
                metadata["dbt_source"] = dg.MetadataValue.text(dbt_unique_id)
            return dg.AssetCheckResult(passed=passed, severity=result_severity, metadata=metadata)

        return dg.Definitions(asset_checks=[_check])
