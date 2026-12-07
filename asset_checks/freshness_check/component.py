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
from contextlib import nullcontext
from typing import Any, Literal, Optional

import dagster as dg
from pydantic import Field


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
    table_name: str = Field(
        description="Table to check, exactly as it should appear after FROM "
        "(e.g. 'orders' or 'analytics.daily_summary' -- schema-qualify as your "
        "dialect requires).",
    )
    timestamp_column: str = Field(
        description="Column holding each row's own update/event time. A naive "
        "(timezone-less) value is assumed to already be UTC.",
    )
    where_clause: Optional[str] = Field(
        default=None,
        description="Optional SQL boolean expression (no leading WHERE) to scope "
        "which rows count, e.g. \"status = 'success'\".",
    )

    max_lag_minutes: int = Field(
        description="Max allowed age (now - MAX(timestamp_column)) in minutes. "
        "Check fails if exceeded.",
    )

    severity: Literal["ERROR", "WARN"] = Field(default="ERROR")
    blocking: bool = Field(
        default=False,
        description="Default False -- freshness checks usually alert, not block "
        "downstream materializations.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Freshness Check", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = dg.AssetKey.from_user_string(self.asset_key)
        resource_key = self.resource_key
        table_name = self.table_name
        timestamp_column = self.timestamp_column
        where_clause = self.where_clause
        max_lag_minutes = self.max_lag_minutes
        severity = dg.AssetCheckSeverity[self.severity]
        check_name = self.check_name or f"{asset_key.path[-1]}_data_freshness_check"

        sql = f"SELECT MAX({timestamp_column}) FROM {table_name}"
        if where_clause:
            sql += f" WHERE {where_clause}"

        @dg.asset_check(
            asset=asset_key,
            name=check_name,
            blocking=self.blocking,
            required_resource_keys={resource_key},
            description=(
                f"Data freshness check on `{table_name}.{timestamp_column}` "
                f"(max lag {max_lag_minutes}m)."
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
            passed = age_minutes <= max_lag_minutes

            return dg.AssetCheckResult(
                passed=passed,
                severity=severity if not passed else dg.AssetCheckSeverity.WARN,
                metadata={
                    "table_name": dg.MetadataValue.text(table_name),
                    "timestamp_column": dg.MetadataValue.text(timestamp_column),
                    "last_timestamp": dg.MetadataValue.text(last_ts.isoformat()),
                    "age_minutes": dg.MetadataValue.float(round(age_minutes, 2)),
                    "max_lag_minutes": dg.MetadataValue.int(max_lag_minutes),
                },
            )

        return dg.Definitions(asset_checks=[_check])
