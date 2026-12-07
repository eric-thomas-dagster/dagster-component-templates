"""FreshnessCheckComponent: real freshness math against a real DuckDB table
(the `.get_connection()` path) and a real SQLite table reached through a
SQLAlchemy engine (the `.get_engine()` path) -- no mocked SQL results. The only
thing faked is which clock moment counts as "now": each test inserts a row with
an explicit `updated_at` timestamp, computed relative to the real wall clock
at test time, and asserts the check's real age-math against a real
`max_lag_minutes` threshold.
"""
import datetime as dt

import dagster as dg
import pytest
from dagster_duckdb import DuckDBResource

from .conftest import load_component_module

mod = load_component_module()
FreshnessCheckComponent = mod.FreshnessCheckComponent


def _materialize(comp, resource_key, resource):
    @dg.asset(key=dg.AssetKey.from_user_string(comp.asset_key))
    def upstream():
        return 1

    defs = comp.build_defs(None)
    return dg.materialize(
        [upstream, *(defs.asset_checks or [])],
        resources={resource_key: resource},
        raise_on_error=False,
    )


# ── DuckDB / .get_connection() path ─────────────────────────────────────────


def _make_duckdb(tmp_path, rows):
    """rows: list of (id, updated_at: datetime, status: str)."""
    db_path = tmp_path / "wh.duckdb"
    resource = DuckDBResource(database=str(db_path))
    with resource.get_connection() as conn:
        conn.execute("CREATE TABLE orders (id INTEGER, updated_at TIMESTAMP, status VARCHAR)")
        for row_id, updated_at, status in rows:
            conn.execute(
                "INSERT INTO orders VALUES (?, ?, ?)", [row_id, updated_at, status]
            )
    return resource


def test_fresh_data_passes_via_get_connection(tmp_path):
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    resource = _make_duckdb(tmp_path, [(1, now - dt.timedelta(minutes=5), "success")])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "duckdb_resource", resource)
    assert result.success is True
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed is True
    md = evals[0].metadata
    assert md["age_minutes"].value < 60
    assert md["max_lag_minutes"].value == 60


def test_stale_data_fails_via_get_connection(tmp_path):
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    resource = _make_duckdb(tmp_path, [(1, now - dt.timedelta(hours=5), "success")])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "duckdb_resource", resource)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed is False
    assert evals[0].metadata["age_minutes"].value > 60


def test_where_clause_scopes_which_rows_count(tmp_path):
    """A fresh row exists, but it's status='pending' -- the where_clause excludes it,
    so only the stale 'success' row should count toward MAX(updated_at)."""
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    resource = _make_duckdb(
        tmp_path,
        [
            (1, now - dt.timedelta(hours=5), "success"),
            (2, now - dt.timedelta(minutes=1), "pending"),
        ],
    )

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        where_clause="status = 'success'",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "duckdb_resource", resource)
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed is False  # the pending row must NOT have counted
    assert evals[0].metadata["age_minutes"].value > 60


def test_empty_table_fails_with_clear_error(tmp_path):
    resource = _make_duckdb(tmp_path, [])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "duckdb_resource", resource)
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed is False
    assert "NULL" in str(evals[0].metadata["error"].value) or "no rows" in str(
        evals[0].metadata["error"].value
    )


def test_blocking_true_fails_the_run(tmp_path):
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    resource = _make_duckdb(tmp_path, [(1, now - dt.timedelta(hours=5), "success")])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
        blocking=True,
    )
    result = _materialize(comp, "duckdb_resource", resource)
    assert result.success is False


def test_blocking_false_default_does_not_fail_the_run(tmp_path):
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    resource = _make_duckdb(tmp_path, [(1, now - dt.timedelta(hours=5), "success")])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "duckdb_resource", resource)
    assert result.success is True  # check failed, but run itself still succeeds


def test_default_check_name_derives_from_asset_key_last_segment(tmp_path):
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    resource = _make_duckdb(tmp_path, [(1, now, "success")])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="duckdb_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    defs = comp.build_defs(None)
    spec = next(iter(defs.asset_checks[0].check_specs))
    assert spec.name == "orders_data_freshness_check"


# ── SQLAlchemy engine / .get_engine() path ──────────────────────────────────


class _FakeSqlalchemyResource:
    """Minimal stand-in for a resource that only exposes .get_engine() (matches
    clickhouse_resource/doris_resource/timescaledb_resource/oracle_resource/
    sql_url_resource's own get_engine() -- all return a real SQLAlchemy Engine)."""

    def __init__(self, url):
        self._url = url

    def get_engine(self):
        from sqlalchemy import create_engine

        return create_engine(self._url)


def _make_sqlite_engine_resource(tmp_path, rows):
    db_path = tmp_path / "wh.sqlite"
    resource = _FakeSqlalchemyResource(f"sqlite:///{db_path}")
    engine = resource.get_engine()
    with engine.begin() as conn:
        from sqlalchemy import text

        conn.execute(text("CREATE TABLE orders (id INTEGER, updated_at TEXT)"))
        for row_id, updated_at in rows:
            conn.execute(
                text("INSERT INTO orders VALUES (:id, :ts)"),
                {"id": row_id, "ts": updated_at.isoformat()},
            )
    return resource


def test_fresh_data_passes_via_get_engine(tmp_path):
    now = dt.datetime.now(dt.timezone.utc)
    resource = _make_sqlite_engine_resource(tmp_path, [(1, now - dt.timedelta(minutes=5))])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="sqlite_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "sqlite_resource", resource)
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed is True


def test_stale_data_fails_via_get_engine(tmp_path):
    now = dt.datetime.now(dt.timezone.utc)
    resource = _make_sqlite_engine_resource(tmp_path, [(1, now - dt.timedelta(hours=5))])

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="sqlite_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "sqlite_resource", resource)
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed is False


def test_resource_missing_both_get_connection_and_get_engine_reports_error(tmp_path):
    class _BareResource:
        pass

    comp = FreshnessCheckComponent(
        asset_key="warehouse/orders",
        resource_key="bare_resource",
        table_name="orders",
        timestamp_column="updated_at",
        max_lag_minutes=60,
    )
    result = _materialize(comp, "bare_resource", _BareResource())
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed is False
    assert "get_connection" in str(evals[0].metadata["error"].value)
    assert "get_engine" in str(evals[0].metadata["error"].value)
