"""Tests for `connection.connection_string_by_partition`, ported from
`assets/ingestion/dlt_load_collection`'s own identically-named field (same real customer
gap: N parallel site databases, same schema, selected by a partition value).

This component only supports single-axis partitioning (no `partition_dimensions`/
`MultiPartitionsDefinition`), so a run's partition key IS already the bare site value --
there is no combined multi-partition key to extract one dimension out of, so (unlike
dlt_load_collection) there is no `partition_static_dimension` field here. `dimension` is
still accepted inside `connection_string_by_partition` for field-shape parity, but unused.

Only `sqlalchemy.create_engine` is faked to return a real in-memory SQLite engine (this
repo's "mock only the paid/network call" convention) -- `SqlServerStoredProcedureWorkspaceComponent`
itself runs for real.
"""
import sqlalchemy
import pytest

from .conftest import load_component_module

mod = load_component_module()
SqlServerStoredProcedureWorkspaceComponent = mod.SqlServerStoredProcedureWorkspaceComponent
SqlServerConnectionConfig = mod.SqlServerConnectionConfig


def _component(**connection_overrides):
    connection = SqlServerConnectionConfig(server="sql-01", database="Canvas", user="u", password="p", **connection_overrides)
    return SqlServerStoredProcedureWorkspaceComponent(connection=connection, demo_mode=False)


# ── _resolve_connection_url: routes a partition value to one of N connections ──

def test_resolve_connection_url_routes_env_var_by_partition_value(monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "mssql+pyodbc://u:p@dc01/db")
    monkeypatch.setenv("SITE_DC02_URL", "mssql+pyodbc://u:p@dc02/db")
    comp = _component(
        connection_string_by_partition={"values": {"dc_01": "SITE_DC01_URL", "dc_02": "SITE_DC02_URL"}},
    )

    class _Ctx:
        has_partition_key = True
        partition_key = "dc_01"

    assert comp._resolve_connection_url(_Ctx()) == "mssql+pyodbc://u:p@dc01/db"

    class _Ctx2:
        has_partition_key = True
        partition_key = "dc_02"

    assert comp._resolve_connection_url(_Ctx2()) == "mssql+pyodbc://u:p@dc02/db"


def test_resolve_connection_url_falls_back_for_an_unmapped_partition_value(monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "mssql+pyodbc://u:p@dc01/db")
    monkeypatch.setenv("SQL_SERVER_FALLBACK_URL", "mssql+pyodbc://u:p@fallback/db")

    class _Log:
        def warning(self, msg):
            pass

    comp = _component(
        connection_string_env_var="SQL_SERVER_FALLBACK_URL",
        connection_string_by_partition={"values": {"dc_01": "SITE_DC01_URL"}},
    )

    class _Ctx:
        has_partition_key = True
        partition_key = "dc_03"
        log = _Log()

    assert comp._resolve_connection_url(_Ctx()) == "mssql+pyodbc://u:p@fallback/db"


def test_resolve_connection_url_returns_none_when_unmapped_and_no_fallback():
    comp = _component(connection_string_by_partition={"values": {"dc_01": "SITE_DC01_URL"}})

    class _Log:
        def warning(self, msg):
            pass

    class _Ctx:
        has_partition_key = True
        partition_key = "dc_03"
        log = _Log()

    assert comp._resolve_connection_url(_Ctx()) is None


def test_resolve_connection_url_ignored_when_run_is_unpartitioned(monkeypatch):
    monkeypatch.setenv("SQL_SERVER_FALLBACK_URL", "mssql+pyodbc://u:p@fallback/db")
    comp = _component(
        connection_string_env_var="SQL_SERVER_FALLBACK_URL",
        connection_string_by_partition={"values": {"dc_01": "SITE_DC01_URL"}},
    )

    class _Ctx:
        has_partition_key = False

    # Unpartitioned run: connection_string_by_partition is skipped entirely, straight to
    # connection_string_env_var.
    assert comp._resolve_connection_url(_Ctx()) == "mssql+pyodbc://u:p@fallback/db"


def test_build_engine_uses_the_routed_connection_string(monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "sqlite:///:memory:")

    real_create_engine = sqlalchemy.create_engine
    captured = {}

    def fake_create_engine(url, *a, **kw):
        captured["url"] = url
        return real_create_engine("sqlite:///:memory:")

    monkeypatch.setattr(sqlalchemy, "create_engine", fake_create_engine)

    comp = _component(connection_string_by_partition={"values": {"dc_01": "SITE_DC01_URL"}})

    class _Ctx:
        has_partition_key = True
        partition_key = "dc_01"

    engine = comp._build_engine(_Ctx())
    assert captured["url"] == "sqlite:///:memory:"
    assert engine is not None


# ── Validation (via _build_defs_from_procedures -> _validate_connection_string_by_partition) ──

def test_connection_string_by_partition_requires_values_key():
    comp = _component(connection_string_by_partition={})
    with pytest.raises(ValueError, match="requires a 'values' mapping"):
        comp._build_defs_from_procedures([{"schema_name": "dbo", "procedure_name": "LoadX"}])


def test_connection_string_by_partition_must_be_a_mapping():
    comp = SqlServerStoredProcedureWorkspaceComponent(
        connection=SqlServerConnectionConfig.model_construct(
            server="sql-01", database="Canvas", user="u", password="p",
            connection_string_env_var=None, connection_string_by_partition=["not", "a", "dict"],
            driver="ODBC Driver 18 for SQL Server", trust_server_certificate=False,
        ),
        demo_mode=False,
    )
    with pytest.raises(ValueError, match="must be a mapping"):
        comp._build_defs_from_procedures([{"schema_name": "dbo", "procedure_name": "LoadX"}])


def test_connection_string_by_partition_none_is_a_noop():
    comp = _component()
    # Must not raise -- connection_string_by_partition unset is the existing, unchanged behavior.
    comp._validate_connection_string_by_partition()
