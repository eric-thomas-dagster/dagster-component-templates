"""named_parameters: ':name' placeholders compiled through SQLAlchemy text() into the driver's
own paramstyle. Real SQLite via connection_string_env_var (qmark driver), plus the fake DBAPI
connection from test_sql_asset.py for the other paramstyles."""
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module
from .test_sql_asset import FakeConn, RawConnectionResource


@pytest.fixture()
def mod():
    return load_component_module()


def test_named_params_on_sqlite_qmark_driver(mod, tmp_path, monkeypatch):
    db = tmp_path / "n.db"
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    c.execute("CREATE TABLE out (id INTEGER, name TEXT)")
    c.executemany("INSERT INTO t VALUES (?, ?)", [(1, "a"), (2, "b"), (3, "c")])
    c.commit()
    c.close()
    monkeypatch.setenv("SQL_ASSET_NAMED_URL", f"sqlite:///{db}")
    comp = mod.SqlAssetComponent(
        asset_key="named", connection_string_env_var="SQL_ASSET_NAMED_URL",
        sql="INSERT INTO out SELECT id, name FROM t WHERE id >= :min_id AND name <> :skip AND name <> '10:30'",
        parameters={"min_id": 2, "skip": "c"}, named_parameters=True,
    )
    assert dg.materialize(comp.build_defs(None).assets).success
    c = sqlite3.connect(db)
    assert c.execute("SELECT id, name FROM out").fetchall() == [(2, "b")]
    c.close()


def test_detects_sqlite_paramstyle(mod):
    conn = sqlite3.connect(":memory:")
    assert mod._detect_paramstyle(conn) == "qmark"
    assert mod._detect_paramstyle(object()) is None


@pytest.mark.parametrize("style,expected_sql,expected_params", [
    ("pyformat", "SELECT * FROM t WHERE a = %(a)s AND b = %(b)s AND c LIKE 'x%%'", {"a": 1, "b": "z"}),
    ("format", "SELECT * FROM t WHERE a = %s AND b = %s AND c LIKE 'x%%'", [1, "z"]),
    ("qmark", "SELECT * FROM t WHERE a = ? AND b = ? AND c LIKE 'x%'", [1, "z"]),
    ("named", "SELECT * FROM t WHERE a = :a AND b = :b AND c LIKE 'x%'", {"a": 1, "b": "z"}),
])
def test_compiles_to_explicit_paramstyle(mod, style, expected_sql, expected_params):
    conn = FakeConn()
    comp = mod.SqlAssetComponent(
        asset_key="n", resource_key="db",
        sql="SELECT * FROM t WHERE a = :a AND b = :b AND c LIKE 'x%'",
        parameters={"a": 1, "b": "z"}, named_parameters=True, paramstyle=style,
    )
    assert dg.materialize(comp.build_defs(None).assets, resources={"db": RawConnectionResource(conn)}).success
    assert conn.executed[-1] == {"sql": expected_sql, "parameters": expected_params}


def test_default_passes_parameters_through_unchanged(mod):
    conn = FakeConn()
    comp = mod.SqlAssetComponent(asset_key="n", resource_key="db", sql="SELECT :a", parameters={"a": 1})
    assert dg.materialize(comp.build_defs(None).assets, resources={"db": RawConnectionResource(conn)}).success
    assert conn.executed[-1] == {"sql": "SELECT :a", "parameters": {"a": 1}}


def test_undetectable_paramstyle_fails_clearly(mod):
    comp = mod.SqlAssetComponent(asset_key="n", resource_key="db", sql="SELECT :a",
                                 parameters={"a": 1}, named_parameters=True)
    with pytest.raises(Exception, match="paramstyle"):
        dg.materialize(comp.build_defs(None).assets, resources={"db": RawConnectionResource(FakeConn())})


def test_validation(mod):
    with pytest.raises(Exception, match="paramstyle must be"):
        mod.SqlAssetComponent(asset_key="n", resource_key="db", sql="SELECT 1", paramstyle="weird")
    with pytest.raises(Exception, match="as a dict"):
        mod.SqlAssetComponent(asset_key="n", resource_key="db", sql="SELECT ?", parameters=[1], named_parameters=True)
    with pytest.raises(ValueError, match="no such key"):
        mod._bind_named("SELECT :a, :b", {"a": 1}, "qmark")
