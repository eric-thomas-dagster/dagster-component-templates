"""merge_schema: add DataFrame columns the existing Snowflake table lacks (append and upsert).
Only the Snowflake wire boundary is faked (connect / write_pandas / cursor)."""
import dagster as dg
import pandas as pd
import pytest
import snowflake.connector
import snowflake.connector.pandas_tools

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._last = ""

    def execute(self, sql, params=None):
        self.conn.executed.append(sql)
        self._last = sql

    def fetchone(self):
        if "INFORMATION_SCHEMA.TABLES" in self._last:
            return (1 if self.conn.state["columns"] else 0,)
        return None

    def fetchall(self):
        if "INFORMATION_SCHEMA.COLUMNS" in self._last:
            return [(c,) for c in self.conn.state["columns"]]
        return []

    def close(self):
        pass


class FakeConn:
    def __init__(self, state):
        self.state = state
        self.executed = []

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass


@pytest.fixture()
def sf(monkeypatch):
    state = {"conns": [], "writes": [], "columns": ["ID", "AMOUNT"]}

    def fake_connect(**kwargs):
        c = FakeConn(state)
        state["conns"].append(c)
        return c

    def fake_write_pandas(conn, df, table_name, **kwargs):
        state["writes"].append((df.copy(), table_name))
        return True, 1, len(df), []

    monkeypatch.setattr(snowflake.connector, "connect", fake_connect)
    monkeypatch.setattr(snowflake.connector.pandas_tools, "write_pandas", fake_write_pandas)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "user")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "pw")
    return state


def _up():
    @dg.asset(name="orders_flat")
    def orders_flat() -> pd.DataFrame:
        return pd.DataFrame({"id": [1, 2], "amount": [10, 20], "note": ["a", "b"],
                             "score": [1.5, 2.5], "flag": [True, False]})
    return orders_flat


def _run(mod, **kw):
    comp = mod.DataframeToSnowflakeComponent(asset_name="to_sf", upstream_asset_key="orders_flat",
                                             table="orders", **kw)
    assert dg.materialize([_up(), *comp.build_defs(None).assets]).success


def _alters(sf):
    return [s for s in sf["conns"][0].executed if s.startswith("ALTER TABLE ORDERS ADD")]


def test_default_off_issues_no_alter(mod, sf):
    _run(mod, if_exists="append")
    assert _alters(sf) == []


def test_append_adds_missing_columns_typed(mod, sf):
    _run(mod, if_exists="append", merge_schema=True)
    (alter,) = _alters(sf)
    assert alter == 'ALTER TABLE ORDERS ADD COLUMN "NOTE" VARCHAR, "SCORE" FLOAT, "FLAG" BOOLEAN'
    assert sf["writes"][0][1] == "ORDERS"


def test_append_new_table_no_alter(mod, sf):
    sf["columns"] = []
    _run(mod, if_exists="append", merge_schema=True)
    assert _alters(sf) == []


def test_upsert_adds_columns_before_merge(mod, sf):
    _run(mod, if_exists="upsert", upsert_key_columns=["id"], merge_schema=True)
    ex = sf["conns"][0].executed
    (alter,) = _alters(sf)
    merge_i = next(i for i, s in enumerate(ex) if s.startswith("MERGE INTO"))
    assert ex.index(alter) < merge_i and "__DAGSTER" not in alter


def test_types(mod):
    assert mod._snowflake_type(pd.Series([1]).dtype) == "NUMBER(38,0)"
    assert mod._snowflake_type(pd.Series(pd.to_datetime(["2024-01-01"])).dtype) == "TIMESTAMP_NTZ"
    assert mod._snowflake_type(pd.Series(pd.to_datetime(["2024-01-01"], utc=True)).dtype) == "TIMESTAMP_TZ"


def _info_schema_queries(sf, view):
    return [s for s in sf["conns"][0].executed if f"INFORMATION_SCHEMA.{view}" in s]


def test_column_lookup_scoped_to_target_schema_and_database(mod, sf):
    _run(mod, if_exists="append", merge_schema=True, database="ANALYTICS", schema="RAW")
    (q,) = _info_schema_queries(sf, "COLUMNS")
    assert "TABLE_SCHEMA = CURRENT_SCHEMA()" in q and "TABLE_CATALOG = CURRENT_DATABASE()" in q


def test_upsert_lookups_scoped_to_target_schema_and_database(mod, sf):
    _run(mod, if_exists="upsert", upsert_key_columns=["id"], merge_schema=True)
    for view in ("TABLES", "COLUMNS"):
        (q,) = _info_schema_queries(sf, view)
        assert "TABLE_SCHEMA = CURRENT_SCHEMA()" in q and "TABLE_CATALOG = CURRENT_DATABASE()" in q
