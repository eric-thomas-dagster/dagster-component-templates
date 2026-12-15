"""execute(fetch_dicts=True) and insert_rows() against a fake databricks.sql backed by sqlite3 (sqlite takes the same
`:name` markers and `back-quoted` identifiers), so the SQL really runs."""
import importlib.util
import sqlite3
import sys
import types
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location("_dbsql_component_fd", Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class _Cursor:
    def __init__(self, conn, log):
        self._cur, self.log = conn.cursor(), log

    @property
    def description(self):
        return self._cur.description

    def execute(self, sql, params=None):
        self.log.append((sql, params))
        self._cur.execute(sql, params or {})

    def fetchall(self):
        return self._cur.fetchall()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Conn:
    def __init__(self, db, log):
        self._conn, self.log = sqlite3.connect(db), log

    def cursor(self):
        return _Cursor(self._conn, self.log)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self._conn.commit()
        self._conn.close()
        return False


@pytest.fixture
def res(monkeypatch, tmp_path):
    db, log = str(tmp_path / "dbx.db"), []
    sql_mod = types.ModuleType("databricks.sql")
    sql_mod.connect = lambda **kw: _Conn(db, log)
    pkg = types.ModuleType("databricks")
    pkg.sql = sql_mod
    monkeypatch.setitem(sys.modules, "databricks", pkg)
    monkeypatch.setitem(sys.modules, "databricks.sql", sql_mod)
    r = mod.DatabricksSqlResource(server_hostname="h", http_path="p", access_token="t")
    r._log = log
    return r


def test_fetch_dicts_returns_dicts_and_empty_list(res):
    assert res.execute("CREATE TABLE t (id INTEGER, name TEXT)", fetch_dicts=True) == []
    assert res.execute("CREATE TABLE u (id INTEGER)") is None  # default unchanged
    res.execute("INSERT INTO t VALUES (:i, :n)", params={"i": 1, "n": "a"})
    assert res.execute("SELECT * FROM t WHERE id = :i", params={"i": 1}, fetch_dicts=True) == [{"id": 1, "name": "a"}]
    assert res.execute("SELECT * FROM t WHERE id = 9", fetch_dicts=True) == []
    assert res.execute("SELECT * FROM t") == [(1, "a")]


def test_insert_rows_create_table_and_chunking(res, monkeypatch):
    monkeypatch.setattr(mod, "_MAX_PARAMS_PER_STATEMENT", 4)  # 2 columns -> 2 rows per INSERT
    rows = [{"id": i, "note": {"k": i} if i == 0 else None} for i in range(5)]
    assert res.insert_rows("main", "events", rows, create_table=True) == 5
    stmts = [s for s, _ in res._log]
    assert stmts[0] == "CREATE TABLE IF NOT EXISTS main.events (id BIGINT, note STRING)"
    inserts = [s for s in stmts if s.startswith("INSERT")]
    assert len(inserts) == 3 and inserts[0] == "INSERT INTO main.events (id, note) VALUES (:r0_c0, :r0_c1), (:r1_c0, :r1_c1)"
    assert res.execute("SELECT * FROM main.events ORDER BY id", fetch_dicts=True)[:2] == [
        {"id": 0, "note": '{"k": 0}'}, {"id": 1, "note": None}]


def test_insert_rows_quotes_odd_identifiers_and_skips_create(res):
    res.execute("CREATE TABLE `my table` (`a b` INTEGER)")
    assert res.insert_rows(None, "my table", [{"a b": 3}]) == 1
    assert res.execute("SELECT * FROM `my table`", fetch_dicts=True) == [{"a b": 3}]
    assert not any(s.startswith("CREATE TABLE IF") for s, _ in res._log)
    assert res.insert_rows(None, "my table", []) == 0


def test_none_if_no_result_set(res):
    assert res.execute("CREATE TABLE t (id INTEGER)", fetch_dicts=True, none_if_no_result_set=True) is None
    assert res.execute("INSERT INTO t VALUES (1)", fetch_dicts=True, none_if_no_result_set=True) is None
    assert res.execute("SELECT * FROM t WHERE id = 9", fetch_dicts=True, none_if_no_result_set=True) == []
    assert res.execute("SELECT * FROM t", fetch_dicts=True, none_if_no_result_set=True) == [{"id": 1}]
    assert res.execute(["INSERT INTO t VALUES (2)", "SELECT * FROM t WHERE id = 9"], return_last=False,
                       fetch_dicts=True, none_if_no_result_set=True) == [None, []]
    # without the flag: [] for both
    assert res.execute("INSERT INTO t VALUES (3)", fetch_dicts=True) == []
    assert res.execute("SELECT * FROM t WHERE id = 9", fetch_dicts=True) == []
