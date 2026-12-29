"""insert_rows() against a fake oracledb backed by sqlite3 (`:N` markers translated to sqlite's `?N`;
sqlite's "already exists" error reported as ORA-00955), so the SQL really runs."""
import importlib.util
import re
import sqlite3
import sys
import types
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location("_oracle_component", Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class _Cursor:
    def __init__(self, conn, log):
        self._cur, self.log = conn.cursor(), log

    def _sql(self, sql):
        return re.sub(r":(\d+)", r"?\1", sql)

    def execute(self, sql, params=()):
        self.log.append(sql)
        try:
            self._cur.execute(self._sql(sql), params)
        except sqlite3.OperationalError as e:
            if "already exists" in str(e):
                raise RuntimeError("ORA-00955: name is already used by an existing object") from e
            raise

    def executemany(self, sql, seq):
        self.log.append(sql)
        self._cur.executemany(self._sql(sql), seq)

    def close(self):
        pass

    @property
    def description(self):
        return self._cur.description

    def fetchall(self):
        return self._cur.fetchall()


class _Conn:
    def __init__(self, db, log):
        self._conn, self.log = sqlite3.connect(db), log

    def cursor(self):
        return _Cursor(self._conn, self.log)

    def commit(self):
        self._conn.commit()

    def close(self):
        self._conn.close()


@pytest.fixture
def res(monkeypatch, tmp_path):
    db, log = str(tmp_path / "ora.db"), []
    fake = types.ModuleType("oracledb")
    fake.makedsn = lambda host, port, **kw: f"{host}:{port}"
    fake.connect = lambda **kw: _Conn(db, log)
    monkeypatch.setitem(sys.modules, "oracledb", fake)
    r = mod.OracleResource(host="h", service_name="FREEPDB1", username="u", password="p")
    r._db, r._log = db, log
    return r


def _select(res, sql):
    conn = sqlite3.connect(res._db)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def test_insert_rows_create_table_binds_values(res):
    rows = [{"ID": 1, "NAME": "O'Brien", "ACTIVE": True, "META": {"a": 1}}, {"ID": 2, "NAME": None}]
    assert res.insert_rows("main", "people", rows, create_table=True) == 2
    assert res._log[0] == "CREATE TABLE main.people (ID NUMBER(19), NAME VARCHAR2(4000), ACTIVE NUMBER(1), META CLOB)"
    assert res._log[1] == "INSERT INTO main.people (ID, NAME, ACTIVE, META) VALUES (:1, :2, :3, :4)"
    assert _select(res, "SELECT * FROM people ORDER BY ID") == [(1, "O'Brien", 1, '{"a": 1}'), (2, None, None, None)]


def test_create_table_true_when_table_exists_carries_on(res):
    res.insert_rows(None, "t", [{"A": 1}], create_table=True)
    assert res.insert_rows(None, "t", [{"A": 2}], create_table=True) == 1
    assert _select(res, "SELECT A FROM t ORDER BY A") == [(1,), (2,)]


def test_odd_identifiers_are_quoted_and_empty_is_noop(res):
    res.insert_rows(None, "Order Lines", [{"Line No": 1}], create_table=True)
    assert res._log[0] == 'CREATE TABLE "Order Lines" ("Line No" NUMBER(19))'
    assert res.insert_rows(None, "t", []) == 0


def test_insert_rows_quote_identifiers_quotes_every_name_and_keeps_case(res):
    rows = [{"CustomerId": 1, 'We"ird': "x"}]
    assert res.insert_rows("main", "Orders", rows, create_table=True, quote_identifiers=True) == 1
    assert res._log[0] == 'CREATE TABLE "main"."Orders" ("CustomerId" NUMBER(19), "We""ird" VARCHAR2(4000))'
    assert res._log[1] == 'INSERT INTO "main"."Orders" ("CustomerId", "We""ird") VALUES (:1, :2)'
    conn = sqlite3.connect(res._db)
    try:
        cur = conn.execute('SELECT * FROM "Orders"')
        assert [d[0] for d in cur.description] == ["CustomerId", 'We"ird']
        assert cur.fetchall() == [(1, "x")]
    finally:
        conn.close()


def test_insert_rows_default_leaves_plain_names_unquoted(res):
    res.insert_rows(None, "Orders", [{"CustomerId": 1}], create_table=True)
    assert res._log[0] == "CREATE TABLE Orders (CustomerId NUMBER(19))"

def test_execute_returns_rows_with_the_drivers_column_names(res, monkeypatch):
    res.insert_rows(None, "orders", [{"ID": 1, "NAME": "a"}, {"ID": 2, "NAME": "b"}], create_table=True)
    sql = "SELECT ID AS ORDER_ID, NAME FROM orders WHERE ID > :1"
    assert res.execute(sql, [1]) == [{"ORDER_ID": 2, "NAME": "b"}]
    assert res.execute(sql, [1], fetch_dicts=False) == [(2, "b")]
    assert res.execute(sql, [9], none_if_no_result_set=True) == []


def test_execute_commits_and_tells_no_result_set_apart(res):
    res.insert_rows(None, "t", [{"A": 1}], create_table=True)
    assert res.execute("UPDATE t SET A = 5") == []
    assert res.execute("UPDATE t SET A = A + :1", [1], none_if_no_result_set=True) is None
    assert _select(res, "SELECT A FROM t") == [(6,)]


def test_execute_reads_lobs_while_the_connection_is_open(res, monkeypatch):
    state = {"open": True}

    class Lob:
        def read(self):
            assert state["open"]
            return "long text"

    class Cur:
        description = [("BODY",)]
        execute = close = lambda self, *a: None
        fetchall = lambda self: [(Lob(),)]

    class Conn:
        cursor = lambda self: Cur()
        commit = lambda self: None
        close = lambda self: state.update(open=False)

    monkeypatch.setattr(sys.modules["oracledb"], "connect", lambda **kw: Conn())
    assert res.execute("SELECT BODY FROM t") == [{"BODY": "long text"}]
