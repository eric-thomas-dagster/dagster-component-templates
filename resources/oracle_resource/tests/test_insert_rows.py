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
