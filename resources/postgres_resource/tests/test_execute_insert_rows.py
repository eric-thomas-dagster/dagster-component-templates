"""execute() and insert_rows() against a fake psycopg2 backed by sqlite3 (the `%s` paramstyle is
translated to sqlite's `?`), so the SQL really runs and the rows really come back."""
import sqlite3
import sys
import types

import pytest


class _Cursor:
    def __init__(self, conn, log):
        self._cur, self.log = conn.cursor(), log

    @property
    def description(self):
        return self._cur.description

    def execute(self, sql, params=None):
        self.log.append(sql)
        self._cur.execute(sql.replace("%s", "?"), params or ())

    def executemany(self, sql, seq):
        self.log.append(sql)
        self._cur.executemany(sql.replace("%s", "?"), seq)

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

    def commit(self):
        self._conn.commit()

    def close(self):
        self._conn.close()


@pytest.fixture()
def res(mod, monkeypatch, tmp_path):
    db, log = str(tmp_path / "pg.db"), []
    fake = types.ModuleType("psycopg2")
    fake.connect = lambda dsn: _Conn(db, log)
    monkeypatch.setitem(sys.modules, "psycopg2", fake)
    r = mod.PostgresResource(host="h", database="d", username="u", password="p")
    r._log = log
    return r


def test_execute_returns_dicts_and_empty_list(res):
    assert res.execute("CREATE TABLE t (id INTEGER, name TEXT)") == []
    assert res.execute("INSERT INTO t VALUES (%s, %s)", (1, "a")) == []
    assert res.execute("SELECT * FROM t WHERE id = %s", (1,)) == [{"id": 1, "name": "a"}]
    assert res.execute("SELECT * FROM t WHERE id = %s", (2,)) == []
    assert res.execute("SELECT * FROM t", fetch_dicts=False) == [(1, "a")]


def test_insert_rows_create_table_binds_values(res):
    rows = [{"id": 1, "name": "O'Brien", "tags": {"a": 1}, "ok": True},
            {"id": 2, "name": None, "extra": 2.5}]
    assert res.insert_rows("main", "people", rows, create_table=True) == 2
    create = [s for s in res._log if s.startswith("CREATE")][0]
    assert create == ("CREATE TABLE IF NOT EXISTS main.people "
                      "(id BIGINT, name TEXT, tags JSONB, ok BOOLEAN, extra DOUBLE PRECISION)")
    insert = [s for s in res._log if s.startswith("INSERT")][0]
    assert "O'Brien" not in insert and insert.count("%s") == 5
    got = res.execute("SELECT * FROM main.people ORDER BY id")
    assert got == [{"id": 1, "name": "O'Brien", "tags": '{"a": 1}', "ok": 1, "extra": None},
                   {"id": 2, "name": None, "tags": None, "ok": None, "extra": 2.5}]


def test_insert_rows_into_existing_table_and_quoting(res):
    res.execute('CREATE TABLE "Order Lines" ("Line No" INTEGER)')
    assert res.insert_rows(None, "Order Lines", [{"Line No": 7}]) == 1
    assert res.execute('SELECT * FROM "Order Lines"') == [{"Line No": 7}]
    assert not any(s.startswith("CREATE TABLE IF") for s in res._log)


def test_insert_rows_empty_is_noop(res):
    assert res.insert_rows("s", "t", []) == 0
    assert res._log == []


def test_insert_rows_accepts_dataframe(res):
    pd = pytest.importorskip("pandas")
    assert res.insert_rows(None, "df", pd.DataFrame({"a": [1, 2]}), create_table=True) == 2
    assert res.execute("SELECT a FROM df") == [{"a": 1}, {"a": 2}]


def test_insert_rows_quote_identifiers_quotes_every_name_and_keeps_case(res):
    rows = [{"CustomerId": 1, "name": "a", 'We"ird': "x"}]
    assert res.insert_rows("main", "Orders", rows, create_table=True, quote_identifiers=True) == 1
    create, insert = res._log[0], res._log[1]
    assert create == ('CREATE TABLE IF NOT EXISTS "main"."Orders" '
                      '("CustomerId" BIGINT, "name" TEXT, "We""ird" TEXT)')
    assert insert == 'INSERT INTO "main"."Orders" ("CustomerId", "name", "We""ird") VALUES (%s, %s, %s)'
    assert res.execute('SELECT * FROM "main"."Orders"') == [{"CustomerId": 1, "name": "a", 'We"ird': "x"}]


def test_insert_rows_default_leaves_plain_names_unquoted(res):
    res.insert_rows(None, "Orders", [{"CustomerId": 1}], create_table=True)
    assert res._log[0] == "CREATE TABLE IF NOT EXISTS Orders (CustomerId BIGINT)"
    assert res._log[1] == "INSERT INTO Orders (CustomerId) VALUES (%s)"


def test_execute_none_if_no_result_set(res):
    assert res.execute("CREATE TABLE t (id INTEGER)", none_if_no_result_set=True) is None
    assert res.execute("INSERT INTO t VALUES (%s)", (1,), none_if_no_result_set=True) is None
    assert res.execute("SELECT * FROM t WHERE id = 2", none_if_no_result_set=True) == []
    assert res.execute("SELECT * FROM t", none_if_no_result_set=True) == [{"id": 1}]
    assert res.execute("SELECT * FROM t", fetch_dicts=False, none_if_no_result_set=True) == [(1,)]
    # default: [] for both
    assert res.execute("INSERT INTO t VALUES (%s)", (2,)) == []
    assert res.execute("SELECT * FROM t WHERE id = 9") == []


def test_the_engine_uses_the_driver_this_resource_installs(monkeypatch):
    """SQLAlchemy 2.1 takes psycopg 3 for a bare `postgresql://`, and only psycopg2 is in requirements.txt."""
    import importlib.util
    from pathlib import Path

    seen = []
    sqlalchemy = types.ModuleType("sqlalchemy")
    sqlalchemy.create_engine = lambda url, **kwargs: seen.append(url) or "engine"
    monkeypatch.setitem(sys.modules, "sqlalchemy", sqlalchemy)
    spec = importlib.util.spec_from_file_location("postgres_resource_engine", Path(__file__).parents[1] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.PostgresResource(host="h", port=5432, database="d", username="u@x", password="p/w").get_engine() == "engine"
    assert seen == ["postgresql+psycopg2://u%40x:p%2Fw@h:5432/d?sslmode=prefer"]
