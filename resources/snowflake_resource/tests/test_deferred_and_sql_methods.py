"""SL2: the dagster_snowflake import is deferred (a stand-in raises the pip hint on first use);
SL3/SL4: execute() and insert_rows() run real SQL through a sqlite3-backed fake connection
(the connector's `%s` paramstyle translated to sqlite's `?`)."""
import builtins
import contextlib
import sqlite3

import pytest


def _block_dagster_snowflake(monkeypatch):
    real_import = builtins.__import__

    def fake_import(name, *a, **k):
        if name == "dagster_snowflake" or name.startswith("dagster_snowflake."):
            raise ImportError("No module named 'dagster_snowflake'")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake_import)


def test_loads_without_dagster_snowflake_and_raises_hint_on_first_use(mod, monkeypatch):
    monkeypatch.setenv("SF_PW", "secret")
    mod._snowflake_resource_class.cache_clear()
    _block_dagster_snowflake(monkeypatch)
    component = mod.SnowflakeResourceComponent(account="xy1", user="alice", password_env_var="SF_PW", schema_name="RAW")
    resource = component.build_defs(context=None).resources["snowflake_resource"]
    assert isinstance(resource, mod._DeferredSnowflakeResource)
    assert resource.schema_name == "RAW"
    with pytest.raises(ImportError, match="pip install dagster-snowflake"):
        resource.execute("SELECT 1")
    with pytest.raises(ImportError, match="pip install dagster-snowflake"):
        with resource.get_connection():
            pass


def test_with_dagster_snowflake_the_resource_has_the_sql_methods(mod, monkeypatch):
    pytest.importorskip("dagster_snowflake")
    from dagster_snowflake import SnowflakeResource
    monkeypatch.setenv("SF_PW", "secret")
    component = mod.SnowflakeResourceComponent(account="xy1", user="alice", password_env_var="SF_PW", schema_name="RAW")
    resource = component.build_defs(context=None).resources["snowflake_resource"]
    assert isinstance(resource, SnowflakeResource)
    assert resource.schema_ == "RAW"
    assert callable(resource.execute) and callable(resource.insert_rows)
    # the stand-in builds the same real class once dagster_snowflake is importable
    deferred = mod._DeferredSnowflakeResource(account="xy1", user="alice", password="pw", schema_name="RAW")
    assert type(deferred._real()) is mod._snowflake_resource_class()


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

    def close(self):
        pass


@pytest.fixture()
def res(mod, tmp_path):
    db, log = str(tmp_path / "sf.db"), []

    class _Fake(mod._SnowflakeSqlMethods):
        @contextlib.contextmanager
        def get_connection(self):
            conn = sqlite3.connect(db)
            wrapper = type("W", (), {"cursor": lambda self_: _Cursor(conn, log)})()
            try:
                yield wrapper
                conn.commit()
            finally:
                conn.close()

    r = _Fake()
    r.log = log
    return r


def test_execute_dicts_and_empty_list(res):
    assert res.execute("CREATE TABLE T (ID INTEGER, NAME TEXT)") == []
    res.execute("INSERT INTO T VALUES (%s, %s)", (1, "a"))
    assert res.execute("SELECT * FROM T WHERE ID = %s", (1,)) == [{"ID": 1, "NAME": "a"}]
    assert res.execute("SELECT * FROM T WHERE ID = 2") == []
    assert res.execute("SELECT * FROM T", fetch_dicts=False) == [(1, "a")]


def test_insert_rows_create_table(res):
    rows = [{"ID": 1, "PAYLOAD": [1, 2], "AMOUNT": 1.5, "Odd Col": "x"}, {"ID": 2}]
    assert res.insert_rows("main", "LOADS", rows, create_table=True) == 2
    assert res.log[0] == ('CREATE TABLE IF NOT EXISTS main.LOADS '
                          '(ID NUMBER(38, 0), PAYLOAD VARCHAR, AMOUNT FLOAT, "Odd Col" VARCHAR)')
    assert res.log[1] == 'INSERT INTO main.LOADS (ID, PAYLOAD, AMOUNT, "Odd Col") VALUES (%s, %s, %s, %s)'
    assert res.execute("SELECT * FROM main.LOADS ORDER BY ID") == [
        {"ID": 1, "PAYLOAD": "[1, 2]", "AMOUNT": 1.5, "Odd Col": "x"},
        {"ID": 2, "PAYLOAD": None, "AMOUNT": None, "Odd Col": None}]
    assert res.insert_rows("main", "LOADS", []) == 0


def test_insert_rows_quote_identifiers_quotes_every_name_and_keeps_case(res):
    rows = [{"CustomerId": 1, 'We"ird': "x"}]
    assert res.insert_rows("main", "Orders", rows, create_table=True, quote_identifiers=True) == 1
    assert res.log[0] == ('CREATE TABLE IF NOT EXISTS "main"."Orders" '
                          '("CustomerId" NUMBER(38, 0), "We""ird" VARCHAR)')
    assert res.log[1] == 'INSERT INTO "main"."Orders" ("CustomerId", "We""ird") VALUES (%s, %s)'
    assert res.execute('SELECT * FROM "main"."Orders"') == [{"CustomerId": 1, 'We"ird': "x"}]


def test_insert_rows_default_leaves_plain_names_unquoted(res):
    res.insert_rows(None, "Orders", [{"CustomerId": 1}], create_table=True)
    assert res.log[0] == "CREATE TABLE IF NOT EXISTS Orders (CustomerId NUMBER(38, 0))"


def test_execute_none_if_no_result_set(res):
    assert res.execute("CREATE TABLE T (ID INTEGER)", none_if_no_result_set=True) is None
    assert res.execute("INSERT INTO T VALUES (%s)", (1,), none_if_no_result_set=True) is None
    assert res.execute("SELECT * FROM T WHERE ID = 2", none_if_no_result_set=True) == []
    assert res.execute("SELECT * FROM T", none_if_no_result_set=True) == [{"ID": 1}]
    assert res.execute("INSERT INTO T VALUES (%s)", (2,)) == []
    assert res.execute("SELECT * FROM T WHERE ID = 9") == []
