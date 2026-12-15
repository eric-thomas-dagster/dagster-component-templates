"""execute(fetch_dicts=True) and insert_rows() with dict rows / schema / create_table, on a real sqlite file."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def res(tmp_path):
    mod = load_component_module()
    return mod.SQLUrlResource(connection_url=f"sqlite:///{tmp_path / 't.db'}")


def test_fetch_dicts_returns_empty_list_for_no_result_set(res):
    assert res.execute("CREATE TABLE t (a INTEGER)") is None  # default unchanged
    assert res.execute("INSERT INTO t VALUES (1)", fetch_dicts=True) == []
    assert res.execute("SELECT a FROM t", fetch_dicts=True) == [{"a": 1}]
    assert res.execute("SELECT a FROM t WHERE a = 2", fetch_dicts=True) == []


def test_insert_dict_rows_create_table_with_schema_keywords(res):
    rows = [{"id": 1, "name": "O'Brien", "meta": {"k": 1}, "Odd Col": True}, {"id": 2, "amount": 2.5}]
    assert res.insert_rows(schema="main", table="people", rows=rows, create_table=True) == 2
    got = res.execute('SELECT * FROM main.people ORDER BY id')
    assert got == [{"id": 1, "name": "O'Brien", "meta": '{"k": 1}', "Odd Col": 1, "amount": None},
                   {"id": 2, "name": None, "meta": None, "Odd Col": None, "amount": 2.5}]
    # second call: table exists, create_table=True is a no-op
    assert res.insert_rows(schema="main", table="people", rows=[{"id": 3}], create_table=True) == 1
    assert len(res.execute("SELECT * FROM people")) == 3


def test_insert_dict_rows_into_existing_table(res):
    res.execute("CREATE TABLE t (a INTEGER, b TEXT)")
    assert res.insert_rows("t", [{"a": 1, "b": "x"}, {"b": "y"}]) == 2
    assert res.execute("SELECT * FROM t ORDER BY b") == [{"a": 1, "b": "x"}, {"a": None, "b": "y"}]


def test_insert_tuple_rows_create_table_needs_target_fields(res):
    with pytest.raises(ValueError, match="target_fields"):
        res.insert_rows("t", [(1,)], create_table=True)
    assert res.insert_rows("t", [(1, "a")], target_fields=["a", "b"], create_table=True) == 1
    assert res.execute("SELECT * FROM t") == [{"a": 1, "b": "a"}]


def test_insert_tuple_rows_with_schema(res):
    res.execute("CREATE TABLE t (a INTEGER)")
    assert res.insert_rows("t", [(5,)], schema="main") == 1
    assert res.execute("SELECT a FROM main.t") == [{"a": 5}]


def test_none_if_no_result_set_with_fetch_dicts(res):
    assert res.execute("CREATE TABLE t (a INTEGER)", fetch_dicts=True, none_if_no_result_set=True) is None
    assert res.execute("INSERT INTO t VALUES (1)", fetch_dicts=True, none_if_no_result_set=True) is None
    assert res.execute("SELECT a FROM t WHERE a = 2", fetch_dicts=True, none_if_no_result_set=True) == []
    assert res.execute("SELECT a FROM t", fetch_dicts=True, none_if_no_result_set=True) == [{"a": 1}]
    # fetch_dicts=True without the flag: [] for both
    assert res.execute("INSERT INTO t VALUES (2)", fetch_dicts=True) == []
    assert res.execute("SELECT a FROM t WHERE a = 9", fetch_dicts=True) == []


@pytest.fixture()
def sql_log():
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    log = []

    def _capture(conn, cursor, statement, parameters, context, executemany):
        log.append(" ".join(statement.split()))

    event.listen(Engine, "before_cursor_execute", _capture)
    yield log
    event.remove(Engine, "before_cursor_execute", _capture)


def test_insert_dict_rows_quote_identifiers(res, sql_log):
    rows = [{"customerid": 1, "CustomerName": "a"}]
    assert res.insert_rows(schema="main", table="orders", rows=rows, create_table=True, quote_identifiers=True) == 1
    create = next(s for s in sql_log if s.startswith("CREATE TABLE"))
    insert = next(s for s in sql_log if s.startswith("INSERT"))
    assert create.startswith('CREATE TABLE "main"."orders" ( "customerid" BIGINT, "CustomerName" TEXT')
    assert insert.startswith('INSERT INTO "main"."orders" ("customerid", "CustomerName")')
    assert res.execute('SELECT * FROM "orders"') == [{"customerid": 1, "CustomerName": "a"}]


def test_insert_dict_rows_default_quoting_unchanged(res, sql_log):
    res.insert_rows(table="orders", rows=[{"customerid": 1}], create_table=True)
    assert next(s for s in sql_log if s.startswith("INSERT")).startswith("INSERT INTO orders (customerid)")


def test_insert_tuple_rows_quote_identifiers(res, sql_log):
    res.execute('CREATE TABLE "Orders" ("CustomerId" INTEGER)')
    assert res.insert_rows("Orders", [(1,)], target_fields=["CustomerId"], schema="main", quote_identifiers=True) == 1
    assert next(s for s in sql_log if s.startswith("INSERT")) == 'INSERT INTO "main"."Orders" ("CustomerId") VALUES (?)'
    assert res.execute('SELECT * FROM "Orders"') == [{"CustomerId": 1}]
