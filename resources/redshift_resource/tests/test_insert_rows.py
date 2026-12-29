"""insert_rows() SQL, values and page size, with psycopg2's execute_values recorded."""
import contextlib
import datetime
import sys
import types

import pytest

from .conftest import load_component_module

mod = load_component_module()


@pytest.fixture
def res(monkeypatch):
    calls = []

    class Cursor:
        def execute(self, sql, params=None):
            calls.append((sql, params))

    class Client:
        @contextlib.contextmanager
        def _get_conn(self):
            yield object()

        @contextlib.contextmanager
        def _get_cursor(self, conn, cursor_factory=None):
            yield Cursor()

    extras = types.ModuleType("psycopg2.extras")
    extras.execute_values = lambda cur, sql, rows, page_size: calls.append((sql, rows, page_size))
    pg = types.ModuleType("psycopg2")
    pg.extras = extras
    monkeypatch.setitem(sys.modules, "psycopg2", pg)
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras)
    monkeypatch.setattr(mod._LazyRedshiftClientResource, "get_client", lambda self: Client())
    r = mod._LazyRedshiftClientResource(host="h", database="d", user="u", password_env_var="PW")
    return r, calls


def test_insert_rows_binds_values_in_pages(res):
    r, calls = res
    rows = [{"id": 1, "meta": {"a": 1}}, {"id": 2, "name": "O'Brien"}]
    assert r.insert_rows("public", "people", rows, page_size=50) == 2
    assert calls == [("INSERT INTO public.people (id, meta, name) VALUES %s", [(1, '{"a": 1}', None), (2, None, "O'Brien")], 50)]


def test_create_table_types_and_quoting(res):
    r, calls = res
    row = {"id": 1, "ok": True, "price": 1.5, "day": datetime.date(2026, 1, 2), "at": datetime.datetime(2026, 1, 2), "50% off": "x"}
    r.insert_rows(None, "Order Lines", [row], create_table=True)
    assert calls[0][0] == ('CREATE TABLE IF NOT EXISTS "Order Lines" (id BIGINT, ok BOOLEAN, price DOUBLE PRECISION, day DATE, at TIMESTAMP, '
                           '"50% off" VARCHAR(65535))')
    assert calls[1][0] == 'INSERT INTO "Order Lines" (id, ok, price, day, at, "50%% off") VALUES %s'


def test_quote_identifiers_and_no_rows(res):
    r, calls = res
    assert r.insert_rows("s", "t", []) == 0 and calls == []
    r.insert_rows("s", "t", [{"a": 1}], quote_identifiers=True)
    assert calls[0][0] == 'INSERT INTO "s"."t" ("a") VALUES %s'
