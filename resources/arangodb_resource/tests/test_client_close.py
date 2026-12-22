"""execute_aql() reads the cursor into a list, then closes its ArangoClient (HTTP session) --
on success and when the query raises. arango.ArangoClient is faked."""
import sys
import types
from unittest.mock import MagicMock

import pytest


@pytest.fixture()
def clients(monkeypatch):
    created = []

    class FakeArangoClient:
        def __init__(self, hosts=None, request_timeout=None, **kwargs):
            self.closed = 0
            self.db_obj = MagicMock()
            created.append(self)

        def db(self, name, username=None, password=None, **kwargs):
            return self.db_obj

        def close(self):
            self.closed += 1

    fake_mod = types.ModuleType("arango")
    fake_mod.ArangoClient = FakeArangoClient
    monkeypatch.setitem(sys.modules, "arango", fake_mod)
    return created


def _resource(mod):
    return mod.ArangoDBResource(hosts="http://localhost:8529", database="_system", username="root")


def test_client_closed_after_the_rows_are_read(mod, clients, monkeypatch):
    def execute(query, bind_vars=None):
        # still open while the cursor is being consumed
        yield {"_key": "1", "closed_while_reading": clients[0].closed}

    r = _resource(mod)
    monkeypatch.setattr(mod.ArangoDBResource, "_get_db", lambda self, client=None: MagicMock(aql=MagicMock(execute=execute)))
    assert r.execute_aql("FOR d IN c RETURN d") == [{"_key": "1", "closed_while_reading": 0}]
    assert len(clients) == 1 and clients[0].closed == 1


def test_each_call_closes_its_own_client(mod, clients):
    r = _resource(mod)
    r.execute_aql("RETURN 1")
    r.execute_aql("RETURN 2")
    assert [c.closed for c in clients] == [1, 1]


def test_client_closed_when_the_query_raises(mod, clients, monkeypatch):
    def failing_db(self, client=None):
        db = MagicMock()
        db.aql.execute.side_effect = RuntimeError("AQL error")
        return db

    monkeypatch.setattr(mod.ArangoDBResource, "_get_db", failing_db)
    with pytest.raises(RuntimeError, match="AQL error"):
        _resource(mod).execute_aql("RETURN 1")
    assert len(clients) == 1 and clients[0].closed == 1


def test_close_error_does_not_mask_the_result(mod, clients, monkeypatch):
    r = _resource(mod)

    def boom(self):
        raise RuntimeError("close failed")

    monkeypatch.setattr(type(r), "_get_client", lambda self: types.SimpleNamespace(
        db=lambda *a, **k: MagicMock(aql=MagicMock(execute=lambda q, bind_vars=None: iter([{"a": 1}]))),
        close=lambda: boom(None),
    ))
    assert r.execute_aql("RETURN 1") == [{"a": 1}]
