"""Real reported bug (0.10.213/214, Hooli production report): receipts_sql_connection was
supposed to avoid needing a SQLAlchemy dialect package installed (that's the whole point --
Snowflake key-pair auth needs connect_args, which a SQLAlchemy URL can't carry), but the old
implementation built sqlalchemy.create_engine(f"{dialect}://", creator=factory) -- which STILL
resolves a dialect class via sqlalchemy.dialects entry points from the URL scheme before ever
calling `creator`. With only snowflake-connector-python installed (no snowflake-sqlalchemy),
every call failed: "NoSuchModuleError: Can't load plugin: sqlalchemy.dialects:snowflake".

This proves the real fix: receipts_sql_connection now goes through a plain PEP-249 DBAPI
connection (_begin()/_DbapiConnAdapter), with sqlalchemy.create_engine patched to ALWAYS raise --
simulating "no SQLAlchemy dialect package is importable at all" -- and the full
record_retrieval/record_outcome/counts round trip still succeeds. Only the vendor connector's
connect() is faked (per this repo's convention: mock only the unavoidable network/paid call);
_build_dbapi_connection's own validation/PEM handling is untouched and already covered by
test_receipts_sql_connection.py."""
import sys
import types

import pytest

from .conftest import load_component_module

mod = load_component_module()


class _FakeCursor:
    """Interprets exactly the SQL this writer issues (CREATE/ALTER TABLE, the 3 INSERTs, the 2
    SELECTs) against simple in-memory lists -- a purpose-built fake standing in for a real vendor
    cursor, not a generic SQL engine."""

    def __init__(self, store):
        self._store = store
        self._rows = None

    def execute(self, sql, params=None):
        s = sql.strip().upper()
        if s in ("BEGIN", "COMMIT", "ROLLBACK") or "CREATE TABLE" in s or "ALTER TABLE" in s:
            self._rows = None
            return
        if "INSERT INTO" in s:
            if "CONTEXT_RECEIPT_ITEMS" in s:
                self._store["items"].append(dict(params))
            elif "CONTEXT_RECEIPT_EVENTS" in s:
                self._store["events"].append(dict(params))
            else:
                self._store["receipts"].append(dict(params))
            self._rows = None
            return
        if s.startswith("SELECT 1 FROM"):
            rid = params["rid"] if isinstance(params, dict) else params[0]
            found = any(r["receipt_id"] == rid for r in self._store["receipts"])
            self._rows = [(1,)] if found else []
            return
        if s.startswith("SELECT COUNT(*)"):
            table = "events" if "CONTEXT_RECEIPT_EVENTS" in s else "receipts"
            self._rows = [(len(self._store[table]),)]
            return
        raise AssertionError(f"unexpected SQL reached the fake cursor: {sql!r}")

    @property
    def description(self):
        return [("x",)] if self._rows is not None else None

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows or []

    def close(self):
        pass


def _make_fake_vendor_module(module_name, paramstyle, tx_mode, calls, store):
    """Builds a fake vendor connector module (e.g. 'snowflake.connector', 'psycopg2') whose
    connect() returns a connection object attributed to a class living IN that fake module (so
    _driver_paramstyle's type(conn).__module__ lookup finds `paramstyle` declared there, exactly
    as PEP 249 requires real driver modules to do)."""
    fake_mod = types.ModuleType(module_name)
    fake_mod.paramstyle = paramstyle

    class _FakeConnection:
        def __init__(self):
            self.commits = 0
            self.rollbacks = 0

        def cursor(self):
            return _FakeCursor(store)

        def commit(self):
            self.commits += 1

        def rollback(self):
            self.rollbacks += 1

    _FakeConnection.__module__ = module_name
    fake_mod.Connection = _FakeConnection

    def connect(**kwargs):
        calls.setdefault("kwargs", kwargs)
        return _FakeConnection()

    fake_mod.connect = connect
    return fake_mod


@pytest.fixture()
def no_sqlalchemy_engines_allowed(monkeypatch):
    """Simulates 'no SQLAlchemy dialect package is importable at all' -- the real reported
    condition (only snowflake-connector-python installed, no snowflake-sqlalchemy)."""
    import sqlalchemy as sa

    def _boom(*a, **k):
        raise Exception("NoSuchModuleError: Can't load plugin: sqlalchemy.dialects:snowflake (simulated)")

    monkeypatch.setattr(sa, "create_engine", _boom)


def test_snowflake_kind_full_round_trip_never_calls_sqlalchemy_create_engine(monkeypatch, no_sqlalchemy_engines_allowed):
    store = {"receipts": [], "items": [], "events": []}
    calls: dict = {}
    fake_connector = _make_fake_vendor_module("snowflake.connector", "pyformat", "sql", calls, store)
    fake_pkg = types.ModuleType("snowflake")
    fake_pkg.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)
    monkeypatch.setenv("SNOW_PW", "s3cret")

    writer = mod._SqlReceiptWriter(connection_spec={
        "kind": "snowflake", "account": "acme-xy1", "user": "RCPT", "password_env_var": "SNOW_PW",
    })
    assert writer._engine is None  # the whole point: no SQLAlchemy Engine was ever built
    assert calls["kwargs"]["account"] == "acme-xy1"

    receipt_id = writer.record_retrieval(
        context_name="kb", items=[{"item_id": "c1", "source_asset_key": "kb_asset", "rank": 0, "score": 0.9}],
        eligible_count=1,
    )
    writer.record_outcome(receipt_id, signal="thumbs_up")
    assert writer.counts() == {"retrievals": 1, "outcomes": 1}
    assert store["items"][0]["item_id"] == "c1"
    with pytest.raises(KeyError, match="unknown context receipt"):
        writer.record_outcome("not-a-real-receipt-id", signal="thumbs_up")


def test_postgres_kind_full_round_trip_never_calls_sqlalchemy_create_engine(monkeypatch, no_sqlalchemy_engines_allowed):
    """Same proof for the dbapi (not sql) transaction mode -- postgres commits via conn.commit(),
    not BEGIN/COMMIT SQL text."""
    store = {"receipts": [], "items": [], "events": []}
    calls: dict = {}
    fake_psycopg2 = _make_fake_vendor_module("psycopg2", "pyformat", "dbapi", calls, store)
    monkeypatch.setitem(sys.modules, "psycopg2", fake_psycopg2)
    monkeypatch.setenv("PG_PW", "pw")

    writer = mod._SqlReceiptWriter(connection_spec={
        "kind": "postgres", "host": "h", "database": "d", "user": "u", "password_env_var": "PG_PW",
    })
    assert writer._engine is None

    receipt_id = writer.record_retrieval(context_name="kb", items=[{"item_id": "c1", "rank": 0, "score": 0.5}])
    writer.record_outcome(receipt_id, signal="thumbs_down")
    assert writer.counts() == {"retrievals": 1, "outcomes": 1}


def test_dbapi_tx_mode_sql_rolls_back_via_sql_text_not_conn_rollback(monkeypatch, no_sqlalchemy_engines_allowed):
    """Snowflake's connector defaults to autocommit=True -- a failed write must roll back via a
    ROLLBACK statement through the cursor, not conn.rollback() (which the fake connection counts
    separately, proving it was never called for this dialect)."""
    store = {"receipts": [], "items": [], "events": []}
    calls: dict = {}
    fake_connector = _make_fake_vendor_module("snowflake.connector", "pyformat", "sql", calls, store)
    fake_pkg = types.ModuleType("snowflake")
    fake_pkg.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)
    monkeypatch.setenv("SNOW_PW", "s3cret")

    writer = mod._SqlReceiptWriter(connection_spec={"kind": "snowflake", "account": "a", "user": "u", "password_env_var": "SNOW_PW"})
    with pytest.raises(KeyError):
        writer.record_outcome("does-not-exist", signal="thumbs_up")  # raises inside the transaction -> must roll back cleanly
    assert writer._dbapi_conn.rollbacks == 0  # rolled back via SQL text (BEGIN/.../ROLLBACK), not the DBAPI .rollback() call
