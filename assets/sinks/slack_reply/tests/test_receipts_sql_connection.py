"""receipts_sql_connection (Hooli feedback, 0.10.212 follow-up): mirrors
knowledge_search_server/hybrid_knowledge_search_server's own test_receipts_sql_connection.py --
same inlined _build_dbapi_connection/_DBAPI_KINDS copy, same validation and Snowflake PEM->DER
key-pair handling. Per the directive: mock only the final vendor connect() call."""
import sys
import types

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _install_fake_snowflake_connector(monkeypatch, calls):
    fake_connector = types.ModuleType("snowflake.connector")
    fake_connector.connect = lambda **kw: calls.setdefault("kwargs", kw) or object()
    fake_pkg = types.ModuleType("snowflake")
    fake_pkg.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)


def test_snowflake_key_pair_auth_passes_der_bytes(mod, monkeypatch):
    """The real reported bug: a SQLAlchemy URL cannot carry a Snowflake key-pair private key at
    all (connect_args isn't reachable through a URL). Proves receipts_sql_connection's DBAPI path
    actually converts the PEM to DER and passes it as a connect() kwarg instead."""
    rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    from cryptography.hazmat.primitives import serialization

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    monkeypatch.setenv("SNOW_KEY", pem)

    calls: dict = {}
    _install_fake_snowflake_connector(monkeypatch, calls)
    factory, dialect = mod._build_dbapi_connection({"kind": "snowflake", "account": "a", "user": "u", "private_key_env_var": "SNOW_KEY"})
    assert dialect == "snowflake"
    factory()
    assert "password" not in calls["kwargs"] and isinstance(calls["kwargs"]["private_key"], bytes)


def test_account_and_user_accept_env_var_alternates(mod, monkeypatch):
    monkeypatch.setenv("SNOW_ACCOUNT", "acme-xy1")
    monkeypatch.setenv("SNOW_USER", "RCPT")
    monkeypatch.setenv("SNOW_PW", "s3cret")
    calls: dict = {}
    _install_fake_snowflake_connector(monkeypatch, calls)
    factory, _ = mod._build_dbapi_connection({
        "kind": "snowflake", "account_env_var": "SNOW_ACCOUNT", "user_env_var": "SNOW_USER", "password_env_var": "SNOW_PW",
    })
    factory()
    assert calls["kwargs"]["account"] == "acme-xy1" and calls["kwargs"]["user"] == "RCPT"


def test_postgres_user_may_be_given_as_an_env_var(mod, monkeypatch):
    calls: dict = {}
    fake = types.ModuleType("psycopg2")
    fake.connect = lambda **kw: calls.setdefault("kwargs", kw) or object()
    monkeypatch.setitem(sys.modules, "psycopg2", fake)
    monkeypatch.setenv("PG_USER", "svc-account")
    monkeypatch.setenv("PG_PW", "pw")
    factory, dialect = mod._build_dbapi_connection({
        "kind": "postgres", "host": "h", "database": "d", "user_env_var": "PG_USER", "password_env_var": "PG_PW",
    })
    assert dialect == "postgres"
    factory()
    assert calls["kwargs"]["user"] == "svc-account"


def test_unknown_kind_raises_clear_error(mod):
    with pytest.raises(ValueError, match="receipts_sql_connection.kind must be one of"):
        mod._build_dbapi_connection({"kind": "oracle"})


def test_slack_reply_component_rejects_more_than_one_receipts_option(mod):
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod.SlackReplyComponent(
            asset_name="chat_reply", upstream_asset_key="chat_agent",
            receipts_db_path="x.db", receipts_sql_connection={"kind": "postgres", "host": "h", "database": "d", "user": "u"},
        )


def test_slack_reply_component_accepts_exactly_one(mod):
    comp = mod.SlackReplyComponent(
        asset_name="chat_reply", upstream_asset_key="chat_agent",
        receipts_sql_connection={"kind": "postgres", "host": "h", "database": "d", "user": "u"},
    )
    assert comp.receipts_sql_connection == {"kind": "postgres", "host": "h", "database": "d", "user": "u"}


@pytest.mark.parametrize("message", [
    "Schema 'TESTDB.CONTEXT_RECEIPTS' does not exist or not authorized.",
    'relation "ctx.context_receipts" does not exist',
])
def test_missing_schema_message_recognizes_cross_dialect_phrasings(mod, message):
    out = mod._missing_schema_message("ctx", Exception(message))
    assert out is not None and "never CREATE SCHEMA" in out


def test_record_message_links_wraps_missing_schema_error(mod, monkeypatch):
    """record_message_links is the one function in this drift-tested block that does NOT swallow
    its own write failures -- proves the missing-schema clarity reaches the caller here."""
    class _FakeConn:
        def execute(self, *a, **k):
            raise Exception('schema "ghost" does not exist')

    class _FakeEngineCtx:
        def __enter__(self):
            return _FakeConn()

        def __exit__(self, *a):
            return False

    fake_engine = types.SimpleNamespace(begin=lambda: _FakeEngineCtx())
    monkeypatch.setattr(mod, "_sql_engine_and_dialect", lambda *a, **k: (fake_engine, "postgres"))
    with pytest.raises(ValueError, match=r"receipts_sql_schema 'ghost' must already exist"):
        mod.record_message_links(
            None, ["r1"], platform="slack", channel="C1", message_ts="1.0",
            sql_connection={"kind": "postgres", "host": "h", "database": "d", "user": "u"}, sql_schema="ghost",
        )
