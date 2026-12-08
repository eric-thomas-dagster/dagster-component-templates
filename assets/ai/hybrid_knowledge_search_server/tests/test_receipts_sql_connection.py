"""receipts_sql_connection (Hooli feedback, 0.10.212 follow-up): the just-shipped
receipts_sql_url_env_var (a SQLAlchemy URL) cannot carry Snowflake key-pair auth at all --
confirmed both ways of putting a key-pair cred in a SQLAlchemy URL fail (private_key_file is
blocked from a URL query string "for safety reasons"; private_key=<DER> hits a real
snowflake-sqlalchemy bug). receipts_sql_connection connects via the vendor's own raw DBAPI
connector instead (same shape as resources/context_receipt_store's own sql_connection field,
and knowledge_search_server's own copy of this same mechanism -- see its
test_receipts_sql_connection.py for the full validation/DER-conversion test set this mirrors).

Per the directive: mock only the final vendor connect() call, never the PEM->DER conversion or
arg-building logic (_build_dbapi_connection) itself."""
import sys
import types

import pytest

from .conftest import load_component_module

mod = load_component_module()


def _install_fake_snowflake_connector(monkeypatch, calls):
    fake_connector = types.ModuleType("snowflake.connector")
    fake_connector.connect = lambda **kw: calls.setdefault("kwargs", kw) or object()
    fake_pkg = types.ModuleType("snowflake")
    fake_pkg.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)


def test_snowflake_key_pair_auth_passes_der_bytes_not_the_url_blocked_private_key_file(monkeypatch):
    rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.serialization import load_der_private_key

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    monkeypatch.setenv("SNOW_KEY", pem)

    calls: dict = {}
    _install_fake_snowflake_connector(monkeypatch, calls)

    factory, dialect = mod._build_dbapi_connection({
        "kind": "snowflake", "account": "acme-xy1", "user": "RCPT", "warehouse": "WH", "role": "TESTDB_WRITER",
        "private_key_env_var": "SNOW_KEY",
    })
    assert dialect == "snowflake"
    factory()

    kwargs = calls["kwargs"]
    assert kwargs["account"] == "acme-xy1" and kwargs["user"] == "RCPT" and kwargs["warehouse"] == "WH" and kwargs["role"] == "TESTDB_WRITER"
    assert "password" not in kwargs
    assert isinstance(kwargs["private_key"], bytes)
    reloaded = load_der_private_key(kwargs["private_key"], password=None)
    assert reloaded.private_numbers().d == key.private_numbers().d


def test_account_and_user_accept_env_var_alternates(monkeypatch):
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


def test_postgres_user_may_be_given_as_an_env_var(monkeypatch):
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
    assert calls["kwargs"]["user"] == "svc-account" and calls["kwargs"]["password"] == "pw"


def test_build_receipt_writer_rejects_more_than_one_of_three():
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod._build_receipt_writer(db_path="x.db", sql_connection={"kind": "postgres"})


def test_hybrid_knowledge_search_resource_rejects_more_than_one_receipts_option():
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod.HybridKnowledgeSearchResource(
            vector_store={"provider": "chromadb", "collection_name": "kb"}, graph={"provider": "networkx"},
            receipts_db_path="x.db", receipts_sql_connection={"kind": "postgres", "host": "h", "database": "d", "user": "u"},
        )


def test_hybrid_knowledge_search_server_component_rejects_more_than_one_receipts_option():
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod.HybridKnowledgeSearchServerComponent(
            resource_key="r", vector_store={"provider": "chromadb", "collection_name": "kb"},
            receipts_db_path="x.db", receipts_sql_url_env_var="X",
        )


def test_sql_connection_env_var_names_collects_every_env_var_reference():
    spec = {
        "kind": "snowflake", "account_env_var": "ACC", "user_env_var": "USR",
        "private_key_env_var": "KEY", "private_key_passphrase_env_var": "PP", "warehouse": "WH",
    }
    assert mod.sql_connection_env_var_names(spec) == ["ACC", "KEY", "PP", "USR"]


@pytest.mark.parametrize("message", [
    "Schema 'TESTDB.CONTEXT_RECEIPTS' does not exist or not authorized.",
    'relation "ctx.context_receipts" does not exist',
    "Unknown database 'ctx'",
])
def test_missing_schema_message_recognizes_cross_dialect_phrasings(message):
    out = mod._missing_schema_message("ctx", Exception(message))
    assert out is not None
    assert "ctx" in out and "CREATE TABLE IF NOT EXISTS" in out and "never CREATE SCHEMA" in out


def test_ensure_tables_wraps_missing_schema_error_as_a_clear_value_error():
    writer = mod._SqlReceiptWriter.__new__(mod._SqlReceiptWriter)
    import sqlalchemy as sa
    writer._sa = sa
    writer._dialect = "postgres"
    writer._schema = "ghost_schema"
    writer._prefix = ""

    class _FakeConn:
        def execute(self, *a, **k):
            raise Exception('schema "ghost_schema" does not exist')

    class _FakeEngineCtx:
        def __enter__(self):
            return _FakeConn()

        def __exit__(self, *a):
            return False

    writer._engine = types.SimpleNamespace(begin=lambda: _FakeEngineCtx())
    with pytest.raises(ValueError, match=r"receipts_sql_schema 'ghost_schema' must already exist"):
        writer._ensure_tables()
