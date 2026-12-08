"""receipts_sql_connection (Hooli feedback, 0.10.212 follow-up): the just-shipped
receipts_sql_url_env_var (a SQLAlchemy URL) cannot carry Snowflake key-pair auth at all --
confirmed both ways of putting a key-pair cred in a SQLAlchemy URL fail (private_key_file is
blocked from a URL query string "for safety reasons"; private_key=<DER> hits a real
snowflake-sqlalchemy bug). receipts_sql_connection connects via the vendor's own raw DBAPI
connector instead (same shape as resources/context_receipt_store's own sql_connection field),
sidestepping the URL entirely via create_engine(creator=...).

Per the directive: mock only the final vendor connect() call, never the PEM->DER conversion or
arg-building logic (_build_dbapi_connection) itself."""
import sys
import types

import pytest

from .conftest import load_component_module

mod = load_component_module()


# ───────────────────────── _build_dbapi_connection: validation ─────────────────────────

def test_unknown_kind_raises_clear_error():
    with pytest.raises(ValueError, match="receipts_sql_connection.kind must be one of"):
        mod._build_dbapi_connection({"kind": "oracle"})


def test_unknown_key_raises_clear_error():
    with pytest.raises(ValueError, match="unknown keys"):
        mod._build_dbapi_connection({"kind": "postgres", "host": "h", "database": "d", "user": "u", "bogus_key": 1})


def test_missing_required_key_names_both_literal_and_env_var_alternate():
    with pytest.raises(ValueError, match=r"account \(or account_env_var\)"):
        mod._build_dbapi_connection({"kind": "snowflake", "user": "u", "password_env_var": "P"})


def test_snowflake_requires_exactly_one_of_password_or_private_key():
    with pytest.raises(ValueError, match="needs exactly one of password_env_var or private_key_env_var"):
        mod._build_dbapi_connection({"kind": "snowflake", "account": "a", "user": "u"})
    with pytest.raises(ValueError, match="needs exactly one of password_env_var or private_key_env_var"):
        mod._build_dbapi_connection({
            "kind": "snowflake", "account": "a", "user": "u",
            "password_env_var": "P", "private_key_env_var": "K",
        })


# ───────────────────────── _build_dbapi_connection: real Snowflake key-pair auth ─────────────────────────

def _install_fake_snowflake_connector(monkeypatch, calls):
    fake_connector = types.ModuleType("snowflake.connector")
    fake_connector.connect = lambda **kw: calls.setdefault("kwargs", kw) or object()
    fake_pkg = types.ModuleType("snowflake")
    fake_pkg.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)


def test_snowflake_key_pair_auth_passes_der_bytes_not_the_url_blocked_private_key_file(monkeypatch):
    """The real reported bug: a SQLAlchemy URL cannot carry connect_args at all, so a PEM private
    key has nowhere to go. This proves the actual fix: the real PEM (from the env var) is loaded,
    converted to DER (PKCS8, unencrypted), and passed as a connect() kwarg -- never near a URL."""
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
    factory()  # the actual connect() call -- mocked, per directive, nothing else

    kwargs = calls["kwargs"]
    assert kwargs["account"] == "acme-xy1" and kwargs["user"] == "RCPT" and kwargs["warehouse"] == "WH" and kwargs["role"] == "TESTDB_WRITER"
    assert "password" not in kwargs
    assert isinstance(kwargs["private_key"], bytes)
    # Genuinely the DER re-encoding of the SAME key (round-trips through cryptography, not a stub).
    reloaded = load_der_private_key(kwargs["private_key"], password=None)
    assert reloaded.private_numbers().d == key.private_numbers().d


def test_snowflake_key_pair_with_passphrase(monkeypatch):
    rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    from cryptography.hazmat.primitives import serialization

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.BestAvailableEncryption(b"pp")).decode()
    monkeypatch.setenv("SNOW_KEY", pem)
    monkeypatch.setenv("SNOW_PP", "pp")

    calls: dict = {}
    _install_fake_snowflake_connector(monkeypatch, calls)
    factory, _ = mod._build_dbapi_connection({
        "kind": "snowflake", "account": "a", "user": "u",
        "private_key_env_var": "SNOW_KEY", "private_key_passphrase_env_var": "SNOW_PP",
    })
    factory()
    assert isinstance(calls["kwargs"]["private_key"], bytes)


def test_account_and_user_accept_env_var_alternates(monkeypatch):
    """The real reported ask (item 12/2): account/user forced as literal YAML keys -- confirms
    account_env_var/user_env_var work here too, same as resources/context_receipt_store's own
    sql_connection field."""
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


def test_literal_account_and_user_still_work_unchanged(monkeypatch):
    monkeypatch.setenv("SNOW_PW", "s3cret")
    calls: dict = {}
    _install_fake_snowflake_connector(monkeypatch, calls)
    factory, _ = mod._build_dbapi_connection({"kind": "snowflake", "account": "a", "user": "u", "password_env_var": "SNOW_PW"})
    factory()
    assert calls["kwargs"]["account"] == "a" and calls["kwargs"]["user"] == "u"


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


def test_missing_vendor_connector_names_the_pip_install(monkeypatch):
    import importlib
    real_import_module = importlib.import_module

    def fake_import_module(name, *a, **k):
        if name.startswith("snowflake"):
            raise ImportError(f"No module named {name!r}")
        return real_import_module(name, *a, **k)

    monkeypatch.setattr(importlib, "import_module", fake_import_module)
    factory, _ = mod._build_dbapi_connection({"kind": "snowflake", "account": "a", "user": "u", "password_env_var": "P"})
    monkeypatch.setenv("P", "x")
    with pytest.raises(ImportError, match="pip install snowflake-connector-python"):
        factory()


# ───────────────────────── exactly-one-of-three validation ─────────────────────────

def test_build_receipt_writer_rejects_more_than_one_of_three():
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod._build_receipt_writer(db_path="x.db", sql_connection={"kind": "postgres"})
    with pytest.raises(ValueError, match="configure at most one of"):
        mod._build_receipt_writer(sql_url_env_var="X", sql_connection={"kind": "postgres"})
    with pytest.raises(ValueError, match="configure at most one of"):
        mod._build_receipt_writer(db_path="x.db", sql_url_env_var="X", sql_connection={"kind": "postgres"})


def test_build_receipt_writer_returns_none_when_none_configured():
    assert mod._build_receipt_writer() is None


def test_knowledge_search_resource_rejects_more_than_one_receipts_option():
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod.KnowledgeSearchResource(
            provider="chromadb", collection_name="kb",
            receipts_db_path="x.db", receipts_sql_connection={"kind": "postgres", "host": "h", "database": "d", "user": "u"},
        )


def test_knowledge_search_server_component_rejects_more_than_one_receipts_option():
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod.KnowledgeSearchServerComponent(
            resource_key="r", collection_name="kb",
            receipts_db_path="x.db", receipts_sql_url_env_var="X",
        )


# ───────────────────────── sql_connection_env_var_names (live_env_passthrough) ─────────────────────────

def test_sql_connection_env_var_names_collects_every_env_var_reference():
    spec = {
        "kind": "snowflake", "account_env_var": "ACC", "user_env_var": "USR",
        "private_key_env_var": "KEY", "private_key_passphrase_env_var": "PP", "warehouse": "WH",
    }
    assert mod.sql_connection_env_var_names(spec) == ["ACC", "KEY", "PP", "USR"]


def test_sql_connection_env_var_names_ignores_non_env_var_keys_and_empties():
    assert mod.sql_connection_env_var_names({"kind": "postgres", "host": "h", "password_env_var": ""}) == []


# ───────────────────────── missing-schema clarity (item 5) ─────────────────────────

@pytest.mark.parametrize("message", [
    "Schema 'TESTDB.CONTEXT_RECEIPTS' does not exist or not authorized.",
    'relation "ctx.context_receipts" does not exist',
    "Unknown database 'ctx'",
    'schema "ctx" does not exist',
])
def test_missing_schema_message_recognizes_cross_dialect_phrasings(message):
    out = mod._missing_schema_message("ctx", Exception(message))
    assert out is not None
    assert "ctx" in out and "CREATE TABLE IF NOT EXISTS" in out and "never CREATE SCHEMA" in out
    assert message in out  # underlying error preserved, nothing hidden


def test_missing_schema_message_is_none_for_unrelated_errors_or_empty_schema():
    assert mod._missing_schema_message("ctx", Exception("connection refused")) is None
    assert mod._missing_schema_message("", Exception("Schema 'x' does not exist")) is None


def test_ensure_tables_wraps_missing_schema_error_as_a_clear_value_error(monkeypatch):
    """The writer never issues CREATE SCHEMA -- confirmed by inspecting receipt_table_ddl's own
    output -- so a missing schema always surfaces as this raw-driver failure today. This proves
    _SqlReceiptWriter._ensure_tables converts it into the clear, named error instead."""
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
