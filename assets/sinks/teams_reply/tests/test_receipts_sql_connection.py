"""receipts_sql_connection (Hooli feedback, 0.10.212 follow-up): mirrors slack_reply's own
test_receipts_sql_connection.py -- same inlined _build_dbapi_connection/_DBAPI_KINDS copy, same
validation and Snowflake PEM->DER key-pair handling. Per the directive: mock only the final
vendor connect() call."""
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


def test_unknown_kind_raises_clear_error(mod):
    with pytest.raises(ValueError, match="receipts_sql_connection.kind must be one of"):
        mod._build_dbapi_connection({"kind": "oracle"})


def test_teams_reply_component_rejects_more_than_one_receipts_option(mod, tmp_path):
    with pytest.raises(ValueError, match="configure at most one of receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection"):
        mod.TeamsReplyComponent(
            asset_name="chat_reply", upstream_asset_key="chat_agent", oauth_state_dir=str(tmp_path / "state"),
            receipts_db_path="x.db", receipts_sql_connection={"kind": "postgres", "host": "h", "database": "d", "user": "u"},
        )


def test_teams_reply_component_accepts_exactly_one(mod, tmp_path):
    comp = mod.TeamsReplyComponent(
        asset_name="chat_reply", upstream_asset_key="chat_agent", oauth_state_dir=str(tmp_path / "state"),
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
