"""TeamsChatToolsComponent -- the chat agent's only window onto the Teams conversation it's
answering. Teams analog of `slack_chat_tools` -- no shared code (per this repo's convention),
but the same design.

A chat-triggered agent run (see `teams_agent_request_sensor`) knows almost nothing on its own:
the model's own prompt only carries `{tag.<key>}` identifiers (team, channel, thread,
requester), never the actual message text. `get_thread()` is how the agent actually reads the
conversation: it fetches the live thread from Microsoft Graph, fresh, every time it's called,
using the team/channel/thread identifiers this component reads from its OWN process env (set
via `{tag.<key>}` substitution in the calling agent's `mcp_servers[].env`, the same trusted,
server-side mechanism `dagster_workflow_tools`' `launch_job` uses for its requester identity,
never a tool argument). No database, no caching -- there is nothing here to go stale or leak
across runs.

Tool: `get_thread()` -- no arguments. Returns the last `max_messages` messages in the thread
(root message + replies, merged and sorted) as `{user, text, id, created_at}` rows, oldest
first, HTML stripped to plain text.

**A real design difference from Slack, not a copy-paste**: Slack's `conversations.replies`
returns the thread's root message AND its replies in one call, so `slack_chat_tools` never
needs to special-case "is this message the root." Microsoft Graph's
`.../messages/{id}/replies` returns ONLY replies (confirmed against Microsoft's own
`chatmessage-list-replies` reference) -- the root is a separate resource. So this component
makes two calls (`GET .../messages/{thread_id}` for the root, `GET .../messages/{thread_id}/
replies` for the rest) and merges them client-side, sorted by `createdDateTime`.

Safety: this tool only ever reads the ONE thread its own process env names -- there is no
team/channel/thread-id tool argument the model could use to read a different conversation.
Secrets accidentally pasted into a Teams message pass through `redact_text` (same patterns
`dagster_instance_tools` uses) before ever reaching the model.
"""
import json
import logging
import os
import re
import sqlite3
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization

# BEGIN receipt-message-links (inlined per component; keep copies in slack_reply and
# slack_chat_tools identical). Links a run's receipt ids (from a receipts-db-path-configured
# knowledge_search_server/hybrid_knowledge_search_server) to the Slack message that carried
# the answer built from them, so a later reaction (or slack_chat_tools.get_thread()) can find
# them back without parsing anything out of the reply text. Not part of the canonical
# receipt-warehouse block (resources/context_receipt_store) -- this table is SQLite-only and
# Slack-specific, never synced to a warehouse, so it stays out of that multi-dialect system.
def _ensure_message_links_table(conn) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS context_receipt_message_links ("
        "receipt_id TEXT NOT NULL, platform TEXT NOT NULL, channel TEXT NOT NULL, "
        "message_ts TEXT NOT NULL, created_at TEXT NOT NULL)"
    )


# ── SQL-backed alternative (Hooli feedback item 2: receipts_db_path is lost on every redeploy on
# Dagster+ Hybrid, same as knowledge_search_server/hybrid_knowledge_search_server's own item 1).
# Same canonical dialect/engine-creation convention those two components use (copied, not
# imported, per this repo's self-contained-component convention). receipts_sql_connection (Hooli
# feedback, 0.10.212 follow-up) is a second alternative to receipts_sql_url_env_var: connects via
# the vendor's own raw DBAPI connector instead of a SQLAlchemy URL, so Snowflake key-pair auth
# (private_key_env_var) actually works -- SQLAlchemy's URL-based connect path cannot carry
# connect_args at all (confirmed: private_key_file is blocked from a URL query string "for safety
# reasons", and private_key=<DER> hits a real snowflake-sqlalchemy bug, TypeError: typing.Any
# cannot be used with isinstance()). create_engine(f"{dialect}://", creator=<factory>) sidesteps
# this: the creator callable supplies an already-built DBAPI connection directly, so the URL is
# never parsed for connection args at all, while SQLAlchemy's own query-building (sa.text(...))
# still works unchanged. Same canonical _DBAPI_KINDS/_build_dbapi_connection resources/
# context_receipt_store's own sql_connection field uses (copied, not imported). ─────────────────
_SQL_DRIVER_HINTS = {
    "postgresql": "sqlalchemy psycopg2-binary (or psycopg[binary])", "postgres": "sqlalchemy psycopg2-binary (or psycopg[binary])", "mysql": "sqlalchemy pymysql",
    "mariadb": "sqlalchemy pymysql", "snowflake": "sqlalchemy snowflake-sqlalchemy", "databricks": "sqlalchemy databricks-sqlalchemy",
    "duckdb": "sqlalchemy duckdb-engine", "sqlite": "sqlalchemy",
}
_SQL_DIALECT_NAMES = {
    "postgresql": "postgres", "postgres": "postgres", "mysql": "mysql", "mariadb": "mysql",
    "sqlite": "sqlite", "duckdb": "duckdb", "snowflake": "snowflake", "databricks": "databricks",
}
# (string, timestamp) column types -- same convention as knowledge_search_server's canonical
# _RECEIPT_TYPES' S/T columns, trimmed to the dialects receipts_sql_url_env_var documents.
_REPLY_SQL_TYPES = {
    "snowflake": ("VARCHAR", "TIMESTAMP_TZ"), "databricks": ("STRING", "TIMESTAMP"),
    "postgres": ("TEXT", "TIMESTAMPTZ"), "mysql": ("VARCHAR(255)", "DATETIME(6)"),
    "duckdb": ("VARCHAR", "TIMESTAMPTZ"), "sqlite": ("TEXT", "TEXT"),
}
# kind -> dialect, the vendor package to pip install, required keys, other accepted keys -- same
# table resources/context_receipt_store's own sql_connection field uses (copied, not imported).
_DBAPI_KINDS: Dict[str, Dict[str, Any]] = {
    "snowflake": {"dialect": "snowflake", "pip": "snowflake-connector-python", "required": ("account", "user"),
                  "optional": ("warehouse", "database", "schema", "role", "authenticator", "password_env_var", "private_key_env_var",
                               "private_key_passphrase_env_var", "connect_args", "account_env_var", "user_env_var")},
    "databricks": {"dialect": "databricks", "pip": "databricks-sql-connector", "required": ("server_hostname", "http_path", "access_token_env_var"),
                   "optional": ("catalog", "schema", "connect_args")},
    "postgres": {"dialect": "postgres", "pip": "psycopg2-binary", "required": ("host", "database", "user"),
                 "optional": ("port", "password_env_var", "connect_args", "user_env_var")},
    "mysql": {"dialect": "mysql", "pip": "pymysql", "required": ("host", "database", "user"),
              "optional": ("port", "password_env_var", "connect_args", "user_env_var")},
}
# A required key in `_DBAPI_KINDS` may instead be given via this `*_env_var` alternate, so a value
# like a Snowflake account or username doesn't have to sit as a literal string in a public repo's
# YAML. The literal key keeps working unchanged for back-compat.
_ENV_VAR_ALTERNATES = {"account": "account_env_var", "user": "user_env_var"}
# This writer's own dialect name -> the SQLAlchemy dialect+driver prefix matching the DBAPI
# connector _build_dbapi_connection actually uses below (so create_engine(f"{prefix}://",
# creator=...) picks the right query-building dialect for a connection it never itself opens).
_DBAPI_SQLALCHEMY_URL_PREFIX = {
    "snowflake": "snowflake", "databricks": "databricks", "postgres": "postgresql+psycopg2", "mysql": "mysql+pymysql",
}


def _create_receipt_sql_engine(url: str) -> Any:
    """``sqlalchemy.create_engine`` with an actionable error when the driver isn't installed --
    same convention as resources/context_receipt_store's own `_create_sql_engine` (copied, not
    imported)."""
    scheme = url.split(":", 1)[0].split("+", 1)[0].lower()
    hint = _SQL_DRIVER_HINTS.get(scheme)
    try:
        import sqlalchemy

        try:
            return sqlalchemy.create_engine(url, pool_pre_ping=True)
        except ModuleNotFoundError as exc:
            if scheme in ("postgresql", "postgres") and "+" not in url.split(":", 1)[0] and getattr(exc, "name", "") == "psycopg":
                return sqlalchemy.create_engine("postgresql+psycopg2:" + url.split(":", 1)[1], pool_pre_ping=True)
            raise
    except (ImportError, Exception) as exc:  # noqa: BLE001 (NoSuchModuleError subclasses Exception, not ImportError)
        missing = isinstance(exc, ImportError) or type(exc).__name__ == "NoSuchModuleError"
        if missing and hint:
            raise ImportError(f"receipts_sql_url_env_var with a {scheme!r} URL needs its SQLAlchemy driver, which is "
                              f"not installed: pip install {hint}  (underlying error: {exc})") from exc
        raise


def _env_secret(env_var: str, what: str) -> str:
    value = dg.EnvVar(env_var).get_value()
    if not value:
        raise ValueError(f"receipts_sql_connection: environment variable {env_var} ({what}) is not set")
    return value


def _resolve_dbapi_value(spec: Dict[str, Any], key: str, *, what: str) -> Any:
    """``spec[key]`` if given literally, else ``spec[key + "_env_var"]`` resolved from the
    environment (see ``_ENV_VAR_ALTERNATES``); ``None`` if neither was given (the key was
    optional after all)."""
    if spec.get(key):
        return spec[key]
    env_key = _ENV_VAR_ALTERNATES.get(key)
    if env_key and spec.get(env_key):
        return _env_secret(spec[env_key], what)
    return None


def _build_dbapi_connection(spec: Dict[str, Any]):
    """``receipts_sql_connection`` -> ``(connection_factory, dialect)``. Copied from resources/
    context_receipt_store's own sql_connection/_build_dbapi_connection (same validation, same
    Snowflake PEM->DER key-pair handling), not imported, per this repo's self-contained-component
    convention. Validates the keys now; imports the vendor connector and reads secrets
    (``*_env_var`` keys) only when the factory is first called."""
    kind = spec.get("kind")
    if kind not in _DBAPI_KINDS:
        raise ValueError(f"receipts_sql_connection.kind must be one of {sorted(_DBAPI_KINDS)}, got {kind!r}")
    info = _DBAPI_KINDS[kind]
    unknown = sorted(set(spec) - {"kind"} - set(info["required"]) - set(info["optional"]))
    if unknown:
        raise ValueError(f"receipts_sql_connection (kind: {kind}) has unknown keys {unknown}; accepted: {sorted(set(info['required']) | set(info['optional']))}")
    missing = [
        k for k in info["required"]
        if not spec.get(k) and not spec.get(_ENV_VAR_ALTERNATES.get(k, ""))
    ]
    if missing:
        alt_hint = [f"{k} (or {_ENV_VAR_ALTERNATES[k]})" if k in _ENV_VAR_ALTERNATES else k for k in missing]
        raise ValueError(f"receipts_sql_connection (kind: {kind}) requires {alt_hint}")
    if kind == "snowflake" and bool(spec.get("password_env_var")) == bool(spec.get("private_key_env_var")) and spec.get("authenticator") is None:
        raise ValueError("receipts_sql_connection (kind: snowflake) needs exactly one of password_env_var or private_key_env_var (or an authenticator)")
    spec = dict(spec)

    def importer(module: str) -> Any:
        try:
            import importlib

            return importlib.import_module(module)
        except ImportError as exc:
            raise ImportError(f"receipts_sql_connection with kind {kind!r} needs the vendor connector, which is not installed: "
                              f"pip install {info['pip']}  (underlying error: {exc})") from exc

    def factory() -> Any:
        extra = dict(spec.get("connect_args") or {})
        if kind == "snowflake":
            connector = importer("snowflake.connector")
            args: Dict[str, Any] = {k: spec[k] for k in ("warehouse", "database", "schema", "role", "authenticator") if spec.get(k)}
            account = _resolve_dbapi_value(spec, "account", what="Snowflake account")
            if account:
                args["account"] = account
            user = _resolve_dbapi_value(spec, "user", what="Snowflake user")
            if user:
                args["user"] = user
            if spec.get("password_env_var"):
                args["password"] = _env_secret(spec["password_env_var"], "Snowflake password")
            if spec.get("private_key_env_var"):
                from cryptography.hazmat.primitives import serialization

                passphrase = (_env_secret(spec["private_key_passphrase_env_var"], "private key passphrase").encode()
                              if spec.get("private_key_passphrase_env_var") else None)
                key = serialization.load_pem_private_key(_env_secret(spec["private_key_env_var"], "PEM private key").encode(), password=passphrase)
                args["private_key"] = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
            return connector.connect(**args, **extra)
        if kind == "databricks":
            dbsql = importer("databricks.sql")
            args = {"server_hostname": spec["server_hostname"], "http_path": spec["http_path"],
                    "access_token": _env_secret(spec["access_token_env_var"], "Databricks access token")}
            args.update({k: spec[k] for k in ("catalog", "schema") if spec.get(k)})
            return dbsql.connect(**args, **extra)
        args = {"host": spec["host"], "user": _resolve_dbapi_value(spec, "user", what=f"{kind} user")}
        if spec.get("port"):
            args["port"] = int(spec["port"])
        if spec.get("password_env_var"):
            args["password"] = _env_secret(spec["password_env_var"], f"{kind} password")
        if kind == "postgres":
            return importer("psycopg2").connect(dbname=spec["database"], **args, **extra)
        return importer("pymysql").connect(database=spec["database"], **args, **extra)

    return factory, info["dialect"]


def _missing_schema_message(schema: str, exc: Exception) -> Optional[str]:
    """Heuristic across dialects -- Snowflake/Postgres/MySQL/Databricks all phrase a missing
    schema/database error differently, but all mention one of these phrases. This writer never
    issues CREATE SCHEMA (a role that can create tables often cannot create schemas), so a missing
    schema is an expected, named failure, not a raw driver traceback."""
    if not schema:
        return None
    msg = str(exc).lower()
    if any(p in msg for p in ("does not exist", "doesn't exist", "unknown database", "not found", "no such schema")):
        return (f"receipts_sql_schema {schema!r} must already exist -- this writer only ever runs "
                f"CREATE TABLE IF NOT EXISTS (never CREATE SCHEMA), since a role that can create "
                f"tables often cannot create schemas. Create the schema yourself, then retry. "
                f"(underlying error: {exc})")
    return None


def _sql_engine_and_dialect(sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None):
    if sql_connection:
        import sqlalchemy

        factory, dialect = _build_dbapi_connection(sql_connection)
        engine = sqlalchemy.create_engine(f"{_DBAPI_SQLALCHEMY_URL_PREFIX[dialect]}://", creator=factory, pool_pre_ping=True)
        return engine, dialect
    url = dg.EnvVar(sql_url_env_var).get_value()
    if not url:
        raise ValueError(f"receipts_sql_url_env_var: environment variable {sql_url_env_var!r} is not set")
    engine = _create_receipt_sql_engine(url)
    raw_dialect = engine.dialect.name
    return engine, _SQL_DIALECT_NAMES.get(raw_dialect, raw_dialect)


def _qualify_reply_table(name: str, schema: str, prefix: str, dialect: str) -> str:
    """Same quoting convention as resources/context_receipt_store's own receipt_table() (copied,
    not imported) -- for an arbitrary table name, not restricted to the 5 canonical receipt
    tables (context_receipt_message_links is Slack-specific and was never part of that system)."""
    parts = [p for p in schema.strip("`").split(".") if p] + [f"{prefix}{name}"]
    if dialect in ("databricks", "mysql"):
        return ".".join(f"`{p}`" for p in parts)
    if dialect in ("postgres", "duckdb", "sqlite"):
        return ".".join(f'"{p}"' for p in parts)
    return ".".join(parts)  # snowflake: unquoted, case-insensitive


def record_message_links(
    db_path: Optional[str], receipt_ids, *, platform: str, channel: str, message_ts: str,
    sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None,
    sql_schema: str = "", sql_table_prefix: str = "",
) -> None:
    if not receipt_ids:
        return
    if sql_url_env_var or sql_connection:
        import sqlalchemy as sa

        engine, dialect = _sql_engine_and_dialect(sql_url_env_var, sql_connection)
        S, T = _REPLY_SQL_TYPES.get(dialect, ("TEXT", "TEXT"))
        table = _qualify_reply_table("context_receipt_message_links", sql_schema, sql_table_prefix, dialect)
        created_at = datetime.now(timezone.utc).isoformat()
        with engine.begin() as conn:
            try:
                conn.execute(sa.text(
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    f"receipt_id {S} NOT NULL, platform {S} NOT NULL, channel {S} NOT NULL, "
                    f"message_ts {S} NOT NULL, created_at {T} NOT NULL)"
                ))
            except Exception as exc:  # noqa: BLE001 -- only to add missing-schema clarity; re-raised either way
                msg = _missing_schema_message(sql_schema, exc)
                if msg:
                    raise ValueError(msg) from exc
                raise
            for rid in receipt_ids:
                conn.execute(sa.text(
                    f"INSERT INTO {table} (receipt_id, platform, channel, message_ts, created_at) "
                    "VALUES (:rid, :platform, :channel, :message_ts, :created_at)"
                ), {"rid": rid, "platform": platform, "channel": channel, "message_ts": message_ts, "created_at": created_at})
        return
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        _ensure_message_links_table(conn)
        created_at = datetime.now(timezone.utc).isoformat()
        conn.executemany(
            "INSERT INTO context_receipt_message_links (receipt_id, platform, channel, message_ts, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            [(rid, platform, channel, message_ts, created_at) for rid in receipt_ids],
        )
        conn.commit()
    finally:
        conn.close()


def receipt_ids_for_message(
    db_path: Optional[str], *, platform: str, channel: str, message_ts: str,
    sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None,
    sql_schema: str = "", sql_table_prefix: str = "",
) -> List[str]:
    if sql_url_env_var or sql_connection:
        import sqlalchemy as sa

        engine, dialect = _sql_engine_and_dialect(sql_url_env_var, sql_connection)
        S, T = _REPLY_SQL_TYPES.get(dialect, ("TEXT", "TEXT"))
        table = _qualify_reply_table("context_receipt_message_links", sql_schema, sql_table_prefix, dialect)
        try:
            with engine.begin() as conn:
                conn.execute(sa.text(
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    f"receipt_id {S} NOT NULL, platform {S} NOT NULL, channel {S} NOT NULL, "
                    f"message_ts {S} NOT NULL, created_at {T} NOT NULL)"
                ))
                rows = conn.execute(sa.text(
                    f"SELECT DISTINCT receipt_id FROM {table} WHERE platform = :platform AND channel = :channel AND message_ts = :message_ts"
                ), {"platform": platform, "channel": channel, "message_ts": message_ts}).fetchall()
            return [r[0] for r in rows]
        except Exception:  # noqa: BLE001 -- never crash the rating sensor over a lookup failure
            return []
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        _ensure_message_links_table(conn)
        rows = conn.execute(
            "SELECT DISTINCT receipt_id FROM context_receipt_message_links WHERE platform = ? AND channel = ? AND message_ts = ?",
            (platform, channel, message_ts),
        ).fetchall()
        return [r[0] for r in rows]
    finally:
        conn.close()


def recent_message_links(
    db_path: Optional[str], *, platform: str, limit: int,
    sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None,
    sql_schema: str = "", sql_table_prefix: str = "",
) -> List[Dict[str, str]]:
    """Distinct (channel, message_ts) pairs this platform has linked, most-recently-linked
    first -- lets a rating sensor discover which bot messages to poll for reactions without a
    separate per-partition sidecar file."""
    if sql_url_env_var or sql_connection:
        import sqlalchemy as sa

        engine, dialect = _sql_engine_and_dialect(sql_url_env_var, sql_connection)
        S, T = _REPLY_SQL_TYPES.get(dialect, ("TEXT", "TEXT"))
        table = _qualify_reply_table("context_receipt_message_links", sql_schema, sql_table_prefix, dialect)
        try:
            with engine.begin() as conn:
                conn.execute(sa.text(
                    f"CREATE TABLE IF NOT EXISTS {table} ("
                    f"receipt_id {S} NOT NULL, platform {S} NOT NULL, channel {S} NOT NULL, "
                    f"message_ts {S} NOT NULL, created_at {T} NOT NULL)"
                ))
                rows = conn.execute(sa.text(
                    f"SELECT channel, message_ts, MAX(created_at) AS latest FROM {table} "
                    "WHERE platform = :platform GROUP BY channel, message_ts ORDER BY latest DESC LIMIT :limit"
                ), {"platform": platform, "limit": limit}).fetchall()
            return [{"channel": r[0], "message_ts": r[1]} for r in rows]
        except Exception:  # noqa: BLE001 -- never crash the rating sensor over a lookup failure
            return []
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        _ensure_message_links_table(conn)
        rows = conn.execute(
            "SELECT channel, message_ts, MAX(created_at) AS latest FROM context_receipt_message_links "
            "WHERE platform = ? GROUP BY channel, message_ts ORDER BY latest DESC LIMIT ?",
            (platform, limit),
        ).fetchall()
        return [{"channel": r[0], "message_ts": r[1]} for r in rows]
    finally:
        conn.close()


def receipt_ids_for_run(
    db_path: Optional[str], dagster_run_id: str, *,
    sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None,
    sql_schema: str = "", sql_table_prefix: str = "",
) -> List[str]:
    """Which receipts (from context_receipts, the canonical table knowledge_search_server/
    hybrid_knowledge_search_server write to when configured with a matching run_id_template)
    this Dagster run produced, OLDEST FIRST (receipt_id is a time-sortable ULID, same scheme
    knowledge_search_server's own _new_receipt_id uses -- plain lexicographic sort is chronological),
    so a caller that only wants the ONE receipt an answer is attributable to can take [-1]. Returns
    [] (not an error) if the canonical table doesn't exist yet -- a receipts_db_path/
    receipts_sql_url_env_var/receipts_sql_connection misconfiguration or an agent that made no
    searches must never fail the reply post itself."""
    if sql_url_env_var or sql_connection:
        import sqlalchemy as sa

        engine, dialect = _sql_engine_and_dialect(sql_url_env_var, sql_connection)
        table = _qualify_reply_table("context_receipts", sql_schema, sql_table_prefix, dialect)
        try:
            with engine.begin() as conn:
                rows = conn.execute(
                    sa.text(f"SELECT receipt_id FROM {table} WHERE dagster_run_id = :run_id ORDER BY receipt_id ASC"),
                    {"run_id": dagster_run_id},
                ).fetchall()
            return [r[0] for r in rows]
        except Exception:  # noqa: BLE001 -- table missing (or any other read failure) must never fail the reply post
            return []
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        rows = conn.execute(
            "SELECT receipt_id FROM context_receipts WHERE dagster_run_id = ? ORDER BY receipt_id ASC", (dagster_run_id,)
        ).fetchall()
        return [r[0] for r in rows]
    except sqlite3.OperationalError:
        return []
    finally:
        conn.close()


# Same vocabulary as context_receipt_store's own OUTCOME_SIGNALS / knowledge_search_server's
# own copy of it -- "+1"/"-1" (Slack's own reaction names for 👍/👎) map onto thumbs_up/thumbs_down.
OUTCOME_SIGNALS = {
    "thumbs_up": 1.0, "thumbs_down": -1.0, "accepted": 0.5, "edited": -0.3, "escalated": -0.7,
    "reopened": -0.7, "closed_won": 1.0, "closed_lost": -0.5, "reformulated": -0.2,
}


def record_outcome(
    db_path: Optional[str], receipt_id: str, *, signal: str, outcome_ref: Optional[str] = None,
    sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None,
    sql_schema: str = "", sql_table_prefix: str = "",
) -> None:
    """Same canonical shape as knowledge_search_server's own _ReceiptWriter.record_outcome --
    copied, not imported, per this repo's self-contained-component convention. Assumes
    context_receipts/context_receipt_events already exist (created by whichever
    knowledge_search_server/hybrid_knowledge_search_server wrote receipts for this run) --
    no-ops rather than crashing the rating sensor if they don't, or if receipt_id is unknown."""
    value = OUTCOME_SIGNALS.get(signal)
    if value is None:
        raise ValueError(f"unknown signal {signal!r}")
    payload = {"signal": signal, "value": float(value), "source": "slack_reaction", "outcome_ref": outcome_ref}
    if sql_url_env_var or sql_connection:
        import sqlalchemy as sa

        engine, dialect = _sql_engine_and_dialect(sql_url_env_var, sql_connection)
        receipts_table = _qualify_reply_table("context_receipts", sql_schema, sql_table_prefix, dialect)
        events_table = _qualify_reply_table("context_receipt_events", sql_schema, sql_table_prefix, dialect)
        try:
            with engine.begin() as conn:
                exists = conn.execute(
                    sa.text(f"SELECT 1 FROM {receipts_table} WHERE receipt_id = :rid"), {"rid": receipt_id},
                ).fetchone()
                if exists is None:
                    return
                conn.execute(sa.text(
                    f"INSERT INTO {events_table} (event_id, receipt_id, event_type, occurred_at, payload_json) "
                    "VALUES (:eid, :rid, 'outcome', :occurred_at, :payload)"
                ), {
                    "eid": str(uuid.uuid4()), "rid": receipt_id, "occurred_at": datetime.now(timezone.utc).isoformat(),
                    "payload": json.dumps(payload, sort_keys=True, separators=(",", ":")),
                })
        except Exception:  # noqa: BLE001 -- table missing (or any other write failure) must never crash the rating sensor
            return
        return
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        exists = conn.execute("SELECT 1 FROM context_receipts WHERE receipt_id = ?", (receipt_id,)).fetchone()
        if exists is None:
            return
        conn.execute(
            "INSERT INTO context_receipt_events (event_id, receipt_id, event_type, occurred_at, payload_json) "
            "VALUES (?, ?, 'outcome', ?, ?)",
            (str(uuid.uuid4()), receipt_id, datetime.now(timezone.utc).isoformat(),
             json.dumps(payload, sort_keys=True, separators=(",", ":"))),
        )
        conn.commit()
    except sqlite3.OperationalError:
        return
    finally:
        conn.close()
# END receipt-message-links

_AUDIT = logging.getLogger("teams_chat_tools.audit")

ALL_TOOLS = ("get_thread",)


# ── redaction -- same patterns dagster_instance_tools uses (duplicated, not imported, per this
# repo's self-contained-component convention) ────────────────────────────────────────────────
_REDACTED = "[REDACTED]"
_SECRET_KEY = r"(?:[\w.-]*(?:token|secret|passw(?:or)?d|passwd|pwd|api[_-]?key|apikey|access[_-]?key|private[_-]?key|client[_-]?secret|credential|authorization|auth|cookie|session[_-]?id)[\w.-]*)"
_REDACT_PATTERNS = [
    (re.compile(r"(?i)\b(authorization\s*[:=]\s*)(?:(bearer|basic|token|digest|negotiate)\s+)?[^\s,;'\"]+(?:\s+[^\s,;'\"]{8,})?"),
     lambda m: f"{m.group(1)}{(m.group(2) + ' ') if m.group(2) else ''}{_REDACTED}"),
    (re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]{8,}"), lambda m: f"{m.group(1)} {_REDACTED}"),
    (re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s:/@]+:)[^\s@/]+(@)"), lambda m: f"{m.group(1)}{_REDACTED}{m.group(2)}"),
    (re.compile(r"(?i)(['\"]?" + _SECRET_KEY + r"['\"]?\s*[:=]\s*)(['\"]?)(?!\[REDACTED\]|(?:bearer|basic|token|digest|negotiate)\s)([^\s,;'\"}\]]+)(\2)"),
     lambda m: f"{m.group(1)}{m.group(2)}{_REDACTED}{m.group(4)}"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}"), lambda m: _REDACTED),
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr|github_pat)_[A-Za-z0-9_]{16,}"), lambda m: _REDACTED),
    (re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"), lambda m: _REDACTED),
    (re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), lambda m: _REDACTED),
    (re.compile(r"\bAIza[0-9A-Za-z_-]{30,}"), lambda m: _REDACTED),
]


def redact_text(text: Any) -> str:
    s = str(text)
    for pattern, repl in _REDACT_PATTERNS:
        s = pattern.sub(repl, s)
    return s


def redact_obj(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: redact_obj(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact_obj(v) for v in obj]
    if isinstance(obj, str):
        return redact_text(obj)
    return obj


class ToolError(Exception):
    pass


# ── Inline fs helper: local + cloud (s3://, gs://, abfs://) via fsspec. Same shape as
# teams_run_request_sensor's / teams_agent_request_sensor's own copy, not a shared import.
# Only used to persist a rotated OAuth refresh token. ──
class _StateFS:
    def __init__(self, root: str):
        if "://" in root:
            import fsspec
            fs, rt = fsspec.core.url_to_fs(root)
            self.fs, self.root, self.is_uri = fs, rt.rstrip("/"), True
        else:
            self.fs, self.root, self.is_uri = None, str(Path(root).expanduser().resolve()), False

    def path(self, *parts: str) -> str:
        pieces = [self.root, *[p.strip("/") for p in parts if p]]
        return "/".join(pieces) if self.is_uri else str(Path(*pieces))

    def exists(self, p: str) -> bool:
        return bool(self.fs.exists(p)) if self.is_uri else Path(p).exists()

    def read_json(self, p: str) -> Any:
        import json as _json
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f:
                return _json.loads(f.read())
        return _json.loads(Path(p).read_text(encoding="utf-8"))

    def write_json(self, p: str, obj: Any) -> None:
        import json as _json
        body = _json.dumps(obj, indent=2, default=str)
        if self.is_uri:
            try:
                self.fs.makedirs("/".join(p.split("/")[:-1]), exist_ok=True)
            except Exception:
                pass
            with self.fs.open(p, "w", encoding="utf-8") as f:
                f.write(body)
        else:
            Path(p).parent.mkdir(parents=True, exist_ok=True)
            Path(p).write_text(body, encoding="utf-8")


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


# BEGIN teams functions (inlined per component; keep copies identical, see tests/test_teams_functions.py)
class TeamsError(RuntimeError):
    """Microsoft refused a Teams call. `status` is the HTTP status and `code` its own word for why, such as "Forbidden"."""

    def __init__(self, doing: str, status: int, code: str = "", detail: str = ""):
        self.status, self.code = status, code
        super().__init__(f"Teams could not {doing}: {code or 'HTTP'} ({status})" + (f": {detail}" if detail else ""))


class TeamsRateLimited(TeamsError):
    """Teams asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, doing: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(doing, 429, "TooManyRequests", f"retry after {retry_after:g}s")


def _teams_sign_in(tenant_id: str, client_id: str, client_secret: str, refresh_token: str) -> dict:
    """Trade the refresh token for an access token. Microsoft lets an account post to a channel, but not an app by itself,
    so somebody signs in once as that account and this keeps it signed in. The answer can hold a new refresh_token."""
    import requests

    r = requests.post(
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
        data={"client_id": client_id, "client_secret": client_secret, "grant_type": "refresh_token", "refresh_token": refresh_token,
              "scope": "https://graph.microsoft.com/.default offline_access"},
        timeout=30,
    )
    if r.status_code >= 300:
        try:
            body = r.json()
        except ValueError:
            body = {}
        raise TeamsError("sign in", r.status_code, body.get("error") or "", (body.get("error_description") or "").split("\r\n")[0])
    return r.json()


class TeamsFunctions:
    """What a pipeline does with Microsoft Teams, the same everywhere: the Teams connection offers these, and each Teams step
    uses them.

    They raise TeamsError when Microsoft says no. When it asks for a pause of up to `longest_wait` seconds they wait and try
    once more; for a longer one they raise TeamsRateLimited. A message is HTML: `to_html` turns plain text into it."""

    longest_wait = 30

    def get_token(self) -> str:
        raise NotImplementedError

    def call(self, method: str, path: str, doing: str = "do that", headers: dict = None, **arguments) -> dict:
        """Any Microsoft Graph request: call("get", "/teams/<id>/channels"). `arguments` go to requests (json, params, data)."""
        import time

        import requests

        graph = "https://graph.microsoft.com/"
        url = path if path.startswith(graph) else f"{graph}v1.0/{path.lstrip('/')}"
        for attempt in (1, 2):
            r = getattr(requests, method)(url, headers={"Authorization": f"Bearer {self.get_token()}", **(headers or {})}, timeout=60, **arguments)
            if r.status_code < 300:
                return {} if r.status_code == 204 else r.json()
            if r.status_code != 429:
                try:
                    error = r.json().get("error") or {}
                except ValueError:
                    error = {}
                raise TeamsError(doing, r.status_code, error.get("code") or "", error.get("message") or "")
            try:
                pause = float(r.headers.get("Retry-After") or 1)
            except ValueError:
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise TeamsRateLimited(doing, pause)
            time.sleep(pause)

    def _pages(self, path: str, doing: str, page_size: int, max_pages: int):
        params = {"$top": min(max(page_size, 1), 50)}  # 50 is Microsoft's limit
        for _ in range(max(max_pages, 1)):
            body = self.call("get", path, doing, params=params)
            yield from body.get("value") or []
            path, params = body.get("@odata.nextLink"), None
            if not path:
                return

    @staticmethod
    def _messages(team_id: str, channel_id: str, *more: str) -> str:
        return "/".join((f"/teams/{team_id}/channels/{channel_id}/messages", *more))

    @staticmethod
    def to_html(text: str) -> str:
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\n", "<br>")

    def post_to_channel(self, team_id: str, channel_id: str, html: str, attachments: list = None) -> dict:
        """Start a conversation. The answer has its `id`, which `reply` and the rest take, and its `webUrl`."""
        message = {"body": {"contentType": "html", "content": html}, **({"attachments": attachments} if attachments else {})}
        return self.call("post", self._messages(team_id, channel_id), "post to the channel", json=message)

    def reply(self, team_id: str, channel_id: str, message_id: str, html: str, attachments: list = None) -> dict:
        message = {"body": {"contentType": "html", "content": html}, **({"attachments": attachments} if attachments else {})}
        return self.call("post", self._messages(team_id, channel_id, message_id, "replies"), "reply", json=message)

    def update_reply(self, team_id: str, channel_id: str, message_id: str, reply_id: str, html: str) -> None:
        """Change a reply. Needs the ChannelMessage.ReadWrite permission, where posting needs only ChannelMessage.Send."""
        self.call("patch", self._messages(team_id, channel_id, message_id, "replies", reply_id), "change the reply",
                  json={"body": {"contentType": "html", "content": html}})

    def iter_channel(self, team_id: str, channel_id: str, hours: float = None, page_size: int = 50, max_pages: int = 10):
        """The channel's messages, newest first, without their replies. `hours` stops at the first one older than that."""
        import re
        from datetime import datetime, timedelta, timezone

        since = datetime.now(timezone.utc) - timedelta(hours=hours) if hours is not None else None
        for message in self._pages(self._messages(team_id, channel_id), "read the channel", page_size, max_pages):
            created = message.get("createdDateTime")
            if since and created:
                # Microsoft writes 7 digits after the seconds. Python before 3.11 reads exactly 3 or 6.
                created = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], created.replace("Z", "+00:00"), count=1)
                if datetime.fromisoformat(created) < since:
                    return
            yield message

    def read_channel(self, team_id: str, channel_id: str, page_size: int = 50, max_pages: int = 10) -> list:
        return list(self.iter_channel(team_id, channel_id, None, page_size, max_pages))

    def read_message(self, team_id: str, channel_id: str, message_id: str) -> dict:
        return self.call("get", self._messages(team_id, channel_id, message_id), "read the message")

    def read_replies(self, team_id: str, channel_id: str, message_id: str, page_size: int = 50, max_pages: int = 10) -> list:
        return list(self._pages(self._messages(team_id, channel_id, message_id, "replies"), "read the replies", page_size, max_pages))

    def _react(self, action: str, doing: str, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str) -> None:
        message = (parent_id, "replies", message_id) if parent_id else (message_id,)
        self.call("post", self._messages(team_id, channel_id, *message, action), doing, json={"reactionType": reaction})

    def add_reaction(self, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str = None) -> None:
        """`reaction` is an emoji, or like, heart, laugh, surprised, sad or angry. `parent_id` is for a reply: the message it's under."""
        self._react("setReaction", "add the reaction", team_id, channel_id, message_id, reaction, parent_id)

    def remove_reaction(self, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str = None) -> None:
        self._react("unsetReaction", "remove the reaction", team_id, channel_id, message_id, reaction, parent_id)

    @staticmethod
    def reactions(message: dict) -> dict:
        """{reaction: [ids of who gave it]} of a message or reply that was read."""
        given = {}
        for r in message.get("reactions") or []:
            who = ((r.get("user") or {}).get("user") or {}).get("id")
            if who:
                given.setdefault(r.get("reactionType") or "", []).append(who)
        return given

    def user_email(self, user_id: str):
        """None when it can't be looked up. Needs the User.Read.All permission."""
        try:
            user = self.call("get", f"/users/{user_id}", "look up a person", params={"$select": "mail,userPrincipalName"})
        except Exception:  # noqa: BLE001 -- a message is worth handling without knowing its sender's address
            return None
        return user.get("mail") or user.get("userPrincipalName")

    def files_folder(self, team_id: str, channel_id: str) -> dict:
        """Where the channel's Files tab keeps its files, for `upload_file`."""
        return self.call("get", f"/teams/{team_id}/channels/{channel_id}/filesFolder", "find the channel's files")

    def upload_file(self, folder: dict, path: str, name: str = None, media_type: str = None) -> dict:
        """Put a file of up to 250 MB in a channel's `files_folder`. The answer has its `webUrl`, to link to in a message.
        Needs the Files.ReadWrite permission."""
        import os
        from urllib.parse import quote

        with open(path, "rb") as f:
            data = f.read()
        where = f"/drives/{folder['parentReference']['driveId']}/items/{folder['id']}:/{quote(name or os.path.basename(path))}:/content"
        return self.call("put", where, "upload the file", headers={"Content-Type": media_type or "application/octet-stream"}, data=data)
# END teams functions


# BEGIN kept sign-in (inlined per component; keep copies identical, see tests/test_kept_sign_in.py)
import threading as _threading

_SIGN_INS: dict = {}  # what was renewed in this process, for when there is nowhere else to keep it
_SIGN_IN_LOCK = _threading.RLock()
_SIGN_IN_PAUSE = 2.0  # seconds between looks at the storage; has to be longer than a write to it takes


def _stay_signed_in(ask, first_token, state_key=None, how=None, log=None, force=False):
    """Get an access token with the newest refresh token there is, for services that replace it at each renewal.

    `ask(refresh_token)` calls the service and returns its answer. `first_token`, from the environment variable, is the
    starting point. With a `state_key` the newest one is kept in Dagster's defs state storage, and
    an access token with more than half its life left is shared instead of renewed. `how` says how to renew without a
    secret in it, for mcp_token_refresher. `force` renews even when the access token is still good.

    One run at a time renews: it leaves a note in the storage first, and the others wait for its result. The storage has no
    real lock, so a run that is refused looks once more for a newer token before it gives up."""
    import hashlib
    import json
    import tempfile
    import time
    import uuid
    from pathlib import Path

    from dagster import DagsterInstance, get_dagster_logger

    log = log or get_dagster_logger()
    given = hashlib.sha256(first_token.encode("utf-8")).hexdigest()[:16] if first_token else None
    key, claim_key, me, began = state_key or given, f"{state_key}--renewing", uuid.uuid4().hex, time.time()
    storage = instance = None  # the storage needs its instance to stay alive
    if state_key:
        try:
            from dagster._core.storage.defs_state.base import DefsStateStorage
            storage = DefsStateStorage.get()
            if storage is None:  # another thread than the run's own
                instance = DagsterInstance.get()
                storage = instance.defs_state_storage
        except Exception:  # noqa: BLE001 -- an older Dagster, or no instance here
            storage = None
        if storage is None:
            log.warning(
                f"state_key={state_key!r}: this Dagster instance has no defs_state_storage, so a replaced refresh token is kept only "
                "until this process ends and the next run may have to sign in again. Dagster+ has one, and so does a local "
                "instance with DAGSTER_HOME set; runs on several machines need defs_state_storage in dagster.yaml."
            )

    def load(name):
        if storage is None:
            return _SIGN_INS.get(name) or {}
        version = storage.get_latest_version(name)
        if version is None:
            return {}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            storage.download_state_to_path(name, version, path)
            return json.loads(path.read_text(encoding="utf-8"))

    def save(name, value):
        if storage is None:
            _SIGN_INS[name] = value
            return
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            path.write_text(json.dumps(value), encoding="utf-8")
            storage.upload_state_from_path(name, uuid.uuid4().hex, path)

    def shared(kept):
        """The kept access token, when it is good for a while yet and comes from this sign-in."""
        left = kept.get("expires_at", 0) - time.time()
        if not state_key or (given and kept.get("started_from") != given) or not kept.get("access_token"):
            return None
        if force and kept.get("renewed_at", 0) < began:
            return None
        if left <= max(300, kept.get("lifetime", 0) / 2):
            return None
        return {"access_token": kept["access_token"], "refresh_token": kept["refresh_token"], "expires_in": int(left)}

    with _SIGN_IN_LOCK:
        kept = load(key)
        if shared(kept):
            return shared(kept)
        claimed = False
        try:
            # Also proves that the storage can be written to, before a token that works only once is used up.
            while storage is not None and time.time() < began + 60:
                claim = load(claim_key)
                if claim.get("by") == me:
                    claimed = True
                    break
                if claim.get("until", 0) <= time.time():
                    save(claim_key, {"by": me, "until": time.time() + 60})
                time.sleep(_SIGN_IN_PAUSE)
            kept = load(key)
            if shared(kept):
                return shared(kept)

            tokens = [kept.get("refresh_token"), first_token]
            if given and kept.get("started_from") not in (None, given):
                tokens.reverse()  # somebody signed in again and changed the variable
            tokens = [t for t in dict.fromkeys(tokens) if t]
            answer = refused = None
            while tokens and answer is None:
                token = tokens.pop(0)
                try:
                    answer = ask(token)
                    break
                except Exception as e:  # noqa: BLE001 -- sorted out below
                    status = getattr(e, "status", None) or getattr(getattr(e, "response", None), "status_code", None)
                    if not state_key or status not in (400, 401):
                        raise
                    refused = e
                for _ in range(5 if storage is not None else 0):  # did another run get there first?
                    newer = load(key)
                    if newer.get("refresh_token") != kept.get("refresh_token"):
                        if shared(newer):
                            return shared(newer)
                        kept = newer
                        tokens.insert(0, newer["refresh_token"])
                        break
                    time.sleep(_SIGN_IN_PAUSE)
            if answer is None:
                detail = getattr(getattr(refused, "response", None), "text", "") or str(refused or "there is no refresh token")
                raise RuntimeError(
                    f"The sign-in kept under state_key={state_key!r} no longer works ({detail[:200]}). Sign in to the service "
                    "again and put the new refresh token in this connection's environment variable: it is then used by itself."
                ) from refused

            lifetime = float(answer.get("expires_in") or 0)
            new = {
                "refresh_token": answer.get("refresh_token") or token,
                "access_token": answer.get("access_token"),
                "expires_at": time.time() + lifetime,
                "lifetime": lifetime,
                "renewed_at": time.time(),
                "started_from": given or kept.get("started_from"),
                "how": how or kept.get("how"),
            }
            for attempt in range(4):  # writers of other keys can undo this one, so look whether it is there
                try:
                    save(key, new)
                    if storage is not None:
                        time.sleep(_SIGN_IN_PAUSE / 4)
                    if load(key).get("renewed_at", 0) >= new["renewed_at"]:
                        break
                except Exception as e:  # noqa: BLE001 -- the access token still works, so this run can go on
                    log.warning(f"Keeping the new refresh token under state_key={state_key!r} failed, attempt {attempt + 1}: {e}")
                    time.sleep(_SIGN_IN_PAUSE)
            else:
                log.error(f"The new refresh token for state_key={state_key!r} could not be kept. The next run may need a new sign-in.")
            return answer
        finally:
            if claimed:
                try:
                    save(claim_key, {"by": None, "until": 0})
                except Exception:  # noqa: BLE001 -- it runs out by itself
                    pass
# END kept sign-in


# BEGIN teams login (inlined per component; keep copies identical, see tests/test_teams_functions.py)
def _oauth_state_path(state) -> str:
    return state.path(".teams_oauth_state.json")


def _get_teams_bearer(state, tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str,
                      state_key=None) -> str:
    """Sign in with what these variables hold. Microsoft can hand out a new refresh token on any sign-in: Dagster's storage keeps it
    under `state_key`, or else `state`, the step's own folder when it has one. If the kept one stops working, the variable's is tried."""
    import os
    from datetime import datetime, timezone

    names = (tenant_id_env, client_id_env, client_secret_env, refresh_token_env)
    tenant_id, client_id, client_secret, given = (os.environ.get(n) for n in names)
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise RuntimeError(
            f"Teams auth env vars not all set: {', '.join(missing)} missing. Register an app at https://portal.azure.com (Entra ID, "
            "App registrations) and sign in once as the account that posts: the README of teams_run_request_sensor, 'Auth', has the steps."
        )
    tokens = [given]
    if state is not None:
        try:
            kept = state.read_json(_oauth_state_path(state)).get("refresh_token") if state.exists(_oauth_state_path(state)) else None
        except Exception:  # noqa: BLE001 -- an unreadable file is as good as none
            kept = None
        if kept and kept != given:
            tokens.insert(0, kept)
    if state_key:
        def ask(newest):
            try:
                return _teams_sign_in(tenant_id, client_id, client_secret, newest)
            except TeamsError:
                if newest != given or len(tokens) == 1:
                    raise
                return _teams_sign_in(tenant_id, client_id, client_secret, tokens[0])  # the folder's, from before there was a state_key

        return _stay_signed_in(ask, given, state_key, how={
            "token_endpoint": f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token", "auth": "form",
            "client_id": client_id, "client_secret_env_var": client_secret_env, "needs_secret": True,
            "extra": {"scope": "https://graph.microsoft.com/.default offline_access"},
        })["access_token"]
    for token in tokens:
        try:
            answer = _teams_sign_in(tenant_id, client_id, client_secret, token)
            break
        except TeamsError:
            if token == given:
                raise
    new = answer.get("refresh_token")
    if state is not None and new and new != token:
        state.write_json(_oauth_state_path(state), {"refresh_token": new, "rotated_at": datetime.now(timezone.utc).isoformat()})
    return answer["access_token"]


def _teams(tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str, state=None,
           longest_wait: float = 30, state_key=None) -> TeamsFunctions:
    """The connection's functions, signed in with what these variables hold. A sensor has a minute per tick, so it waits less."""
    bearer = _get_teams_bearer(state, tenant_id_env, client_id_env, client_secret_env, refresh_token_env, state_key)
    teams = TeamsFunctions()
    teams.longest_wait, teams.get_token = longest_wait, lambda: bearer
    return teams
# END teams login


def _strip_html(html: str) -> str:
    return re.sub(r"<[^>]+>", " ", html or "").strip()


class TeamsChatTools:
    """`get_thread()` is the one safe entry point (audit, size cap, redaction, error shaping).
    Reads the SAME team/channel/thread every call -- there is no per-call argument that could
    read a different conversation."""

    def __init__(
        self,
        *,
        tenant_id_env: str = "TEAMS_TENANT_ID",
        client_id_env: str = "TEAMS_CLIENT_ID",
        client_secret_env: str = "TEAMS_CLIENT_SECRET",
        refresh_token_env: str = "TEAMS_REFRESH_TOKEN",
        oauth_state_dir: Optional[str] = ".",
        state_key: Optional[str] = None,
        access_token: Optional[str] = None,
        team_id: Optional[str] = None,
        channel_id: Optional[str] = None,
        thread_id: Optional[str] = None,
        max_messages: int = 20,
        max_result_chars: int = 8000,
        receipts_db_path: Optional[str] = None,
        audit=None,
    ):
        self.tenant_id_env = tenant_id_env
        self.client_id_env = client_id_env
        self.client_secret_env = client_secret_env
        self.refresh_token_env = refresh_token_env
        self.oauth_state_dir = oauth_state_dir
        self.state_key = state_key
        self.access_token = access_token
        self.team_id = team_id
        self.channel_id = channel_id
        self.thread_id = thread_id
        self.max_messages = max(1, int(max_messages))
        self.max_result_chars = max(200, int(max_result_chars))
        self.receipts_db_path = receipts_db_path
        self._audit = audit or (lambda line: _AUDIT.info(line))

    def tool_names(self) -> List[str]:
        return list(ALL_TOOLS)

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        args = dict(args or {})
        try:
            self._audit(f"teams_chat_tools call tool={tool} args={redact_text(json.dumps(args, default=str))[:300]}")
        except Exception:  # an audit sink must never break a call
            pass
        if tool not in ALL_TOOLS:
            return {"error": f"unknown tool {tool!r}; available: {self.tool_names()}"}
        try:
            result = getattr(self, f"t_{tool}")(**args)
        except (ToolError, TeamsError) as e:
            return {"error": redact_text(str(e))}
        except TypeError as e:
            return {"error": f"bad arguments for {tool}: {redact_text(str(e))}"}
        except Exception as e:  # noqa: BLE001 -- surface as data, the agent loop must not crash
            return {"error": f"{tool} failed: {type(e).__name__}: {redact_text(str(e))[:300]}"}
        return self._fit(redact_obj(result))

    def _fit(self, result: Dict[str, Any]) -> Dict[str, Any]:
        cap = self.max_result_chars
        if len(json.dumps(result, default=str)) <= cap:
            return result
        messages = result.get("messages")
        while isinstance(messages, list) and len(messages) > 1 and len(json.dumps(result, default=str)) > cap:
            messages.pop(0)  # drop oldest first -- the most recent turns matter most to the agent
        if len(json.dumps(result, default=str)) <= cap:
            result["truncated"] = True
            return result
        text = json.dumps(result, default=str)[: max(0, cap - 120)]
        return {"truncated": True, "preview": text}

    def t_get_thread(self) -> Dict[str, Any]:
        """The conversation so far: the last `max_messages` messages in the thread this run is
        answering (root message + replies, merged and sorted by createdDateTime), oldest
        first, as {user, text, id, created_at} rows. Always reads THIS run's own team/channel/
        thread -- there is no argument, so the model can never point this at a different
        conversation."""
        if not self.team_id:
            raise ToolError("get_thread has no team configured (TEAMS_CHAT_TOOLS_TEAM_ID env var unset) -- normally set via a '{tag.teams/team_id}' placeholder in the calling agent's mcp_servers[].env; see README.")
        if not self.channel_id:
            raise ToolError("get_thread has no channel configured (TEAMS_CHAT_TOOLS_CHANNEL_ID env var unset) -- normally set via a '{tag.teams/channel_id}' placeholder in the calling agent's mcp_servers[].env; see README.")
        if not self.thread_id:
            raise ToolError("get_thread has no thread configured (TEAMS_CHAT_TOOLS_THREAD_ID env var unset) -- normally set via a '{tag.teams/thread_id}' placeholder in the calling agent's mcp_servers[].env; see README.")

        def sign_in():
            fs = _StateFS(self.oauth_state_dir) if self.oauth_state_dir else None
            return _teams(self.tenant_id_env, self.client_id_env, self.client_secret_env, self.refresh_token_env, fs, state_key=self.state_key)

        def read(teams):
            return [teams.read_message(self.team_id, self.channel_id, self.thread_id),
                    *teams.read_replies(self.team_id, self.channel_id, self.thread_id, self.max_messages, max_pages=3)]

        if self.access_token:  # from the run that started this process, which can reach Dagster's storage
            teams = TeamsFunctions()
            teams.get_token = lambda: self.access_token
            try:
                messages = read(teams)
            except TeamsError as e:
                if e.status != 401:
                    raise
                self.access_token = None  # it ran out during a long run
                messages = read(sign_in())
        else:
            messages = read(sign_in())
        combined = sorted(messages, key=lambda m: m.get("createdDateTime", ""))[-self.max_messages:]

        rows = []
        for m in combined:
            sender = (m.get("from") or {}).get("user")
            is_bot = not sender and bool((m.get("from") or {}).get("application"))
            row = {
                "user": (sender or {}).get("id"),
                "text": _strip_html((m.get("body") or {}).get("content") or ""),
                "id": m.get("id"),
                "created_at": m.get("createdDateTime"),
            }
            if self.receipts_db_path and is_bot:
                # A bot-authored message is a prior reply from this same chat agent -- look up
                # which receipt(s) (knowledge-base searches) it was built from, so the model
                # can cite or reference them directly instead of parsing its own past text.
                # channel encodes "{team_id}|{channel_id}" and message_ts encodes
                # "{thread_id}|{reply_id}" (not just the bare ids) -- teams_reply writes the
                # SAME composites, since addressing a Graph call (team+channel) and a specific
                # reply's own reactions (thread+reply) later (the rating watcher) both need
                # more than Slack's flat channel/ts addressing. See teams_reply's own module
                # docstring.
                try:
                    row["receipt_ids"] = receipt_ids_for_message(
                        self.receipts_db_path, platform="teams", channel=f"{self.team_id}|{self.channel_id}",
                        message_ts=f"{self.thread_id}|{m['id']}",
                    )
                except Exception:  # noqa: BLE001 -- a lookup failure must never break get_thread itself
                    row["receipt_ids"] = []
            rows.append(row)
        return {"team_id": self.team_id, "channel_id": self.channel_id, "thread_id": self.thread_id, "message_count": len(rows), "messages": rows}


class TeamsChatToolsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers `get_thread()` as a resource (default key `teams_chat_tools`).

    Use inside assets/ops: `context.resources.teams_chat_tools.call("get_thread", {})`.
    For an agent's `mcp_servers` (MCP only) run THIS FILE as the stdio MCP server -- see
    README.md."""

    resource_key: str = Field(default="teams_chat_tools", description="Resource key the toolset is registered under.")
    connection_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(default="TEAMS_REFRESH_TOKEN", description="Env var holding the INITIAL OAuth refresh token (see teams_run_request_sensor's README, 'Auth').", json_schema_extra={"ui:widget": "env_var"})
    teams_state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it; oauth_state_dir is then not needed.")
    oauth_state_dir: Optional[str] = Field(default=None, description="Local path or fsspec URI dedicated to this server's '.teams_oauth_state.json' (a rotated refresh token, if Microsoft ever issues one). Can be the SAME directory teams_agent_request_sensor uses -- they share nothing in code, but rotation state for the same Entra app/account is safe to share. Not needed with teams_state_key. With neither, the variable's token runs out after 90 days.")
    team_id_template: Optional[str] = Field(
        default="{tag.teams/team_id}",
        description="Template string for this spawned server's TEAMS_CHAT_TOOLS_TEAM_ID env value -- the calling agent's own {tag.<key>} substitution resolves it at run time. Set to a literal team id instead if every run should always read the same fixed team.",
    )
    channel_id_template: Optional[str] = Field(
        default="{tag.teams/channel_id}",
        description="Template string for this spawned server's TEAMS_CHAT_TOOLS_CHANNEL_ID env value, same mechanism as team_id_template.",
    )
    thread_id_template: Optional[str] = Field(
        default="{tag.teams/thread_id}",
        description="Template string for this spawned server's TEAMS_CHAT_TOOLS_THREAD_ID env value, same mechanism as team_id_template.",
    )
    max_messages: int = Field(default=20, description="Most recent messages get_thread returns.")
    max_result_chars: int = Field(default=8000, description="Upper bound on the serialized size of any tool result.")
    receipts_db_path: Optional[str] = Field(
        default=None,
        description=(
            "SQLite file path -- the SAME receipts_db_path a teams_reply instance (and the "
            "knowledge_search_server/hybrid_knowledge_search_server the agent calls) are "
            "configured with. When set, get_thread() attaches receipt_ids to any BOT-authored "
            "message in the thread (a prior reply from this same chat agent, looked up via "
            "teams_reply's own receipt-message link table)."
        ),
    )
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/"
            "env shape as MCPServerResource) under this key, built from this component's own "
            "settings. *_template fields are passed through VERBATIM as env values -- resolved "
            "by the calling agent's own {tag.*} substitution at run time, not by this "
            "component. Leave unset to skip this -- existing resource_key-only behavior is "
            "unchanged."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Teams Chat Tools", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"}, key="connection_resource_key")
        tenant_env, client_env, secret_env, refresh_env = (
            self.teams_tenant_id_env_var, self.teams_client_id_env_var,
            self.teams_client_secret_env_var, self.teams_refresh_token_env_var,
        )
        oauth_state_dir, max_messages, max_result_chars = self.oauth_state_dir, self.max_messages, self.max_result_chars
        receipts_db_path, teams_state_key = self.receipts_db_path, self.teams_state_key

        def _init(init_context):
            # The in-process resource_key path has no per-run tag substitution to resolve
            # team/channel/thread from (that mechanism lives in the calling agent component's
            # own compute function) -- a direct caller using this path must set them itself by
            # constructing TeamsChatTools directly, same as slack_chat_tools' resource_key path.
            return TeamsChatTools(
                tenant_id_env=tenant_env, client_id_env=client_env, client_secret_env=secret_env, refresh_token_env=refresh_env,
                oauth_state_dir=oauth_state_dir, state_key=teams_state_key, max_messages=max_messages, max_result_chars=max_result_chars,
                receipts_db_path=receipts_db_path,
            )

        res = dg.ResourceDefinition(resource_fn=_init, description="Reads the Teams thread a chat-triggered agent run is answering.")
        resources: Dict[str, Any] = {self.resource_key: res}

        if self.mcp_server_resource_key:
            mcp_env: Dict[str, str] = {
                "TEAMS_CHAT_TOOLS_TENANT_ID_ENV_VAR": tenant_env,
                "TEAMS_CHAT_TOOLS_CLIENT_ID_ENV_VAR": client_env,
                "TEAMS_CHAT_TOOLS_CLIENT_SECRET_ENV_VAR": secret_env,
                "TEAMS_CHAT_TOOLS_REFRESH_TOKEN_ENV_VAR": refresh_env,
                "TEAMS_CHAT_TOOLS_MAX_MESSAGES": str(max_messages),
                "TEAMS_CHAT_TOOLS_MAX_CHARS": str(max_result_chars),
                "TEAMS_CHAT_TOOLS_OAUTH_STATE_DIR": oauth_state_dir or "",
            }
            if self.team_id_template:
                mcp_env["TEAMS_CHAT_TOOLS_TEAM_ID"] = self.team_id_template
            if self.channel_id_template:
                mcp_env["TEAMS_CHAT_TOOLS_CHANNEL_ID"] = self.channel_id_template
            if self.thread_id_template:
                mcp_env["TEAMS_CHAT_TOOLS_THREAD_ID"] = self.thread_id_template
            if receipts_db_path:
                mcp_env["TEAMS_CHAT_TOOLS_RECEIPTS_DB_PATH"] = receipts_db_path
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key,
                type="stdio",
                command=[sys.executable, "-m", _this_module_name()],
                env=mcp_env,
                live_env_passthrough=[client_env, secret_env, tenant_env, refresh_env],
                kept_sign_in=teams_state_key,
            )

        return dg.Definitions(resources=resources)


# ── stdio MCP server entrypoint: python component.py (or python -m <dotted.path> for the
# mcp_server_resource_key path) ─────────────────────────────────────────────────────────────
class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined here rather than imported from
    resources/mcp_server_resource (confirmed not importable across components; same duck-typed
    copy every mcp_servers-aware consumer already expects). Same shape as slack_chat_tools' /
    dagster_instance_tools' own copies."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None
    kept_sign_in: Optional[str] = None  # the state_key: the run signs in, and hands the server an access token

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough, state_key = dumped.pop("live_env_passthrough", None), dumped.pop("kept_sign_in", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            if state_key:
                try:
                    names = [env[f"TEAMS_CHAT_TOOLS_{n}_ENV_VAR"] for n in ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET", "REFRESH_TOKEN")]
                    folder = env.get("TEAMS_CHAT_TOOLS_OAUTH_STATE_DIR")
                    teams = _teams(*names, _StateFS(folder) if folder else None, state_key=state_key)
                    env["TEAMS_CHAT_TOOLS_ACCESS_TOKEN"] = teams.get_token()
                except Exception as e:  # noqa: BLE001 -- the server signs in by itself then, and tells the agent if it can't
                    dg.get_dagster_logger().warning(f"teams_chat_tools: signing in with state_key={state_key!r} failed: {e}")
            dumped["env"] = env
        return dumped


def _this_module_name() -> str:
    """The real importable dotted path for `python -m <this>` -- only needed for the
    mcp_server_resource_key path. This tool doesn't need job reconstruction, so a bare
    `python component.py` invocation works fine too."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "teams_chat_tools's mcp_server_resource_key path must be run as `python -m "
        "<dotted.path.to.this.module>` (e.g. `python -m "
        "dagster_community_components.assets.ai.teams_chat_tools.component`), not "
        "`python component.py` directly."
    )


def build_mcp_server(tools: TeamsChatTools):
    """MCP server (official `mcp` package) exposing get_thread. Works on mcp 1.x and 2.x (same
    compat shim as slack_chat_tools'/dagster_instance_tools' own build_mcp_server)."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer (mcp.server.fastmcp now raises ModuleNotFoundError)
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server

    try:  # the SDK's own ToolError, not this module's -- see _mcp_call below for why that distinction matters.
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError  # mcp 2.x (confirmed live, 2.3.0)
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError  # mcp 1.x (stable FastMCP API, not live-verified here)

    mcp = _Server("teams-chat-tools")

    def _mcp_call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        """tools.call() never raises (see module docstring) -- a bad-arguments or failure comes back as a plain
        {"error": ...} dict, which the MCP transport would otherwise hand back as a NORMAL (isError=False) tool
        result indistinguishable from success. Re-raising here lets the `mcp` package's own exception handling
        (both fastmcp 1.x and mcp.server.mcpserver 2.x catch any exception from a registered tool function and
        turn it into a real isError=True CallToolResult) make the failure visible to whatever's counting failed
        calls in the agent loop. MUST be the SDK's own ToolError (_SdkToolError), not this module's: the SDK's
        tool dispatch (mcp/server/mcpserver/tools/base.py `Tool.run`) only keeps a raised exception's own message
        when it recognizes the exception as ITS OWN ToolError/ResourceError -- anything else (including a
        same-named ToolError class defined elsewhere) is treated as an unexpected crash and replaced with a
        generic 'Error executing tool <name>' before it reaches the client, throwing away the reason the agent
        needs to act on."""
        result = tools.call(name, args)
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])
        return result

    @mcp.tool()
    def get_thread() -> dict:
        """The conversation so far: the last messages in the thread this run is answering (root + replies, merged and sorted), oldest first, as {user, text, id, created_at} rows."""
        return _mcp_call("get_thread", {})

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: TEAMS_TENANT_ID/TEAMS_CLIENT_ID/TEAMS_CLIENT_SECRET/TEAMS_REFRESH_TOKEN (delegated
    OAuth -- see teams_run_request_sensor's README, 'Auth'; other names go in TEAMS_CHAT_TOOLS_TENANT_ID_ENV_VAR /
    _CLIENT_ID_ENV_VAR / _CLIENT_SECRET_ENV_VAR / _REFRESH_TOKEN_ENV_VAR), TEAMS_CHAT_TOOLS_OAUTH_STATE_DIR,
    TEAMS_CHAT_TOOLS_ACCESS_TOKEN (optional, from the calling run when teams_state_key is set),
    TEAMS_CHAT_TOOLS_TEAM_ID / _CHANNEL_ID / _THREAD_ID (normally resolved per-run by the
    CALLING agent's own {tag.*} substitution -- see README), TEAMS_CHAT_TOOLS_MAX_MESSAGES
    (default 20), TEAMS_CHAT_TOOLS_MAX_CHARS (default 8000),
    TEAMS_CHAT_TOOLS_RECEIPTS_DB_PATH (optional -- attaches receipt_ids to bot messages)."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    tools = TeamsChatTools(
        **{f"{name.lower()}_env": os.environ.get(f"TEAMS_CHAT_TOOLS_{name}_ENV_VAR") or f"TEAMS_{name}"
           for name in ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET", "REFRESH_TOKEN")},
        oauth_state_dir=os.environ.get("TEAMS_CHAT_TOOLS_OAUTH_STATE_DIR", ".") or None,
        access_token=os.environ.get("TEAMS_CHAT_TOOLS_ACCESS_TOKEN") or None,
        team_id=os.environ.get("TEAMS_CHAT_TOOLS_TEAM_ID") or None,
        channel_id=os.environ.get("TEAMS_CHAT_TOOLS_CHANNEL_ID") or None,
        thread_id=os.environ.get("TEAMS_CHAT_TOOLS_THREAD_ID") or None,
        max_messages=int(os.environ.get("TEAMS_CHAT_TOOLS_MAX_MESSAGES", "20")),
        max_result_chars=int(os.environ.get("TEAMS_CHAT_TOOLS_MAX_CHARS", "8000")),
        receipts_db_path=os.environ.get("TEAMS_CHAT_TOOLS_RECEIPTS_DB_PATH") or None,
    )
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()
