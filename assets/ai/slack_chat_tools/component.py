"""SlackChatToolsComponent -- the chat agent's only window onto the conversation it's answering.

A chat-triggered agent run (see `slack_agent_request_sensor`) knows almost nothing on its own:
the model's own prompt only carries `{tag.<key>}` identifiers (channel, thread, requester), never
the actual message text -- see that sensor's own README for why stuffing chat text into a Dagster
run tag is the wrong design. `get_thread()` is how the agent actually reads the conversation: it
fetches the live thread from Slack, fresh, every time it's called, using the channel/thread
identifiers this component reads from its OWN process env (set via `{tag.<key>}` substitution in
the calling agent's `mcp_servers[].env` -- same trusted, server-side mechanism
`dagster_workflow_tools`' `launch_job` uses for its requester identity, never a tool argument).
No database, no caching -- there is nothing here to go stale or leak across runs.

How agents consume it (same shape as dagster_instance_tools / dagster_workflow_tools, verified
against agentic_pipeline in this repo): `tool_use_loop` / `mcp_call` / `agent_call` / the agent
components obtain tools ONLY from MCP servers. So this file is BOTH
  1. an importable toolset (`SlackChatTools`, plus `SlackChatToolsComponent` that registers it
     as a Dagster resource), and
  2. a self-contained stdio MCP server: `python component.py` (or `python -m
     <dotted.path>` for the `mcp_server_resource_key` path).

Tool: `get_thread()` -- no arguments. Returns the last `max_messages` messages in the thread
(or just the single message, if it isn't part of one) as `{user, text, ts}` rows, oldest first.
Uses `conversations.replies`, which Slack's own docs confirm works for a solo, non-threaded
message too (it just returns that one message) -- so this component never needs to know whether
the triggering message was actually in a thread; `slack_agent_request_sensor` always sets the
`slack/thread_ts` tag to the real thread root if there is one, else the message's own `ts`.

Safety: this tool only ever reads the ONE thread its own process env names -- there is no
"channel" or "thread_ts" tool argument the model could use to read a different conversation.
Secrets accidentally pasted into a Slack message pass through `redact_text` (same patterns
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
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field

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

# BEGIN report-manifest (read-only; inlined per component, kept byte-identical to the shared
# reader functions in report_tools_server's own writer copy -- see tests/test_report_manifest_drift.py)
import json as _rm_json  # noqa: E402,F401
import os as _rm_os  # noqa: E402,F401


def _report_run_dir(files_dir: str, run_id: Optional[str]) -> str:
    return _rm_os.path.join(_rm_os.path.expanduser(files_dir), run_id or "_unscoped")


def _report_manifest_path(files_dir: str, run_id: Optional[str]) -> str:
    return _rm_os.path.join(_report_run_dir(files_dir, run_id), "manifest.json")


def read_run_manifest(files_dir: str, run_id: Optional[str]) -> List[Dict[str, Any]]:
    """Every file {file_id, name, media_type, path, size_bytes, tool, created_at} report_tools_server has
    written for this run so far. Trusted, run-scoped lookup -- same reasoning as receipts_db_path's own
    receipt_ids_for_run: a caller only ever reads its OWN run's files by the run id Dagster itself put on the
    run (never an argument an agent could spoof)."""
    path = _report_manifest_path(files_dir, run_id)
    if not _rm_os.path.isfile(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = _rm_json.load(f)
        return data if isinstance(data, list) else []
    except (OSError, ValueError):
        return []


def lookup_report_file(files_dir: str, run_id: Optional[str], file_id: str) -> Optional[Dict[str, Any]]:
    for entry in read_run_manifest(files_dir, run_id):
        if entry.get("file_id") == file_id:
            return entry
    return None
# END report-manifest (read-only)

_AUDIT = logging.getLogger("slack_chat_tools.audit")

ALL_TOOLS = ("get_thread", "upload_files", "create_canvas")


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


# BEGIN slack functions (inlined per component; keep copies identical, see tests/test_slack_functions.py)
class SlackError(RuntimeError):
    """Slack refused a call. `error` is Slack's own word for why, such as "channel_not_found"."""

    def __init__(self, method: str, error: str, detail: str = ""):
        self.method, self.error = method, error
        super().__init__(f"Slack {method} failed: {error}{detail}")


class SlackRateLimited(SlackError):
    """Slack asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, method: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(method, "ratelimited", f" (retry after {retry_after:g}s)")


class SlackFunctions:
    """What a pipeline does with Slack, the same everywhere: the Slack connection offers these, and each Slack step uses them.

    They raise SlackError when Slack says no. When Slack asks for a pause of up to `longest_wait` seconds they wait and
    try once more; for a longer one they raise SlackRateLimited. Anything else Slack's API takes can be given by name."""

    longest_wait = 30
    # Slack posts to a channel by its name, but for these it only takes the id.
    _by_id = frozenset({"conversations_history", "conversations_replies", "reactions_add", "reactions_get", "reactions_remove", "chat_update", "files_upload_v2"})
    _known_channels = {}

    def get_client(self):
        raise NotImplementedError

    def call(self, method: str, **arguments) -> dict:
        """Any method of slack_sdk's WebClient, by name."""
        import time

        arguments = {k: v for k, v in arguments.items() if v is not None}
        if method in self._by_id and arguments.get("channel"):
            arguments["channel"] = self.channel_id(arguments["channel"])
        for k in ("oldest", "latest"):
            if len(str(arguments.get(k, "")).partition(".")[2]) > 6:   # Slack finds nothing, and doesn't say why
                arguments[k] = f"{float(arguments[k]):.6f}"
        client = self.get_client()
        for attempt in (1, 2):
            headers, answer = {}, {}
            try:
                response = getattr(client, method)(**arguments)
                data = getattr(response, "data", None)
                answer = data if isinstance(data, dict) else (response or {})
                if answer.get("ok", True) and not answer.get("error"):
                    return answer
                headers = getattr(response, "headers", None) or {}
                error = answer.get("error") or "no reason given"
            except Exception as e:  # noqa: BLE001 -- slack_sdk raises for any answer that isn't ok; the answer is on the exception
                refused = getattr(e, "response", None)
                if refused is None:
                    raise
                data = getattr(refused, "data", None)
                answer = data if isinstance(data, dict) else refused if isinstance(refused, dict) else {}
                headers = getattr(refused, "headers", None) or {}
                error = "ratelimited" if getattr(refused, "status_code", None) == 429 else answer.get("error") or str(e)
            if error != "ratelimited":
                needed = answer.get("needed")
                raise SlackError(method, error, f" (the app needs the {needed} scope)" if needed else "")
            try:
                pause = float(headers.get("Retry-After") or (answer.get("response_metadata") or {}).get("retry_after") or 1)
            except (TypeError, ValueError):
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise SlackRateLimited(method, pause)
            time.sleep(pause)

    def channel_id(self, channel: str) -> str:
        """The id of a channel given by its name. An id is returned as it is. Only channels the app is in are looked at: it can't read others."""
        import re

        name = str(channel).strip().lstrip("#")
        if re.fullmatch(r"[CDGUW][A-Z0-9]*", name):
            return name
        known = (getattr(self.get_client(), "token", None), name.lower())
        if known not in self._known_channels:
            unread, cursor = "", None
            types = "public_channel,private_channel"
            while True:
                try:
                    answer = self.call("users_conversations", types=types, exclude_archived=True, limit=200, cursor=cursor)
                except SlackError as e:
                    if e.error != "missing_scope":
                        raise
                    if types == "public_channel":
                        raise SlackError("users_conversations", "missing_scope", f": to find {channel} by its name, the app needs the channels:read scope (groups:read for a private channel). Or give the channel's id.") from e
                    types, cursor, unread = "public_channel", None, " For a private channel, the app also needs the groups:read scope."
                    continue
                for c in answer.get("channels") or []:
                    if c.get("name"):
                        self._known_channels[(known[0], c["name"].lower())] = c["id"]
                cursor = (answer.get("response_metadata") or {}).get("next_cursor")
                if known in self._known_channels or not cursor:
                    break
            if known not in self._known_channels:
                raise SlackError("users_conversations", "channel_not_found", f": the app isn't in a channel called {channel}. Invite it there, or give the channel's id.{unread}")
        return self._known_channels[known]

    def same_channel(self, one: str, other: str) -> bool:
        """Whether both are the same channel, each by its name or its id."""
        try:
            return bool(one and other) and (one == other or self.channel_id(one) == self.channel_id(other))
        except SlackError:
            return False

    def post_message(self, channel: str, text: str = None, **more) -> dict:
        """Returns Slack's answer: `ts` identifies the message and `channel` is the channel's id."""
        return self.call("chat_postMessage", channel=channel, text=text, **more)

    def reply(self, channel: str, thread_ts: str, text: str = None, **more) -> dict:
        """Post in a message's thread."""
        return self.post_message(channel, text, thread_ts=thread_ts, **more)

    def update_message(self, channel: str, ts: str, text: str = None, **more) -> dict:
        return self.call("chat_update", channel=channel, ts=ts, text=text, **more)

    def iter_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = None, **more):
        """A channel's own messages (no thread replies), newest first, asking Slack for the next page only when it is needed.
        `oldest` leaves out that message and any before it. `limit` is per page."""
        page, cursor = 0, None
        while max_pages is None or page < max(max_pages, 1):
            answer = self.call("conversations_history", channel=channel, oldest=oldest, limit=min(max(limit, 1), 200), cursor=cursor, **more)
            yield from answer.get("messages") or []
            page, cursor = page + 1, (answer.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return

    def read_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = 10, **more) -> list:
        """The same as iter_channel, as a list of at most `max_pages` pages."""
        return list(self.iter_channel(channel, oldest, limit, max_pages, **more))

    def read_thread(self, channel: str, thread_ts: str, oldest: str = None, limit: int = 200, **more) -> list:
        """One page of a thread, oldest first. Slack always includes the message the thread started from."""
        return self.call("conversations_replies", channel=channel, ts=thread_ts, oldest=oldest, limit=min(max(limit, 1), 200), **more).get("messages") or []

    def read_message(self, channel: str, ts: str, thread_ts: str = None):
        """One message, or None when it is gone. A reply also needs the `thread_ts` it is in."""
        if thread_ts and thread_ts != ts:
            found = self.read_thread(channel, thread_ts, oldest=ts, limit=2, latest=ts, inclusive=True)
        else:
            found = self.read_channel(channel, oldest=ts, limit=1, max_pages=1, latest=ts, inclusive=True)
        return next((m for m in found if m.get("ts") == ts), None)

    def add_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot already reacted with it."""
        try:
            self.call("reactions_add", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "already_reacted":
                raise

    def remove_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot hadn't reacted with it."""
        try:
            self.call("reactions_remove", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "no_reaction":
                raise

    def reactions(self, channel: str, ts: str) -> dict:
        """{emoji: [user id, ...]} on one message."""
        message = self.call("reactions_get", channel=channel, timestamp=ts, full=True).get("message") or {}
        return {r["name"]: r.get("users") or [] for r in message.get("reactions") or []}

    def user(self, user_id: str) -> dict:
        return self.call("users_info", user=user_id).get("user") or {}

    def user_email(self, user_id: str):
        """None when it can't be had, for instance without the users:read.email scope."""
        try:
            return (self.user(user_id).get("profile") or {}).get("email")
        except Exception:  # noqa: BLE001
            return None

    def user_name(self, user_id: str) -> str:
        """The name people see in Slack, or the id when it can't be had."""
        try:
            profile = self.user(user_id).get("profile") or {}
            return profile.get("display_name") or profile.get("real_name") or user_id
        except Exception:  # noqa: BLE001
            return user_id

    def find_user(self, email: str):
        """The id of the person with this email address, or None."""
        try:
            return (self.call("users_lookupByEmail", email=email).get("user") or {}).get("id")
        except SlackError as e:
            if e.error != "users_not_found":
                raise
            return None

    def bot_user_id(self):
        """This bot's own user id, or None when it can't be had."""
        try:
            return self.call("auth_test").get("user_id")
        except Exception:  # noqa: BLE001
            return None

    def upload_file(self, channel: str, path: str, name: str = None, thread_ts: str = None, comment: str = None, **more) -> dict:
        """`channel` has to be the channel's id: Slack doesn't take a name here."""
        return self.call("files_upload_v2", channel=channel, file=path, filename=name, thread_ts=thread_ts, initial_comment=comment, **more)
# END slack functions


# BEGIN slack login (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _get_slack_client(bot_token_env_var: str):
    import os

    try:
        from slack_sdk import WebClient
    except ImportError as e:
        raise ImportError("Slack steps need slack_sdk: pip install 'slack_sdk>=3.0'") from e
    token = os.environ.get(bot_token_env_var)
    if not token:
        raise RuntimeError(
            f"Slack bot token env var {bot_token_env_var!r} not set. Create an app at https://api.slack.com/apps with the scopes "
            "this component's README lists, install it to your workspace, invite it to the channel, and put its `xoxb-...` token there."
        )
    return WebClient(token=token)


def _slack(bot_token_env_var: str, longest_wait: float = 30) -> SlackFunctions:
    """The connection's functions, signed in with the token in this variable. A sensor has a minute per tick, so it waits less."""
    signed_in = _get_slack_client(bot_token_env_var)
    slack = SlackFunctions()
    slack.longest_wait, slack.get_client = longest_wait, lambda: signed_in
    return slack
# END slack login


class SlackChatTools:
    """`get_thread()` is the one safe entry point (audit, size cap, redaction, error shaping).
    Reads the SAME channel/thread every call -- there is no per-call argument that could read a
    different conversation."""

    def __init__(
        self,
        *,
        bot_token_env_var: str = "SLACK_BOT_TOKEN",
        channel: Optional[str] = None,
        thread_ts: Optional[str] = None,
        max_messages: int = 20,
        max_result_chars: int = 8000,
        receipts_db_path: Optional[str] = None,
        report_files_dir: Optional[str] = None,
        run_id: Optional[str] = None,
        enable_canvas_tool: bool = False,
        audit=None,
    ):
        self.bot_token_env_var = bot_token_env_var
        self.channel = channel
        self.thread_ts = thread_ts
        self.max_messages = max(1, int(max_messages))
        self.max_result_chars = max(200, int(max_result_chars))
        self.receipts_db_path = receipts_db_path
        self.report_files_dir = report_files_dir
        self.run_id = run_id
        self.enable_canvas_tool = enable_canvas_tool
        self._audit = audit or (lambda line: _AUDIT.info(line))

    def tool_names(self) -> List[str]:
        return list(ALL_TOOLS)

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        args = dict(args or {})
        try:
            self._audit(f"slack_chat_tools call tool={tool} args={redact_text(json.dumps(args, default=str))[:300]}")
        except Exception:  # an audit sink must never break a call
            pass
        if tool not in ALL_TOOLS:
            return {"error": f"unknown tool {tool!r}; available: {self.tool_names()}"}
        try:
            result = getattr(self, f"t_{tool}")(**args)
        except (ToolError, SlackError) as e:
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
        answering (or the single message, if it isn't part of a thread), oldest first, as
        {user, text, ts} rows. Always reads THIS run's own channel/thread -- there is no
        channel/thread_ts argument, so the model can never point this at a different
        conversation."""
        if not self.channel:
            raise ToolError(
                "get_thread has no channel configured (SLACK_CHAT_TOOLS_CHANNEL env var unset) "
                "-- normally set via a '{tag.slack/channel}' placeholder in the calling agent's "
                "mcp_servers[].env; see README."
            )
        if not self.thread_ts:
            raise ToolError(
                "get_thread has no thread/message identifier configured "
                "(SLACK_CHAT_TOOLS_THREAD_TS env var unset) -- normally set via a "
                "'{tag.slack/thread_ts}' placeholder in the calling agent's mcp_servers[].env; "
                "see README."
            )
        messages = _slack(self.bot_token_env_var).read_thread(self.channel, self.thread_ts, limit=self.max_messages)[-self.max_messages:]
        rows = []
        for m in messages:
            row = {"user": m.get("user"), "text": m.get("text") or "", "ts": m.get("ts")}
            if self.receipts_db_path and m.get("bot_id"):
                # A bot-authored message is a prior reply from this same chat agent -- look up
                # which receipt(s) (knowledge-base searches) it was built from, so the model
                # can cite or reference them directly instead of parsing its own past text.
                try:
                    row["receipt_ids"] = receipt_ids_for_message(
                        self.receipts_db_path, platform="slack", channel=self.channel, message_ts=m["ts"],
                    )
                except Exception:  # noqa: BLE001 -- a lookup failure must never break get_thread itself
                    row["receipt_ids"] = []
            rows.append(row)
        return {"channel": self.channel, "thread_ts": self.thread_ts, "message_count": len(rows), "messages": rows}

    def t_upload_files(self, file_ids: List[str]) -> Dict[str, Any]:
        """Posts one or more files report_tools_server already generated (by file_id) into THIS
        thread -- same channel/thread_ts get_thread() reads, there is no channel/thread
        argument. Use this when the person wants a chart/PDF/doc/spreadsheet posted mid-
        conversation rather than waiting for the run to finish (slack_reply posts every
        generated file automatically at the end of the run regardless)."""
        if not self.report_files_dir:
            raise ToolError(
                "upload_files needs report_files_dir configured "
                "(SLACK_CHAT_TOOLS_REPORT_FILES_DIR env var unset); see README."
            )
        if not self.channel or not self.thread_ts:
            raise ToolError(
                "upload_files has no channel/thread configured -- same cause as get_thread's "
                "own error; see README."
            )
        if not file_ids:
            raise ToolError("file_ids must be a non-empty list of file_id values returned by report_tools_server.")
        slack = _slack(self.bot_token_env_var)
        posted, missing = [], []
        for file_id in file_ids:
            entry = lookup_report_file(self.report_files_dir, self.run_id, file_id)
            if entry is None:
                missing.append(file_id)
                continue
            slack.upload_file(self.channel, entry["path"], entry.get("name"), thread_ts=self.thread_ts)
            posted.append(entry["name"])
        result: Dict[str, Any] = {"posted": posted}
        if missing:
            result["missing_file_ids"] = missing
        return result

    def t_create_canvas(self, title: str, markdown: str) -> Dict[str, Any]:
        """Creates a Slack canvas from markdown -- better than a PDF for a long document people
        will keep and edit -- tabs it into THIS channel, and returns its link. Include the link
        in your own answer text; slack_reply posts that normally, there is no separate upload
        step for a canvas."""
        if not self.enable_canvas_tool:
            raise ToolError("create_canvas is not enabled (enable_canvas_tool is false); see README.")
        if not self.channel:
            raise ToolError("create_canvas has no channel configured -- same cause as get_thread's own error; see README.")
        if not title or not markdown:
            raise ToolError("title and markdown are both required.")
        slack = _slack(self.bot_token_env_var)
        canvas_id = slack.call(
            "canvases_create", title=title, document_content={"type": "markdown", "markdown": markdown}, channel_id=self.channel,
        )["canvas_id"]
        link = None
        try:
            team = slack.call("team_info")["team"]
            link = f"https://{team['domain']}.slack.com/docs/{team['id']}/{canvas_id}"
        except Exception:  # noqa: BLE001 -- a missing link is not fatal, the canvas itself was already created
            pass
        return {"canvas_id": canvas_id, "link": link}


# ── definitions loading not needed here -- unlike dagster_instance_tools/dagster_workflow_tools,
# this tool never touches a Dagster instance at all, only the Slack API. ──────────────────────


class SlackChatToolsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers `get_thread()` as a resource (default key `slack_chat_tools`).

    Use inside assets/ops: `context.resources.slack_chat_tools.call("get_thread", {})`.
    For an agent's `mcp_servers` (MCP only) run THIS FILE as the stdio MCP server -- see
    README.md."""

    resource_key: str = Field(default="slack_chat_tools", description="Resource key the toolset is registered under.")
    connection_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(default="SLACK_BOT_TOKEN", description="Env var holding the bot's 'xoxb-...' token. Needs channels:history (or groups:history).", json_schema_extra={"ui:widget": "env_var"})
    channel_template: Optional[str] = Field(
        default="{tag.slack/channel}",
        description="Template string for this spawned server's SLACK_CHAT_TOOLS_CHANNEL env value -- the calling agent's own {tag.<key>} substitution resolves it at run time (see README). Set to a literal channel id instead if every run should always read the same fixed channel.",
    )
    thread_ts_template: Optional[str] = Field(
        default="{tag.slack/thread_ts}",
        description="Template string for this spawned server's SLACK_CHAT_TOOLS_THREAD_TS env value, same mechanism as channel_template.",
    )
    max_messages: int = Field(default=20, description="Most recent messages get_thread returns.")
    max_result_chars: int = Field(default=8000, description="Upper bound on the serialized size of any tool result.")
    receipts_db_path: Optional[str] = Field(
        default=None,
        description=(
            "SQLite file path -- the SAME receipts_db_path a slack_reply instance (and the "
            "knowledge_search_server/hybrid_knowledge_search_server the agent calls) are "
            "configured with. When set, get_thread() attaches receipt_ids to any BOT-authored "
            "message in the thread (a prior reply from this same chat agent, looked up via "
            "slack_reply's own receipt-message link table) -- so the model can see which "
            "knowledge-base searches a past answer was built from, without parsing its own "
            "text for a 'ref: <id>' marker."
        ),
    )
    report_files_dir: Optional[str] = Field(
        default=None,
        description=(
            "Local directory root -- the SAME files_dir a report_tools_server this agent calls "
            "is configured with. When set, ALSO registers an upload_files tool so the agent can "
            "post a generated chart/PDF/doc/spreadsheet (by file_id) into the thread mid-"
            "conversation, instead of waiting for slack_reply's own end-of-run delivery. Needs "
            "run_id_template too (left at its default) so this run's own files can be found."
        ),
    )
    run_id_template: Optional[str] = Field(
        default="{run_id}",
        description=(
            "Template for the spawned server's SLACK_CHAT_TOOLS_RUN_ID env var -- left as the "
            "literal string '{run_id}' here; the CALLING agent's own generic {run_id}/{tag.*} "
            "substitution resolves it to the real run id before the subprocess is spawned (same "
            "mechanism as report_tools_server's own run_id_template). Only used by upload_files "
            "(report_files_dir)."
        ),
    )
    enable_canvas_tool: bool = Field(
        default=False,
        description=(
            "Also registers create_canvas(title, markdown): creates a Slack canvas (better "
            "than a PDF for a long document people will keep and edit), tabs it into this "
            "channel, and returns its link for the agent to include in its own answer. Needs "
            "canvases:write -- a NEW scope beyond what this component otherwise needs."
        ),
    )
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/"
            "env shape as MCPServerResource) under this key, built from this component's own "
            "settings. channel_template/thread_ts_template are passed through VERBATIM as env "
            "values -- resolved by the calling agent's own {tag.*} substitution at run time, not "
            "by this component. Any mcp_servers-aware component (the agent components, "
            "agentic_pipeline) can then reference it via server_resource_key instead of "
            "hand-writing an inline command+env entry. Leave unset to skip this -- existing "
            "resource_key-only behavior is unchanged."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Slack Chat Tools", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"}, key="connection_resource_key")
        bot_token_env_var, max_messages, max_result_chars = self.slack_bot_token_env_var, self.max_messages, self.max_result_chars
        receipts_db_path = self.receipts_db_path
        report_files_dir = self.report_files_dir
        enable_canvas_tool = self.enable_canvas_tool

        def _init(init_context):
            # The in-process resource_key path has no per-run tag substitution to resolve
            # channel/thread_ts from (that mechanism lives in the calling agent component's
            # own compute function) -- a direct caller using this path must set them itself
            # by constructing SlackChatTools directly, same as dagster_workflow_tools'
            # resource_key path has no `requester` either.
            return SlackChatTools(
                bot_token_env_var=bot_token_env_var, max_messages=max_messages, max_result_chars=max_result_chars,
                receipts_db_path=receipts_db_path, report_files_dir=report_files_dir, enable_canvas_tool=enable_canvas_tool,
            )

        res = dg.ResourceDefinition(resource_fn=_init, description="Reads the Slack thread a chat-triggered agent run is answering.")
        resources: Dict[str, Any] = {self.resource_key: res}

        if self.mcp_server_resource_key:
            mcp_env: Dict[str, str] = {
                "SLACK_CHAT_TOOLS_BOT_TOKEN_ENV_VAR": bot_token_env_var,
                "SLACK_CHAT_TOOLS_MAX_MESSAGES": str(max_messages),
                "SLACK_CHAT_TOOLS_MAX_CHARS": str(max_result_chars),
            }
            if self.channel_template:
                mcp_env["SLACK_CHAT_TOOLS_CHANNEL"] = self.channel_template
            if self.thread_ts_template:
                mcp_env["SLACK_CHAT_TOOLS_THREAD_TS"] = self.thread_ts_template
            if receipts_db_path:
                mcp_env["SLACK_CHAT_TOOLS_RECEIPTS_DB_PATH"] = receipts_db_path
            if report_files_dir:
                mcp_env["SLACK_CHAT_TOOLS_REPORT_FILES_DIR"] = report_files_dir
                if self.run_id_template:
                    mcp_env["SLACK_CHAT_TOOLS_RUN_ID"] = self.run_id_template
            if enable_canvas_tool:
                mcp_env["SLACK_CHAT_TOOLS_ENABLE_CANVAS"] = "1"
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key,
                type="stdio",
                command=[sys.executable, "-m", _this_module_name()],
                env=mcp_env,
                live_env_passthrough=[bot_token_env_var],
            )

        return dg.Definitions(resources=resources)


# ── stdio MCP server entrypoint: python component.py (or python -m <dotted.path> for the
# mcp_server_resource_key path) ─────────────────────────────────────────────────────────────
class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined here rather than imported from
    resources/mcp_server_resource (confirmed not importable across components; same duck-typed
    copy every mcp_servers-aware consumer already expects). Same shape as dagster_instance_tools'
    / dagster_workflow_tools' own copies."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


def _this_module_name() -> str:
    """The real importable dotted path for `python -m <this>` -- only needed for the
    mcp_server_resource_key path (a dotted `-m` invocation works wherever the package is
    installed, independent of knowing this file's absolute path). This tool doesn't need job
    reconstruction, so a bare `python component.py` invocation works fine too."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "slack_chat_tools's mcp_server_resource_key path must be run as `python -m "
        "<dotted.path.to.this.module>` (e.g. `python -m "
        "dagster_community_components.assets.ai.slack_chat_tools.component`), not "
        "`python component.py` directly."
    )


def build_mcp_server(tools: SlackChatTools):
    """MCP server (official `mcp` package) exposing get_thread. Works on mcp 1.x and 2.x (same
    compat shim as dagster_instance_tools'/dagster_workflow_tools' own build_mcp_server)."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer (mcp.server.fastmcp now raises ModuleNotFoundError)
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server

    try:  # the SDK's own ToolError, not this module's -- see _mcp_call below for why that distinction matters.
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError  # mcp 2.x (confirmed live, 2.3.0)
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError  # mcp 1.x (stable FastMCP API, not live-verified here)

    mcp = _Server("slack-chat-tools")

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
        """The conversation so far: the last messages in the thread this run is answering (or the single message, if not in a thread), oldest first, as {user, text, ts} rows."""
        return _mcp_call("get_thread", {})

    @mcp.tool()
    def upload_files(file_ids: list) -> dict:
        """Posts one or more files report_tools_server already generated (by file_id, from its make_chart/make_pdf/make_docx/make_xlsx/make_pptx results) into the thread this run is answering, right now -- use this when the person wants a file posted mid-conversation rather than waiting for the run to finish."""
        return _mcp_call("upload_files", {"file_ids": file_ids})

    @mcp.tool()
    def create_canvas(title: str, markdown: str) -> dict:
        """Creates a Slack canvas from markdown -- use this for a long document the person wants to keep and edit, instead of a PDF. Tabs it into this channel and returns {canvas_id, link}; include the link in your own answer text."""
        return _mcp_call("create_canvas", {"title": title, "markdown": markdown})

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: SLACK_BOT_TOKEN (or the variable SLACK_CHAT_TOOLS_BOT_TOKEN_ENV_VAR names), SLACK_CHAT_TOOLS_CHANNEL,
    SLACK_CHAT_TOOLS_THREAD_TS (both normally resolved per-run by the CALLING agent's own
    {tag.*} substitution -- see README), SLACK_CHAT_TOOLS_MAX_MESSAGES (default 20),
    SLACK_CHAT_TOOLS_MAX_CHARS (default 8000),
    SLACK_CHAT_TOOLS_RECEIPTS_DB_PATH (optional -- attaches receipt_ids to bot messages),
    SLACK_CHAT_TOOLS_REPORT_FILES_DIR + SLACK_CHAT_TOOLS_RUN_ID (optional -- enables upload_files),
    SLACK_CHAT_TOOLS_ENABLE_CANVAS (optional, any truthy value -- enables create_canvas)."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    tools = SlackChatTools(
        bot_token_env_var=os.environ.get("SLACK_CHAT_TOOLS_BOT_TOKEN_ENV_VAR", "SLACK_BOT_TOKEN"),
        channel=os.environ.get("SLACK_CHAT_TOOLS_CHANNEL") or None,
        thread_ts=os.environ.get("SLACK_CHAT_TOOLS_THREAD_TS") or None,
        max_messages=int(os.environ.get("SLACK_CHAT_TOOLS_MAX_MESSAGES", "20")),
        max_result_chars=int(os.environ.get("SLACK_CHAT_TOOLS_MAX_CHARS", "8000")),
        receipts_db_path=os.environ.get("SLACK_CHAT_TOOLS_RECEIPTS_DB_PATH") or None,
        report_files_dir=os.environ.get("SLACK_CHAT_TOOLS_REPORT_FILES_DIR") or None,
        run_id=os.environ.get("SLACK_CHAT_TOOLS_RUN_ID") or None,
        enable_canvas_tool=bool(os.environ.get("SLACK_CHAT_TOOLS_ENABLE_CANVAS")),
    )
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()
