"""TeamsReplyComponent -- deterministically posts a chat agent's answer back into the Teams
thread it's answering. Teams analog of `slack_reply` -- no shared code (per this repo's
convention), but the same design: a model is never trusted to remember to call a "post" tool --
if it forgets, or the run fails outright, the human sees nothing. This component is the
opposite of that: a plain downstream asset for the success path, PLUS a run-failure sensor
that fires whenever any failed run carries the same `teams/team_id`/`teams/channel_id`/
`teams/thread_id` tags `teams_agent_request_sensor` sets, so a failed run still gets a reply
(a short error + a run link) instead of silence.

Both halves read team/channel/thread straight off the RUN's own tags (`context.run.tags` for
the success-path asset, `context.dagster_run.tags` for the failure sensor) -- the same
identifiers `teams_agent_request_sensor` set, never re-derived or guessed.

## Addressing a specific reply's reactions needs more than Slack's flat ts

Slack's `reactions.get(channel, timestamp)` addresses ANY message (root or reply) with just a
channel id + its own ts. Microsoft Graph has no such flat addressing: reading or reacting to a
specific reply needs its PARENT thread id too (`.../messages/{threadId}/replies/{replyId}/...`),
and every Graph call needs a `team_id` the channel id alone doesn't carry. So the
`context_receipt_message_links` table's generic `channel`/`message_ts` string columns are used
here as `channel = "{team_id}|{channel_id}"` and `message_ts = "{thread_id}|{reply_id}"` --
composites, not literal ids -- so the same byte-identical, platform-agnostic table and
functions `slack_reply`/`slack_chat_tools` use can still address a Teams reply precisely.
`teams_chat_tools` writes/reads the exact same composite shape.
"""
import json
import os
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator

_GRAPH = "https://graph.microsoft.com/v1.0"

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

# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization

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


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _oauth_state_path(fs: "_StateFS") -> str:
    return fs.path(".teams_oauth_state.json")


def _get_teams_bearer(fs: "_StateFS", tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str) -> str:
    """OAuth2 refresh-token grant against Azure AD -- a DELEGATED token, not app-only. Same
    shape as teams_run_request_sensor's own copy -- see that component's README ("Auth") for
    why app-only has no working path here."""
    import requests
    tenant_id = os.environ.get(tenant_id_env)
    client_id = os.environ.get(client_id_env)
    client_secret = os.environ.get(client_secret_env)
    seed_refresh_token = os.environ.get(refresh_token_env)
    if not (tenant_id and client_id and client_secret and seed_refresh_token):
        raise RuntimeError(
            f"Teams auth env vars not all set: "
            f"{tenant_id_env}={'✓' if tenant_id else '✗'}, "
            f"{client_id_env}={'✓' if client_id else '✗'}, "
            f"{client_secret_env}={'✓' if client_secret else '✗'}, "
            f"{refresh_token_env}={'✓' if seed_refresh_token else '✗'}."
        )
    refresh_token = seed_refresh_token
    state_path = _oauth_state_path(fs)
    if fs.exists(state_path):
        try:
            saved = fs.read_json(state_path)
            if saved.get("refresh_token"):
                refresh_token = saved["refresh_token"]
        except Exception:  # noqa: BLE001 -- a corrupt state file falls back to the seed token, not a crash
            pass

    r = requests.post(
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "https://graph.microsoft.com/.default offline_access",
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        },
        timeout=30,
    )
    r.raise_for_status()
    body = r.json()
    new_refresh_token = body.get("refresh_token")
    if new_refresh_token and new_refresh_token != refresh_token:
        fs.write_json(state_path, {"refresh_token": new_refresh_token, "rotated_at": _now_iso()})
    return body["access_token"]


def _post_teams_reply(bearer: str, team_id: str, channel_id: str, thread_id: str, html_body: str) -> Dict[str, Any]:
    """Posts a reply and returns the created chatMessage (unlike teams_run_request_sensor's/
    teams_approval_gate's own copy, which discards the response -- this component needs the
    new reply's own `id` to link receipts and later read its reactions)."""
    import requests
    r = requests.post(
        f"{_GRAPH}/teams/{team_id}/channels/{channel_id}/messages/{thread_id}/replies",
        headers={"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"},
        json={"body": {"contentType": "html", "content": html_body}},
        timeout=30,
    )
    r.raise_for_status()
    return r.json()


def _get_teams_replies(bearer: str, team_id: str, channel_id: str, thread_id: str, top: int, max_pages: int) -> List[Dict[str, Any]]:
    import requests
    url = f"{_GRAPH}/teams/{team_id}/channels/{channel_id}/messages/{thread_id}/replies"
    params: Optional[Dict[str, Any]] = {"$top": min(max(top, 1), 50)}
    out: List[Dict[str, Any]] = []
    pages = 0
    while url and pages < max(max_pages, 1):
        r = requests.get(url, headers={"Authorization": f"Bearer {bearer}"}, params=params, timeout=30)
        r.raise_for_status()
        body = r.json()
        out.extend(body.get("value", []) or [])
        url = body.get("@odata.nextLink")
        params = None
        pages += 1
    return out


def _get_channel_files_folder(bearer: str, team_id: str, channel_id: str) -> Dict[str, str]:
    """GET /teams/{id}/channels/{id}/filesFolder -- the driveItem for this channel's SharePoint
    folder. Confirmed against Microsoft's own Graph reference: least-privileged delegated scope
    is Files.Read.All (Files.ReadWrite/.All also works); the response's own `id` is the PARENT
    item id uploads below address, and `parentReference.driveId` is the drive uploads need."""
    import requests
    r = requests.get(
        f"{_GRAPH}/teams/{team_id}/channels/{channel_id}/filesFolder",
        headers={"Authorization": f"Bearer {bearer}"}, timeout=30,
    )
    r.raise_for_status()
    body = r.json()
    return {"drive_id": (body.get("parentReference") or {}).get("driveId"), "item_id": body.get("id")}


def _upload_file_to_channel_folder(bearer: str, drive_id: str, folder_item_id: str, filename: str, local_path: str, content_type: str) -> Dict[str, Any]:
    """PUT /drives/{drive-id}/items/{parent-id}:/{filename}:/content -- Graph's "upload small
    file" call (confirmed against Microsoft's own reference: up to 250 MB in one request, well
    above report_tools_server's own max_file_bytes default). Least-privileged delegated scope is
    Files.ReadWrite (Files.ReadWrite.All also works) -- a DIFFERENT scope than ChannelMessage.Send
    (posting replies/reactions), so this is new consent beyond what teams_reply otherwise needs."""
    import requests
    with open(local_path, "rb") as f:
        data = f.read()
    r = requests.put(
        f"{_GRAPH}/drives/{drive_id}/items/{folder_item_id}:/{filename}:/content",
        headers={"Authorization": f"Bearer {bearer}", "Content-Type": content_type or "application/octet-stream"},
        data=data, timeout=60,
    )
    r.raise_for_status()
    return r.json()


def _set_teams_reaction(bearer: str, team_id: str, channel_id: str, message_id: str, reaction_type: str) -> None:
    """Adds a reaction to a (root) channel message -- same shape as teams_agent_request_sensor's
    own `_set_teams_reaction`, confirmed against Microsoft's own `chatmessage-setreaction`
    reference: delegated ChannelMessage.Send is sufficient. teams_reply only ever reacts to the
    triggering ROOT message (teams/message_id), never a reply, so no parent_id parameter here."""
    import requests
    r = requests.post(
        f"{_GRAPH}/teams/{team_id}/channels/{channel_id}/messages/{message_id}/setReaction",
        headers={"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"},
        json={"reactionType": reaction_type}, timeout=30,
    )
    r.raise_for_status()


def _unset_teams_reaction(bearer: str, team_id: str, channel_id: str, message_id: str, reaction_type: str) -> None:
    """Removes a reaction from a (root) channel message. Confirmed against Microsoft's own
    `chatmessage-unsetreaction` reference (v1.0, not beta-only): same endpoint shape and
    delegated ChannelMessage.Send scope as setReaction -- no separate permission for removing."""
    import requests
    r = requests.post(
        f"{_GRAPH}/teams/{team_id}/channels/{channel_id}/messages/{message_id}/unsetReaction",
        headers={"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"},
        json={"reactionType": reaction_type}, timeout=30,
    )
    r.raise_for_status()


def _update_teams_reply(bearer: str, team_id: str, channel_id: str, thread_id: str, reply_id: str, html_body: str) -> None:
    """PATCH .../replies/{id} -- edits an existing reply's content in place (used for the
    placeholder-message update path). Confirmed against Microsoft's own `chatmessage-update`
    reference: delegated ChannelMessage.ReadWrite is required -- a DIFFERENT, broader scope than
    ChannelMessage.Send (posting new replies/reactions), so this is new consent beyond what
    teams_reply otherwise needs. Returns 204 No Content on success (delegated); raises on any
    other status via raise_for_status()."""
    import requests
    r = requests.patch(
        f"{_GRAPH}/teams/{team_id}/channels/{channel_id}/messages/{thread_id}/replies/{reply_id}",
        headers={"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"},
        json={"body": {"contentType": "html", "content": html_body}},
        timeout=30,
    )
    r.raise_for_status()


def _resolve_user_email(bearer: str, aad_id: str) -> Optional[str]:
    """`from.user` on a chatMessage carries only an Azure AD object id, never an email -- same
    shape as teams_run_request_sensor's own `_resolve_user_email`. Any failure degrades to
    None rather than raising."""
    import requests
    try:
        r = requests.get(
            f"{_GRAPH}/users/{aad_id}", headers={"Authorization": f"Bearer {bearer}"},
            params={"$select": "mail,userPrincipalName"}, timeout=30,
        )
        r.raise_for_status()
        body = r.json()
        return body.get("mail") or body.get("userPrincipalName")
    except Exception:  # noqa: BLE001 -- see docstring
        return None


_REDACTED = "[REDACTED]"
_REDACT_PATTERNS = [
    (re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]{8,}"), lambda m: f"{m.group(1)} {_REDACTED}"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}"), lambda m: _REDACTED),
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr|github_pat)_[A-Za-z0-9_]{16,}"), lambda m: _REDACTED),
    (re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"), lambda m: _REDACTED),
    (re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), lambda m: _REDACTED),
]


def _redact(text: str) -> str:
    s = str(text)
    for pattern, repl in _REDACT_PATTERNS:
        s = pattern.sub(repl, s)
    return s


def _extract_answer(value: Any, answer_field: Optional[str]) -> str:
    """The agent components' own documented output shape is {final_answer, iterations,
    tool_calls_made, stopped_reason, ...} -- default to `final_answer`; answer_field overrides
    for a differently-shaped upstream."""
    if answer_field:
        if isinstance(value, dict):
            return str(value.get(answer_field, ""))
        return str(getattr(value, answer_field, ""))
    if isinstance(value, dict):
        if "final_answer" in value:
            return str(value.get("final_answer") or "_(empty)_")
        return str(value)
    return str(value)


def _split_or_truncate(text: str, max_chars: int, mode: str) -> List[str]:
    text = text or "_(empty)_"
    if len(text) <= max_chars:
        return [text]
    if mode == "truncate":
        return [text[: max(0, max_chars - 20)].rstrip() + "… (truncated)"]
    parts = [text[i: i + max_chars] for i in range(0, len(text), max_chars)]
    return parts or [text]


def _run_url(webserver_base_url: Optional[str], run_id: str) -> Optional[str]:
    if not webserver_base_url:
        return None
    return f"{webserver_base_url.rstrip('/')}/runs/{run_id}"


def _to_html(text: str) -> str:
    """Teams message bodies are HTML (contentType: 'html'), unlike Slack's plain mrkdwn text --
    this is the minimal escape this component needs: & < > escaped, newlines to <br>."""
    escaped = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return escaped.replace("\n", "<br>")


_CODE_FENCE_RE = re.compile(r"```.*?```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`[^`\n]+`")


def _strip_markdown(text: str) -> str:
    """Strips common LLM-written markdown syntax rather than converting it, since a Teams
    message body is HTML-escaped plain text, not markdown -- `**bold**` posted as-is shows as
    literal asterisks, not bold. Code fences and inline code spans are protected (via placeholder
    swap) before any other substitution runs, so a model's own code/examples are never touched."""
    if not text:
        return text

    placeholders: List[str] = []

    def _stash(m):
        placeholders.append(m.group(0))
        return f"\x00{len(placeholders) - 1}\x00"

    protected = _CODE_FENCE_RE.sub(_stash, text)
    protected = _INLINE_CODE_RE.sub(_stash, protected)

    out_lines = []
    for line in protected.split("\n"):
        m = re.match(r"^#{1,6}\s+(.*)$", line)
        if m:
            out_lines.append(m.group(1).strip())
            continue
        m = re.match(r"^(\s*)[*-]\s+(.*)$", line)
        if m:
            out_lines.append(f"{m.group(1)}• {m.group(2)}")
            continue
        out_lines.append(line)
    protected = "\n".join(out_lines)

    protected = re.sub(r"\[([^\]]+)\]\((https?://[^\s)]+)\)", r"\1 (\2)", protected)
    protected = re.sub(r"\*\*(.+?)\*\*", r"\1", protected)
    protected = re.sub(r"__(.+?)__", r"\1", protected)

    return re.sub(r"\x00(\d+)\x00", lambda m: placeholders[int(m.group(1))], protected)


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
        found, others = None, []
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
                others.append(str(name))
                if name == chosen:
                    found = attributes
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


class TeamsReplyComponent(dg.Component, dg.Model, dg.Resolvable):
    """Posts a chat agent's answer into the Teams thread named by the run's own
    `teams/team_id`/`teams/channel_id`/`teams/thread_id` tags. Emits TWO things: `{asset_name}`
    (downstream of `upstream_asset_key`, the success path) and `{asset_name}_failure_watcher`
    (a run-status sensor that posts a short error instead, for ANY failed run carrying those
    same tags -- not just one where this asset itself ran)."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="The chat agent asset to depend on and read the answer from (slash-delimited). Exactly one -- a list of more than one is a validation error.")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams app login in this project (a service_login_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(default="TEAMS_REFRESH_TOKEN", description="Env var holding the INITIAL OAuth refresh token (see teams_run_request_sensor's README, 'Auth').", json_schema_extra={"ui:widget": "env_var"})
    oauth_state_dir: str = Field(description="Local path or fsspec URI dedicated to this asset's '.teams_oauth_state.json' (a rotated refresh token, if Microsoft ever issues one). Can be the SAME directory teams_agent_request_sensor uses.")

    answer_field: Optional[str] = Field(
        default=None,
        description="Which key of the upstream asset's output dict holds the answer text. Defaults to 'final_answer' (the agent components' own documented output shape) when the upstream value is a dict; used verbatim (str()'d) otherwise.",
    )
    convert_markdown: bool = Field(
        default=True,
        description=(
            "Strip common markdown syntax a model writes (**bold**, '# Heading', '* item'/'- "
            "item', [text](url)) before posting -- a Teams message body is HTML-escaped plain "
            "text, not markdown, so posting it as-is shows literal asterisks/brackets rather than "
            "formatting. Unlike slack_reply's convert_markdown (which maps markdown onto Slack's "
            "own mrkdwn dialect), this STRIPS the syntax rather than converting it, since there's "
            "nothing Teams-native to convert bold/links into without risking malformed HTML. Code "
            "fences and inline code spans are left untouched. Set False to post verbatim."
        ),
    )
    max_chars_per_message: int = Field(default=3000, description="Split or truncate (see on_long_answer) an answer longer than this many characters.")
    on_long_answer: Literal["split", "truncate"] = Field(default="split", description="'split' (default): post as multiple sequential thread replies, each <= max_chars_per_message. 'truncate': post one reply, cut short with an ellipsis.")
    include_run_link: bool = Field(default=True, description="Append a link to the Dagster run (requires webserver_base_url) to the last reply posted.")
    run_link_label: str = Field(default="View run", description="Link text for include_run_link.")
    webserver_base_url: Optional[str] = Field(default=None, description="Base URL of the Dagster webserver (e.g. 'http://localhost:3000' or your Dagster+ deployment URL) -- used to build the run link. Leave unset to omit the link entirely.")

    monitor_failures: bool = Field(default=True, description="Also emit {asset_name}_failure_watcher, a run-status sensor that posts a short error reply for ANY failed run carrying teams/team_id + teams/channel_id + teams/thread_id tags -- so a crashed run is never silent in the channel. Set false to handle failure notification some other way.")
    error_message_template: str = Field(default="⚠️ Something went wrong answering this: {error}", description="Template for the failure-path reply. Placeholder: {error}.")

    update_reaction_on_completion: bool = Field(
        default=True,
        description=(
            "On success, remove ack_reaction and add done_reaction to the ORIGINAL triggering "
            "message (the teams/message_id tag teams_agent_request_sensor sets) -- so a 20-30s "
            "answer doesn't just look stuck at its acknowledgement reaction forever. On a "
            "failed run, {asset_name}_failure_watcher adds error_reaction instead (ack_reaction "
            "is still removed first). Same delegated ChannelMessage.Send scope watch_reactions "
            "already needs -- confirmed no separate scope for removing a reaction either, same "
            "as adding one. Best-effort: a reaction-swap failure never fails the reply itself."
        ),
    )
    ack_reaction: str = Field(default="👀", description="The reaction teams_agent_request_sensor posted on pickup (must match its own acknowledgement_reaction) -- removed on completion. Only used when update_reaction_on_completion is true.")
    done_reaction: str = Field(default="✅", description="Reaction added to the original message once the reply posts successfully. Only used when update_reaction_on_completion is true.")
    error_reaction: str = Field(default="⚠️", description="Reaction added to the original message when the run fails (added by {asset_name}_failure_watcher). Only used when update_reaction_on_completion is true.")

    receipts_db_path: Optional[str] = Field(
        default=None,
        description=(
            "SQLite file path -- the SAME receipts_db_path a knowledge_search_server/"
            "hybrid_knowledge_search_server the agent calls is configured with (and which must "
            "also have run_id_template set, the default, so its receipts carry this run's "
            "dagster_run_id). When set, after posting, this asset looks up this run's receipts "
            "and links the latest one to the posted Teams reply/replies -- so a later "
            "rating (watch_reactions below) can find the exact receipt_id to record an outcome "
            "against. Best-effort: a lookup failure here never fails the reply post itself. "
            "Configure at most one of receipts_db_path, receipts_sql_url_env_var, or "
            "receipts_sql_connection."
        ),
    )
    receipts_sql_url_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding a SQLAlchemy URL -- an alternative to receipts_db_path for Dagster+ "
            "Hybrid, where this asset/the rating sensor/the search server may run in different "
            "pods and a local sqlite file is lost on every redeploy. Configure at most one of "
            "receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection; must be the "
            "SAME backend the knowledge_search_server/hybrid_knowledge_search_server this agent "
            "calls is configured with (same connection, same receipts_sql_schema/"
            "receipts_sql_table_prefix). A SQLAlchemy URL cannot carry a Snowflake key-pair "
            "private key (connect_args isn't reachable through a URL) -- use "
            "receipts_sql_connection for that."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    receipts_sql_connection: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Connect with the vendor's own Python connector, no SQLAlchemy URL needed -- a second "
            "alternative to receipts_db_path, for when receipts_sql_url_env_var can't carry what's "
            "needed (Snowflake key-pair auth, most notably: connect_args isn't reachable through a "
            "URL at all). Configure at most one of receipts_db_path, receipts_sql_url_env_var, or "
            "receipts_sql_connection. Same shape as ContextReceiptStoreComponent's own "
            "sql_connection field: kind: snowflake {account, user, warehouse, database, schema, "
            "role, password_env_var or private_key_env_var [+ private_key_passphrase_env_var]} "
            "(pip install snowflake-connector-python); kind: databricks {server_hostname, "
            "http_path, access_token_env_var, catalog, schema} (pip install databricks-sql-"
            "connector); kind: postgres or mysql {host, port, database, user, password_env_var} "
            "(pip install psycopg2-binary or pymysql). account/user also accept account_env_var/"
            "user_env_var so an identifier doesn't have to sit as a literal string in a public "
            "repo's YAML. Secrets are read from the named environment variables. Optional "
            "connect_args: extra keyword arguments for the connector."
        ),
    )
    receipts_sql_schema: str = Field(default="", description="receipts_sql_url_env_var/receipts_sql_connection only -- namespace holding the receipt tables. Must already exist: this writer only ever runs CREATE TABLE IF NOT EXISTS, never CREATE SCHEMA (a role that can create tables often cannot create schemas) -- a missing schema fails with a clear, named error instead of a raw driver traceback.")
    receipts_sql_table_prefix: str = Field(default="", description="receipts_sql_url_env_var/receipts_sql_connection only -- prefix for the receipt table names.")
    report_files_dir: Optional[str] = Field(
        default=None,
        description=(
            "Local directory root -- the SAME files_dir a report_tools_server this agent calls "
            "is configured with. When set, after posting the answer, this asset reads this "
            "run's manifest (written by report_tools_server's make_chart/make_pdf/make_docx/"
            "make_xlsx/make_pptx), uploads each file to the channel's own Files folder (Graph has no "
            "inline file attachment on a channel message, unlike Slack), and posts a reply "
            "linking to it. Needs delegated Files.ReadWrite (or Files.ReadWrite.All) -- a "
            "DIFFERENT scope than ChannelMessage.Send, which only covers posting/reacting. "
            "Files may contain data the agent read, so the same people who can already see the "
            "channel's Files tab can see them. Best-effort: an upload failure here never fails "
            "the already-posted answer."
        ),
    )
    watch_reactions: bool = Field(
        default=False,
        description=(
            "Also emit {asset_name}_rating_watcher, a sensor that polls reactions on every "
            "Teams reply this asset has linked to a receipt (via receipts_db_path, which must "
            "also be set) and records a thumbs_up/thumbs_down outcome against each linked "
            "receipt_id -- the reactor's resolved email (see resolve_rater_email) becomes the "
            "outcome's `outcome_ref`, so changing a reaction later supersedes the earlier "
            "rating instead of double-counting. Needs delegated ChannelMessage.Send (the same "
            "scope already provisioned for posting) -- confirmed against Microsoft's own Graph "
            "reference, reading a message's own `reactions[]` needs no separate scope at all."
        ),
    )
    positive_reaction: str = Field(default="👍", description="Reaction (any Unicode emoji character, or a legacy name like 'like') that records a thumbs_up outcome. Only used when watch_reactions is true.")
    negative_reaction: str = Field(default="👎", description="Reaction that records a thumbs_down outcome. Only used when watch_reactions is true.")
    rating_poll_interval_seconds: int = Field(default=30, description="Minimum seconds between rating_watcher ticks. Only used when watch_reactions is true.")
    rating_lookback_messages: int = Field(default=200, description="Most-recently-linked replies to keep polling for reactions, and the cursor's bound. Only used when watch_reactions is true.")
    resolve_rater_email: bool = Field(default=True, description="Resolve the reacting user's Azure AD object id to an email address (needs delegated User.Read.All) before using it as the outcome's outcome_ref. When false, the raw Azure AD object id is used instead. Only used when watch_reactions is true.")

    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys, beyond upstream_asset_key -- no value loaded.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), csv=(), tags=("asset_tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _validate_receipts_config(self):
        set_count = sum(bool(x) for x in (self.receipts_db_path, self.receipts_sql_url_env_var, self.receipts_sql_connection))
        if set_count > 1:
            raise ValueError(
                f"TeamsReplyComponent {self.asset_name!r}: configure at most one of receipts_db_path, "
                "receipts_sql_url_env_var, or receipts_sql_connection -- they are mutually exclusive "
                "alternatives for the same receipt store."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Teams Reply", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var"}, service="Microsoft Teams app")
        asset_key = dg.AssetKey(self.asset_name.split("/"))
        upstream_key = dg.AssetKey(self.upstream_asset_key.split("/"))
        tenant_env, client_env, secret_env, refresh_env = (
            self.teams_tenant_id_env_var, self.teams_client_id_env_var,
            self.teams_client_secret_env_var, self.teams_refresh_token_env_var,
        )
        oauth_state_dir = self.oauth_state_dir
        answer_field = self.answer_field
        convert_markdown = self.convert_markdown
        max_chars = self.max_chars_per_message
        on_long_answer = self.on_long_answer
        include_run_link = self.include_run_link
        run_link_label = self.run_link_label
        webserver_base_url = self.webserver_base_url
        error_message_template = self.error_message_template
        receipts_db_path = self.receipts_db_path
        receipts_sql_url_env_var = self.receipts_sql_url_env_var
        receipts_sql_connection = self.receipts_sql_connection
        receipts_sql_schema, receipts_sql_table_prefix = self.receipts_sql_schema, self.receipts_sql_table_prefix
        report_files_dir = self.report_files_dir
        update_reaction_on_completion = self.update_reaction_on_completion
        ack_reaction = self.ack_reaction
        done_reaction = self.done_reaction
        error_reaction = self.error_reaction

        @dg.asset(
            key=asset_key,
            ins={"agent_output": dg.AssetIn(key=upstream_key)},
            deps=[dg.AssetKey(k.split("/")) for k in (self.deps or [])],
            group_name=self.group_name,
            description=self.description,
            owners=self.owners or [],
            tags=self.asset_tags or {},
            kinds=frozenset(self.kinds) if self.kinds else frozenset(),
        )
        def _reply(context: dg.AssetExecutionContext, agent_output: Any):
            tags = context.run.tags or {}
            team_id, channel_id, thread_id = tags.get("teams/team_id"), tags.get("teams/channel_id"), tags.get("teams/thread_id")
            message_id = tags.get("teams/message_id")
            placeholder_id = tags.get("teams/placeholder_id")
            if not team_id or not channel_id or not thread_id:
                raise dg.Failure(
                    "teams_reply requires 'teams/team_id', 'teams/channel_id' and "
                    "'teams/thread_id' run tags (normally set by teams_agent_request_sensor) "
                    "-- this asset should only ever be materialized as part of that chain, "
                    "not run standalone."
                )
            text = _redact(_extract_answer(agent_output, answer_field))
            if convert_markdown:
                text = _strip_markdown(text)
            parts = _split_or_truncate(text, max_chars, on_long_answer)
            link = _run_url(webserver_base_url, context.run.run_id) if include_run_link else None
            fs = _StateFS(oauth_state_dir)
            bearer = _get_teams_bearer(fs, tenant_env, client_env, secret_env, refresh_env)
            posted_ids: List[str] = []
            for i, part in enumerate(parts):
                html_part = _to_html(part)
                if i == len(parts) - 1 and link:
                    # Appended AFTER escaping the plain-text part -- _to_html would otherwise
                    # escape this markup's own angle brackets right along with the text.
                    html_part = f'{html_part}<br><br><a href="{link}">{run_link_label}</a>'
                if i == 0 and placeholder_id:
                    # Edits the sensor's own "Looking into it…" reply in place rather than
                    # posting a new one -- falls back to a fresh post if the edit fails (e.g.
                    # the placeholder was deleted).
                    try:
                        _update_teams_reply(bearer, team_id, channel_id, thread_id, placeholder_id, html_part)
                        posted_ids.append(placeholder_id)
                        continue
                    except Exception as e:  # noqa: BLE001 -- fall back to a new post below
                        context.log.warning(f"teams_reply: could not edit the placeholder reply, posting a new one instead: {e}")
                resp = _post_teams_reply(bearer, team_id, channel_id, thread_id, html_part)
                reply_id = resp.get("id")
                if reply_id:
                    posted_ids.append(reply_id)
            if update_reaction_on_completion and message_id:
                try:
                    _unset_teams_reaction(bearer, team_id, channel_id, message_id, ack_reaction)
                except Exception:  # noqa: BLE001 -- may already be gone; never fatal
                    pass
                try:
                    _set_teams_reaction(bearer, team_id, channel_id, message_id, done_reaction)
                except Exception as e:  # noqa: BLE001 -- a cosmetic reaction must never fail an already-posted reply
                    context.log.warning(f"teams_reply: could not add {done_reaction!r} to the original message: {e}")
            if receipts_db_path or receipts_sql_url_env_var or receipts_sql_connection:
                try:
                    receipt_ids = receipt_ids_for_run(
                        receipts_db_path, context.run.run_id, sql_url_env_var=receipts_sql_url_env_var,
                        sql_connection=receipts_sql_connection,
                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                    )
                    # The real reported bug (same as slack_reply's own): a run that searched more
                    # than once produced N receipts, and linking ALL of them to the posted message
                    # meant ONE later rating fanned out into N separate outcome events. Link only
                    # the LAST (most recent -- receipt_ids_for_run returns them oldest-first)
                    # receipt: "the exact receipt_id" this answer is attributable to.
                    latest_receipt_ids = receipt_ids[-1:]
                    for reply_id in posted_ids:
                        record_message_links(
                            receipts_db_path, latest_receipt_ids, platform="teams",
                            channel=f"{team_id}|{channel_id}", message_ts=f"{thread_id}|{reply_id}",
                            sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                            sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                        )
                except Exception as e:  # noqa: BLE001 -- linking receipts must never fail an already-posted reply
                    context.log.warning(f"teams_reply: could not link receipts to the posted message(s): {e}")
            files_posted: List[str] = []
            if report_files_dir:
                try:
                    manifest = read_run_manifest(report_files_dir, context.run.run_id)
                except Exception as e:  # noqa: BLE001 -- a manifest read failure must never fail an already-posted reply
                    manifest = []
                    context.log.warning(f"teams_reply: could not read report_tools_server's manifest: {e}")
                if manifest:
                    try:
                        folder = _get_channel_files_folder(bearer, team_id, channel_id)
                    except Exception as e:  # noqa: BLE001 -- see above
                        folder = None
                        context.log.warning(f"teams_reply: could not resolve the channel's Files folder: {e}")
                    for entry in manifest:
                        if not folder or not folder.get("drive_id") or not folder.get("item_id"):
                            break
                        try:
                            item = _upload_file_to_channel_folder(
                                bearer, folder["drive_id"], folder["item_id"], entry["name"], entry["path"],
                                entry.get("media_type", "application/octet-stream"),
                            )
                            web_url = item.get("webUrl")
                            link_html = f'<a href="{web_url}">{_to_html(entry["name"])}</a>' if web_url else _to_html(entry["name"])
                            _post_teams_reply(bearer, team_id, channel_id, thread_id, f"📎 {link_html}")
                            files_posted.append(entry["name"])
                        except Exception as e:  # noqa: BLE001 -- one bad file upload must never block the others or the reply
                            context.log.warning(f"teams_reply: could not post generated file {entry.get('name')!r}: {e}")
            return dg.Output(
                {"posted_parts": len(parts), "team_id": team_id, "channel_id": channel_id, "thread_id": thread_id, "files_posted": files_posted},
                metadata={
                    "posted_parts": dg.MetadataValue.int(len(parts)), "channel_id": dg.MetadataValue.text(channel_id),
                    "files_posted": dg.MetadataValue.json(files_posted),
                },
            )

        defs = dg.Definitions(assets=[_reply])

        if self.monitor_failures:
            failure_sensor_name = f"{self.asset_name.replace('/', '_')}_failure_watcher"

            @dg.run_status_sensor(
                name=failure_sensor_name,
                run_status=dg.DagsterRunStatus.FAILURE,
                monitor_all_code_locations=True,
                default_status=dg.DefaultSensorStatus.RUNNING,
            )
            def _failure_watcher(sensor_context: dg.RunStatusSensorContext):
                run_tags = sensor_context.dagster_run.tags or {}
                team_id, channel_id, thread_id = run_tags.get("teams/team_id"), run_tags.get("teams/channel_id"), run_tags.get("teams/thread_id")
                message_id = run_tags.get("teams/message_id")
                placeholder_id = run_tags.get("teams/placeholder_id")
                if not team_id or not channel_id or not thread_id:
                    return  # not a chat-agent run -- nothing to do, same tag-based identity check as everywhere else here
                error = _redact(getattr(sensor_context.dagster_event, "message", None) or "the run failed with no further detail.")
                link = _run_url(webserver_base_url, sensor_context.dagster_run.run_id) if include_run_link else None
                text = error_message_template.format(error=error)
                html_text = _to_html(text)
                if link:
                    # Appended AFTER escaping -- see the success-path asset's own comment.
                    html_text = f'{html_text}<br><a href="{link}">{run_link_label}</a>'
                try:
                    fs = _StateFS(oauth_state_dir)
                    bearer = _get_teams_bearer(fs, tenant_env, client_env, secret_env, refresh_env)
                    posted = False
                    if placeholder_id:
                        try:
                            _update_teams_reply(bearer, team_id, channel_id, thread_id, placeholder_id, html_text)
                            posted = True
                        except Exception as e:  # noqa: BLE001 -- fall back to a new post below
                            sensor_context.log.warning(f"teams_reply failure_watcher: could not edit the placeholder reply, posting a new one instead: {e}")
                    if not posted:
                        _post_teams_reply(bearer, team_id, channel_id, thread_id, html_text)
                    if update_reaction_on_completion and message_id:
                        try:
                            _unset_teams_reaction(bearer, team_id, channel_id, message_id, ack_reaction)
                        except Exception:  # noqa: BLE001 -- may already be gone; never fatal
                            pass
                        _set_teams_reaction(bearer, team_id, channel_id, message_id, error_reaction)
                except Exception as e:  # noqa: BLE001 -- a failed failure-notification must not crash the sensor loop
                    sensor_context.log.warning(f"teams_reply failure_watcher: could not post error reply: {e}")

            defs = dg.Definitions.merge(defs, dg.Definitions(sensors=[_failure_watcher]))

        if self.watch_reactions:
            if not (receipts_db_path or receipts_sql_url_env_var or receipts_sql_connection):
                raise ValueError(f"TeamsReplyComponent {self.asset_name!r}: watch_reactions requires receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection.")
            rating_sensor_name = f"{self.asset_name.replace('/', '_')}_rating_watcher"
            positive_reaction = self.positive_reaction
            negative_reaction = self.negative_reaction
            resolve_rater_email = self.resolve_rater_email
            lookback = max(1, self.rating_lookback_messages)
            signal_by_reaction = {positive_reaction: "thumbs_up", negative_reaction: "thumbs_down"}

            @dg.sensor(
                name=rating_sensor_name,
                minimum_interval_seconds=self.rating_poll_interval_seconds,
                default_status=dg.DefaultSensorStatus.RUNNING,
            )
            def _rating_watcher(sensor_context: dg.SensorEvaluationContext):
                fs = _StateFS(oauth_state_dir)
                try:
                    bearer = _get_teams_bearer(fs, tenant_env, client_env, secret_env, refresh_env)
                except Exception as e:  # noqa: BLE001
                    return dg.SkipReason(f"Teams auth failed: {e}")
                try:
                    links = recent_message_links(
                        receipts_db_path, platform="teams", limit=lookback, sql_url_env_var=receipts_sql_url_env_var,
                        sql_connection=receipts_sql_connection,
                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                    )
                except Exception as e:  # noqa: BLE001
                    return dg.SkipReason(f"could not read receipt message links: {e}")
                if not links:
                    return dg.SkipReason("no receipt-linked messages to poll yet.")
                try:
                    seen: Dict[str, Dict[str, str]] = json.loads(sensor_context.cursor) if sensor_context.cursor else {}
                except Exception:  # noqa: BLE001 -- a corrupt cursor restarts clean rather than crashing the sensor forever
                    seen = {}
                email_cache: Dict[str, Optional[str]] = {}
                changed = 0
                # Group by (team_id, channel_id, thread_id) so threads with several linked
                # replies only cost one replies-list call, not one per reply.
                by_thread: Dict[str, List[str]] = {}
                for link in links:
                    team_id, channel_id = link["channel"].split("|", 1)
                    thread_id, reply_id = link["message_ts"].split("|", 1)
                    by_thread.setdefault(f"{team_id}|{channel_id}|{thread_id}", []).append(reply_id)
                for thread_key, reply_ids in by_thread.items():
                    team_id, channel_id, thread_id = thread_key.split("|", 2)
                    try:
                        replies = _get_teams_replies(bearer, team_id, channel_id, thread_id, lookback, max_pages=3)
                    except Exception as e:  # noqa: BLE001 -- one bad thread must never block the others
                        sensor_context.log.warning(f"rating_watcher: replies fetch failed for thread {thread_id}: {e}")
                        continue
                    replies_by_id = {r.get("id"): r for r in replies}
                    for reply_id in reply_ids:
                        key = f"{thread_key}|{reply_id}"
                        last_seen_for_message = dict(seen.get(key) or {})
                        reply = replies_by_id.get(reply_id)
                        if reply is None:
                            continue
                        for r in reply.get("reactions") or []:
                            signal = signal_by_reaction.get(r.get("reactionType"))
                            if signal is None:
                                continue
                            uid = ((r.get("user") or {}).get("user") or {}).get("id")
                            if not uid:
                                continue
                            if last_seen_for_message.get(uid) == signal:
                                continue  # already recorded and unchanged -- each reaction counted once
                            last_seen_for_message[uid] = signal
                            changed += 1
                            if uid not in email_cache:
                                email_cache[uid] = _resolve_user_email(bearer, uid) if resolve_rater_email else None
                            rater = email_cache[uid] or uid
                            try:
                                for receipt_id in receipt_ids_for_message(
                                    receipts_db_path, platform="teams",
                                    channel=f"{team_id}|{channel_id}", message_ts=f"{thread_id}|{reply_id}",
                                    sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                                    sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                                ):
                                    record_outcome(
                                        receipts_db_path, receipt_id, signal=signal, outcome_ref=rater,
                                        sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                                    )
                            except Exception as e:  # noqa: BLE001 -- one bad outcome write must never block the others
                                sensor_context.log.warning(f"rating_watcher: could not record outcome for {key}: {e}")
                        seen[key] = last_seen_for_message
                bounded = dict(list(seen.items())[-lookback:])
                return dg.SensorResult(
                    cursor=json.dumps(bounded),
                    skip_reason=None if changed else "no new or changed reactions this tick.",
                )

            defs = dg.Definitions.merge(defs, dg.Definitions(sensors=[_rating_watcher]))

        return defs
