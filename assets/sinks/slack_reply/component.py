"""SlackReplyComponent -- deterministically posts a chat agent's answer back into the Slack
thread it's answering. A model is never trusted to remember to call a "post" tool -- if it
forgets, or the run fails outright, the human sees nothing. This component is the opposite of
that: a plain downstream asset for the success path, PLUS a run-failure sensor that fires
whenever any failed run carries the same `slack/channel`/`slack/thread_ts` tags
`slack_agent_request_sensor` sets, so a failed run still gets a reply (a short error + a run
link) instead of silence.

Both halves read channel/thread straight off the RUN's own tags (`context.run.tags` for the
success-path asset, `context.dagster_run.tags` for the failure sensor) -- the same identifiers
`slack_agent_request_sensor` set, never re-derived or guessed.
"""
import json
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, field_validator, model_validator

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


_LONG_TEXT = {"mysql": "LONGTEXT"}  # every other dialect's string type above already holds long text


def record_answer(
    *, question: Optional[str], answer: str, asked_by: Optional[str], receipt_ids, channel_ref: str, run_id: str,
    sql_url_env_var: Optional[str] = None, sql_connection: Optional[Dict[str, Any]] = None,
    sql_schema: str = "", sql_table_prefix: str = "",
) -> str:
    """One row per posted answer in <prefix>answer_log -- the same table static_site's web chat writes with
    receipts.log_answers -- so answers from every channel can be read back, graded and joined to their receipts."""
    import sqlalchemy as sa

    engine, dialect = _sql_engine_and_dialect(sql_url_env_var, sql_connection)
    S, T = _REPLY_SQL_TYPES.get(dialect, ("TEXT", "TEXT"))
    L = _LONG_TEXT.get(dialect, S)
    table = _qualify_reply_table("answer_log", sql_schema, sql_table_prefix, dialect)
    answer_id = f"slack-{run_id}"
    with engine.begin() as conn:
        try:
            conn.execute(sa.text(
                f"CREATE TABLE IF NOT EXISTS {table} (answer_id {S} NOT NULL, created_at {T} NOT NULL, channel {S} NOT NULL, "
                f"asked_by {S}, question {L}, answer {L}, receipt_ids {L}, model {S}, error {L}, latency_ms INTEGER, source_ref {S})"
            ))
        except Exception as exc:  # noqa: BLE001 -- only to add missing-schema clarity; re-raised either way
            msg = _missing_schema_message(sql_schema, exc)
            if msg:
                raise ValueError(msg) from exc
            raise
        conn.execute(sa.text(f"DELETE FROM {table} WHERE answer_id = :id"), {"id": answer_id})  # a re-executed run replaces its row
        conn.execute(sa.text(
            f"INSERT INTO {table} (answer_id, created_at, channel, asked_by, question, answer, receipt_ids, source_ref) "
            "VALUES (:id, :created_at, 'slack', :asked_by, :question, :answer, :receipt_ids, :source_ref)"
        ), {"id": answer_id, "created_at": datetime.now(timezone.utc).isoformat(), "asked_by": asked_by,
            "question": question, "answer": answer, "receipt_ids": json.dumps(list(receipt_ids or [])), "source_ref": channel_ref})
    return answer_id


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


# BEGIN whose answer (inlined per component; keep copies identical — see tests/test_whose_answer.py)
def _text_of_this_run(context, upstream: str, loaded: str) -> str:
    """The text of `upstream` that belongs to this run. An asset holds one value: when two people ask at the same moment, the second
    answer can be there before the first is read. What a run made is also in its own record, so that decides."""
    try:
        for event in context.instance.all_logs(context.run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION):
            made = event.asset_materialization
            if made is None or made.asset_key.to_user_string() != upstream:
                continue
            kept = [v for k, v in (made.metadata or {}).items()
                    if k == "final_answer" or (k.endswith("__text") and upstream.split("/")[-1].endswith(k[: -len("__text")]))]
            own = str(getattr(kept[0], "md_str", None) or getattr(kept[0], "text", None) or "") if kept else ""
            if own and own != "_(empty)_" and not loaded.strip().startswith(own.strip()):
                context.log.warning(f"{upstream} was made again by another run meanwhile: using this run's own text")
                return own if len(own) < 2000 else own + "…"
            return loaded
    except Exception as e:  # noqa: BLE001 -- without the record there is only the asset
        context.log.warning(f"could not look up which run made {upstream}: {e}")
    return loaded


def _approved_text(context, upstream: str) -> Optional[str]:
    """In a run that a yes in Slack or Teams started: the text that person saw, whatever the asset holds by now."""
    asked_in = next((v for k, v in (context.run.tags or {}).items() if k.endswith("/asked_in_run") and v), None)
    if not asked_in:
        return None
    try:
        for event in context.instance.all_logs(asked_in, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION):
            md = event.asset_materialization.metadata if event.asset_materialization else {}
            if getattr(md.get("asked_about"), "text", None) == upstream and "approval_text" in md:
                return md["approval_text"].text
    except Exception as e:  # noqa: BLE001 -- e.g. the run was deleted
        context.log.warning(f"could not look up the approved text: {e}")
    return None
# END whose answer


def _extract_answer(value: Any, answer_field: Optional[str]) -> str:
    """The chat-agent components' own documented output shape is {final_answer, iterations,
    tool_calls_made, stopped_reason, ...} -- default to `final_answer`. An agentic_pipeline
    step's own output shape is {text, op, ...op-specific fields} instead (every step ends in
    `text`, never `final_answer`) -- recognized as a second default so pointing upstream_asset_key
    at a pipeline's last step Just Works without answer_field: text on every such YAML.
    answer_field overrides for anything else."""
    if answer_field:
        if isinstance(value, dict):
            return str(value.get(answer_field, ""))
        return str(getattr(value, answer_field, ""))
    if isinstance(value, dict):
        if "final_answer" in value:
            return str(value.get("final_answer") or "_(empty)_")
        if "text" in value:
            return str(value.get("text") or "_(empty)_")
        return str(value)
    return str(value)


def _inside_link(text: str, pos: int) -> bool:
    """True when `pos` falls inside a Slack `<url|title>` link (an unclosed `<` before it)."""
    return text.rfind("<", 0, pos) > text.rfind(">", 0, pos)


def _best_cut(text: str, limit: int) -> int:
    """Where to cut `text` so the first part is at most `limit` chars: the last paragraph break,
    else line break, else space, that is not inside a `<url|title>` link and leaves the first part
    at least half full. Falls back to just before an open link, then to a hard cut."""
    floor = limit // 2
    for sep in ("\n\n", "\n", " "):
        pos = text.rfind(sep, 0, limit)
        while pos >= floor:
            if not _inside_link(text, pos):
                return pos
            pos = text.rfind(sep, 0, pos)
    if _inside_link(text, limit):
        start = text.rfind("<", 0, limit)
        if start > 0:
            return start
    return limit


def _split_or_truncate(text: str, max_chars: int, mode: str) -> List[str]:
    """Splits (or truncates) an answer longer than `max_chars` at paragraph, line or word
    boundaries -- never inside a `<url|title>` link, which Slack would show as raw text. A code
    block split across parts is closed at the end of one part and reopened at the start of the next."""
    text = text or "_(empty)_"
    if len(text) <= max_chars:
        return [text]
    def _head(t: str, limit: int) -> str:
        # The first part of `t` within `limit`, with room kept to close a code block it splits.
        head = t[: _best_cut(t, limit)].rstrip()
        if head.count("```") % 2 and len(head) + 4 > limit and limit > 8:
            head = t[: _best_cut(t, limit - 4)].rstrip()
        return head

    if mode == "truncate":
        suffix = "… (truncated)"
        head = _head(text, max(1, max_chars - len(suffix)))
        if head.count("```") % 2:
            head += "\n```"
        return [head + suffix]
    parts: List[str] = []
    rest = text
    while len(rest) > max_chars:
        head = _head(rest, max_chars)
        rest = rest[len(head):].lstrip(" \n")
        if head.count("```") % 2:
            head += "\n```"
            rest = "```\n" + rest
        if head:
            parts.append(head)
    if rest:
        parts.append(rest)
    return parts or [text]


# BEGIN slack markdown (inlined per component; keep copies identical, see tests/test_slack_functions.py)
_CODE_FENCE_RE = re.compile(r"```.*?```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
_TABLE_ROW_RE = re.compile(r"^[ \t]*\|(.+)\|[ \t]*$")
_TABLE_SEP_RE = re.compile(r"^[ \t]*\|?[\s:|-]+\|?[ \t]*$")


def _convert_markdown_tables(text: str) -> str:
    """Markdown tables (a header row, a `|---|---|`-shaped separator row, then data rows) become
    an aligned plain-text table wrapped in a code block -- Slack has no native table rendering."""
    lines = text.split("\n")
    out: List[str] = []
    i = 0
    while i < len(lines):
        if (
            _TABLE_ROW_RE.match(lines[i])
            and i + 1 < len(lines)
            and _TABLE_SEP_RE.match(lines[i + 1])
            and "-" in lines[i + 1]
        ):
            block = [lines[i]]
            i += 2  # header row consumed; separator row dropped entirely
            while i < len(lines) and _TABLE_ROW_RE.match(lines[i]):
                block.append(lines[i])
                i += 1
            rows = [[c.strip() for c in _TABLE_ROW_RE.match(ln).group(1).split("|")] for ln in block]
            width = max(len(r) for r in rows)
            widths = [max((len(r[c]) for r in rows if c < len(r)), default=0) for c in range(width)]
            rendered = "\n".join(
                " | ".join((r[c] if c < len(r) else "").ljust(widths[c]) for c in range(width)) for r in rows
            )
            out.append("```\n" + rendered + "\n```")
        else:
            out.append(lines[i])
            i += 1
    return "\n".join(out)


def _convert_markdown_to_mrkdwn(text: str) -> str:
    """Converts common LLM-written markdown to Slack's mrkdwn dialect -- Slack shows
    **bold**/[text](url)/# Heading/markdown tables as literal characters, not rendered; a model
    can be told to write mrkdwn instead, but a prompt can't be relied on. Code fences and inline
    code spans are protected before any other substitution runs (via placeholder swap, restored
    at the end) so a model's own code/examples are never rewritten."""
    if not text:
        return text

    placeholders: List[str] = []

    def _stash(m):
        placeholders.append(m.group(0))
        return f"\x00{len(placeholders) - 1}\x00"

    protected = _CODE_FENCE_RE.sub(_stash, text)
    protected = _INLINE_CODE_RE.sub(_stash, protected)

    protected = _convert_markdown_tables(protected)

    out_lines = []
    for line in protected.split("\n"):
        m = re.match(r"^(#{1,6})\s+(.*)$", line)
        if m:
            out_lines.append(f"*{m.group(2).strip()}*")
            continue
        m = re.match(r"^(\s*)[*-]\s+(.*)$", line)
        if m:
            out_lines.append(f"{m.group(1)}• {m.group(2)}")
            continue
        out_lines.append(line)
    protected = "\n".join(out_lines)

    protected = re.sub(r"\[([^\]]+)\]\((https?://[^\s)]+)\)", r"<\2|\1>", protected)
    protected = re.sub(r"\*\*(.+?)\*\*", r"*\1*", protected)
    protected = re.sub(r"__(.+?)__", r"*\1*", protected)

    return re.sub(r"\x00(\d+)\x00", lambda m: placeholders[int(m.group(1))], protected)
# END slack markdown


def _run_url(webserver_base_url: Optional[str], run_id: str) -> Optional[str]:
    if not webserver_base_url:
        return None
    return f"{webserver_base_url.rstrip('/')}/runs/{run_id}"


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


class SlackReplyComponent(dg.Component, dg.Model, dg.Resolvable):
    """Posts a chat agent's answer into the Slack thread named by the run's own
    `slack/channel`/`slack/thread_ts` tags. Emits TWO things: `{asset_name}` (downstream of
    `upstream_asset_key`, the success path) and `{asset_name}_failure_watcher` (a run-status
    sensor that posts a short error instead, for ANY failed run carrying those same tags --
    not just one where this asset itself ran)."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="The chat agent asset to depend on and read the answer from (slash-delimited). Exactly one -- a list of more than one is a validation error.")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(default="SLACK_BOT_TOKEN", description="Env var holding the bot's 'xoxb-...' token. Needs chat:write.", json_schema_extra={"ui:widget": "env_var"})
    channel: Optional[str] = Field(
        default=None,
        description="Channel to post the answer in when the run didn't start from a Slack message, such as a scheduled report or a run started by hand: a channel ID or '#name'. The bot has to be in that channel. A run that did start from a Slack message is always answered in its own thread. Leave unset if every run starts from Slack.",
    )
    answer_field: Optional[str] = Field(
        default=None,
        description="Which key of the upstream asset's output dict holds the answer text. Defaults to 'final_answer' (the agent components' own documented output shape) when the upstream value is a dict; used verbatim (str()'d) otherwise.",
    )
    convert_markdown: bool = Field(
        default=True,
        description=(
            "Convert common markdown a model writes into Slack's mrkdwn dialect before posting: "
            "**x**/__x__ -> *x*, [text](url) -> <url|text>, '# Heading' -> *Heading*, '* item'/'- "
            "item' -> bullet list items, and a markdown table -> an aligned code block. Code "
            "fences and inline code spans are left untouched. Slack otherwise shows raw markdown "
            "as literal asterisks/brackets -- a prompt telling the model to write mrkdwn directly "
            "cannot be relied on. Set False to post the answer text verbatim."
        ),
    )
    max_chars_per_message: int = Field(default=3000, description="Split or truncate (see on_long_answer) an answer longer than this many characters.")
    on_long_answer: Literal["split", "truncate"] = Field(default="split", description="'split' (default): post as multiple sequential thread replies, each <= max_chars_per_message, broken at paragraph, line or word boundaries and never inside a link (a code block split between replies is closed and reopened). 'truncate': post one reply, cut short at a word boundary with an ellipsis.")
    include_run_link: bool = Field(default=True, description="Append a link to the Dagster run (requires webserver_base_url) to the last reply posted.")
    run_link_label: str = Field(default="View run", description="Link text for include_run_link.")
    webserver_base_url: Optional[str] = Field(default=None, description="Base URL of the Dagster webserver (e.g. 'http://localhost:3000' or your Dagster+ deployment URL) -- used to build the run link. Leave unset to omit the link entirely.")

    monitor_failures: bool = Field(default=True, description="Also emit {asset_name}_failure_watcher, a run-status sensor that posts a short error reply for ANY failed run carrying slack/channel + slack/thread_ts tags -- so a crashed run is never silent in the channel. Set false to handle failure notification some other way.")
    error_message_template: str = Field(default="⚠️ Something went wrong answering this: {error}", description="Template for the failure-path reply. Placeholder: {error}.")

    update_reaction_on_completion: bool = Field(
        default=True,
        description=(
            "On success, remove ack_reaction and add done_reaction to the ORIGINAL triggering "
            "message (the slack/message_ts tag slack_agent_request_sensor sets) -- so a 20-30s "
            "answer doesn't just look stuck at its acknowledgement reaction forever. On a "
            "failed run, {asset_name}_failure_watcher adds error_reaction instead (ack_reaction "
            "is still removed first). Needs reactions:write (same scope watch_reactions reads "
            "with, just the write half). Best-effort: a reaction-swap failure never fails the "
            "reply itself."
        ),
    )
    ack_reaction: str = Field(default="eyes", description="The reaction slack_agent_request_sensor posted on pickup (must match its own acknowledgement_reaction) -- removed on completion. Only used when update_reaction_on_completion is true.")
    done_reaction: str = Field(default="white_check_mark", description="Reaction added to the original message once the reply posts successfully. Only used when update_reaction_on_completion is true.")
    error_reaction: str = Field(default="warning", description="Reaction added to the original message when the run fails (added by {asset_name}_failure_watcher). Only used when update_reaction_on_completion is true.")

    receipts_db_path: Optional[str] = Field(
        default=None,
        description=(
            "SQLite file path -- the SAME receipts_db_path a knowledge_search_server/"
            "hybrid_knowledge_search_server the agent calls is configured with (and which must "
            "also have run_id_template set, the default, so its receipts carry this run's "
            "dagster_run_id). When set, after posting, this asset looks up this run's receipts "
            "and links the latest one to the posted Slack message(s) -- so a later rating "
            "(watch_reactions below, or any other feedback path) can find the exact receipt_id "
            "to record an outcome against, instead of an agent having to end its reply with "
            "'ref: <receipt_id>' and have that parsed back out of the text. Best-effort: a "
            "lookup failure here never fails the reply post itself. Configure at most one of "
            "receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection."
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
    log_answers: bool = Field(
        default=False,
        description=(
            "Keep every answer: after posting, write one row to <receipts_sql_schema>.<receipts_sql_table_prefix>answer_log "
            "(created with CREATE TABLE IF NOT EXISTS) with who asked (the slack/user tag: an email, or the Slack user id), "
            "the question (read back from Slack: needs channels:history / groups:history), the answer as generated, and the "
            "run's receipt ids. static_site's web chat writes the same table (chat.direct.receipts.log_answers), so one "
            "nightly grader can read every channel. Needs receipts_sql_url_env_var or receipts_sql_connection. Rows are "
            "kept until you delete them. Best-effort: a failed write never fails the posted reply."
        ),
    )
    report_files_dir: Optional[str] = Field(
        default=None,
        description=(
            "Local directory root -- the SAME files_dir a report_tools_server this agent calls "
            "is configured with. When set, after posting the answer, this asset reads this "
            "run's manifest (written by report_tools_server's make_chart/make_pdf/make_docx/"
            "make_xlsx/make_pptx) and uploads every file it recorded into the same thread with "
            "files_upload_v2 (needs the `files:write` bot scope). Files may contain data the "
            "agent read, so the same people who can see the channel can see them -- posted "
            "filenames are recorded in this asset's own materialization metadata. Best-effort: "
            "an upload failure here never fails the already-posted answer."
        ),
    )
    watch_reactions: bool = Field(
        default=False,
        description=(
            "Also emit {asset_name}_rating_watcher, a sensor that polls reactions on every "
            "Slack message this asset has linked to a receipt (via receipts_db_path, which "
            "must also be set) and records a thumbs_up/thumbs_down outcome against each linked "
            "receipt_id -- the reactor's resolved email (see resolve_rater_email) becomes the "
            "outcome's `outcome_ref`, so changing a reaction later supersedes the earlier rating "
            "instead of double-counting (the same outcome_ref-supersede behavior "
            "record_feedback already has). Needs the `reactions:read` bot scope."
        ),
    )
    positive_reaction: str = Field(default="+1", description="Slack reaction name (as reactions.get returns it, e.g. '+1' for 👍) that records a thumbs_up outcome. Only used when watch_reactions is true.")
    negative_reaction: str = Field(default="-1", description="Slack reaction name (e.g. '-1' for 👎) that records a thumbs_down outcome. Only used when watch_reactions is true.")
    @field_validator(
        "ack_reaction", "done_reaction", "error_reaction", "positive_reaction", "negative_reaction",
        mode="before",
    )
    @classmethod
    def _reaction_name_as_str(cls, v):
        # Dagster's YAML template resolution turns the string "+1" into the int 1 (and "-1" into -1,
        # "100" into 100) even when quoted, so Slack's own reaction names arrive as numbers.
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return v
        return "+1" if v == 1 else str(int(v)) if float(v).is_integer() else str(v)

    rating_poll_interval_seconds: int = Field(default=30, description="Minimum seconds between rating_watcher ticks. Only used when watch_reactions is true.")
    rating_lookback_messages: int = Field(default=200, description="Most-recently-linked (channel, message_ts) pairs to keep polling for reactions, and the cursor's bound. Only used when watch_reactions is true.")
    resolve_rater_email: bool = Field(default=True, description="Resolve the reacting user's Slack user id to an email address (needs users:read.email) before using it as the outcome's outcome_ref. When false, the raw Slack user id is used instead. Only used when watch_reactions is true.")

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
                f"SlackReplyComponent {self.asset_name!r}: configure at most one of receipts_db_path, "
                "receipts_sql_url_env_var, or receipts_sql_connection -- they are mutually exclusive "
                "alternatives for the same receipt store."
            )
        if self.log_answers and not (self.receipts_sql_url_env_var or self.receipts_sql_connection):
            raise ValueError(f"SlackReplyComponent {self.asset_name!r}: log_answers needs receipts_sql_url_env_var or receipts_sql_connection")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Slack Reply", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"})
        asset_key = dg.AssetKey(self.asset_name.split("/"))
        upstream_key = dg.AssetKey(self.upstream_asset_key.split("/"))
        bot_token_env_var = self.slack_bot_token_env_var
        home_channel = self.channel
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
        log_answers = self.log_answers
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
            channel, thread_ts = tags.get("slack/channel"), tags.get("slack/thread_ts")
            message_ts = tags.get("slack/message_ts")
            placeholder_ts = tags.get("slack/placeholder_ts")
            if not channel or not thread_ts:
                if not home_channel:
                    raise dg.Failure(
                        "slack_reply requires 'slack/channel' and 'slack/thread_ts' run tags "
                        "(normally set by slack_agent_request_sensor), and this run has none. "
                        "Set `channel` to post the answer there when a run didn't start from Slack."
                    )
                # Not an answer to a message: a new one, with anything longer in the thread under it.
                channel, thread_ts, message_ts, placeholder_ts = home_channel, None, None, None
            if any(name.endswith("/approved") and value == "false" for name, value in tags.items()):
                context.log.info("Somebody said no to this, or nobody said yes in time: not posting it")
                return {"posted": False, "reason": "not approved"}
            approved = None if answer_field else _approved_text(context, upstream_key.to_user_string())
            if approved is None:
                approved = _extract_answer(agent_output, answer_field)
                if not answer_field:
                    approved = _text_of_this_run(context, upstream_key.to_user_string(), approved)
            text = _redact(approved)
            answer_as_generated = text
            if convert_markdown:
                text = _convert_markdown_to_mrkdwn(text)
            parts = _split_or_truncate(text, max_chars, on_long_answer)
            link = _run_url(webserver_base_url, context.run_id) if include_run_link else None
            if link:
                parts[-1] = f"{parts[-1]}\n\n<{link}|{run_link_label}>"
            slack = _slack(bot_token_env_var)
            posted_ts: List[str] = []
            for i, part in enumerate(parts):
                if i == 0 and placeholder_ts:
                    # Updates the sensor's own "Looking into it…" message in place rather than
                    # posting a new one -- falls back to a fresh post if the placeholder is gone
                    # (e.g. deleted) or the update otherwise fails.
                    try:
                        slack.update_message(channel, placeholder_ts, part)
                        posted_ts.append(placeholder_ts)
                        continue
                    except SlackError as e:
                        context.log.warning(f"slack_reply: could not update the placeholder, posting a new reply: {e}")
                try:
                    sent = slack.reply(channel, thread_ts, part) if thread_ts else slack.post_message(channel, part)
                except SlackError as e:
                    raise dg.Failure(str(e)) from e
                posted_ts.append(sent.get("ts"))
                if not thread_ts:
                    # Files and reactions need the channel's id, which Slack gives back for a "#name".
                    channel, thread_ts = sent.get("channel") or channel, sent.get("ts")
            if update_reaction_on_completion and message_ts:
                try:
                    slack.remove_reaction(channel, message_ts, ack_reaction)
                except Exception:  # noqa: BLE001 -- may already be gone; never fatal
                    pass
                try:
                    slack.add_reaction(channel, message_ts, done_reaction)
                except Exception as e:  # noqa: BLE001 -- a cosmetic reaction must never fail an already-posted reply
                    context.log.warning(f"slack_reply: could not add {done_reaction!r} to the original message: {e}")
            if receipts_db_path or receipts_sql_url_env_var or receipts_sql_connection:
                try:
                    receipt_ids = receipt_ids_for_run(
                        receipts_db_path, context.run.run_id, sql_url_env_var=receipts_sql_url_env_var,
                        sql_connection=receipts_sql_connection,
                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                    )
                    # The real reported bug: a run that searched more than once (common for any
                    # agentic turn that refines its first query) produced N receipts, and linking
                    # ALL of them to the posted message meant ONE later Slack rating click fanned
                    # out into N separate outcome events -- "outcomes_in_window: 20" for 10 actual
                    # ratings. Link only the LAST (most recent -- receipt_ids_for_run returns them
                    # oldest-first) receipt: "the exact receipt_id" this answer is attributable to,
                    # matching receipts_db_path's own docstring, which already said "the exact
                    # receipt_id" (singular) even though the code used to link every one.
                    latest_receipt_ids = receipt_ids[-1:]
                    for ts in posted_ts:
                        if ts:
                            record_message_links(
                                receipts_db_path, latest_receipt_ids, platform="slack", channel=channel, message_ts=ts,
                                sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                                sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                            )
                except Exception as e:  # noqa: BLE001 -- linking receipts must never fail an already-posted reply
                    context.log.warning(f"slack_reply: could not link receipts to the posted message(s): {e}")
            if log_answers:
                try:
                    try:
                        question = (slack.read_message(channel, message_ts, thread_ts) or {}).get("text") if message_ts else None
                    except Exception as e:  # noqa: BLE001 -- the answer is still worth keeping without its question
                        question = None
                        context.log.warning(f"slack_reply: could not read the question back from Slack: {e}")
                    run_receipts = receipt_ids_for_run(
                        None, context.run.run_id, sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                    )
                    record_answer(
                        question=question, answer=answer_as_generated, asked_by=tags.get("slack/user"), receipt_ids=run_receipts,
                        channel_ref=f"{channel}/{message_ts or thread_ts}", run_id=context.run.run_id,
                        sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                    )
                except Exception as e:  # noqa: BLE001 -- logging must never fail an already-posted reply
                    context.log.warning(f"slack_reply: could not log the answer: {e}")
            files_posted: List[str] = []
            if report_files_dir:
                try:
                    manifest = read_run_manifest(report_files_dir, context.run.run_id)
                except Exception as e:  # noqa: BLE001 -- a manifest read failure must never fail an already-posted reply
                    manifest = []
                    context.log.warning(f"slack_reply: could not read report_tools_server's manifest: {e}")
                for entry in manifest:
                    try:
                        slack.upload_file(channel, entry["path"], entry.get("name"), thread_ts=thread_ts)
                        files_posted.append(entry["name"])
                    except Exception as e:  # noqa: BLE001 -- one bad file upload must never block the others or the reply
                        context.log.warning(f"slack_reply: could not post generated file {entry.get('name')!r}: {e}")
            return dg.Output(
                {"posted_parts": len(parts), "channel": channel, "thread_ts": thread_ts, "files_posted": files_posted},
                metadata={
                    "posted_parts": dg.MetadataValue.int(len(parts)), "channel": dg.MetadataValue.text(channel),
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
                channel, thread_ts = run_tags.get("slack/channel"), run_tags.get("slack/thread_ts")
                message_ts = run_tags.get("slack/message_ts")
                placeholder_ts = run_tags.get("slack/placeholder_ts")
                if not channel or not thread_ts:
                    return  # not a chat-agent run -- nothing to do, same tag-based identity check as everywhere else here
                error = _redact(getattr(sensor_context.dagster_event, "message", None) or "the run failed with no further detail.")
                link = _run_url(webserver_base_url, sensor_context.dagster_run.run_id) if include_run_link else None
                text = error_message_template.format(error=error)
                refused = run_tags.get("agentic/not_approved")
                if refused:  # somebody's no, or nobody's yes: an answer, not an error
                    text = "That was not approved, so I stopped here." if refused == "rejected" else "Nobody approved this in time, so I stopped here."
                if link:
                    text = f"{text}\n<{link}|{run_link_label}>"
                try:
                    slack = _slack(bot_token_env_var, longest_wait=5)
                    posted = False
                    if placeholder_ts:
                        try:
                            slack.update_message(channel, placeholder_ts, text)
                            posted = True
                        except SlackError:
                            pass  # e.g. somebody deleted it: post a new message instead
                    if not posted:
                        slack.reply(channel, thread_ts, text)
                    if update_reaction_on_completion and message_ts:
                        try:
                            slack.remove_reaction(channel, message_ts, ack_reaction)
                        except Exception:  # noqa: BLE001 -- may already be gone; never fatal
                            pass
                        slack.add_reaction(channel, message_ts, error_reaction)
                except Exception as e:  # noqa: BLE001 -- a failed failure-notification must not crash the sensor loop
                    sensor_context.log.warning(f"slack_reply failure_watcher: could not post error reply: {e}")

            defs = dg.Definitions.merge(defs, dg.Definitions(sensors=[_failure_watcher]))

        if self.watch_reactions:
            if not (receipts_db_path or receipts_sql_url_env_var or receipts_sql_connection):
                raise ValueError(f"SlackReplyComponent {self.asset_name!r}: watch_reactions requires receipts_db_path, receipts_sql_url_env_var, or receipts_sql_connection.")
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
                try:
                    slack = _slack(bot_token_env_var, longest_wait=2)
                except Exception as e:  # noqa: BLE001
                    return dg.SkipReason(f"Slack auth failed: {e}")
                try:
                    links = recent_message_links(
                        receipts_db_path, platform="slack", limit=lookback, sql_url_env_var=receipts_sql_url_env_var,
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
                for link in links:
                    key = f"{link['channel']}:{link['message_ts']}"
                    last_seen_for_message = dict(seen.get(key) or {})
                    try:
                        reactions = slack.reactions(link["channel"], link["message_ts"])
                    except Exception as e:  # noqa: BLE001 -- one bad message must never block the others
                        sensor_context.log.warning(f"rating_watcher: reactions_get failed for {key}: {e}")
                        continue
                    for emoji, users in reactions.items():
                        signal = signal_by_reaction.get(emoji)
                        if signal is None:
                            continue
                        for uid in users:
                            if last_seen_for_message.get(uid) == signal:
                                continue  # already recorded and unchanged -- each reaction counted once
                            last_seen_for_message[uid] = signal
                            changed += 1
                            if uid not in email_cache:
                                email_cache[uid] = slack.user_email(uid) if resolve_rater_email else None
                            rater = email_cache[uid] or uid
                            try:
                                for receipt_id in receipt_ids_for_message(
                                    receipts_db_path, platform="slack", channel=link["channel"], message_ts=link["message_ts"],
                                    sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                                    sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                                ):
                                    record_outcome(
                                        receipts_db_path, receipt_id, signal=signal, outcome_ref=rater,
                                        sql_url_env_var=receipts_sql_url_env_var, sql_connection=receipts_sql_connection,
                                        sql_schema=receipts_sql_schema, sql_table_prefix=receipts_sql_table_prefix,
                                    )
                            except Exception as e:  # noqa: BLE001 -- one bad outcome write must never block the others
                                sensor_context.log.warning(f"rating_watcher: could not record outcome for {key}/{uid}: {e}")
                    seen[key] = last_seen_for_message
                bounded = dict(list(seen.items())[-lookback:])
                return dg.SensorResult(
                    cursor=json.dumps(bounded),
                    skip_reason=None if changed else "no new or changed reactions this tick.",
                )

            defs = dg.Definitions.merge(defs, dg.Definitions(sensors=[_rating_watcher]))

        return defs
