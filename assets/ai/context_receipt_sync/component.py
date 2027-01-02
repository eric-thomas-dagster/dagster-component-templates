"""ContextReceiptSyncComponent -- ship context receipts from the local SQLite ContextReceiptStore into a warehouse.

The receipt store is a single-host SQLite file. A warehouse shop wants the same receipts there (to join retrievals and outcomes
with the rest of its data, and to compute item feedback by SQL). This asset tails the store and loads the five canonical receipt tables
(`context_receipts`, `context_receipt_items`, `context_receipt_excluded`, `context_receipt_events`, `context_item_scores`) into a dataset.

Two destinations, selected by `backend`:
  - `bigquery` (default, original behavior): loads via `dagster_gcp`'s BigQueryResource and BigQuery load jobs.
  - `sql`: any SQLAlchemy-reachable database -- Snowflake, Postgres, MySQL, Databricks, DuckDB -- via `sql_url_env_var` (a SQLAlchemy
    URL in an environment variable, e.g. `snowflake://user:pass@account/database/schema?warehouse=W&role=R`). Needs that database's
    SQLAlchemy driver installed (snowflake-sqlalchemy, psycopg2-binary, pymysql, databricks-sqlalchemy, duckdb-engine as appropriate).
    No Dagster resource is needed for this path -- the engine is built directly from the URL at run time.

Incremental: the cursors live in the destination itself (`context_sync_state`), so the sync works from any host or an ephemeral runner.
Idempotent: a crash between loading rows and advancing the cursor replays the batch without duplicating anything, in both backends --
receipts/items/excluded are replaced per receipt_id (DELETE then INSERT/load), and events are deduplicated by `event_id`.

Which events are shipped: `ContextReceiptStore.read_since` returns, per page, the new receipts (+items, excluded) and `events` -- EVERY event
(outcome, evidence, output_attached) with its real `event_id`, `occurred_at` and raw `payload_json` -- and `event_cursor` advances over all of them.
So the events table is shipped straight from the page: no per-receipt re-fetch, and a late evidence/output event on an old receipt is picked up
by the event cursor like any other event (no reconcile window).
"""

import logging
import inspect
import weakref
import contextlib
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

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


# BEGIN receipt-warehouse-ddl (canonical; inlined verbatim, byte-identical, by every component that creates or reads the receipt tables -- drift-tested)
RECEIPT_TABLE_NAMES = ("context_receipts", "context_receipt_items", "context_receipt_excluded", "context_receipt_events", "context_item_scores")
RECEIPT_DIALECTS = ("bigquery", "snowflake", "databricks", "postgres", "mysql", "duckdb", "sqlite")


def receipt_table(dataset: str, name: str, prefix: str = "", dialect: str = "bigquery") -> str:
    """Table reference for a receipt table. `dataset` is the namespace: `project.dataset` (bigquery), `database.schema` (snowflake),
    `catalog.schema` (databricks), `schema` (postgres/duckdb), `database` (mysql); "" for sqlite or the connection default."""
    if name not in RECEIPT_TABLE_NAMES:
        raise ValueError(f"unknown receipt table {name!r}; valid: {RECEIPT_TABLE_NAMES}")
    if dialect not in RECEIPT_DIALECTS:
        raise ValueError(f"unknown dialect {dialect!r}; valid: {RECEIPT_DIALECTS}")
    parts = [p for p in dataset.strip("`").split(".") if p] + [f"{prefix}{name}"]
    if dialect == "bigquery":
        return "`" + ".".join(parts) + "`"          # BigQuery reads `a.b.c` as one path
    if dialect in ("databricks", "mysql"):
        return ".".join(f"`{p}`" for p in parts)
    if dialect in ("postgres", "duckdb", "sqlite"):
        return ".".join(f'"{p}"' for p in parts)
    return ".".join(parts)                          # snowflake: unquoted, case-insensitive


_RECEIPT_TYPES = {  # (string, long string, integer, float, timestamp)
    "bigquery": ("STRING", "STRING", "INT64", "FLOAT64", "TIMESTAMP"),
    "snowflake": ("VARCHAR", "VARCHAR", "BIGINT", "DOUBLE", "TIMESTAMP_TZ"),
    "databricks": ("STRING", "STRING", "BIGINT", "DOUBLE", "TIMESTAMP"),
    "postgres": ("TEXT", "TEXT", "BIGINT", "DOUBLE PRECISION", "TIMESTAMPTZ"),
    "mysql": ("VARCHAR(255)", "LONGTEXT", "BIGINT", "DOUBLE", "DATETIME(6)"),   # UTC by convention
    "duckdb": ("VARCHAR", "VARCHAR", "BIGINT", "DOUBLE", "TIMESTAMPTZ"),
    "sqlite": ("TEXT", "TEXT", "INTEGER", "REAL", "TEXT"),                       # ISO-8601 UTC strings
}


def receipt_table_ddl(dataset: str, prefix: str = "", dialect: str = "bigquery") -> list:
    """CREATE TABLE IF NOT EXISTS statements for the receipt tables (same columns as the SQLite store, per resources/context_receipt_store/SPEC.md).
    Event payloads stay JSON text in `payload_json`; priors and feedback are computed from them (SQL: JSON_VALUE and friends, or in Python)."""
    if dialect not in RECEIPT_DIALECTS:
        raise ValueError(f"unknown dialect {dialect!r}; valid: {RECEIPT_DIALECTS}")
    S, L, I, F, T = _RECEIPT_TYPES[dialect]
    K = "`rank`" if dialect == "mysql" else "rank"        # RANK is reserved in MySQL 8
    t = lambda n: receipt_table(dataset, n, prefix, dialect)  # noqa: E731
    return [
        f"""CREATE TABLE IF NOT EXISTS {t('context_receipts')} (
  receipt_id {S} NOT NULL, created_at {T} NOT NULL, context_name {S} NOT NULL, context_version {S}, policy_version {S},
  caller_id {S}, purpose {S}, query_hash {S}, eligible_count {I}, excluded_count {I}, dagster_asset_key {S},
  dagster_run_id {S}, trace_id {S}, mcp_session_id {S}, mcp_request_id {S}, dagster_partition_key {S})""",
        f"""CREATE TABLE IF NOT EXISTS {t('context_receipt_items')} (
  receipt_id {S} NOT NULL, item_id {S} NOT NULL, source_asset_key {S}, source_version {S}, source_partition {S},
  source_code_version {S}, {K} {I}, score {F}, selection {S})""",
        f"""CREATE TABLE IF NOT EXISTS {t('context_receipt_excluded')} (
  receipt_id {S} NOT NULL, item_id {S} NOT NULL, reason {S} NOT NULL, source_asset_key {S}, source_version {S},
  source_partition {S}, source_code_version {S})""",
        f"""CREATE TABLE IF NOT EXISTS {t('context_receipt_events')} (
  event_id {S} NOT NULL, receipt_id {S} NOT NULL, event_type {S} NOT NULL, occurred_at {T} NOT NULL, payload_json {L} NOT NULL)""",
        f"""CREATE TABLE IF NOT EXISTS {t('context_item_scores')} (
  item_id {S} NOT NULL, retrievals {I} NOT NULL, outcome_weight {F} NOT NULL, outcome_sum {F} NOT NULL, prior {F} NOT NULL,
  updated_at {T} NOT NULL)""",
    ]


# Columns added after the first release: (table, column, kind). A deployed table created from an older DDL lacks them, so
# creators probe each one and run the ALTER only when the probe fails (never a destructive step; existing rows read NULL).
RECEIPT_ADDED_COLUMNS = (("context_receipts", "dagster_partition_key", "string"),)


def receipt_column_upgrades(dataset: str, prefix: str = "", dialect: str = "bigquery") -> list:
    """``[(probe_sql, alter_sql)]`` per late-added column: run ``probe_sql``; if it raises (column missing), run ``alter_sql``."""
    if dialect not in RECEIPT_DIALECTS:
        raise ValueError(f"unknown dialect {dialect!r}; valid: {RECEIPT_DIALECTS}")
    S, L, I, F, T = _RECEIPT_TYPES[dialect]
    out = []
    for table, column, kind in RECEIPT_ADDED_COLUMNS:
        ref = receipt_table(dataset, table, prefix, dialect)
        out.append((f"SELECT {column} FROM {ref} WHERE 1 = 0", f"ALTER TABLE {ref} ADD COLUMN {column} {S if kind == 'string' else L}"))
    return out
# END receipt-warehouse-ddl


STATE_TABLE = "context_sync_state"
_RECEIPT_COLS = ("receipt_id", "created_at", "context_name", "context_version", "policy_version", "caller_id", "purpose", "query_hash",
                 "eligible_count", "excluded_count", "dagster_asset_key", "dagster_run_id", "trace_id", "mcp_session_id", "mcp_request_id",
                 "dagster_partition_key")
_ITEM_COLS = ("receipt_id", "item_id", "source_asset_key", "source_version", "source_partition", "source_code_version", "rank", "score", "selection")
_EXCLUDED_COLS = ("receipt_id", "item_id", "reason", "source_asset_key", "source_version", "source_partition", "source_code_version")
_EVENT_COLS = ("event_id", "receipt_id", "event_type", "occurred_at", "payload_json")
_ID_BATCH = 5000  # ids per DELETE / SELECT ... UNNEST(@ids) statement


def _state_ddl(dataset: str, prefix: str) -> str:
    return (f"CREATE TABLE IF NOT EXISTS `{dataset}.{prefix}{STATE_TABLE}` "
            "(component_name STRING NOT NULL, receipt_cursor INT64 NOT NULL, event_cursor INT64 NOT NULL, updated_at TIMESTAMP NOT NULL)")


# ── transient-failure retry (inlined per component; keep self-contained) ───────────────────────────────────────────

LOAD_JOBS_PER_TABLE_PER_DAY = 1500   # BigQuery quota: load jobs per table per day (https://cloud.google.com/bigquery/quotas#load_jobs)
LOAD_JOBS_WARN_PER_RUN = 200
_TRANSIENT_CLASS_NAMES = {"ServiceUnavailable", "InternalServerError", "TooManyRequests", "BadGateway", "GatewayTimeout", "DeadlineExceeded"}
_TRANSIENT_HTTP_CODES = (429, 500, 502, 503, 504)
_QUOTA_REASONS = {"rateLimitExceeded", "quotaExceeded"}
_BACKOFF_BASE_SECONDS = 1.0
_sleep = time.sleep          # tests replace these two for deterministic, instant backoff
_rng = random.Random()
log = logging.getLogger("context_receipt_sync")


def _class_names(exc: BaseException) -> set:
    return {c.__name__ for c in type(exc).__mro__}


def _is_transient_bq(exc: BaseException) -> bool:
    """Transient BigQuery/API failures, recognised by class name / attribute (no google import): ServiceUnavailable, InternalServerError,
    TooManyRequests, BadGateway, GatewayTimeout, DeadlineExceeded (or an HTTP 429/500/502/503/504 `code`), connection resets/timeouts, and a 403
    whose errors[0]['reason'] is rateLimitExceeded / quotaExceeded. Every other error (bad SQL, 404, a real 403, ...) is not retried."""
    for e in (exc, exc.__cause__):
        if e is None:
            continue
        if isinstance(e, (ConnectionError, TimeoutError)) or _class_names(e) & _TRANSIENT_CLASS_NAMES:
            return True
        code = getattr(e, "code", None)
        if isinstance(code, int) and code in _TRANSIENT_HTTP_CODES:
            return True
        if code == 403 or "Forbidden" in _class_names(e):
            errs = getattr(e, "errors", None) or []
            first = errs[0] if isinstance(errs, (list, tuple)) and errs else None
            if isinstance(first, dict) and first.get("reason") in _QUOTA_REASONS:
                return True
    return False


def _is_missing_column_error(exc: BaseException) -> bool:
    """The probe `SELECT col ... WHERE 1 = 0` fails like this when the column does not exist (BigQuery: 400 BadRequest 'Unrecognized name')."""
    return bool(_class_names(exc) & {"BadRequest", "NotFound", "BinderException", "CatalogException"}) or "unrecognized name" in str(exc).lower()


class _Runtime:
    """The client, the `bigquery` module, the retry knobs and the per-run counters (load jobs submitted, retries taken)."""

    def __init__(self, client: Any, bq: Any, max_attempts: int = 4, max_backoff: float = 30.0):
        self.client, self.bq, self.max_attempts, self.max_backoff = client, bq, max_attempts, float(max_backoff)
        self.load_jobs = 0
        self.retries = 0

    def retry(self, fn):
        """Run ``fn``; on a transient error wait (exponential backoff, FULL jitter, capped) and try again, up to ``max_attempts`` in all.
        The final failure re-raises the ORIGINAL exception, annotated with the attempt count (``.retry_attempts`` and an exception note)."""
        for n in range(self.max_attempts):
            try:
                return fn()
            except Exception as exc:  # noqa: BLE001
                if not _is_transient_bq(exc):
                    raise
                if n + 1 >= self.max_attempts:
                    exc.retry_attempts = n + 1
                    if hasattr(exc, "add_note"):
                        exc.add_note(f"context_receipt_sync: gave up after {n + 1} attempt(s)")
                    raise
                self.retries += 1
                _sleep(_rng.uniform(0.0, min(self.max_backoff, _BACKOFF_BASE_SECONDS * (2 ** n))))


def _query(rt: "_Runtime", sql: str, **params: Any) -> List[Any]:
    """Run one BigQuery statement with named parameters (a list value becomes an ARRAY<STRING>); returns the rows. Transient errors retry
    (every statement here is idempotent: CREATE IF NOT EXISTS, SELECT, DELETE by id)."""
    bq = rt.bq
    qp = []
    for name, value in params.items():
        if isinstance(value, list):
            qp.append(bq.ArrayQueryParameter(name, "STRING", value))
        elif isinstance(value, bool):
            qp.append(bq.ScalarQueryParameter(name, "BOOL", value))
        elif isinstance(value, int):
            qp.append(bq.ScalarQueryParameter(name, "INT64", value))
        else:
            qp.append(bq.ScalarQueryParameter(name, "STRING", value))

    def attempt() -> List[Any]:
        job = rt.client.query(sql, job_config=bq.QueryJobConfig(query_parameters=qp)) if qp else rt.client.query(sql)
        return list(job.result())

    return rt.retry(attempt)


def _chunks(values: List[str], size: int = _ID_BATCH):
    for i in range(0, len(values), size):
        yield values[i:i + size]


def _load(rt: "_Runtime", table: str, rows: List[Dict[str, Any]]) -> int:
    """Append rows with a LOAD job (not streaming inserts: rows written by streaming (insertAll / Storage Write API) sit in a buffer BigQuery will not DELETE for up to ~30 minutes (the ~90-minute figure is for copy operations),
    which would break the replay path). The table already exists with its schema, so ISO-8601 strings load into TIMESTAMP columns.

    A transient error can arrive AFTER BigQuery accepted the job (timeout reading the response), and a blind retry would append the rows twice.
    So every load carries a client-chosen job id that is reused across retries: resubmitting it answers 409 Conflict, and we then wait on
    the job that already exists instead of creating a second one. A job that finished with an error is abandoned and the next attempt gets a fresh id."""
    if not rows:
        return 0
    cur: Dict[str, Any] = {"jid": None, "job": None}

    def attempt() -> None:
        if cur["jid"] is None:
            cur["jid"], cur["job"] = f"ctxsync_{uuid.uuid4().hex}", None
            rt.load_jobs += 1
        try:
            try:
                job = rt.client.load_table_from_json(rows, table.strip("`"), job_id=cur["jid"], job_config=rt.bq.LoadJobConfig(write_disposition="WRITE_APPEND"))
            except Exception as exc:  # noqa: BLE001
                if "Conflict" not in _class_names(exc):
                    raise
                job = rt.client.get_job(cur["jid"], location=getattr(rt.client, "location", None))   # an earlier attempt got through
            cur["job"] = job
            job.result()
        except Exception:
            if getattr(cur["job"], "error_result", None):   # the job itself failed for good: never wait on it again
                cur["jid"] = None
            raise

    rt.retry(attempt)
    return len(rows)


def _read_state(rt: "_Runtime", dataset: str, prefix: str, name: str) -> Dict[str, int]:
    rows = _query(rt, f"SELECT receipt_cursor, event_cursor FROM `{dataset}.{prefix}{STATE_TABLE}` WHERE component_name = @n "
                      "ORDER BY updated_at DESC, receipt_cursor DESC, event_cursor DESC LIMIT 1", n=name)
    return {"receipt_cursor": int(rows[0]["receipt_cursor"]), "event_cursor": int(rows[0]["event_cursor"])} if rows else {"receipt_cursor": 0, "event_cursor": 0}


def _write_state(rt: "_Runtime", dataset: str, prefix: str, name: str, receipt_cursor: int, event_cursor: int) -> None:
    """Insert the new cursor row FIRST, then prune older rows: there is never a moment with no state row (a crash between the two leaves an
    extra old row, which the ORDER BY ... LIMIT 1 read ignores)."""
    now = datetime.now(timezone.utc).isoformat()
    _load(rt, f"`{dataset}.{prefix}{STATE_TABLE}`", [{"component_name": name, "receipt_cursor": int(receipt_cursor), "event_cursor": int(event_cursor), "updated_at": now}])
    _query(rt, f"DELETE FROM `{dataset}.{prefix}{STATE_TABLE}` WHERE component_name = @n AND updated_at < TIMESTAMP(@now)", n=name, now=now)


def _row(src: Any, cols) -> Dict[str, Any]:
    return {c: src.get(c) for c in cols}


def _sync_batch(rt: "_Runtime", dataset: str, prefix: str, batch: Dict[str, Any]) -> Dict[str, Any]:
    """Load one read_since() page. Re-runnable: receipts/items/excluded are replaced per receipt_id (DELETE then LOAD), events are inserted
    only when their event_id is not already in the table."""
    t = lambda n: receipt_table(dataset, n, prefix)  # noqa: E731
    receipts = batch["receipts"]
    receipt_ids = [r["receipt_id"] for r in receipts]

    for chunk in _chunks(receipt_ids):
        for name in ("context_receipts", "context_receipt_items", "context_receipt_excluded"):
            _query(rt, f"DELETE FROM {t(name)} WHERE receipt_id IN UNNEST(@ids)", ids=chunk)
    shipped = {
        "context_receipts": _load(rt, t("context_receipts"), [_row(r, _RECEIPT_COLS) for r in receipts]),
        "context_receipt_items": _load(rt, t("context_receipt_items"), [_row(i, _ITEM_COLS) for r in receipts for i in r.get("items", [])]),
        "context_receipt_excluded": _load(rt, t("context_receipt_excluded"), [_row(e, _EXCLUDED_COLS) for r in receipts for e in r.get("excluded", [])]),
    }

    events = list({e["event_id"]: {c: e[c] for c in _EVENT_COLS} for e in batch.get("events", [])}.values())  # the store's own rows, as-is
    existing = set()
    for chunk in _chunks([e["event_id"] for e in events]):
        existing |= {r["event_id"] for r in _query(rt, f"SELECT event_id FROM {t('context_receipt_events')} WHERE event_id IN UNNEST(@ids)", ids=chunk)}
    new_events = [e for e in events if e["event_id"] not in existing]
    shipped["context_receipt_events"] = _load(rt, t("context_receipt_events"), new_events)
    newest = [r["created_at"] for r in receipts] + [e["occurred_at"] for e in new_events]
    return {"shipped": shipped, "newest": max(newest) if newest else None}


# --- _vendor_client_session: begin (identical in every component that takes a vendor-client resource; drift-tested) ---
_GENERATOR_CLIENTS: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()   # generator -> the client it yielded


@contextlib.contextmanager
def _vendor_client_session(obj):
    """Yield a vendor client (BigQuery-style: .query / .execute_query) from whatever Dagster hands the asset for a resource key. With
    required_resource_keys, dagster-gcp's BigQueryResource (an IAttachDifferentObjectToOpContext) arrives as a bare GENERATOR that yields the
    client; injected as a parameter it is the resource whose .get_client() is a @contextmanager; a plain client is used as is.

    A bare generator is ONE shared object (context.resources hands every caller in the step the same one) and can only be advanced once, so the
    client it yielded is remembered for the later calls and the generator is left to Dagster / the garbage collector: closing it after the
    first use would make the second use in the same step raise StopIteration. Its `with` exit (credential teardown) runs when it is collected."""
    def _is_client(o):
        return hasattr(o, "query") or hasattr(o, "execute_query")

    def _client_of(gen):
        if gen not in _GENERATOR_CLIENTS:
            _GENERATOR_CLIENTS[gen] = next(gen)
        return _GENERATOR_CLIENTS[gen]

    if inspect.isgenerator(obj):
        yield _client_of(obj)
        return
    if hasattr(obj, "get_client"):
        made = obj.get_client()
        if inspect.isgenerator(made):
            try:
                yield next(made)
            finally:
                made.close()        # our own generator: runs its `with` exit / credential teardown
        elif not _is_client(made) and hasattr(made, "__enter__"):
            with made as client:
                yield client
        else:
            yield made
        return
    yield obj
# --- _vendor_client_session: end ---


def sync_receipts(
    store: Any, client: Any, bq: Any, *, dataset: str, table_prefix: str = "", component_name: str = "context_receipt_sync",
    batch_size: int = 1000, max_batches: int = 50, retry_max_attempts: int = 4, retry_max_backoff_seconds: float = 30.0, logger: Any = None,
) -> Dict[str, Any]:
    """Tail `store` into BigQuery until drained or `max_batches`; cursors persist in BigQuery after every batch.
    Transient BigQuery errors retry per statement; ``load_jobs`` in the result counts the load jobs this run submitted."""
    logger = logger or log
    rt = _Runtime(client, bq, retry_max_attempts, retry_max_backoff_seconds)
    if "." not in dataset:
        dataset = f"{client.project}.{dataset}"
    for ddl in receipt_table_ddl(dataset, table_prefix) + [_state_ddl(dataset, table_prefix)]:
        _query(rt, ddl)
    for probe, alter in receipt_column_upgrades(dataset, table_prefix):   # a destination table made by an older release lacks late-added columns
        try:
            _query(rt, probe)
        except Exception as exc:  # noqa: BLE001  (column missing: the probe's SELECT fails)
            if not _is_missing_column_error(exc):   # a transient error that outlived the retries, a crash, a 403...: not evidence the column is missing
                raise
            _query(rt, alter)
    start = _read_state(rt, dataset, table_prefix, component_name)
    rc, ec = start["receipt_cursor"], start["event_cursor"]
    totals = {n: 0 for n in RECEIPT_TABLE_NAMES if n != "context_item_scores"}
    newest: List[str] = []
    batches, drained = 0, False
    while batches < max_batches:
        batch = store.read_since(rc, ec, batch_size)
        if not batch["receipts"] and not batch["events"]:
            drained = True
            break
        res = _sync_batch(rt, dataset, table_prefix, batch)
        for k, v in res["shipped"].items():
            totals[k] += v
        if res["newest"]:
            newest.append(res["newest"])
        rc, ec = int(batch["receipt_cursor"]), int(batch["event_cursor"])
        _write_state(rt, dataset, table_prefix, component_name, rc, ec)  # AFTER the load: crash before this line replays the batch idempotently
        batches += 1
        if len(batch["receipts"]) < batch_size and len(batch["events"]) < batch_size:
            drained = True
            break
    lag = None
    if newest:
        ts = datetime.fromisoformat(max(newest).replace("Z", "+00:00"))
        ts = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        lag = max(0.0, (datetime.now(timezone.utc) - ts).total_seconds())
    if rt.load_jobs > LOAD_JOBS_WARN_PER_RUN:
        logger.warning(f"this run submitted {rt.load_jobs} BigQuery load jobs; the quota is {LOAD_JOBS_PER_TABLE_PER_DAY:,} load jobs per table per day "
                       f"and every batch loads into each table once (plus the state table): raise batch_size, lower max_batches or run less often")
    return {"rows_shipped": totals, "cursors_before": start, "cursors_after": {"receipt_cursor": rc, "event_cursor": ec},
            "batches": batches, "drained": drained, "lag_seconds": lag, "load_jobs": rt.load_jobs, "retries": rt.retries}


# ── Generic SQL backend (SQLAlchemy) -- same five receipt tables + state table, any dialect receipt_table_ddl supports above ──────
# Reuses RECEIPT_TABLE_NAMES / RECEIPT_DIALECTS / receipt_table / receipt_table_ddl / receipt_column_upgrades from the canonical
# block above (every dialect there, not only bigquery). Idempotency mirrors sync_receipts(): DELETE-then-INSERT per receipt_id for
# receipts/items/excluded (a replace, safe to repeat), events deduplicated by event_id (SELECT existing, INSERT only the rest).

_SQL_DRIVER_HINTS = {
    "postgresql": "sqlalchemy psycopg2-binary (or psycopg[binary])", "postgres": "sqlalchemy psycopg2-binary (or psycopg[binary])",
    "mysql": "sqlalchemy pymysql", "mariadb": "sqlalchemy pymysql", "snowflake": "sqlalchemy snowflake-sqlalchemy",
    "databricks": "sqlalchemy databricks-sqlalchemy", "duckdb": "sqlalchemy duckdb-engine", "sqlite": "sqlalchemy",
}
_URL_SCHEME_TO_DIALECT = {
    "postgresql": "postgres", "postgres": "postgres", "mysql": "mysql", "mariadb": "mysql",
    "sqlite": "sqlite", "duckdb": "duckdb", "snowflake": "snowflake", "databricks": "databricks",
}
_STATE_TYPES = {  # (string, bigint, timestamp) per dialect -- same convention as _RECEIPT_TYPES above
    "bigquery": ("STRING", "INT64", "TIMESTAMP"), "snowflake": ("VARCHAR", "BIGINT", "TIMESTAMP_TZ"),
    "databricks": ("STRING", "BIGINT", "TIMESTAMP"), "postgres": ("TEXT", "BIGINT", "TIMESTAMPTZ"),
    "mysql": ("VARCHAR(255)", "BIGINT", "DATETIME(6)"), "duckdb": ("VARCHAR", "BIGINT", "TIMESTAMPTZ"),
    "sqlite": ("TEXT", "INTEGER", "TEXT"),
}


def _infer_sql_dialect(url: str) -> str:
    scheme = url.split(":", 1)[0].split("+", 1)[0].lower()
    dialect = _URL_SCHEME_TO_DIALECT.get(scheme)
    if dialect is None:
        raise ValueError(f"backend: sql could not infer a receipt-table dialect from URL scheme {scheme!r}; set sql_dialect explicitly (one of {RECEIPT_DIALECTS})")
    return dialect


def _create_sql_engine(url: str) -> Any:
    """``sqlalchemy.create_engine`` with an actionable error when the dialect's driver is not installed."""
    scheme = url.split(":", 1)[0].split("+", 1)[0].lower()
    hint = _SQL_DRIVER_HINTS.get(scheme)
    try:
        import sqlalchemy
        return sqlalchemy.create_engine(url)
    except Exception as exc:  # noqa: BLE001  (NoSuchModuleError subclasses Exception, not ImportError)
        missing = isinstance(exc, ImportError) or type(exc).__name__ == "NoSuchModuleError"
        if missing and hint:
            raise ImportError(f"backend: sql with a {scheme!r} URL needs its SQLAlchemy driver, which is not installed: "
                              f"pip install {hint}  (underlying error: {exc})") from exc
        raise


def _is_transient_sql(exc: BaseException) -> bool:
    """Best-effort transient-error detection across SQLAlchemy dialects (driver exceptions vary too much for an exhaustive
    class list): connection-level errors, and common deadlock/serialization/timeout wording from Postgres, MySQL and Snowflake."""
    for e in (exc, getattr(exc, "orig", None)):
        if e is None:
            continue
        if isinstance(e, (ConnectionError, TimeoutError)):
            return True
        names = {c.__name__ for c in type(e).__mro__}
        msg = str(e).lower()
        if "OperationalError" in names and any(s in msg for s in ("timeout", "connection", "deadlock", "lock wait", "could not connect", "server closed", "reset by peer")):
            return True
        if "InterfaceError" in names and "connection" in msg:
            return True
        if any(s in msg for s in ("deadlock", "serialization failure", "could not serialize access", "warehouse is suspended")):
            return True
    return False


def _run_with_retry(fn, *, is_transient, max_attempts: int = 4, max_backoff: float = 30.0, retries: Optional[List[int]] = None):
    for n in range(max_attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            if not is_transient(exc):
                raise
            if n + 1 >= max_attempts:
                exc.retry_attempts = n + 1
                if hasattr(exc, "add_note"):
                    exc.add_note(f"context_receipt_sync: gave up after {n + 1} attempt(s)")
                raise
            if retries is not None:
                retries[0] += 1
            _sleep(_rng.uniform(0.0, min(max_backoff, _BACKOFF_BASE_SECONDS * (2 ** n))))


def _qualify(dataset: str, name: str, prefix: str, dialect: str) -> str:
    """Same quoting convention as ``receipt_table`` above, for a table (the state table) that isn't one of the five receipt tables."""
    parts = [p for p in dataset.strip("`").split(".") if p] + [f"{prefix}{name}"]
    if dialect == "bigquery":
        return "`" + ".".join(parts) + "`"
    if dialect in ("databricks", "mysql"):
        return ".".join(f"`{p}`" for p in parts)
    if dialect in ("postgres", "duckdb", "sqlite"):
        return ".".join(f'"{p}"' for p in parts)
    return ".".join(parts)


def _sql_run(engine: Any, sql: str, **params: Any) -> List[Dict[str, Any]]:
    import sqlalchemy as sa
    stmt = sa.text(sql)
    list_keys = [k for k, v in params.items() if isinstance(v, (list, tuple))]
    if list_keys:
        stmt = stmt.bindparams(*[sa.bindparam(k, expanding=True) for k in list_keys])
    with engine.begin() as conn:
        result = conn.execute(stmt, params)
        return [dict(r._mapping) for r in result] if result.returns_rows else []


def _sql_insert(engine: Any, table: str, cols, rows: List[Dict[str, Any]]) -> int:
    if not rows:
        return 0
    import sqlalchemy as sa
    stmt = sa.text(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(f':{c}' for c in cols)})")
    with engine.begin() as conn:
        conn.execute(stmt, [{c: r.get(c) for c in cols} for r in rows])
    return len(rows)


def _state_ddl_generic(dataset: str, prefix: str, dialect: str) -> str:
    S, I, T = _STATE_TYPES[dialect]
    return (f"CREATE TABLE IF NOT EXISTS {_qualify(dataset, STATE_TABLE, prefix, dialect)} "
            f"(component_name {S} NOT NULL, receipt_cursor {I} NOT NULL, event_cursor {I} NOT NULL, updated_at {T} NOT NULL)")


def _sql_read_state(engine: Any, dataset: str, prefix: str, dialect: str, name: str) -> Dict[str, int]:
    table = _qualify(dataset, STATE_TABLE, prefix, dialect)
    rows = _sql_run(engine, f"SELECT receipt_cursor, event_cursor FROM {table} WHERE component_name = :n "
                            "ORDER BY updated_at DESC, receipt_cursor DESC, event_cursor DESC LIMIT 1", n=name)
    return {"receipt_cursor": int(rows[0]["receipt_cursor"]), "event_cursor": int(rows[0]["event_cursor"])} if rows else {"receipt_cursor": 0, "event_cursor": 0}


def _sql_write_state(engine: Any, dataset: str, prefix: str, dialect: str, name: str, receipt_cursor: int, event_cursor: int) -> None:
    table = _qualify(dataset, STATE_TABLE, prefix, dialect)
    now = datetime.now(timezone.utc).isoformat()
    _sql_insert(engine, table, ["component_name", "receipt_cursor", "event_cursor", "updated_at"],
                [{"component_name": name, "receipt_cursor": int(receipt_cursor), "event_cursor": int(event_cursor), "updated_at": now}])
    _sql_run(engine, f"DELETE FROM {table} WHERE component_name = :n AND updated_at < :now", n=name, now=now)


def _sql_sync_batch(engine: Any, dataset: str, prefix: str, dialect: str, batch: Dict[str, Any]) -> Dict[str, Any]:
    t = lambda n: receipt_table(dataset, n, prefix, dialect)  # noqa: E731
    receipts = batch["receipts"]
    receipt_ids = [r["receipt_id"] for r in receipts]
    for chunk in _chunks(receipt_ids):
        for name in ("context_receipts", "context_receipt_items", "context_receipt_excluded"):
            _sql_run(engine, f"DELETE FROM {t(name)} WHERE receipt_id IN :ids", ids=chunk)
    shipped = {
        "context_receipts": _sql_insert(engine, t("context_receipts"), _RECEIPT_COLS, [_row(r, _RECEIPT_COLS) for r in receipts]),
        "context_receipt_items": _sql_insert(engine, t("context_receipt_items"), _ITEM_COLS, [_row(i, _ITEM_COLS) for r in receipts for i in r.get("items", [])]),
        "context_receipt_excluded": _sql_insert(engine, t("context_receipt_excluded"), _EXCLUDED_COLS, [_row(e, _EXCLUDED_COLS) for r in receipts for e in r.get("excluded", [])]),
    }
    events = list({e["event_id"]: {c: e[c] for c in _EVENT_COLS} for e in batch.get("events", [])}.values())
    existing = set()
    for chunk in _chunks([e["event_id"] for e in events]):
        existing |= {r["event_id"] for r in _sql_run(engine, f"SELECT event_id FROM {t('context_receipt_events')} WHERE event_id IN :ids", ids=chunk)}
    new_events = [e for e in events if e["event_id"] not in existing]
    shipped["context_receipt_events"] = _sql_insert(engine, t("context_receipt_events"), _EVENT_COLS, new_events)
    newest = [r["created_at"] for r in receipts] + [e["occurred_at"] for e in new_events]
    return {"shipped": shipped, "newest": max(newest) if newest else None}


def sync_receipts_sql(
    store: Any, engine: Any, *, dataset: str, dialect: str, table_prefix: str = "", component_name: str = "context_receipt_sql_sync",
    batch_size: int = 1000, max_batches: int = 50, retry_max_attempts: int = 4, retry_max_backoff_seconds: float = 30.0, logger: Any = None,
) -> Dict[str, Any]:
    """Tail `store` into any SQLAlchemy-reachable SQL database until drained or `max_batches` -- the backend: sql counterpart of
    sync_receipts() (BigQuery). Idempotency is the same design: receipts/items/excluded are replaced per receipt_id (DELETE then
    INSERT), events are deduplicated by event_id (SELECT existing, INSERT only the rest); cursors persist in a state table in the
    SAME destination database, so a crash before the cursor update simply re-applies a batch that was always safe to re-apply."""
    logger = logger or log
    retries = [0]

    def _retry(fn):
        return _run_with_retry(fn, is_transient=_is_transient_sql, max_attempts=retry_max_attempts, max_backoff=retry_max_backoff_seconds, retries=retries)

    for ddl in receipt_table_ddl(dataset, table_prefix, dialect) + [_state_ddl_generic(dataset, table_prefix, dialect)]:
        _retry(lambda ddl=ddl: _sql_run(engine, ddl))
    for probe, alter in receipt_column_upgrades(dataset, table_prefix, dialect):
        try:
            _retry(lambda probe=probe: _sql_run(engine, probe))
        except Exception as exc:  # noqa: BLE001  (column missing: the probe's SELECT fails)
            if not _is_missing_column_error(exc):
                raise
            _retry(lambda alter=alter: _sql_run(engine, alter))
    start = _retry(lambda: _sql_read_state(engine, dataset, table_prefix, dialect, component_name))
    rc, ec = start["receipt_cursor"], start["event_cursor"]
    totals = {n: 0 for n in RECEIPT_TABLE_NAMES if n != "context_item_scores"}
    newest: List[str] = []
    batches, drained = 0, False
    while batches < max_batches:
        batch = store.read_since(rc, ec, batch_size)
        if not batch["receipts"] and not batch["events"]:
            drained = True
            break
        res = _retry(lambda batch=batch: _sql_sync_batch(engine, dataset, table_prefix, dialect, batch))
        for k, v in res["shipped"].items():
            totals[k] += v
        if res["newest"]:
            newest.append(res["newest"])
        rc, ec = int(batch["receipt_cursor"]), int(batch["event_cursor"])
        _retry(lambda rc=rc, ec=ec: _sql_write_state(engine, dataset, table_prefix, dialect, component_name, rc, ec))
        batches += 1
        if len(batch["receipts"]) < batch_size and len(batch["events"]) < batch_size:
            drained = True
            break
    lag = None
    if newest:
        ts = datetime.fromisoformat(max(newest).replace("Z", "+00:00"))
        ts = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        lag = max(0.0, (datetime.now(timezone.utc) - ts).total_seconds())
    return {"rows_shipped": totals, "cursors_before": start, "cursors_after": {"receipt_cursor": rc, "event_cursor": ec},
            "batches": batches, "drained": drained, "lag_seconds": lag, "load_jobs": 0, "retries": retries[0]}


class ContextReceiptSyncComponent(dg.Component, dg.Model, dg.Resolvable):
    """Ship context receipts (retrievals, items, exclusions, outcome/evidence/output events) from a ContextReceiptStore into a warehouse --
    BigQuery (backend: bigquery) or any SQLAlchemy-reachable SQL database (backend: sql; Snowflake, Postgres, MySQL, Databricks, DuckDB).
    Incremental with cursors stored in the destination; safe to re-run after a crash."""

    asset_name: str = Field(default="context_receipt_sync", description="Dagster asset name")
    store_resource_key: str = Field(
        description="Resource key of the registered ContextReceiptStoreComponent resource (an object with read_since, returning receipts and all events).",
    )
    backend: str = Field(
        default="bigquery",
        description="Destination for the sync: 'bigquery' (a dagster_gcp BigQueryResource, named by bigquery_resource_key) or "
                     "'sql' (any SQLAlchemy-reachable database -- Snowflake, Postgres, MySQL, Databricks, DuckDB -- named by "
                     "sql_url_env_var; no Dagster resource needed, the engine is built from the URL at run time).",
    )
    bigquery_resource_key: Optional[str] = Field(
        default=None,
        description="backend: bigquery (required) -- resource key of a dagster_gcp BigQueryResource (entered through its get_client(); also accepts the generator Dagster injects for required_resource_keys, or a bare client).",
    )
    sql_url_env_var: Optional[str] = Field(
        default=None,
        description="backend: sql (required) -- env var holding a SQLAlchemy URL, e.g. 'snowflake://user:pass@account/database/schema?warehouse=W&role=R', "
                     "'postgresql://...', 'mysql+pymysql://...', 'databricks://...', 'duckdb:///file.duckdb'. Needs that database's SQLAlchemy driver "
                     "installed (snowflake-sqlalchemy, psycopg2-binary, pymysql, databricks-sqlalchemy, duckdb-engine as appropriate).",
                     json_schema_extra={"ui:widget": "env_var"},
    )
    sql_dialect: Optional[str] = Field(
        default=None,
        description=f"backend: sql -- one of {RECEIPT_DIALECTS} (excluding bigquery); used for table quoting and column types. "
                     "Inferred from the sql_url_env_var URL scheme when omitted.",
    )
    dataset: str = Field(
        description="Destination dataset/schema namespace: `project.dataset` for bigquery (or just `dataset` to use the BigQuery client's "
                     "default project); `database.schema` (snowflake), `catalog.schema` (databricks), `schema` (postgres/duckdb), `database` "
                     "(mysql) for backend: sql. The five receipt tables and `context_sync_state` live here.",
    )
    table_prefix: str = Field(default="", description="Optional prefix for every table name in the dataset (e.g. 'prod_').")
    sync_name: str = Field(
        default="default",
        description="Name of this sync in `context_sync_state`; use different names if several stores ship into one dataset's state table (they should use different table_prefix values).",
    )
    batch_size: int = Field(default=1000, description="Receipts / events read from the store per batch.")
    max_batches: int = Field(default=50, description="Maximum batches per run; the next run continues from the stored cursor.")
    retry_max_attempts: int = Field(default=4, description="Tries per BigQuery statement/load job on transient errors (ServiceUnavailable, InternalServerError, TooManyRequests, BadGateway, DeadlineExceeded, 403 rateLimitExceeded/quotaExceeded), with exponential backoff and full jitter. 1 disables retrying. The final failure raises the original error.")
    retry_max_backoff_seconds: float = Field(default=30.0, description="Upper bound on any single wait between retries.")
    reconcile_recent_receipts: int = Field(
        default=0,
        description="Deprecated, ignored (kept so existing configs still load). Late evidence/output events are now shipped by the event cursor, so no reconcile window is needed.",
    )
    group_name: Optional[str] = Field(default="context", description="Asset group")
    description: Optional[str] = Field(default=None, description="Asset description")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team:name or emails)")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default: ['bigquery'])")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags added to the asset")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).")
    cron_schedule: Optional[str] = Field(default=None, description="Optional cron expression; when set, a schedule runs this sync (e.g. '*/10 * * * *').")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Context Receipt Big Query Sync', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.batch_size < 1 or self.max_batches < 1:
            raise ValueError("batch_size and max_batches must be >= 1")
        if isinstance(self.retry_max_attempts, bool) or not 1 <= self.retry_max_attempts <= 20:
            raise ValueError("retry_max_attempts must be an integer between 1 and 20")
        if not 0 < self.retry_max_backoff_seconds <= 3600:
            raise ValueError("retry_max_backoff_seconds must be > 0 and <= 3600")
        if self.retry_policy_backoff.lower() not in ("fixed", "linear", "exponential"):
            raise ValueError("retry_policy_backoff must be 'fixed', 'linear' or 'exponential'")
        if self.reconcile_recent_receipts:
            import warnings
            warnings.warn("reconcile_recent_receipts is deprecated and ignored: late events are shipped by the event cursor", DeprecationWarning, stacklevel=2)
        if self.backend not in ("bigquery", "sql"):
            raise ValueError(f"backend must be 'bigquery' or 'sql', got {self.backend!r}")
        if self.backend == "bigquery":
            if not self.bigquery_resource_key:
                raise ValueError("backend: bigquery requires bigquery_resource_key")
        else:
            if not self.sql_url_env_var:
                raise ValueError("backend: sql requires sql_url_env_var")
            if self.sql_dialect is not None and self.sql_dialect not in RECEIPT_DIALECTS:
                raise ValueError(f"sql_dialect must be one of {RECEIPT_DIALECTS}, got {self.sql_dialect!r}")
        comp = self
        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        default_kind = "bigquery" if self.backend == "bigquery" else (self.sql_dialect or "sql")
        tags = {**(self.asset_tags or {}), **{f"dagster/kind/{k}": "" for k in (self.kinds or [default_kind])}}
        tags.setdefault("insights/metrics", "receipts_sync")  # opt-in for insights_custom_metrics_sync `presets: auto`
        freshness = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron) if self.freshness_max_lag_minutes is not None else None
        retry = None
        if self.retry_policy_max_retries is not None:
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else dg.Backoff[_backoff_name.upper()]
            retry = dg.RetryPolicy(max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                                   backoff=_backoff)
        kwargs: Dict[str, Any] = {}
        if freshness is not None:
            kwargs["freshness_policy"] = freshness
        if retry is not None:
            kwargs["retry_policy"] = retry

        def _sync_body(context: dg.AssetExecutionContext):
            store = getattr(context.resources, comp.store_resource_key)
            if comp.backend == "bigquery":
                from google.cloud import bigquery as bq
                with _vendor_client_session(getattr(context.resources, comp.bigquery_resource_key)) as client:
                    result = sync_receipts(
                        store, client, bq, dataset=comp.dataset, table_prefix=comp.table_prefix, component_name=comp.sync_name,
                        batch_size=comp.batch_size, max_batches=comp.max_batches,
                        retry_max_attempts=comp.retry_max_attempts, retry_max_backoff_seconds=comp.retry_max_backoff_seconds, logger=context.log,
                    )
            else:
                import os
                url = os.environ.get(comp.sql_url_env_var)
                if not url:
                    raise ValueError(f"environment variable {comp.sql_url_env_var} (sql_url_env_var) is not set")
                dialect = comp.sql_dialect or _infer_sql_dialect(url)
                engine = _create_sql_engine(url)
                result = sync_receipts_sql(
                    store, engine, dataset=comp.dataset, dialect=dialect, table_prefix=comp.table_prefix, component_name=comp.sync_name,
                    batch_size=comp.batch_size, max_batches=comp.max_batches,
                    retry_max_attempts=comp.retry_max_attempts, retry_max_backoff_seconds=comp.retry_max_backoff_seconds, logger=context.log,
                )
            md: Dict[str, Any] = {f"rows_{k}": dg.MetadataValue.int(v) for k, v in result["rows_shipped"].items()}
            md.update({
                "dagster/row_count": dg.MetadataValue.int(sum(result["rows_shipped"].values())),
                "receipt_cursor_before": dg.MetadataValue.int(result["cursors_before"]["receipt_cursor"]),
                "event_cursor_before": dg.MetadataValue.int(result["cursors_before"]["event_cursor"]),
                "receipt_cursor_after": dg.MetadataValue.int(result["cursors_after"]["receipt_cursor"]),
                "event_cursor_after": dg.MetadataValue.int(result["cursors_after"]["event_cursor"]),
                "batches": dg.MetadataValue.int(result["batches"]),
                "drained": dg.MetadataValue.bool(result["drained"]),
                "load_jobs": dg.MetadataValue.int(result["load_jobs"]),
                "retries": dg.MetadataValue.int(result["retries"]),
            })
            if result["lag_seconds"] is not None:
                md["lag_seconds"] = dg.MetadataValue.float(result["lag_seconds"])
            if not result["drained"]:
                context.log.warning("max_batches reached before the store was drained; the next run continues from the stored cursors")
            return dg.MaterializeResult(metadata=md)

        required_resource_keys = {self.store_resource_key}
        if self.backend == "bigquery":
            required_resource_keys.add(self.bigquery_resource_key)

        @dg.asset(
            key=asset_key, group_name=self.group_name, description=self.description or "Context receipts synced from the receipt store into a warehouse.",
            owners=self.owners or None, tags=tags, deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=required_resource_keys, **kwargs,
        )
        def _sync(context: dg.AssetExecutionContext):
            try:
                return _sync_body(context)
            except Exception as exc:
                _fo_emit(context, exc, counter=_FO_COUNTER, asset_keys=[asset_key], failed_step="sync_receipts")
                raise

        schedules = []
        if self.cron_schedule:
            schedules.append(dg.ScheduleDefinition(name=f"{self.asset_name}_schedule", cron_schedule=self.cron_schedule, target=dg.AssetSelection.assets(asset_key)))
        return dg.Definitions(assets=[_sync], schedules=schedules)


# BEGIN failure-observation contract (inlined per component; keep copies identical -- see tests/test_failure_observation_contract.py)
# Open-source Dagster never emits ASSET_FAILED_TO_MATERIALIZE when an asset step fails, so a failed asset is visible only as a failed
# RUN. This contract logs an AssetObservation per asset the failing step was producing (metadata: failure_status, failure_reason,
# error_class, error_message [redacted, <=500 chars], will_retry, failed_step, run_id, plus the component's numeric `<prefix>_failures`)
# BEFORE the original exception is re-raised untouched. Emission can never mask the failure: it has its own try/except.
import re as _fo_re

_FO_REASONS = ("FAILED_TO_MATERIALIZE", "POLICY_VIOLATION", "BUDGET_EXCEEDED", "APPROVAL_REJECTED", "UPSTREAM_ERROR", "UNKNOWN")
_FO_URL_CRED = _fo_re.compile(r"([A-Za-z][A-Za-z0-9+.\-]*://)[^/\s:@]+:[^/\s@]+@")
_FO_AUTH = _fo_re.compile(r"(?i)(authorization[\"']?\s*[:=]\s*[\"']?)(?:(bearer|basic|token)\s+)?[^\s\"',;]+")
_FO_BEARER = _fo_re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{8,}")
_FO_KV = _fo_re.compile(
    r"(?i)\b([\w.\-]*(?:password|passwd|pwd|secret|token|api[_\-]?key|apikey|access[_\-]?key|private[_\-]?key|credential|auth[_\-]?key)[\w.\-]*"
    r"[\"']?\s*[:=]\s*[\"']?)[^\s\"',;&]+")
_FO_TOKENS = _fo_re.compile(
    r"\b(?:sk-[A-Za-z0-9_\-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|xox[abprs]-[A-Za-z0-9\-]{10,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_\-]{30,}"
    r"|eyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]*)")
_FO_BLOB = _fo_re.compile(r"[A-Za-z0-9+/_=\-]{40,}")


def _fo_blob(m) -> str:
    s = m.group(0)
    # a long unbroken run with a digit and a letter, and not mostly path separators, is a key / base64 / hash, not prose or a path
    if any(c.isdigit() for c in s) and any(c.isalpha() for c in s) and s.count("/") / len(s) < 0.05:
        return "[REDACTED]"
    return s


def _fo_redact(text: Any, limit: int = 500) -> str:
    """Strip credentials from an error message, THEN truncate (so a secret cut in half can never survive)."""
    s = str(text)[:5000]
    s = _FO_URL_CRED.sub(r"\1[REDACTED]@", s)
    s = _FO_AUTH.sub(lambda m: m.group(1) + ((m.group(2) + " ") if m.group(2) else "") + "[REDACTED]", s)
    s = _FO_BEARER.sub(lambda m: m.group(1) + " [REDACTED]", s)
    s = _FO_KV.sub(lambda m: m.group(1) + "[REDACTED]", s)
    s = _FO_TOKENS.sub("[REDACTED]", s)
    s = _FO_BLOB.sub(_fo_blob, s)
    return s[:limit]


def _fo_reason(exc: BaseException) -> str:
    """Map an exception to a Dagster-AssetMaterializationFailureReason-style name."""
    try:
        import dagster as dg
        if isinstance(exc, dg.Failure):
            for k, v in (exc.metadata or {}).items():
                if k == "failure_reason" and str(getattr(v, "value", v)) in _FO_REASONS:
                    return str(getattr(v, "value", v))
        names = {c.__name__ for c in type(exc).__mro__}
        if "ApprovalRejected" in names:
            return "APPROVAL_REJECTED"
        if "PolicyViolation" in names:
            return "BUDGET_EXCEEDED" if _fo_re.match(r"\s*\[policy:(budget|breaker)\]", str(exc)) else "POLICY_VIOLATION"
        if "BudgetExceeded" in names:
            return "BUDGET_EXCEEDED"
        if "UpstreamError" in names:
            return "UPSTREAM_ERROR"
        return "FAILED_TO_MATERIALIZE"
    except Exception:
        return "UNKNOWN"


def _fo_will_retry(context: Any, exc: BaseException) -> Optional[str]:
    """'true'/'false' when the run's retry policy makes it knowable (op RetryPolicy, else run-retry tags), else None."""
    try:
        import dagster as dg
        if isinstance(exc, dg.Failure) and exc.allow_retries is False:
            return "false"
        oc = getattr(context, "op_execution_context", context)
        pol = oc.op_def.retry_policy
        if pol is not None:
            return "true" if oc.retry_number < pol.max_retries else "false"
        tags = oc.run.tags or {}
        if tags.get("dagster/max_retries") is not None:
            return "true" if int(tags.get("dagster/retry_number", 0)) < int(tags["dagster/max_retries"]) else "false"
    except Exception:
        pass
    return None


def _fo_partitions(context: Any) -> list:
    try:
        if context.has_partition_key:
            return [context.partition_key]
        if context.has_partition_key_range:
            ks = list(context.partition_keys)
            return ks if 0 < len(ks) <= 100 else [None]
    except Exception:
        pass
    return [None]


def _fo_emit(context: Any, exc: BaseException, *, counter: Dict[str, Any], asset_keys: Any, failed_step: Any = None,
             reason: Optional[str] = None, skip: Any = ()) -> None:
    """Log the failure AssetObservation(s). NEVER raises: a problem here is a warning, the caller re-raises the original.
    `asset_keys`: list or callable; `failed_step`: str, {"step": id} or callable; `skip`: asset keys already materialized
    (the marker "*" = all of them)."""
    try:
        import dagster as dg
        if isinstance(exc, dg.RetryRequested):
            return  # a requested retry is not a failure
        if "*" in skip:
            return
        keys = [k for k in (asset_keys() if callable(asset_keys) else asset_keys) if k not in skip]
        failed_step = failed_step() if callable(failed_step) else (failed_step.get("step") if isinstance(failed_step, dict) else failed_step)
        msg = getattr(exc, "description", None) if isinstance(exc, dg.Failure) else None
        md: Dict[str, Any] = {
            "failure_status": dg.MetadataValue.text("failed"),
            "failure_reason": dg.MetadataValue.text(reason or _fo_reason(exc)),
            "error_class": dg.MetadataValue.text(type(exc).__name__),
            "error_message": dg.MetadataValue.text(_fo_redact(msg or str(exc) or type(exc).__name__)),
        }
        wr = _fo_will_retry(context, exc)
        if wr is not None:
            md["will_retry"] = dg.MetadataValue.text(wr)
        if failed_step:
            md["failed_step"] = dg.MetadataValue.text(str(failed_step))
        try:
            md["run_id"] = dg.MetadataValue.text(str(context.run.run_id))
        except Exception:
            pass
        md.update(counter)
        parts = _fo_partitions(context)
        for key in keys:
            for p in parts:
                try:
                    context.log_event(dg.AssetObservation(asset_key=key, partition=p, metadata=md))
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"failure observation for {key} could not be logged: {e!r}")
    except Exception as e:  # noqa: BLE001
        try:
            context.log.warning(f"failure observation could not be emitted: {e!r}")
        except Exception:
            pass


def _fo_gen(context: Any, gen: Any, *, counter: Dict[str, Any], asset_keys: Any, output_key: Any = None, failed_step: Any = None):
    """Pass a generator asset body's events through; on an exception log the failure observation for every asset that had not
    been yielded yet, then re-raise the ORIGINAL exception (bare `raise`). `output_key(name)` maps a yielded Output's name to its
    asset key (default: any Output/MaterializeResult marks every key done); `failed_step` is a dict {"step": id} or a callable."""
    done: set = set()
    try:
        for ev in gen:
            name = getattr(ev, "output_name", None)
            if name is not None or type(ev).__name__ == "MaterializeResult":
                k = getattr(ev, "asset_key", None) or (output_key(name) if output_key else None)
                done.add(k if k is not None else "*")
            yield ev
    except Exception as exc:
        _fo_emit(context, exc, counter=counter, asset_keys=asset_keys, failed_step=failed_step, skip=done)
        raise
# END failure-observation contract

# Insights counter for this component (a numeric MetadataValue, so Insights can chart failures).
_FO_COUNTER = {"receipts_sync_failures": dg.MetadataValue.int(1)}


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat