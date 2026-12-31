"""SQLite-backed context retrieval receipts and Dagster resource component."""


import atexit
import functools
import hashlib
import hmac
import inspect
import json
import logging
import math
import os
import queue
import random
import sqlite3
import sys
import threading
import time
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, field, fields
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, Optional

import dagster as dg
from pydantic import Field

logger = logging.getLogger(__name__)

# Conventional fallback env var name for pseudonymize_callers' salt, read when pseudonym_salt_env_var
# is left unset -- lets an operator set ONE env var once across every context_receipt_store instance
# in a project instead of wiring a dedicated *_env_var field per component instance. Still a real,
# per-deployment secret (never a baked-in default value) -- just a conventional name to reach for.
_DEFAULT_PSEUDONYM_SALT_ENV_VAR = "CONTEXT_RECEIPTS_PSEUDONYMIZATION_SALT"

_ITEM_FIELDS = {
    "item_id",
    "source_asset_key",
    "source_version",
    "rank",
    "score",
    "selection",
    "source_partition",
    "source_code_version",
}
SELECTIONS = ("ranked", "explore")
# Outcome signals -> default value in [-1, 1]. Unknown signals need an explicit value.
OUTCOME_SIGNALS = {
    "thumbs_up": 1.0,
    "thumbs_down": -1.0,
    "accepted": 0.5,
    "edited": -0.3,
    "escalated": -0.7,
    "reopened": -0.7,
    "closed_won": 1.0,
    "closed_lost": -0.5,
    "reformulated": -0.2,  # implicit: the same session re-asked shortly after (see derive_implicit_outcomes)
}
# How much a receipt's outcome is credited/blamed on an item, by strongest evidence
# that the item was actually used. Retrieved-only is weak: it was merely in the window.
EVIDENCE_WEIGHTS = {"retrieved": 0.5, "cited": 1.0, "verified": 1.5, "counterfactual_tested": 2.0}
SPEC_VERSION = "1"  # receipt-spec.v1.json
_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


# BEGIN shared chromadb import
def _ready_chromadb() -> None:
    """Call before `import chromadb`. Dagster+ puts its own older opentelemetry packages first on the path, and the part of
    opentelemetry that sends chromadb's own traces can't be imported with those. chromadb only uses that part when it's told
    where to send traces, so here it gets a stand-in for it, and Dagster+'s packages stay as they are."""
    import sys
    import types
    try:
        import chromadb  # noqa: F401
        return
    except (ImportError, TypeError) as exc:  # TypeError: the same message formats, loaded twice
        if "opentelemetry" not in str(exc) or not any("otel-auto-instrumentation" in p for p in sys.path):
            raise
    for name in [n for n in sys.modules if n.split(".")[0] == "chromadb"]:
        del sys.modules[name]
    part = "opentelemetry.exporter.otlp.proto.grpc"
    stand_in = types.ModuleType(part + ".trace_exporter")
    stand_in.OTLPSpanExporter = type("OTLPSpanExporter", (), {})
    package = types.ModuleType(part)
    package.__path__ = []
    package.trace_exporter = stand_in
    before = {n: sys.modules.get(n) for n in (part, part + ".trace_exporter")}
    sys.modules.update({part: package, part + ".trace_exporter": stand_in})
    try:
        import chromadb  # noqa: F401
    finally:
        for name, module in before.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
# END shared chromadb import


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


class DuplicateReceiptError(ValueError):
    """Raised when a caller-assigned receipt_id already exists (safe to treat as success on retry)."""


def new_receipt_id() -> str:
    """Time-sortable ULID, generated client-side so the hot path needs no DB round trip."""
    value = (int(time.time() * 1000) << 80) | int.from_bytes(os.urandom(10), "big")
    chars = []
    for _ in range(26):
        chars.append(_CROCKFORD[value & 31])
        value >>= 5
    return "".join(reversed(chars))


def rerank(
    candidates: Iterable[Mapping[str, Any]],
    scores: Mapping[str, Mapping[str, Any]],
    *,
    top_k: int | None = None,
    prior_weight: float = 0.2,
    explore_fraction: float = 0.1,
    rng: random.Random | None = None,
) -> list[dict[str, Any]]:
    """Reorder retrieval candidates by learned item priors, with reserved exploration.

    ``candidates`` are ``{"item_id", "score", ...}``; ``scores`` is the result of
    ``ContextReceiptStore.get_item_scores``. With probability ``explore_fraction`` one
    candidate from outside the top ``top_k`` replaces the last slot and is marked
    ``selection="explore"``; record that on the receipt so analysis can discount it.
    Without exploration, top-ranked items get all the credit (rich-get-richer).
    """
    rng = rng or random
    if not 0 <= explore_fraction <= 1:
        raise ValueError("explore_fraction must be between 0 and 1")
    adjusted = []
    for candidate in candidates:
        prior = (scores.get(candidate["item_id"]) or {}).get("prior") or 0.0
        adjusted.append({**candidate, "adjusted_score": float(candidate.get("score") or 0.0) + prior_weight * prior, "selection": "ranked"})
    adjusted.sort(key=lambda c: -c["adjusted_score"])
    if top_k is None or top_k >= len(adjusted):
        return adjusted
    chosen, rest = adjusted[:top_k], adjusted[top_k:]
    if top_k > 0 and rest and rng.random() < explore_fraction:
        pick = dict(rng.choice(rest))
        pick["selection"] = "explore"
        chosen[-1] = pick
    return chosen
# Suggested exclusion reasons; any non-empty string is accepted.
EXCLUSION_REASONS = ("pii", "stale", "out_of_scope", "over_budget", "policy")
_EXCLUDED_FIELDS = {"item_id", "reason", "source_asset_key", "source_version", "source_partition", "source_code_version"}
_EVIDENCE_LEVELS = {"cited", "verified", "counterfactual_tested"}


CONTEXT_POLICY_METADATA_KEY = "context/policy"
SENSITIVITY_LEVELS = ("public", "internal", "confidential", "restricted")


def _as_datetime(value: Any) -> datetime | None:
    """Parse a datetime/ISO string; a bare date ("2026-10-31") means "through the end of that day"."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    text = str(value)
    if len(text) == 10:
        return datetime.fromisoformat(text).replace(tzinfo=timezone.utc) + timedelta(days=1)
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class CallerContext:
    """Who is asking, as the gateway knows it (from auth, never from the model's own claims)."""

    clearance: str = "internal"
    access_tags: tuple[str, ...] = ()
    scope_value: str | None = None  # e.g. the account id this caller may see
    allow_pii: bool = False
    now: datetime | None = None

    def __post_init__(self) -> None:
        if self.clearance not in SENSITIVITY_LEVELS:
            raise ValueError(f"clearance must be one of {SENSITIVITY_LEVELS}, got {self.clearance!r}")


@dataclass(frozen=True)
class ContextPolicy:
    """Policy declared on a context asset (see ``context_asset``) and enforced at the gateway.

    ``scope`` names the chunk-metadata field that identifies a tenant (e.g. "account_id"); callers only see
    chunks whose value equals their ``scope_value`` (fail closed when they have none). ``access_tags`` means
    the caller must hold at least one. ``sensitivity`` is the asset's level versus the caller's clearance;
    chunk-level ``sensitivity_field == "pii"`` (set by the pipeline's sensitivity op) additionally needs
    ``allow_pii``. Freshness comes from ``valid_until_field`` (a bare date is valid through that day) and
    ``max_age_hours`` against ``updated_field``. ``token_budget`` caps what one retrieval may return.
    ``retention_days`` is DECLARED metadata only: nothing purges receipts or chunks on it yet.
    """

    scope: str | None = None
    sensitivity: str = "internal"
    max_age_hours: float | None = None
    token_budget: int | None = None
    retention_days: int | None = None
    access_tags: tuple[str, ...] = ()
    chars_per_token: float = 4.0
    sensitivity_field: str = "sensitivity"
    valid_until_field: str = "valid_until"
    updated_field: str = "updated_at"

    def __post_init__(self) -> None:
        if self.sensitivity not in SENSITIVITY_LEVELS:
            raise ValueError(f"sensitivity must be one of {SENSITIVITY_LEVELS}, got {self.sensitivity!r}")
        for name in ("max_age_hours", "token_budget", "retention_days"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, (int, float)) or isinstance(value, bool) or value <= 0):
                raise ValueError(f"{name} must be a positive number or None")
        if self.chars_per_token <= 0:
            raise ValueError("chars_per_token must be positive")
        object.__setattr__(self, "access_tags", tuple(self.access_tags))

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["access_tags"] = list(self.access_tags)
        return out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ContextPolicy":
        unknown = set(data) - {f.name for f in fields(cls)}
        if unknown:
            raise ValueError(f"unknown context policy field(s): {', '.join(sorted(unknown))}")
        return cls(**{k: (tuple(v) if k == "access_tags" else v) for k, v in data.items()})

    def evaluate(self, metadata: Mapping[str, Any], caller: CallerContext) -> str | None:
        """Why this chunk must be withheld from ``caller`` (a receipt exclusion reason), or None to serve it.

        Order: out_of_scope, policy (access tags / clearance), pii, stale."""
        if self.scope is not None:
            if caller.scope_value is None or str(metadata.get(self.scope)) != str(caller.scope_value):
                return "out_of_scope"
        if self.access_tags and not (set(self.access_tags) & set(caller.access_tags)):
            return "policy"
        if SENSITIVITY_LEVELS.index(self.sensitivity) > SENSITIVITY_LEVELS.index(caller.clearance):
            return "policy"
        if metadata.get(self.sensitivity_field) == "pii" and not caller.allow_pii:
            return "pii"
        now = caller.now or datetime.now(timezone.utc)
        expires = _as_datetime(metadata.get(self.valid_until_field))
        if expires is not None and now >= expires:
            return "stale"
        updated = _as_datetime(metadata.get(self.updated_field))
        if self.max_age_hours is not None and updated is not None and now - updated > timedelta(hours=self.max_age_hours):
            return "stale"
        return None

    def apply(
        self, candidates: Iterable[Mapping[str, Any]], caller: CallerContext
    ) -> tuple[list[Mapping[str, Any]], list[dict[str, Any]]]:
        """Split ranked candidates into (kept, excluded) ready for ``record_retrieval``.

        Each candidate has ``item_id``, optional ``metadata`` (the chunk's index metadata), optional ``text``
        or ``tokens`` (for the budget) and optional ``source_asset_key`` / ``source_version`` /
        ``source_partition``. Candidates are considered in the order given (rank order); the budget is greedy:
        one that does not fit is excluded as ``over_budget`` and later, smaller ones may still fit."""
        kept: list[Mapping[str, Any]] = []
        excluded: list[dict[str, Any]] = []
        used = 0
        for candidate in candidates:
            reason = self.evaluate(candidate.get("metadata") or {}, caller)
            if reason is None and self.token_budget is not None:
                tokens = candidate.get("tokens")
                if tokens is None:
                    tokens = math.ceil(len(candidate.get("text") or "") / self.chars_per_token)
                if used + tokens > self.token_budget:
                    reason = "over_budget"
                else:
                    used += tokens
            if reason is None:
                kept.append(candidate)
            else:
                excluded.append({"item_id": candidate["item_id"], "reason": reason,
                                 **{k: candidate[k] for k in ("source_asset_key", "source_version", "source_partition", "source_code_version")
                                    if candidate.get(k) is not None}})
        return kept, excluded


def _validate_bundle(df: Any, id_column: str, text_column: str) -> None:
    for column in (id_column, text_column):
        if column not in df.columns:
            raise dg.Failure(description=f"context asset must return a DataFrame with column {column!r}; got {list(df.columns)}")
    ids = df[id_column]
    if ids.isna().any() or (ids.astype(str).str.strip() == "").any():
        raise dg.Failure(description=f"context asset: {id_column!r} has null/empty values")
    if ids.duplicated().any():
        dupes = ids[ids.duplicated()].astype(str).head(5).tolist()
        raise dg.Failure(description=f"context asset: {id_column!r} must be unique; duplicates include {dupes}")
    texts = df[text_column]
    if texts.isna().any() or (texts.astype(str).str.strip() == "").any():
        raise dg.Failure(description=f"context asset: {text_column!r} has null/empty values")


def _bundle_version(df: Any, id_column: str, text_column: str) -> str:
    """Content-derived version: changes only when a chunk id or its text changes."""
    h = hashlib.sha256()
    pairs = sorted(
        (str(i), hashlib.sha256(str(t).encode()).hexdigest()) for i, t in zip(df[id_column], df[text_column])
    )
    for chunk_id, digest in pairs:
        h.update(f"{chunk_id}:{digest}\n".encode())
    return h.hexdigest()[:32]


def _finalize_bundle(result: Any, id_column: str, text_column: str, emit_data_version: bool) -> Any:
    value, metadata, data_version = result, {}, None
    if isinstance(result, dg.Output):
        value, metadata, data_version = result.value, dict(result.metadata or {}), result.data_version
    if not hasattr(value, "columns"):  # not a DataFrame: nothing to validate or version
        return result
    _validate_bundle(value, id_column, text_column)
    version = _bundle_version(value, id_column, text_column)
    metadata.update({"context_version": dg.MetadataValue.text(version), "chunks": dg.MetadataValue.int(len(value))})
    if data_version is None and emit_data_version:
        data_version = dg.DataVersion(version)
    return dg.Output(value=value, metadata=metadata, data_version=data_version)


def context_asset(
    *,
    scope: str | None = None,
    sensitivity: str = "internal",
    max_age_hours: float | None = None,
    token_budget: int | None = None,
    retention_days: int | None = None,
    access_tags: Sequence[str] = (),
    id_column: str = "chunk_id",
    text_column: str = "chunk_text",
    emit_data_version: bool = True,
    code_version: str | None = None,
    **policy_extras: Any,
):
    """Declare an asset as governed context: a policy contract plus an output contract.

    Apply AFTER ``@dg.asset``. It (1) records the policy on the asset as ``context/policy`` metadata and
    ``context/*`` tags so a gateway can discover context assets and their rules with ``context_policies``;
    (2) validates what the asset returns (a DataFrame with unique non-empty ``id_column`` and non-empty
    ``text_column``, else the materialization fails); and (3) emits a content-derived data version, because
    Dagster's default changes every run when the asset or its inputs carry no explicit versions, which would make
    every recorded receipt look stale after a no-op rebuild. Set ``code_version`` (or ``@dg.asset(code_version=...)``)
    to name the recipe: Dagster then marks the asset stale when it changes, and a gateway that stamps it as
    ``source_code_version`` can compare outcomes across recipe versions (``outcomes_by_code_version``).

        @context_asset(scope="account_id", sensitivity="confidential", token_budget=4000, max_age_hours=24)
        @dg.asset(partitions_def=daily)
        def account_context(): ...   # returns a DataFrame with chunk_id, chunk_text, account_id, ...

    The gateway then enforces the same declaration: ``context_policies(defs)["account_context"].apply(...)``.
    """
    policy = ContextPolicy(
        scope=scope, sensitivity=sensitivity, max_age_hours=max_age_hours, token_budget=token_budget,
        retention_days=retention_days, access_tags=tuple(access_tags), **policy_extras,
    )

    def decorator(target: Any) -> Any:
        tags = {"context/sensitivity": policy.sensitivity}
        if policy.scope:
            tags["context/scope"] = policy.scope
        return _rebuild_asset(
            target, "@context_asset",
            metadata={CONTEXT_POLICY_METADATA_KEY: dg.MetadataValue.json(policy.to_dict())},
            tags=tags, add_kind="context", code_version=code_version,
            wrap=lambda raw_fn: _wrap_bundle(raw_fn, id_column, text_column, emit_data_version),
        )

    return decorator


def _wrap_bundle(raw_fn: Any, id_column: str, text_column: str, emit_data_version: bool) -> Any:
    @functools.wraps(raw_fn)
    def compute(*args: Any, **kwargs: Any) -> Any:
        return _finalize_bundle(raw_fn(*args, **kwargs), id_column, text_column, emit_data_version)

    return compute


def _rebuild_asset(
    target: Any,
    decorator_name: str,
    *,
    metadata: dict[str, Any],
    tags: dict[str, str],
    add_kind: str | None = None,
    code_version: str | None = None,
    wrap: Any = None,
) -> Any:
    """Re-declare a single ``@dg.asset`` with extra metadata/tags (and optionally a wrapped compute), keeping
    its group, owners, partitions, inputs, deps, automation, retry and backfill settings."""
    if not isinstance(target, dg.AssetsDefinition):
        raise TypeError(f"{decorator_name} must be applied after @dg.asset (it decorates an AssetsDefinition)")
    if len(target.keys) != 1:
        raise ValueError(f"{decorator_name} supports single-asset definitions only")
    key = next(iter(target.keys))
    spec = target.get_asset_spec(key)
    raw_fn = getattr(getattr(target.node_def, "compute_fn", None), "decorated_fn", None)
    if raw_fn is None:
        raise RuntimeError(f"{decorator_name} could not read the compute function from the AssetsDefinition")
    # Real function inputs vs lineage-only deps: only parameters of the compute function can be ``ins``.
    params = set(inspect.signature(raw_fn).parameters)
    ins = {name: dg.AssetIn(key=dep) for name, dep in target.keys_by_input_name.items() if name in params}
    bound = {i.key for i in ins.values()}
    deps = {d.asset_key for d in (spec.deps or [])} | {k for n, k in target.keys_by_input_name.items() if n not in params}
    kinds = set(spec.kinds or ())
    if add_kind and len(kinds) < 3:
        kinds.add(add_kind)
    return dg.asset(
        key=key,
        description=spec.description,
        group_name=spec.group_name,
        owners=list(spec.owners) if spec.owners else None,
        tags={**(spec.tags or {}), **tags},
        metadata={**(spec.metadata or {}), **metadata},
        code_version=code_version or spec.code_version,
        partitions_def=target.partitions_def,
        automation_condition=spec.automation_condition,
        kinds=kinds,
        check_specs=list(target.check_specs) if getattr(target, "check_specs", None) else None,
        ins=ins or None,
        deps=sorted((d for d in deps if d not in bound), key=lambda k: k.to_user_string()) or None,
        retry_policy=getattr(target.node_def, "retry_policy", None),
        backfill_policy=getattr(target, "backfill_policy", None),
    )(wrap(raw_fn) if wrap else raw_fn)


CONTEXT_CONSUMER_METADATA_KEY = "context/consumer"


@dataclass(frozen=True)
class ContextViolation:
    """A consumer asset that sits downstream of context it is not cleared for."""

    consumer: str
    context_asset: str
    reason: str


def context_consumer(
    *, clearance: str = "internal", access_tags: Sequence[str] = (), allow_pii: bool = False
):
    """Declare who an asset is cleared to consume: the clearance and access tags its audience holds.

    Apply after ``@dg.asset``. ``check_context_consumption(defs)`` then fails if the asset has any ancestor
    context asset whose policy (sensitivity above this clearance, or required access tags this consumer
    lacks) it is not cleared for, so a summary built from confidential tickets cannot be wired into an
    asset meant for a wider audience. It looks through intermediate assets, treating them as carrying the
    context's policy forward.
    """
    if clearance not in SENSITIVITY_LEVELS:
        raise ValueError(f"clearance must be one of {SENSITIVITY_LEVELS}, got {clearance!r}")
    declaration = {"clearance": clearance, "access_tags": list(access_tags), "allow_pii": bool(allow_pii)}

    def decorator(target: Any) -> Any:
        return _rebuild_asset(
            target, "@context_consumer",
            metadata={CONTEXT_CONSUMER_METADATA_KEY: dg.MetadataValue.json(declaration)},
            tags={"context/consumer-clearance": clearance},
        )

    return decorator


def validate_context_consumption(source: Any) -> list[ContextViolation]:
    """Every declared consumer's ancestors checked against its clearance; empty list means compliant.

    Scope: asset sensitivity versus clearance, and required access tags. Per-tenant ``scope`` and chunk-level
    PII are enforced at retrieval by the gateway and cannot be judged from the graph."""
    graph = source.resolve_asset_graph() if hasattr(source, "resolve_asset_graph") else source
    violations: list[ContextViolation] = []
    for key in graph.get_all_asset_keys():
        raw = (graph.get(key).metadata or {}).get(CONTEXT_CONSUMER_METADATA_KEY)
        if raw is None:
            continue
        consumer = getattr(raw, "value", raw)
        for ancestor in sorted(graph.get_ancestor_asset_keys(key), key=lambda k: k.to_user_string()):
            policy_raw = (graph.get(ancestor).metadata or {}).get(CONTEXT_POLICY_METADATA_KEY)
            if policy_raw is None:
                continue
            policy = ContextPolicy.from_dict(getattr(policy_raw, "value", policy_raw))
            if SENSITIVITY_LEVELS.index(policy.sensitivity) > SENSITIVITY_LEVELS.index(consumer["clearance"]):
                violations.append(ContextViolation(
                    key.to_user_string(), ancestor.to_user_string(),
                    f"{ancestor.to_user_string()} is {policy.sensitivity}; consumer clearance is {consumer['clearance']}"))
            elif policy.access_tags and not set(policy.access_tags) & set(consumer["access_tags"]):
                violations.append(ContextViolation(
                    key.to_user_string(), ancestor.to_user_string(),
                    f"{ancestor.to_user_string()} requires one of {list(policy.access_tags)}; consumer holds {consumer['access_tags']}"))
    return violations


class ContextPolicyViolation(Exception):
    """Raised by ``check_context_consumption`` with every violation listed."""


def check_context_consumption(source: Any) -> None:
    """Fail loudly (at load time, before any run) if a consumer is wired to context it is not cleared for.

    Call it where definitions are assembled, e.g. ``check_context_consumption(defs)`` at the bottom of
    ``definitions.py``, or in a test."""
    violations = validate_context_consumption(source)
    if violations:
        raise ContextPolicyViolation(
            "context consumption not allowed:\n" + "\n".join(f"  {v.consumer}: {v.reason}" for v in violations))


def context_policies(source: Any) -> dict[str, ContextPolicy]:
    """Read every declared context policy: ``{asset_key: ContextPolicy}`` from ``Definitions`` or an asset graph.

    This is how a gateway discovers which assets are governed context and what rules apply, from the
    same declaration (``@context_asset`` or the pipeline component's ``context_policy``)."""
    graph = source.resolve_asset_graph() if hasattr(source, "resolve_asset_graph") else source
    policies: dict[str, ContextPolicy] = {}
    for key in graph.get_all_asset_keys():
        raw = (graph.get(key).metadata or {}).get(CONTEXT_POLICY_METADATA_KEY)
        if raw is None:
            continue
        policies[key.to_user_string()] = ContextPolicy.from_dict(getattr(raw, "value", raw))
    return policies


def _fold_outcome_event(payload: Mapping[str, Any], rid: str, et: str, outcomes: dict, pending: dict) -> None:
    """Shared one-event step behind every fold that tracks per-``outcome_ref`` effective values (``outcomes``) and
    the ones still awaiting approval (``pending``), both ``{receipt_id: {key: value}}``. A pending outcome (recorded
    via ``record_outcome(..., pending=True)``) sits in ``pending`` until an ``outcome_approval`` event for the same
    ``outcome_ref`` moves it into ``outcomes``; an ``outcome_retraction`` event removes it from both, from either
    state. Anonymous outcomes (no ``outcome_ref``) can never be pending/retracted -- they always land in ``outcomes``,
    unchanged from before this existed."""
    if et == "outcome":
        ref = payload.get("outcome_ref")
        key = ref or f"anon-{len(outcomes.get(rid, {})) + len(pending.get(rid, {}))}"
        if ref and payload.get("pending"):
            pending.setdefault(rid, {})[key] = payload["value"]
            outcomes.get(rid, {}).pop(key, None)
        else:
            outcomes.setdefault(rid, {})[key] = payload["value"]
            pending.get(rid, {}).pop(key, None)
    elif et == "outcome_approval":
        ref = payload.get("outcome_ref")
        if ref and ref in pending.get(rid, {}):
            outcomes.setdefault(rid, {})[ref] = pending[rid].pop(ref)
    elif et == "outcome_retraction":
        ref = payload.get("outcome_ref")
        if ref:
            outcomes.get(rid, {}).pop(ref, None)
            pending.get(rid, {}).pop(ref, None)


def _fold_item_scores(items: Any, events: Any) -> dict[str, list[float]]:
    """Pure aggregation behind ``refresh_item_scores``: item -> [retrievals, weight, weighted_sum] (shared by every storage backend)."""
    outcomes: dict[str, dict[str, float]] = {}
    pending: dict[str, dict[str, float]] = {}
    evidence: dict[str, list[tuple[float, set[str] | None]]] = {}
    for row in events:
        payload = json.loads(row["payload_json"])
        et = row["event_type"]
        if et in ("outcome", "outcome_approval", "outcome_retraction"):
            _fold_outcome_event(payload, row["receipt_id"], et, outcomes, pending)
        elif et == "evidence":
            ids = payload["details"].get("item_ids")
            evidence.setdefault(row["receipt_id"], []).append(
                (EVIDENCE_WEIGHTS[payload["level"]], set(ids) if isinstance(ids, list) else None)
            )
    stats: dict[str, list[float]] = {}  # item -> [retrievals, weight, weighted_sum]
    for row in items:
        entry = stats.setdefault(row["item_id"], [0, 0.0, 0.0])
        entry[0] += 1
        values = outcomes.get(row["receipt_id"])
        if not values:
            continue
        weight = max(
            [EVIDENCE_WEIGHTS["retrieved"]]
            + [w for w, ids in evidence.get(row["receipt_id"], []) if ids is None or row["item_id"] in ids]
        )
        entry[1] += weight
        entry[2] += weight * (sum(values.values()) / len(values))
    return stats


def _fold_item_feedback(item_rows: Any, excl_rows: Any, events: Any) -> dict[str, dict[str, Any]]:
    """Pure aggregation behind ``item_feedback`` (rows are mappings: sqlite3.Row or dict); shared by every storage backend."""
    outcomes: dict[str, dict[str, float]] = {}
    pending: dict[str, dict[str, float]] = {}
    evidence: dict[str, list[set[str] | None]] = {}
    for ev in events:
        payload = json.loads(ev["payload_json"])
        et = ev["event_type"]
        if et in ("outcome", "outcome_approval", "outcome_retraction"):
            _fold_outcome_event(payload, ev["receipt_id"], et, outcomes, pending)
        elif payload.get("level") in ("cited", "verified", "counterfactual_tested"):
            scoped = (payload.get("details") or {}).get("item_ids")
            evidence.setdefault(ev["receipt_id"], []).append(set(scoped) if isinstance(scoped, list) else None)
    out: dict[str, dict[str, Any]] = {}
    
    def entry_for(item_id: str) -> dict[str, Any]:
        return out.setdefault(item_id, {"retrievals": 0, "rated": 0, "_sum": 0.0, "cited": 0, "excluded": {}, "last_retrieved_at": None})
    
    for row in item_rows:
        entry = entry_for(row["item_id"])
        entry["retrievals"] += 1
        if entry["last_retrieved_at"] is None or row["created_at"] > entry["last_retrieved_at"]:
            entry["last_retrieved_at"] = row["created_at"]
        values = outcomes.get(row["receipt_id"])
        if values:
            entry["rated"] += 1
            entry["_sum"] += sum(values.values()) / len(values)
        if any(scope is None or row["item_id"] in scope for scope in evidence.get(row["receipt_id"], [])):
            entry["cited"] += 1
    for row in excl_rows:
        entry = entry_for(row["item_id"])
        entry["excluded"][row["reason"]] = entry["excluded"].get(row["reason"], 0) + 1
    for entry in out.values():
        total = entry.pop("_sum")
        entry["mean_outcome"] = round(total / entry["rated"], 4) if entry["rated"] else None
    return out


def _fold_recent_outcomes(item_rows: Any, events: Any, limit: int) -> list[dict[str, Any]]:
    """Pure aggregation behind ``recent_outcomes`` (shared by every storage backend). ``item_rows`` are
    THIS asset's own (receipt_id, item_id, source_partition, created_at) rows; ``events`` are outcome and
    outcome_retraction events for those same receipts, already newest-first; a retracted rating is left out. Returns individual rating rows -- never
    folded into a mean the way ``asset_usage_since``/``item_feedback`` do -- schema_version 1:
    ``{receipt_id, occurred_at, signal, value, outcome_ref, source_partition, item_ids}``. Never query
    text or chunk text: neither ``context_receipt_events`` nor ``context_receipt_items`` stores either."""
    items_by_receipt: dict[str, list[str]] = {}
    partition_by_receipt: dict[str, Any] = {}
    for row in item_rows:
        items_by_receipt.setdefault(row["receipt_id"], []).append(row["item_id"])
        partition_by_receipt[row["receipt_id"]] = row["source_partition"]
    out: list[dict[str, Any]] = []
    gone: set[tuple[Any, Any]] = set()
    for ev in events:
        if len(out) >= limit:
            break
        payload = json.loads(ev["payload_json"])
        rid = ev["receipt_id"]
        who = (rid, payload.get("outcome_ref"))
        if "signal" not in payload:  # a retraction: what this rater said before it doesn't count any more
            gone.add(who)
            continue
        if who in gone:
            continue
        out.append({
            "receipt_id": rid,
            "occurred_at": ev["occurred_at"],
            "signal": payload.get("signal"),
            "value": payload.get("value"),
            "outcome_ref": payload.get("outcome_ref"),
            "source_partition": partition_by_receipt.get(rid),
            "item_ids": sorted(set(items_by_receipt.get(rid, []))),
        })
    return out


def _fold_asset_usage(rows: Any, events: Any, ids: Any) -> dict[str, Any]:
    """Pure aggregation behind ``asset_usage_since`` (shared by every storage backend)."""
    outcomes: dict[str, dict[str, float]] = {}
    pending: dict[str, dict[str, float]] = {}
    with_output: set[str] = set()
    verified: set[str] = set()
    claims: dict[str, tuple[int, int]] = {}  # receipt -> (claims_total, claims_ungrounded), latest report wins
    for ev in events:
        payload = json.loads(ev["payload_json"])
        et = ev["event_type"]
        if et in ("outcome", "outcome_approval", "outcome_retraction"):
            _fold_outcome_event(payload, ev["receipt_id"], et, outcomes, pending)
        elif et == "output_attached":
            with_output.add(ev["receipt_id"])
        elif et == "evidence":
            if payload["level"] in ("verified", "counterfactual_tested"):
                verified.add(ev["receipt_id"])
            details = payload.get("details") or {}
            if isinstance(details.get("claims_total"), int) and isinstance(details.get("claims_ungrounded"), int):
                claims[ev["receipt_id"]] = (details["claims_total"], details["claims_ungrounded"])
    return {
        "claims_total": sum(t for t, _ in claims.values()),
        "claims_ungrounded": sum(u for _, u in claims.values()),
        "receipts": len(ids),
        "items": [(r["source_partition"], r["source_version"]) for r in rows],
        "outcome_means": [sum(v.values()) / len(v) for v in outcomes.values() if v],
        "with_output": len(with_output),
        "verified_outputs": len(with_output & verified),
    }


def _fold_code_version_outcomes(rows: Any, events: Any) -> tuple[dict[str, int], dict[str, list[float]]]:
    """The single fold behind ``outcomes_by_code_version`` and ``outcome_samples_by_code_version`` (every backend).

    Returns ``(receipts_per_cv, samples_per_cv)``. A receipt's effective outcome is the mean of its outcome events, where a
    later event with the same ``outcome_ref`` supersedes an earlier one; receipts with no outcome contribute to the count
    only. Samples are ordered by receipt id so the result is deterministic.
    """
    per_receipt: dict[str, dict[str, float]] = {}
    pending: dict[str, dict[str, float]] = {}
    for ev in events:
        payload = json.loads(ev["payload_json"])
        _fold_outcome_event(payload, ev["receipt_id"], ev["event_type"], per_receipt, pending)
    receipts: dict[str, int] = {}
    pairs: dict[str, list[tuple[str, float]]] = {}
    for row in sorted(rows, key=lambda r: (r["cv"], r["receipt_id"])):
        receipts[row["cv"]] = receipts.get(row["cv"], 0) + 1
        pairs.setdefault(row["cv"], [])
        values = per_receipt.get(row["receipt_id"])
        if values:
            pairs[row["cv"]].append((row["receipt_id"], sum(values.values()) / len(values)))
    return receipts, {cv: [float(v) for _, v in sorted(p)] for cv, p in sorted(pairs.items())}


def _fold_outcomes_by_code_version(rows: Any, events: Any) -> dict[str, dict[str, Any]]:
    """Pure aggregation behind ``outcomes_by_code_version`` (derived from the same fold as the samples, so they cannot disagree)."""
    receipts, samples = _fold_code_version_outcomes(rows, events)
    return {
        cv: {"receipts": receipts[cv], "outcomes": len(samples[cv]),
             "mean_outcome": round(sum(samples[cv]) / len(samples[cv]), 4) if samples[cv] else None}
        for cv in sorted(receipts)
    }


def _fold_outcome_samples_by_code_version(rows: Any, events: Any) -> dict[str, list[float]]:
    """Pure fold behind ``outcome_samples_by_code_version``: per code version, one effective outcome per answered receipt."""
    return _fold_code_version_outcomes(rows, events)[1]


def fold_maintenance_report(
    feedback: Mapping[str, Mapping[str, Any]],
    *,
    receipts_in_window: int | None = None,
    known_item_ids: Iterable[str] | None = None,
    min_retrievals: int = 5,
    min_outcomes: int = 3,
    bad_below: float = -0.3,
    dead_after_receipts: int = 50,
    good_above: float = 0.3,
    top_n: int = 10,
    min_exclusions: int = 5,
) -> dict[str, Any]:
    """Pure fold behind ``maintenance_report`` (shared by every storage backend): turn ``item_feedback`` output into a to-do list.

    - ``rewrite_candidates``: chunks retrieved >= ``min_retrievals`` times and rated >= ``min_outcomes`` times whose mean
      outcome is <= ``bad_below``; worst first. Each entry carries retrievals / rated / mean_outcome / cited / excluded.
    - ``dead_weight``: ids in ``known_item_ids`` that were never retrieved. Absence is only evidence when enough traffic
      was seen, so it is judged only when ``receipts_in_window >= dead_after_receipts``; otherwise ``None`` and the reason
      is in ``dead_weight_reason``. (Chunks only ever *excluded* count as never retrieved.)
    - ``top_performers``: the mirror image of rewrite candidates (mean >= ``good_above``), best first, at most ``top_n``.
    - ``noisy_exclusions``: chunks the gateway withheld >= ``min_exclusions`` times (all reasons summed; the reasons are listed).
    """
    def entry(item_id: str, e: Mapping[str, Any]) -> dict[str, Any]:
        return {"item_id": item_id, "retrievals": e["retrievals"], "rated": e["rated"], "mean_outcome": e["mean_outcome"],
                "cited": e["cited"], "excluded": dict(e["excluded"])}

    judged = [(i, e) for i, e in feedback.items()
              if e["retrievals"] >= min_retrievals and e["rated"] >= min_outcomes and e["mean_outcome"] is not None]
    rewrite = sorted((entry(i, e) for i, e in judged if e["mean_outcome"] <= bad_below),
                     key=lambda r: (r["mean_outcome"], -r["retrievals"], r["item_id"]))
    top = sorted((entry(i, e) for i, e in judged if e["mean_outcome"] >= good_above),
                 key=lambda r: (-r["mean_outcome"], -r["retrievals"], r["item_id"]))[:top_n]
    noisy = sorted(({**entry(i, e), "excluded_total": sum(e["excluded"].values())} for i, e in feedback.items()
                    if sum(e["excluded"].values()) >= min_exclusions),
                   key=lambda r: (-r["excluded_total"], r["item_id"]))
    dead: list[str] | None = None
    reason: str | None = None
    if known_item_ids is None:
        reason = "known_item_ids not provided"
    elif receipts_in_window is None or receipts_in_window < dead_after_receipts:
        reason = f"only {receipts_in_window or 0} receipt(s) in the window; need >= {dead_after_receipts} before absence means anything"
    else:
        dead = sorted({str(k) for k in known_item_ids if feedback.get(str(k), {}).get("retrievals", 0) == 0})
    return {
        "rewrite_candidates": rewrite,
        "dead_weight": dead,
        "dead_weight_reason": reason,
        "top_performers": top,
        "noisy_exclusions": noisy,
        "summary": {"items_seen": len(feedback), "receipts_in_window": receipts_in_window,
                    "rewrite_candidates": len(rewrite), "dead_weight": None if dead is None else len(dead),
                    "top_performers": len(top), "noisy_exclusions": len(noisy)},
    }


class _Approx:  # noqa: N801  (tiny stand-in so selftest needs no test library; equality within 1e-6)
    def __init__(self, value: float):
        self.value = value

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, (int, float)) and abs(other - self.value) < 1e-6

    def __repr__(self) -> str:
        return f"~{self.value}"


def _receipt_limit(assets: Iterable[str], limits: Mapping[str, float], default_days: float | None) -> float | None:
    """Retention in days for one receipt: the shortest of its assets' limits; an asset with no declared retention uses
    ``default_days`` (the asset's own policy always wins); a receipt that touched no asset uses ``default_days``."""
    values = [limits[a] if a in limits else default_days for a in assets] or [default_days]
    values = [v for v in values if v]
    return min(values) if values else None


class ContextReceiptStore:
    """Append-only retrieval receipts with source lookups for impact analysis.

    The store intentionally records identifiers, versions, and hashes rather
    than query text, retrieved content, or model output. Use a shared database
    service instead of SQLite when receipts must be written across hosts.
    """

    def __init__(self, database_path: str):
        if not database_path:
            raise ValueError("database_path must be a non-empty path")
        if database_path == ":memory:":
            raise ValueError("database_path must be persistent; ':memory:' is not supported")
        self.database_path = os.path.expanduser(database_path)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.database_path, timeout=30)
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA busy_timeout = 30000")
            self._enable_wal(conn)
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS context_receipts (
                    receipt_id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    context_name TEXT NOT NULL,
                    context_version TEXT,
                    policy_version TEXT,
                    caller_id TEXT,
                    purpose TEXT,
                    query_hash TEXT,
                    eligible_count INTEGER,
                    excluded_count INTEGER,
                    dagster_asset_key TEXT,
                    dagster_run_id TEXT,
                    trace_id TEXT,
                    mcp_session_id TEXT,
                    mcp_request_id TEXT,
                    dagster_partition_key TEXT
                );
                CREATE TABLE IF NOT EXISTS context_receipt_items (
                    receipt_id TEXT NOT NULL REFERENCES context_receipts(receipt_id),
                    item_id TEXT NOT NULL,
                    source_asset_key TEXT,
                    source_version TEXT,
                    source_partition TEXT,
                    source_code_version TEXT,
                    rank INTEGER,
                    score REAL,
                    selection TEXT NOT NULL DEFAULT 'ranked',
                    PRIMARY KEY (receipt_id, item_id, rank)
                );
                CREATE TABLE IF NOT EXISTS context_item_scores (
                    item_id TEXT PRIMARY KEY,
                    retrievals INTEGER NOT NULL,
                    outcome_weight REAL NOT NULL,
                    outcome_sum REAL NOT NULL,
                    prior REAL NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS context_receipt_excluded (
                    receipt_id TEXT NOT NULL REFERENCES context_receipts(receipt_id),
                    item_id TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    source_asset_key TEXT,
                    source_version TEXT,
                    source_partition TEXT,
                    source_code_version TEXT,
                    PRIMARY KEY (receipt_id, item_id)
                );
                CREATE INDEX IF NOT EXISTS idx_context_receipt_excluded_item
                    ON context_receipt_excluded(item_id);
                CREATE INDEX IF NOT EXISTS idx_context_receipt_items_item
                    ON context_receipt_items(item_id);
                CREATE INDEX IF NOT EXISTS idx_context_receipt_items_asset
                    ON context_receipt_items(source_asset_key);
                CREATE TABLE IF NOT EXISTS context_receipt_events (
                    event_id TEXT PRIMARY KEY,
                    receipt_id TEXT NOT NULL REFERENCES context_receipts(receipt_id),
                    event_type TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_context_receipt_events_receipt
                    ON context_receipt_events(receipt_id, occurred_at);
                """
            )
            # databases created before a column existed
            for table, column, ddl in (
                ("context_receipts", "trace_id", "TEXT"),
                ("context_receipts", "mcp_session_id", "TEXT"),
                ("context_receipts", "mcp_request_id", "TEXT"),
                ("context_receipts", "dagster_partition_key", "TEXT"),
                ("context_receipt_items", "selection", "TEXT NOT NULL DEFAULT 'ranked'"),
                ("context_receipt_items", "source_partition", "TEXT"),
                ("context_receipt_excluded", "source_partition", "TEXT"),
                ("context_receipt_items", "source_code_version", "TEXT"),
                ("context_receipt_excluded", "source_code_version", "TEXT"),
            ):
                if column not in {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _enable_wal(conn: sqlite3.Connection) -> None:
        # Switching journal mode ignores busy_timeout, so concurrent first
        # opens fail with "database is locked". Skip when already WAL and
        # retry otherwise.
        deadline = time.monotonic() + 30
        while True:
            if conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal":
                return
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                return
            except sqlite3.OperationalError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

    @staticmethod
    def _timestamp() -> str:
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _normalize_item(item: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(item, Mapping):
            raise TypeError("each retrieved item must be a mapping")
        unknown = set(item) - _ITEM_FIELDS
        if unknown:
            raise ValueError(f"unsupported retrieved item field(s): {', '.join(sorted(unknown))}")
        item_id = item.get("item_id")
        if not isinstance(item_id, str) or not item_id.strip():
            raise ValueError("each retrieved item requires a non-empty item_id")
        rank = item.get("rank")
        if rank is not None and (
            not isinstance(rank, int) or isinstance(rank, bool) or rank < 0
        ):
            raise ValueError("item rank must be a non-negative integer")
        for field_name in ("source_asset_key", "source_version", "source_partition", "source_code_version"):
            value = item.get(field_name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f"item {field_name} must be a string or None")
        selection = item.get("selection", "ranked")
        if selection not in SELECTIONS:
            raise ValueError(f"item selection must be one of: {', '.join(SELECTIONS)}")
        score = item.get("score")
        if score is not None:
            if not isinstance(score, (int, float)) or isinstance(score, bool) or not math.isfinite(score):
                raise ValueError("item score must be a finite number")
            score = float(score)
        return {
            "item_id": item_id,
            "source_asset_key": item.get("source_asset_key"),
            "source_version": item.get("source_version"),
            "source_partition": item.get("source_partition"),
            "source_code_version": item.get("source_code_version"),
            "rank": rank,
            "score": score,
            "selection": selection,
        }

    @staticmethod
    def _normalize_excluded(item: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(item, Mapping):
            raise TypeError("each excluded item must be a mapping")
        unknown = set(item) - _EXCLUDED_FIELDS
        if unknown:
            raise ValueError(f"unsupported excluded item field(s): {', '.join(sorted(unknown))}")
        for field_name in ("item_id", "reason"):
            value = item.get(field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"each excluded item requires a non-empty {field_name}")
        for field_name in ("source_asset_key", "source_version", "source_partition", "source_code_version"):
            value = item.get(field_name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f"excluded {field_name} must be a string or None")
        return {
            "item_id": item["item_id"],
            "reason": item["reason"],
            "source_asset_key": item.get("source_asset_key"),
            "source_version": item.get("source_version"),
            "source_partition": item.get("source_partition"),
            "source_code_version": item.get("source_code_version"),
        }

    # -- privacy: keyed pseudonyms for caller / session ids ----------------------------------------------------
    _pseudo_salt: Any = None

    def enable_pseudonymization(self, salt: "str | bytes | Any") -> None:
        """Store ``caller_id`` and ``mcp_session_id`` as ``h:`` + HMAC-SHA256(salt, id)[:32] instead of the raw id.

        ``salt`` is a non-empty str/bytes or a zero-argument callable returning one (read on every write, so an env var that
        is unset when the code location loads only fails when a receipt is actually written). Deterministic, so one caller or
        session still groups (``derive_implicit_outcomes``); changing the salt breaks that continuity. Applied inside
        ``_prepare_retrieval`` so no backend can bypass it. Existing rows are not rewritten."""
        if not callable(salt) and not salt:
            raise ValueError("pseudonymization needs a non-empty salt")
        self._pseudo_salt = salt

    @property
    def pseudonymizing(self) -> bool:
        return self._pseudo_salt is not None

    def _pseudonym(self, value: Any) -> Any:
        if value is None or self._pseudo_salt is None:
            return value
        salt = self._pseudo_salt() if callable(self._pseudo_salt) else self._pseudo_salt
        if not salt:
            raise ValueError("pseudonymize_callers is on but the pseudonym salt is empty or unset; refusing to write a raw caller id")
        key = salt if isinstance(salt, bytes) else str(salt).encode()
        return "h:" + hmac.new(key, str(value).encode(), hashlib.sha256).hexdigest()[:32]

    def _prepare_retrieval(
        self, context_name: Any, items: Any, excluded: Any, eligible_count: Any, excluded_count: Any, receipt_id: Any,
        caller_id: Any = None, mcp_session_id: Any = None,
    ) -> "tuple[str, list[dict[str, Any]], list[dict[str, Any]], int | None, Any, Any]":
        """Validate and normalize a retrieval; shared by every storage backend. Returns (receipt_id, items, excluded,
        excluded_count, caller_id, mcp_session_id); the two ids come back pseudonymized when that is enabled."""
        if not isinstance(context_name, str) or not context_name.strip():
            raise ValueError("context_name must be a non-empty string")
        for field_name, value in (
            ("eligible_count", eligible_count),
            ("excluded_count", excluded_count),
        ):
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value < 0
            ):
                raise ValueError(f"{field_name} must be a non-negative integer")
        normalized_items = [self._normalize_item(item) for item in items]
        seen_ids: set[str] = set()
        for position, item in enumerate(normalized_items):
            if item["item_id"] in seen_ids:
                raise ValueError(f"duplicate item_id in receipt: {item['item_id']}")
            seen_ids.add(item["item_id"])
            if item["rank"] is None:
                item["rank"] = position
        normalized_excluded = [self._normalize_excluded(item) for item in excluded]
        excluded_ids = [item["item_id"] for item in normalized_excluded]
        if len(set(excluded_ids)) != len(excluded_ids):
            raise ValueError("duplicate item_id in excluded items")
        overlap = seen_ids & set(excluded_ids)
        if overlap:
            raise ValueError(
                f"item(s) cannot be both retrieved and excluded: {', '.join(sorted(overlap))}"
            )
        if excluded_count is None and normalized_excluded:
            excluded_count = len(normalized_excluded)
        elif excluded_count is not None and excluded_count < len(normalized_excluded):
            raise ValueError("excluded_count is smaller than the excluded items listed")
        if receipt_id is None:
            receipt_id = new_receipt_id()
        elif not isinstance(receipt_id, str) or not receipt_id.strip():
            raise ValueError("receipt_id must be a non-empty string")
        return receipt_id, normalized_items, normalized_excluded, excluded_count, self._pseudonym(caller_id), self._pseudonym(mcp_session_id)

    def record_retrieval(
        self,
        *,
        context_name: str,
        items: Iterable[Mapping[str, Any]],
        excluded: Iterable[Mapping[str, Any]] = (),
        context_version: str | None = None,
        policy_version: str | None = None,
        caller_id: str | None = None,
        purpose: str | None = None,
        query_hash: str | None = None,
        eligible_count: int | None = None,
        excluded_count: int | None = None,
        dagster_asset_key: str | None = None,
        dagster_run_id: str | None = None,
        receipt_id: str | None = None,
        trace_id: str | None = None,
        mcp_session_id: str | None = None,
        mcp_request_id: str | None = None,
        dagster_partition_key: str | None = None,
    ) -> str:
        """Persist a retrieval fact and return its portable receipt ID.

        ``dagster_partition_key`` is the partition of the *producing* asset's run (the rag/agentic asset that answered; a
        multi-dimension key is Dagster's ``a|b`` string), as opposed to each item's ``source_partition``.

        ``query_hash`` should be a one-way digest, not the raw query. Item
        mappings accept only IDs, source asset/version references, rank, and
        score so content cannot be accidentally serialized into the receipt.
        """
        receipt_id, normalized_items, normalized_excluded, excluded_count, caller_id, mcp_session_id = self._prepare_retrieval(
            context_name, items, excluded, eligible_count, excluded_count, receipt_id, caller_id, mcp_session_id
        )
        created_at = self._timestamp()
        with self._connect() as conn:
            if conn.execute(
                "SELECT 1 FROM context_receipts WHERE receipt_id = ?", (receipt_id,)
            ).fetchone():
                raise DuplicateReceiptError(f"receipt already exists: {receipt_id}")
            conn.execute(
                """
                INSERT INTO context_receipts (
                    receipt_id, created_at, context_name, context_version,
                    policy_version, caller_id, purpose, query_hash,
                    eligible_count, excluded_count, dagster_asset_key, dagster_run_id,
                    trace_id, mcp_session_id, mcp_request_id, dagster_partition_key
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt_id,
                    created_at,
                    context_name,
                    context_version,
                    policy_version,
                    caller_id,
                    purpose,
                    query_hash,
                    eligible_count,
                    excluded_count,
                    dagster_asset_key,
                    dagster_run_id,
                    trace_id,
                    mcp_session_id,
                    mcp_request_id,
                    dagster_partition_key,
                ),
            )
            conn.executemany(
                """
                INSERT INTO context_receipt_items (
                    receipt_id, item_id, source_asset_key, source_version, source_partition,
                    source_code_version, rank, score, selection
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        receipt_id,
                        item["item_id"],
                        item["source_asset_key"],
                        item["source_version"],
                        item["source_partition"],
                        item["source_code_version"],
                        item["rank"],
                        item["score"],
                        item["selection"],
                    )
                    for item in normalized_items
                ],
            )
            conn.executemany(
                """
                INSERT INTO context_receipt_excluded (
                    receipt_id, item_id, reason, source_asset_key, source_version, source_partition,
                    source_code_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        receipt_id,
                        item["item_id"],
                        item["reason"],
                        item["source_asset_key"],
                        item["source_version"],
                        item["source_partition"],
                        item["source_code_version"],
                    )
                    for item in normalized_excluded
                ],
            )
        return receipt_id

    def attach_output(
        self,
        receipt_id: str,
        *,
        output_id: str,
        model: str,
        output_hash: str,
        model_version: str | None = None,
        prefect_run_id: str | None = None,
    ) -> None:
        """Append an output reference to a retrieval receipt without mutating it."""
        if not output_id or not model or not output_hash:
            raise ValueError("output_id, model, and output_hash are required")
        payload = {
            "output_id": output_id,
            "model": model,
            "model_version": model_version,
            "output_hash": output_hash,
            "prefect_run_id": prefect_run_id,
        }
        self._append_event(receipt_id, "output_attached", payload)

    def add_evidence(
        self,
        receipt_id: str,
        *,
        level: str,
        details: Mapping[str, Any],
    ) -> None:
        """Append later evidence; details should contain references/hashes only."""
        if level not in _EVIDENCE_LEVELS:
            raise ValueError(
                f"level must be one of: {', '.join(sorted(_EVIDENCE_LEVELS))}"
            )
        if not isinstance(details, Mapping):
            raise TypeError("details must be a mapping")
        self._append_event(receipt_id, "evidence", {"level": level, "details": dict(details)})

    def _append_event(self, receipt_id: str, event_type: str, payload: Mapping[str, Any]) -> None:
        with self._connect() as conn:
            exists = conn.execute(
                "SELECT 1 FROM context_receipts WHERE receipt_id = ?", (receipt_id,)
            ).fetchone()
            if exists is None:
                raise KeyError(f"unknown context receipt: {receipt_id}")
            conn.execute(
                """
                INSERT INTO context_receipt_events (
                    event_id, receipt_id, event_type, occurred_at, payload_json
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    str(uuid.uuid4()),
                    receipt_id,
                    event_type,
                    self._timestamp(),
                    json.dumps(payload, sort_keys=True, separators=(",", ":")),
                ),
            )

    def get_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        """Return the immutable retrieval record and its appended events."""
        with self._connect() as conn:
            receipt = conn.execute(
                "SELECT * FROM context_receipts WHERE receipt_id = ?", (receipt_id,)
            ).fetchone()
            if receipt is None:
                return None
            items = conn.execute(
                """
                SELECT item_id, source_asset_key, source_version, source_partition, source_code_version,
                       rank, score, selection
                FROM context_receipt_items
                WHERE receipt_id = ?
                ORDER BY rank, item_id
                """,
                (receipt_id,),
            ).fetchall()
            excluded = conn.execute(
                """
                SELECT item_id, reason, source_asset_key, source_version, source_partition, source_code_version
                FROM context_receipt_excluded
                WHERE receipt_id = ?
                ORDER BY item_id
                """,
                (receipt_id,),
            ).fetchall()
            events = conn.execute(
                """
                SELECT event_id, event_type, occurred_at, payload_json
                FROM context_receipt_events
                WHERE receipt_id = ?
                ORDER BY occurred_at, event_id
                """,
                (receipt_id,),
            ).fetchall()
        result = dict(receipt)
        result["items"] = [dict(item) for item in items]
        result["excluded"] = [dict(item) for item in excluded]
        result["events"] = [
            {
                "event_id": event["event_id"],
                "event_type": event["event_type"],
                "occurred_at": event["occurred_at"],
                "payload": json.loads(event["payload_json"]),
            }
            for event in events
        ]
        return result

    def record_outcome(
        self,
        receipt_id: str,
        *,
        signal: str,
        value: float | None = None,
        source: str | None = None,
        outcome_ref: str | None = None,
        pending: bool = False,
    ) -> None:
        """Append an outcome (thumbs, human edit, escalation, deal result...) to a receipt.

        ``value`` is in [-1, 1]; known signals default (see ``OUTCOME_SIGNALS``), unknown
        ones need an explicit value. A later outcome with the same ``outcome_ref`` (for
        example a user id flipping thumbs-up to thumbs-down) supersedes the earlier one
        when scoring, so changing your mind is not double-counted.

        ``pending=True`` holds this outcome out of every aggregation (scoring, ``item_feedback``,
        ``asset_usage_since``, ``outcomes_by_code_version``) until ``approve_outcome`` is called for
        the same ``outcome_ref`` -- for a review workflow where a rating shouldn't count until someone
        signs off. Requires ``outcome_ref`` (otherwise there would be no way to approve it later). See
        ``retract_outcome`` to cancel a rating outright instead.
        """
        if not isinstance(signal, str) or not signal.strip():
            raise ValueError("signal must be a non-empty string")
        if value is None:
            if signal not in OUTCOME_SIGNALS:
                raise ValueError(f"unknown signal {signal!r} requires an explicit value")
            value = OUTCOME_SIGNALS[signal]
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not math.isfinite(value)
            or not -1 <= value <= 1
        ):
            raise ValueError("outcome value must be a finite number in [-1, 1]")
        if pending and not outcome_ref:
            raise ValueError("pending outcomes need outcome_ref so they can later be approved")
        self._append_event(
            receipt_id,
            "outcome",
            {"signal": signal, "value": float(value), "source": source, "outcome_ref": outcome_ref, "pending": bool(pending)},
        )

    def approve_outcome(self, receipt_id: str, outcome_ref: str, *, actor: str | None = None) -> None:
        """Approve a pending outcome (recorded via ``record_outcome(..., pending=True)``) so it now counts
        toward scoring and feedback. A no-op, not an error, when that ``outcome_ref`` isn't currently pending
        (already active, retracted, or never recorded) -- callers can approve idempotently without checking
        state first. ``actor`` is recorded for an audit trail; this store does not itself enforce who may
        call this, leaving room for an RBAC layer in front of it.
        """
        if not isinstance(outcome_ref, str) or not outcome_ref.strip():
            raise ValueError("outcome_ref must be a non-empty string")
        self._append_event(receipt_id, "outcome_approval", {"outcome_ref": outcome_ref, "actor": actor})

    def retract_outcome(self, receipt_id: str, outcome_ref: str, *, actor: str | None = None) -> None:
        """Cancel a specific rating (by ``outcome_ref``) so it stops counting toward every aggregation,
        whether it was active or still pending approval. Idempotent and irreversible by design -- retracting
        again, or retracting a ref that was never rated, is a harmless no-op; there is no un-retract (record a
        fresh outcome with the same ``outcome_ref`` instead). ``actor`` is recorded for an audit trail, same as
        ``approve_outcome``.
        """
        if not isinstance(outcome_ref, str) or not outcome_ref.strip():
            raise ValueError("outcome_ref must be a non-empty string")
        self._append_event(receipt_id, "outcome_retraction", {"outcome_ref": outcome_ref, "actor": actor})

    def read_since(
        self, receipt_cursor: int = 0, event_cursor: int = 0, limit: int = 1000
    ) -> dict[str, Any]:
        """Cold-path tail: new receipts and new events since the given cursors.

        Cursors are monotonically increasing row positions, so a consumer (such as
        the Dagster sensor) can resume exactly where it stopped. Late events for
        old receipts arrive through ``event_cursor``: ``events`` carries every event
        (outcome, evidence, output_attached) with its id, time and raw payload, and
        ``outcomes`` is the outcome subset, enriched with the receipt's sources.
        """
        with self._connect() as conn:
            receipts = conn.execute(
                "SELECT rowid AS pos, * FROM context_receipts WHERE rowid > ? ORDER BY rowid LIMIT ?",
                (receipt_cursor, limit),
            ).fetchall()
            ids = [r["receipt_id"] for r in receipts]
            marks = ",".join("?" * len(ids))
            items = conn.execute(
                f"SELECT * FROM context_receipt_items WHERE receipt_id IN ({marks})", ids
            ).fetchall() if ids else []
            excluded = conn.execute(
                f"SELECT * FROM context_receipt_excluded WHERE receipt_id IN ({marks})", ids
            ).fetchall() if ids else []
            events = conn.execute(
                """
                SELECT rowid AS pos, event_id, receipt_id, event_type, occurred_at, payload_json FROM context_receipt_events
                WHERE rowid > ? ORDER BY rowid LIMIT ?
                """,
                (event_cursor, limit),
            ).fetchall()
            outcome_assets: dict[str, list[tuple[str, str | None, str | None]]] = {}
            if any(e["event_type"] == "outcome" for e in events):
                oids = sorted({e["receipt_id"] for e in events if e["event_type"] == "outcome"})
                omarks = ",".join("?" * len(oids))
                for row in conn.execute(
                    f"SELECT DISTINCT receipt_id, source_asset_key, source_partition, source_code_version FROM context_receipt_items "
                    f"WHERE receipt_id IN ({omarks}) AND source_asset_key IS NOT NULL",
                    oids,
                ):
                    outcome_assets.setdefault(row["receipt_id"], []).append(
                        (row["source_asset_key"], row["source_partition"], row["source_code_version"])
                    )
        by_receipt: dict[str, dict[str, Any]] = {}
        for row in receipts:
            record = {k: row[k] for k in row.keys() if k != "pos"}
            record["items"], record["excluded"] = [], []
            by_receipt[row["receipt_id"]] = record
        for row in items:
            by_receipt[row["receipt_id"]]["items"].append(dict(row))
        for row in excluded:
            by_receipt[row["receipt_id"]]["excluded"].append(dict(row))
        outcomes = []
        for row in events:
            if row["event_type"] != "outcome":
                continue
            payload = json.loads(row["payload_json"])
            payload["receipt_id"] = row["receipt_id"]
            payload["sources"] = outcome_assets.get(row["receipt_id"], [])  # (asset_key, partition|None, code_version|None)
            outcomes.append(payload)
        return {
            "receipts": [by_receipt[r["receipt_id"]] for r in receipts],
            "outcomes": outcomes,
            "events": [{k: row[k] for k in ("event_id", "receipt_id", "event_type", "occurred_at", "payload_json")} for row in events],
            "receipt_cursor": receipts[-1]["pos"] if receipts else receipt_cursor,
            "event_cursor": events[-1]["pos"] if events else event_cursor,
        }

    def refresh_item_scores(self, prior_strength: float = 5.0) -> int:
        """Recompute per-item quality priors from receipts + outcomes; returns items scored.

        For each receipt the effective outcome is the mean of its outcomes (a later
        outcome with the same ``outcome_ref`` replaces the earlier). Every retrieved
        item is credited/blamed with that outcome weighted by the strongest evidence
        that *it* was used: evidence events may name ``details.item_ids``; unscoped
        evidence applies to all items. ``prior = sum(w*outcome) / (sum(w) + prior_strength)``
        shrinks toward 0 until there is enough evidence. Items retrieved only via
        ``selection="explore"`` are still scored; exploration is what lets them be seen.
        """
        if prior_strength < 0:
            raise ValueError("prior_strength must be >= 0")
        with self._connect() as conn:
            items = conn.execute("SELECT receipt_id, item_id FROM context_receipt_items").fetchall()
            events = conn.execute(
                """
                SELECT receipt_id, event_type, payload_json FROM context_receipt_events
                WHERE event_type IN ('outcome', 'evidence', 'outcome_approval', 'outcome_retraction') ORDER BY rowid
                """
            ).fetchall()
        stats = _fold_item_scores(items, events)
        now = self._timestamp()
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO context_item_scores
                    (item_id, retrievals, outcome_weight, outcome_sum, prior, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(item_id) DO UPDATE SET
                    retrievals = excluded.retrievals, outcome_weight = excluded.outcome_weight,
                    outcome_sum = excluded.outcome_sum, prior = excluded.prior,
                    updated_at = excluded.updated_at
                """,
                [
                    (item, int(n), w, total, total / (w + prior_strength) if (w + prior_strength) else 0.0, now)
                    for item, (n, w, total) in stats.items()
                ],
            )
        return len(stats)

    def get_item_scores(self, item_ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        """Read learned priors for ``rerank``; unknown items are simply absent."""
        ids = list(item_ids)
        if not ids:
            return {}
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM context_item_scores WHERE item_id IN ({','.join('?' * len(ids))})",
                ids,
            ).fetchall()
        return {row["item_id"]: dict(row) for row in rows}

    def item_feedback(
        self, asset_key: str, *, since: str = "", code_version: str | None = None
    ) -> dict[str, dict[str, Any]]:
        """What happened to each chunk of ``asset_key`` -- the read side a BUILD needs to learn from.

        ``{item_id: {"retrievals", "rated", "mean_outcome", "cited", "excluded", "last_retrieved_at"}}`` over receipts
        created at/after ``since`` (ISO-8601 UTC; "" = all time). With ``code_version`` only items served from that
        recipe count: after a recipe change (chunking, embedding model, filters) old feedback describes different
        chunks and must not be applied to the new ones.

        - ``retrievals``: receipts that returned the item (a receipt counts once however many slots it used).
        - ``rated``: how many of those have at least one outcome; ``mean_outcome`` is their mean effective outcome
          (a receipt's effective outcome is the mean of its outcomes, a later outcome with the same ``outcome_ref``
          superseding the earlier -- exactly how ``refresh_item_scores`` counts), or ``None`` when none are rated.
        - ``cited``: receipts where evidence of level cited/verified/counterfactual_tested applies to the item
          (item-scoped evidence only to its ``details.item_ids``; unscoped evidence to every item of the receipt).
        - ``excluded``: ``{reason: n}`` times the gateway withheld the item (pii / stale / policy / ...). An item that was
          only ever excluded appears with ``retrievals == 0``.
        """
        item_where = "i.source_asset_key = ? AND r.created_at >= ?"
        excl_where = "e.source_asset_key = ? AND r.created_at >= ?"
        params: list[Any] = [asset_key, since or ""]
        if code_version is not None:
            item_where += " AND COALESCE(i.source_code_version, 'unknown') = ?"
            excl_where += " AND COALESCE(e.source_code_version, 'unknown') = ?"
            params.append(code_version)
        with self._connect() as conn:
            item_rows = conn.execute(
                f"SELECT DISTINCT i.receipt_id, i.item_id, r.created_at FROM context_receipt_items i "
                f"JOIN context_receipts r ON r.receipt_id = i.receipt_id WHERE {item_where}", params,
            ).fetchall()
            excl_rows = conn.execute(
                f"SELECT e.item_id, e.reason FROM context_receipt_excluded e "
                f"JOIN context_receipts r ON r.receipt_id = e.receipt_id WHERE {excl_where}", params,
            ).fetchall()
            ids = sorted({row["receipt_id"] for row in item_rows})
            events: list[Any] = []
            for start in range(0, len(ids), 500):  # stay under SQLite's bound-variable limit
                batch = ids[start:start + 500]
                events.extend(conn.execute(
                    f"SELECT receipt_id, event_type, payload_json FROM context_receipt_events "
                    f"WHERE event_type IN ('outcome', 'evidence', 'outcome_approval', 'outcome_retraction') "
                    f"AND receipt_id IN ({','.join('?' * len(batch))}) ORDER BY rowid",
                    batch,
                ).fetchall())
        return _fold_item_feedback(item_rows, excl_rows, events)

    def recent_outcomes(self, asset_key: str, *, limit: int = 20, since: str = "") -> list[dict[str, Any]]:
        """The latest ``limit`` individual outcome (rating) events for receipts that used ``asset_key`` --
        ``receipt_id``, time, ``signal``/``value``, rater (``outcome_ref``), and the item ids (chunk ids)
        THIS asset contributed to that receipt. Never query text or chunk text: neither table stores
        either. This is the raw event log (one row per recorded outcome, including a later outcome_ref
        that superseded an earlier one) -- not ``asset_usage_since``'s folded "effective outcome" per
        receipt. A UI (or anything else) that wants to show or act on individual ratings reads this
        instead of the usage sensor's own purely-aggregated AssetObservation metadata."""
        with self._connect() as conn:
            item_rows = conn.execute(
                """
                SELECT i.receipt_id, i.item_id, i.source_partition, r.created_at
                FROM context_receipt_items i JOIN context_receipts r ON r.receipt_id = i.receipt_id
                WHERE i.source_asset_key = ? AND r.created_at >= ?
                """,
                (asset_key, since),
            ).fetchall()
            ids = sorted({r["receipt_id"] for r in item_rows})
            events: list[Any] = []
            for start in range(0, len(ids), 500):  # stay under SQLite's bound-variable limit
                batch = ids[start:start + 500]
                events.extend(conn.execute(
                    f"SELECT receipt_id, occurred_at, payload_json FROM context_receipt_events "
                    f"WHERE event_type IN ('outcome', 'outcome_retraction') AND receipt_id IN ({','.join('?' * len(batch))}) "
                    f"ORDER BY occurred_at DESC, rowid DESC LIMIT ?",
                    (*batch, limit),
                ).fetchall())
        events.sort(key=lambda e: e["occurred_at"], reverse=True)
        return _fold_recent_outcomes(item_rows, events, limit)

    def ingest(self, event: Mapping[str, Any]) -> str:
        """Apply one spec-v1 event (see receipt-spec.v1.json); returns its receipt_id.

        This is the wire format between receipt *writers* (a FastMCP gateway, an agent
        runtime) and the store: a writer can emit these dicts over any transport and a
        consumer applies them here. Unknown spec versions and unknown fields are
        rejected, and a re-sent ``retrieval`` raises ``DuplicateReceiptError``.
        """
        if not isinstance(event, Mapping):
            raise TypeError("event must be a mapping")
        if event.get("spec_version") != SPEC_VERSION:
            raise ValueError(f"unsupported spec_version {event.get('spec_version')!r}; expected {SPEC_VERSION!r}")
        kind = event.get("type")
        body = {k: v for k, v in event.items() if k not in ("spec_version", "type", "created_at", "occurred_at")}
        receipt_id = body.get("receipt_id")
        if kind == "retrieval":
            allowed = {"receipt_id", "context_name", "context_version", "policy_version", "caller_id",
                       "purpose", "query_hash", "eligible_count", "excluded_count", "dagster_asset_key",
                       "dagster_run_id", "items", "excluded", "trace_id", "mcp_session_id", "mcp_request_id",
                       "dagster_partition_key"}
            handler = self.record_retrieval
        elif kind == "output":
            allowed = {"receipt_id", "output_id", "model", "model_version", "output_hash", "prefect_run_id"}
            handler = self.attach_output
        elif kind == "evidence":
            allowed = {"receipt_id", "level", "details"}
            handler = self.add_evidence
        elif kind == "outcome":
            allowed = {"receipt_id", "signal", "value", "source", "outcome_ref", "pending"}
            handler = self.record_outcome
        else:
            raise ValueError(f"unknown event type {kind!r}")
        unknown = set(body) - allowed
        if unknown:
            raise ValueError(f"unsupported {kind} field(s): {', '.join(sorted(unknown))}")
        if not isinstance(receipt_id, str) or not receipt_id.strip():
            raise ValueError("event requires a non-empty receipt_id")
        if kind == "retrieval":
            handler(**body)
        else:
            handler(body.pop("receipt_id"), **body)
        return receipt_id

    def export_events(self, receipt_id: str) -> list[dict[str, Any]]:
        """Return a receipt as spec-v1 events (retrieval first, then appended events in order)."""
        receipt = self.get_receipt(receipt_id)
        if receipt is None:
            raise KeyError(f"unknown context receipt: {receipt_id}")
        keep = ("context_name", "context_version", "policy_version", "caller_id", "purpose", "query_hash",
                "eligible_count", "excluded_count", "dagster_asset_key", "dagster_run_id",
                "trace_id", "mcp_session_id", "mcp_request_id", "dagster_partition_key")
        events: list[dict[str, Any]] = [{
            "spec_version": SPEC_VERSION, "type": "retrieval", "receipt_id": receipt_id,
            "created_at": receipt["created_at"], **{k: receipt[k] for k in keep},
            "items": [dict(i) for i in receipt["items"]],
            "excluded": [dict(e) for e in receipt["excluded"]],
        }]
        for ev in receipt["events"]:
            base = {"spec_version": SPEC_VERSION, "receipt_id": receipt_id, "occurred_at": ev["occurred_at"]}
            payload = ev["payload"]
            if ev["event_type"] == "output_attached":
                events.append({**base, "type": "output", **payload})
            elif ev["event_type"] == "evidence":
                events.append({**base, "type": "evidence", **payload})
            elif ev["event_type"] == "outcome":
                events.append({**base, "type": "outcome", **payload})
        return events

    def asset_usage_since(self, asset_key: str, since: str) -> dict[str, Any]:
        """Window statistics for receipts that used ``asset_key`` (``since`` is an ISO-8601 UTC time).

        Returns the retrieved ``items`` as ``(source_partition, source_version)`` pairs, the
        per-receipt effective outcome (mean of outcomes, later ``outcome_ref`` superseding
        earlier), and how many receipts have an attached output / verified evidence.
        """
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT i.receipt_id, i.source_partition, i.source_version
                FROM context_receipt_items i JOIN context_receipts r ON r.receipt_id = i.receipt_id
                WHERE i.source_asset_key = ? AND r.created_at >= ?
                """,
                (asset_key, since),
            ).fetchall()
            ids = sorted({r["receipt_id"] for r in rows})
            events = conn.execute(
                f"SELECT receipt_id, event_type, payload_json FROM context_receipt_events "
                f"WHERE receipt_id IN ({','.join('?' * len(ids))}) ORDER BY rowid",
                ids,
            ).fetchall() if ids else []
        return _fold_asset_usage(rows, events, ids)

    def derive_implicit_outcomes(self, *, window_seconds: float = 120.0, since: str | None = None) -> int:
        """Write weak implicit outcomes from session behaviour; returns how many were created.

        When one caller in one MCP session retrieves again within ``window_seconds`` with a *different*
        ``query_hash``, the earlier receipt gets a ``reformulated`` outcome (value -0.2, source
        ``implicit``): the first retrieval probably did not answer the question. Idempotent per
        (earlier, later) pair via ``outcome_ref``. A heuristic: multi-part tasks look like reformulation
        too, so keep the weight small (it is) and leave this off unless you want it. Needs
        ``mcp_session_id`` and ``query_hash`` on receipts.
        """
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT receipt_id, created_at, caller_id, mcp_session_id, query_hash
                FROM context_receipts
                WHERE mcp_session_id IS NOT NULL AND query_hash IS NOT NULL AND created_at >= ?
                ORDER BY rowid
                """,
                (since or "",),
            ).fetchall()
            existing = {
                json.loads(r["payload_json"]).get("outcome_ref")
                for r in conn.execute(
                    "SELECT payload_json FROM context_receipt_events WHERE event_type = 'outcome'"
                )
            }
        previous: dict[tuple[str, str | None], Any] = {}
        created = 0
        for row in rows:
            key = (row["mcp_session_id"], row["caller_id"])
            prior = previous.get(key)
            previous[key] = row
            if prior is None or prior["query_hash"] == row["query_hash"]:
                continue
            gap = (_as_datetime(row["created_at"]) - _as_datetime(prior["created_at"])).total_seconds()
            ref = f"implicit:reformulated:{row['receipt_id']}"
            if gap <= window_seconds and ref not in existing:
                self.record_outcome(prior["receipt_id"], signal="reformulated", source="implicit", outcome_ref=ref)
                created += 1
        return created

    def outcome_samples_by_code_version(self, asset_key: str, since: str = "") -> dict[str, list[float]]:
        """The raw material behind ``outcomes_by_code_version``: ``{code_version: [effective outcome per answered receipt]}``.

        Same effective-outcome semantics (mean of a receipt's outcomes; a later ``outcome_ref`` supersedes an earlier one),
        same grouping and window, one float per receipt that received any outcome -- so a caller can bootstrap or test the
        difference between two recipes instead of trusting a bare difference of means.
        """
        return _fold_outcome_samples_by_code_version(*self._code_version_rows_events(asset_key, since))

    def _code_version_rows_events(self, asset_key: str, since: str = "") -> tuple[Any, Any]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT i.receipt_id, COALESCE(i.source_code_version, 'unknown') AS cv
                FROM context_receipt_items i JOIN context_receipts r ON r.receipt_id = i.receipt_id
                WHERE i.source_asset_key = ? AND r.created_at >= ?
                """,
                (asset_key, since),
            ).fetchall()
            ids = sorted({r["receipt_id"] for r in rows})
            events = conn.execute(
                f"SELECT receipt_id, event_type, payload_json FROM context_receipt_events "
                f"WHERE event_type IN ('outcome', 'outcome_approval', 'outcome_retraction') "
                f"AND receipt_id IN ({','.join('?' * len(ids))}) ORDER BY rowid",
                ids,
            ).fetchall() if ids else []
        return rows, events

    def outcomes_by_code_version(self, asset_key: str, since: str = "") -> dict[str, dict[str, Any]]:
        """How answers built from ``asset_key`` turned out, per code version (recipe) of the asset.

        ``{code_version: {"receipts": n, "outcomes": m, "mean_outcome": x | None}}``. Receipts whose items did
        not record a code version are grouped under ``"unknown"``. A receipt that mixes several code versions of
        the asset counts toward each. This is how a recipe change (chunk size, embedding model, filters) is judged
        by what users actually thought, not by a guess.
        """
        return _fold_outcomes_by_code_version(*self._code_version_rows_events(asset_key, since))

    def enforce_retention(
        self, retention_days: Mapping[str, float | None], *, now: datetime | None = None, default_days: float | None = None,
    ) -> dict[str, int]:
        """Delete receipts past their retention; the one deletion this append-only store performs.

        ``retention_days`` maps asset key to the retention declared in its policy (``None`` = keep forever). A
        receipt expires ``min(retention of the assets it used)`` days after it was created, so a receipt that
        touched a 30-day asset and a 90-day asset goes at 30 days. Receipts that touched no asset with a
        retention are kept -- unless ``default_days`` is set, which applies to every asset whose policy declares
        no retention (and to receipts that touched no asset); an asset's own policy always wins. Returns
        ``{"receipts_deleted": n}``. Aggregated item priors are statistics, not receipts, and are not removed.
        """
        limits = {k: float(v) for k, v in retention_days.items() if v}
        if default_days is not None and default_days <= 0:
            raise ValueError("default_days must be positive or None")
        if not limits and not default_days:
            return {"receipts_deleted": 0}
        now = now or datetime.now(timezone.utc)
        cutoff = (now - timedelta(days=min([*limits.values(), *([float(default_days)] if default_days else [])]))).isoformat()
        with self._connect() as conn:
            candidates = conn.execute(
                "SELECT receipt_id, created_at FROM context_receipts WHERE created_at < ?", (cutoff,)
            ).fetchall()
            doomed: list[str] = []
            for row in candidates:
                assets = {r[0] for r in conn.execute(
                    "SELECT source_asset_key FROM context_receipt_items WHERE receipt_id = ? AND source_asset_key IS NOT NULL "
                    "UNION SELECT source_asset_key FROM context_receipt_excluded WHERE receipt_id = ? AND source_asset_key IS NOT NULL",
                    (row["receipt_id"], row["receipt_id"]))}
                limit = _receipt_limit(assets, limits, default_days)
                if limit and _as_datetime(row["created_at"]) + timedelta(days=limit) <= now:
                    doomed.append(row["receipt_id"])
        self.delete_receipts(doomed)
        return {"receipts_deleted": len(doomed)}

    def delete_receipts(self, receipt_ids: Iterable[str]) -> int:
        """Delete these receipts and their items, exclusions and events (nothing else); returns how many receipts existed.
        Backs ``enforce_retention`` and ``selftest`` cleanup."""
        ids = sorted({str(i) for i in receipt_ids})
        existed = 0
        with self._connect() as conn:
            for i in range(0, len(ids), 500):
                batch = ids[i:i + 500]
                marks = ",".join("?" * len(batch))
                existed += conn.execute(f"SELECT COUNT(1) FROM context_receipts WHERE receipt_id IN ({marks})", batch).fetchone()[0]
                for table in ("context_receipt_events", "context_receipt_excluded", "context_receipt_items", "context_receipts"):
                    conn.execute(f"DELETE FROM {table} WHERE receipt_id IN ({marks})", batch)
        return existed

    def delete_item_scores(self, item_ids: Iterable[str]) -> int:
        """Delete the learned scores of exactly these items (``selftest`` cleanup); returns how many rows existed."""
        ids = sorted({str(i) for i in item_ids})
        existed = 0
        with self._connect() as conn:
            for i in range(0, len(ids), 500):
                batch = ids[i:i + 500]
                marks = ",".join("?" * len(batch))
                existed += conn.execute(f"SELECT COUNT(1) FROM context_item_scores WHERE item_id IN ({marks})", batch).fetchone()[0]
                conn.execute(f"DELETE FROM context_item_scores WHERE item_id IN ({marks})", batch)
        return existed

    def ensure_tables(self) -> None:
        """Create the tables if missing (the SQLite store also does this on every connection)."""
        with self._connect():
            pass

    def close(self) -> None:
        """Release held connections (a no-op here: the SQLite store opens one per call; the warehouse stores override it)."""

    def _selftest_cursors(self) -> tuple[int, int]:
        """(receipt_cursor, event_cursor) at 'now', so ``selftest`` reads only its own tail instead of the whole store."""
        with self._connect() as conn:
            return (conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM context_receipts").fetchone()[0],
                    conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM context_receipt_events").fetchone()[0])

    def find_by_assets(self, targets: Mapping[str, Iterable[str] | None]) -> dict[str, list[str]]:
        """Receipts that used the given assets, optionally narrowed to partitions.

        Partition semantics: ``targets`` names *source* assets and *source* partitions (an item's ``source_asset_key`` /
        ``source_partition``: where a retrieved chunk came from). It says nothing about which partition of the *producing*
        asset (the rag/agentic asset that answered) a receipt belongs to; that is the receipt's ``dagster_partition_key``,
        queried with ``receipts_for_partition``.

        ``targets`` maps an asset key to a set of partition keys, or ``None`` for "any
        partition". Returns ``{"receipt_ids": [...], "partition_unknown": [...]}``;
        receipts whose matching item recorded no ``source_partition`` for a partitioned
        target cannot be ruled out, so they are reported separately rather than dropped.
        """
        exact: set[str] = set()
        unknown: set[str] = set()
        with self._connect() as conn:
            for asset_key, partitions in targets.items():
                rows = conn.execute(
                    "SELECT DISTINCT receipt_id, source_partition FROM context_receipt_items "
                    "WHERE source_asset_key = ?",
                    (asset_key,),
                ).fetchall()
                wanted = None if partitions is None else set(partitions)
                for row in rows:
                    if wanted is None or row["source_partition"] in wanted:
                        exact.add(row["receipt_id"])
                    elif row["source_partition"] is None:
                        unknown.add(row["receipt_id"])
        return {"receipt_ids": sorted(exact), "partition_unknown": sorted(unknown - exact)}

    def find_by_item(self, item_id: str) -> list[str]:
        """Return receipt IDs that retrieved a particular stable item ID."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT receipt_id FROM context_receipt_items
                WHERE item_id = ? ORDER BY receipt_id
                """,
                (item_id,),
            ).fetchall()
        return [row["receipt_id"] for row in rows]

    def find_by_source_asset(self, asset_key: str) -> list[str]:
        """Return receipt IDs that included items from a Dagster asset key."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT receipt_id FROM context_receipt_items
                WHERE source_asset_key = ? ORDER BY receipt_id
                """,
                (asset_key,),
            ).fetchall()
        return [row["receipt_id"] for row in rows]

    def receipts_for_partition(self, dagster_asset_key: str, partition_key: str | None) -> list[str]:
        """Receipt IDs answered by ``dagster_asset_key``'s run for ``partition_key`` (the *producing* asset's partition,
        ``receipt.dagster_partition_key``; multi-dimension keys are ``a|b``). ``None`` matches receipts recorded without a
        partition key. Not to be confused with an item's ``source_partition`` (see ``find_by_assets``)."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT receipt_id FROM context_receipts WHERE dagster_asset_key = ? AND "
                + ("dagster_partition_key IS NULL" if partition_key is None else "dagster_partition_key = ?") + " ORDER BY receipt_id",
                (dagster_asset_key,) if partition_key is None else (dagster_asset_key, partition_key),
            ).fetchall()
        return [row["receipt_id"] for row in rows]

    # -- maintenance report ------------------------------------------------------------------------------------
    def maintenance_report(
        self, asset_key: str, *, since: str = "", known_item_ids: Iterable[str] | None = None, min_retrievals: int = 5,
        min_outcomes: int = 3, bad_below: float = -0.3, dead_after_receipts: int = 50, good_above: float = 0.3, top_n: int = 10,
        min_exclusions: int = 5, code_version: str | None = None,
    ) -> dict[str, Any]:
        """What to rewrite, delete or keep in ``asset_key``'s chunks, from real usage. Backend-independent: it reads
        ``item_feedback`` (and, only when ``known_item_ids`` is given, the receipt count) and hands both to the pure
        ``fold_maintenance_report`` -- see that function for the definitions of each section."""
        known = None if known_item_ids is None else list(known_item_ids)
        feedback = self.item_feedback(asset_key, since=since, code_version=code_version)
        receipts = None
        if known is not None:  # traffic is judged for the same slice the feedback covers: one recipe's receipts, not all recipes'
            if code_version is None:
                receipts = self.asset_usage_since(asset_key, since)["receipts"]
            else:
                receipts = self.outcomes_by_code_version(asset_key, since).get(code_version, {}).get("receipts", 0)
        return fold_maintenance_report(
            feedback, receipts_in_window=receipts, known_item_ids=known, min_retrievals=min_retrievals, min_outcomes=min_outcomes,
            bad_below=bad_below, dead_after_receipts=dead_after_receipts, good_above=good_above, top_n=top_n, min_exclusions=min_exclusions)

    # -- self-test ---------------------------------------------------------------------------------------------
    def _sync_target(self) -> "ContextReceiptStore":
        writer = getattr(self, "_writer", None)
        return writer.store if writer is not None else self

    def selftest(self, *, prior_strength: float = 5.0) -> list[dict[str, Any]]:
        """Exercise this backend end to end with synthetic receipts and report ``[{step, ok, detail}]``.

        Every id is a fresh uuid, so concurrent runs never collide and nothing real is touched. Steps: create tables, record,
        duplicate detection, outcome/evidence/output events, get_receipt, read_since, item_feedback numbers, score refresh,
        outcomes_by_code_version, asset_usage_since, find_by_*, maintenance_report, then cleanup of exactly the synthetic rows
        (verified). A failing step is reported and the rest still run; cleanup always runs.

        One side effect on a live store: ``refresh_item_scores`` is the normal store-wide recompute (what the usage sensor does
        every tick), so this step reads every receipt and rewrites every item's score row (same values, new ``updated_at``).
        Pass the ``prior_strength`` your sensor uses so the recompute is a no-op in value."""
        run = uuid.uuid4().hex[:12]
        pre = f"selftest-{run}"
        r1, r2 = f"{pre}-r1", f"{pre}-r2"
        asset, cv = f"selftest/{run}", f"{pre}-cv"
        a, b, z, dead = (f"{pre}-{x}" for x in ("a", "b", "z", "dead"))
        caller, session = f"{pre}-caller", f"{pre}-session"
        results: list[dict[str, Any]] = []
        state: dict[str, Any] = {"cursors": (0, 0)}
        dead_before = len(getattr(self, "dead_letters", None) or [])

        def check(cond: Any, message: str) -> None:
            if not cond:
                raise AssertionError(message)

        def step(name: str, fn: Any) -> None:
            try:
                detail = fn()
                results.append({"step": name, "ok": True, "detail": detail or "ok"})
            except BaseException as exc:  # noqa: BLE001  (a broken backend must be reported, never crash the run)
                if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                    raise
                results.append({"step": name, "ok": False, "detail": f"{type(exc).__name__}: {exc}"})

        def flush(raise_on_dead: bool = True) -> None:
            flusher = getattr(self, "flush", None)
            if callable(flusher):
                flusher()
            dead_letters = getattr(self, "dead_letters", None) or []
            if raise_on_dead:
                if len(dead_letters) > dead_before:
                    raise AssertionError(f"{len(dead_letters) - dead_before} async write(s) dead-lettered: {dead_letters[-1][3]!r}")

        def item(item_id: str, rank: int) -> dict[str, Any]:
            return {"item_id": item_id, "source_asset_key": asset, "source_version": "v1", "source_code_version": cv, "rank": rank, "score": 0.5}

        def tables() -> str:
            self.ensure_tables()
            state["cursors"] = self._selftest_cursors()
            return "tables ready"

        def record() -> str:
            self.record_retrieval(
                context_name="selftest", receipt_id=r1, items=[item(a, 0), item(b, 1)], eligible_count=3,
                excluded=[{"item_id": z, "reason": "policy", "source_asset_key": asset, "source_code_version": cv}],
                caller_id=caller, mcp_session_id=session, query_hash="selftest", dagster_asset_key=asset)
            self.record_retrieval(context_name="selftest", receipt_id=r2, items=[item(a, 0)], caller_id=caller, mcp_session_id=session)
            flush()
            return "2 receipts written"

        def duplicate() -> str:
            try:
                self._sync_target().record_retrieval(context_name="selftest", receipt_id=r1, items=[])
            except DuplicateReceiptError:
                return "DuplicateReceiptError raised"
            raise AssertionError("re-recording an existing receipt_id was accepted")

        def events() -> str:
            self.record_outcome(r1, signal="thumbs_up", outcome_ref=f"{pre}-u1")
            self.add_evidence(r1, level="cited", details={"item_ids": [a]})
            self.attach_output(r1, output_id=f"{pre}-o1", model="selftest", output_hash="0" * 8)
            self.record_outcome(r2, signal="thumbs_down")
            flush()
            return "4 events written"

        def get() -> str:
            rec = self.get_receipt(r1)
            check(rec is not None, "get_receipt returned None for a receipt just written")
            check([i["item_id"] for i in rec["items"]] == [a, b], f"items {[i['item_id'] for i in rec['items']]}")
            check([e["item_id"] for e in rec["excluded"]] == [z] and rec["excluded"][0]["reason"] == "policy", "excluded item missing")
            check({e["event_type"] for e in rec["events"]} == {"outcome", "evidence", "output_attached"}, f"events {[e['event_type'] for e in rec['events']]}")
            check(rec["created_at"], "created_at empty")
            expected = self._pseudonym(caller)
            check(rec["caller_id"] == expected, f"caller_id stored as {rec['caller_id']!r}, expected {expected!r}")
            check(rec["mcp_session_id"] == self._pseudonym(session), "mcp_session_id not stored as expected")
            if self.pseudonymizing:
                check(rec["caller_id"] != caller and str(rec["caller_id"]).startswith("h:"), "raw caller_id was stored with pseudonymization on")
            check(self.get_receipt(f"{pre}-missing") is None, "get_receipt invented a receipt")
            return "receipt, items, exclusion and events round-trip" + ("; caller pseudonymized" if self.pseudonymizing else "")

        def tail() -> str:
            rc, ec = state["cursors"]
            mine = {r1, r2}
            got_receipts: dict[str, Any] = {}
            got_events: list[Any] = []
            got_outcomes: list[Any] = []
            for _ in range(200):
                page = self.read_since(rc, ec, limit=1000)
                got_receipts.update({r["receipt_id"]: r for r in page["receipts"] if r["receipt_id"] in mine})
                got_events += [e for e in page["events"] if e["receipt_id"] in mine]
                got_outcomes += [o for o in page["outcomes"] if o["receipt_id"] in mine]
                if (page["receipt_cursor"], page["event_cursor"]) == (rc, ec):
                    break
                rc, ec = page["receipt_cursor"], page["event_cursor"]
            check(set(got_receipts) == mine, f"read_since returned receipts {sorted(got_receipts)}")
            check(len(got_receipts[r1]["items"]) == 2 and len(got_receipts[r1]["excluded"]) == 1, "read_since receipt lost its items/exclusions")
            types = sorted(e["event_type"] for e in got_events)
            check(types == ["evidence", "outcome", "outcome", "output_attached"], f"read_since events {types}")
            check(len(got_outcomes) == 2 and all(any(src[0] == asset for src in o["sources"]) for o in got_outcomes), "outcomes lost their sources")
            return "2 receipts and all 3 event types read back"

        def feedback() -> str:
            fb = self.item_feedback(asset)
            check(set(fb) == {a, b, z}, f"item_feedback items {sorted(fb)}")
            check(fb[a]["retrievals"] == 2 and fb[a]["rated"] == 2 and fb[a]["cited"] == 1, f"a: {fb[a]}")
            check(fb[a]["mean_outcome"] == _Approx(0.0), f"a mean {fb[a]['mean_outcome']}")
            check(fb[b]["retrievals"] == 1 and fb[b]["rated"] == 1 and fb[b]["cited"] == 0 and fb[b]["mean_outcome"] == _Approx(1.0), f"b: {fb[b]}")
            check(fb[z]["retrievals"] == 0 and fb[z]["excluded"] == {"policy": 1}, f"z: {fb[z]}")
            return "retrievals / rated / cited / mean_outcome / excluded as expected"

        def scores() -> str:
            self.refresh_item_scores(prior_strength)
            got = self.get_item_scores([a, b, f"{pre}-nope"])
            check(set(got) == {a, b}, f"scores for {sorted(got)}")
            check(got[a]["retrievals"] == 2 and got[a]["outcome_weight"] == _Approx(1.5) and got[a]["outcome_sum"] == _Approx(0.5), f"a: {got[a]}")
            check(got[a]["prior"] == _Approx(0.5 / (1.5 + prior_strength)), f"a prior {got[a]['prior']}")
            check(got[b]["retrievals"] == 1 and got[b]["outcome_weight"] == _Approx(0.5), f"b: {got[b]}")
            return "refresh + get_item_scores match hand-computed priors"

        def by_code_version() -> str:
            got = self.outcomes_by_code_version(asset)
            check(got == {cv: {"receipts": 2, "outcomes": 2, "mean_outcome": 0.0}}, f"outcomes_by_code_version {got}")
            return "per-code-version outcomes as expected"

        def usage() -> str:
            u = self.asset_usage_since(asset, "")
            check(u["receipts"] == 2 and len(u["items"]) == 3, f"usage {u['receipts']} receipts / {len(u['items'])} items")
            check(u["with_output"] == 1 and u["verified_outputs"] == 0, f"usage outputs {u['with_output']}/{u['verified_outputs']}")
            check(sorted(round(x, 6) for x in u["outcome_means"]) == [-1.0, 1.0], f"outcome_means {u['outcome_means']}")
            return "asset_usage_since as expected"

        def find() -> str:
            both = sorted([r1, r2])
            check(self.find_by_item(a) == both and self.find_by_item(b) == [r1], "find_by_item")
            check(self.find_by_source_asset(asset) == both, "find_by_source_asset")
            check(self.find_by_assets({asset: None})["receipt_ids"] == both, "find_by_assets")
            return "find_by_item / find_by_source_asset / find_by_assets"

        def maintenance() -> str:
            rep = self.maintenance_report(asset, known_item_ids=[a, b, dead], min_retrievals=1, min_outcomes=1, bad_below=0.0,
                                          dead_after_receipts=1, good_above=0.3)
            check([r["item_id"] for r in rep["rewrite_candidates"]] == [a], f"rewrite_candidates {rep['rewrite_candidates']}")
            check([r["item_id"] for r in rep["top_performers"]] == [b], f"top_performers {rep['top_performers']}")
            check(rep["dead_weight"] == [dead], f"dead_weight {rep['dead_weight']}")
            return "maintenance_report as expected"

        def cleanup() -> str:
            try:
                flush(raise_on_dead=False)
            except Exception:  # noqa: BLE001
                pass
            problems: list[str] = []
            for label, fn, ids in (("receipts", self.delete_receipts, [r1, r2]), ("scores", self.delete_item_scores, [a, b, z, dead])):
                for attempt in (1, 2):
                    try:
                        fn(ids)
                        break
                    except Exception as exc:  # noqa: BLE001
                        if attempt == 2:
                            problems.append(f"delete {label} failed: {type(exc).__name__}: {exc}")
            try:
                left = [i for i in (r1, r2) if self.get_receipt(i) is not None]
                if left:
                    problems.append(f"receipts still present: {left}")
                if self.find_by_source_asset(asset) or self.find_by_item(a) or self.find_by_item(b):
                    problems.append("item rows still present")
                if self.get_item_scores([a, b, z, dead]):
                    problems.append("synthetic item scores still present")
            except Exception as exc:  # noqa: BLE001
                problems.append(f"could not verify cleanup: {type(exc).__name__}: {exc}")
            check(not problems, "; ".join(problems))
            return "synthetic rows deleted and verified gone"

        try:
            for name, fn in (("create_tables", tables), ("record_retrieval", record), ("duplicate_detection", duplicate),
                             ("outcome_evidence_output_events", events), ("get_receipt", get), ("read_since", tail),
                             ("item_feedback", feedback), ("refresh_and_get_item_scores", scores),
                             ("outcomes_by_code_version", by_code_version), ("asset_usage_since", usage), ("find_by", find),
                             ("maintenance_report", maintenance)):
                step(name, fn)
        finally:
            step("cleanup", cleanup)
        return results


# ── BigQuery backend ──────────────────────────────────────────────────────────────────────────────────────
# The same receipts, in BigQuery tables (DDL: the canonical block above), for a shop whose warehouse is BigQuery and whose
# agents/gateways run on several hosts. Same method surface and results as the SQLite store (a parity test runs one scenario
# through both); the row folding is the shared _fold_* code, only reads/writes differ.
#
# Writes go through LOAD jobs, not streaming inserts: rows written by streaming (legacy tabledata.insertAll / the Storage Write API) sit in
# the streaming buffer and cannot be DELETEd/UPDATEd for up to ~30 minutes (the ~90-minute figure in the docs is for copy operations), which would break `enforce_retention` and score refreshes. A load job costs seconds, not milliseconds -- put an
# AsyncReceiptWriter in front of it on any hot path (the component does so with `async_writes: true`).

def _bq_iso(value: Any) -> Any:
    """BigQuery TIMESTAMP -> the ISO-8601 UTC string the SQLite store returns."""
    if isinstance(value, datetime):
        return (value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)).isoformat()
    return value


_EPOCH = "1970-01-01T00:00:00+00:00"
_BQ_RECEIPT_COLS = ("receipt_id", "created_at", "context_name", "context_version", "policy_version", "caller_id", "purpose", "query_hash",
                    "eligible_count", "excluded_count", "dagster_asset_key", "dagster_run_id", "trace_id", "mcp_session_id", "mcp_request_id",
                    "dagster_partition_key")
_BQ_TYPES = {"INT64": "INTEGER", "FLOAT64": "FLOAT", "TIMESTAMP": "TIMESTAMP", "STRING": "STRING"}


def _missing_columns_message(alters: list, errors: list) -> str:
    return ("create_tables=False, so the receipt tables are yours to manage, but they are missing a column this release writes. "
            "Run these statements once, then retry:\n  " + ";\n  ".join(alters) + ";\n"
            f"(the existence probe failed with: {errors[0][:200]!r}; if the table itself does not exist, create it first or set create_tables=True)")


# -- transient-failure handling shared by the BigQuery and SQL stores (classification table: README "Retries and failure handling") --
_PERMANENT_BUILTINS = (ValueError, TypeError, KeyError, LookupError, AttributeError, AssertionError, NotImplementedError, ImportError)
_PERMANENT_NAMES = frozenset({
    "ProgrammingError", "IntegrityError", "DataError", "NotSupportedError", "SyntaxError", "BadRequest", "NotFound", "Conflict",
    "Unauthorized", "Forbidden", "PermissionDenied", "InvalidArgument", "Unauthenticated", "AlreadyExists", "FailedPrecondition",
    "InvalidRequestError", "ArgumentError", "NoSuchTableError", "UniqueViolation", "ForeignKeyViolation", "UndefinedTable",
    "UndefinedColumn", "InsufficientPrivilege", "DuplicateReceiptError", "InvalidOperation"})
_TRANSIENT_NAMES = frozenset({
    # google.api_core.exceptions (BigQuery)
    "ServiceUnavailable", "InternalServerError", "TooManyRequests", "DeadlineExceeded", "GatewayTimeout", "BadGateway", "Aborted",
    "ResourceExhausted", "Unavailable", "RetryError",
    # lock / serialization failures of the transactional databases
    "DeadlockDetected", "SerializationFailure", "LockNotAvailable", "TransactionRollbackError"})
_LOST_NAMES = frozenset({"RequestError", "ConnectionError", "ConnectionResetError", "BrokenPipeError", "ConnectionAbortedError", "ConnectionRefusedError"})
_BQ_TRANSIENT_REASONS = frozenset({"ratelimitexceeded", "quotaexceeded", "backenderror", "internalerror", "jobbackoff", "jobratelimitexceeded"})
_HTTP_TRANSIENT = frozenset({429, 500, 502, 503, 504})
# numeric driver codes: Snowflake errno / MySQL errno
_CODES_LOST = frozenset({250001, 250003, 390111, 390112, 390114, 2002, 2003, 2006, 2013, 2055})
_CODES_TRANSIENT = frozenset({1213, 1205, 1040})
_CODES_TIMEOUT = frozenset({604, 1317, 3024})        # Snowflake statement timeout, MySQL query interrupted / max_execution_time
# SQLSTATEs: 08xxx connection exception; 40001/40P01 serialization failure / deadlock; 55P03 lock unavailable; 53300 too many connections
_STATES_LOST = frozenset({"57P01", "57P02", "57P03"})
_STATES_TRANSIENT = frozenset({"40001", "40P01", "55P03", "53300"})
_STATES_TIMEOUT = frozenset({"57014"})                # query_canceled (statement_timeout)
_DRIVER_ERROR_NAMES = frozenset({"OperationalError", "InterfaceError", "DatabaseError", "InternalError", "Error", "RequestError", "IOException"})
_MSG_LOST = ("connection reset", "server closed the connection", "connection already closed", "connection is closed", "connection was closed",
             "connection closed", "ssl syscall", "eof detected", "terminating connection", "could not connect", "connection refused",
             "connection timed out", "timeout expired", "no route to host", "could not receive data", "lost connection", "gone away",
             "broken pipe", "network is unreachable", "session expired", "invalid sessionhandle", "session no longer exists",
             "authentication token has expired", "connection lost")
_MSG_TRANSIENT = ("temporarily unavailable", "service unavailable", "too many requests", "database is locked", "database table is locked",
                  "deadlock", "could not serialize", "database system is starting up", "too many connections", "exceeded rate limits")


def _norm_codes(exc: BaseException) -> tuple[set, set]:
    """(numeric codes, SQLSTATE-like strings) an exception carries, wherever the driver put them."""
    nums: set = set()
    states: set = set()
    for attr in ("errno", "code", "status_code", "http_code", "status", "sqlite_errorcode", "pgcode", "sqlstate", "sqlcode"):
        value = getattr(exc, attr, None)
        if isinstance(value, bool):
            continue
        if isinstance(value, int):
            nums.add(value)
        elif isinstance(value, str) and value:
            if value.isdigit() and attr not in ("pgcode", "sqlstate"):
                nums.add(int(value))
            else:
                states.add(value.upper())
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        nums.add(status)
    if exc.args and isinstance(exc.args[0], int) and not isinstance(exc.args[0], bool):
        nums.add(exc.args[0])                      # pymysql: OperationalError(1213, "Deadlock ...")
    return nums, states


def _classify_error(exc: BaseException, unknown: str = "permanent") -> str:
    """``"transient"`` (retry), ``"connection_lost"`` (retry on a fresh connection), ``"timeout"`` (retry only if the work is idempotent)
    or ``"permanent"`` (never retry). Decided by class name / attributes / message so no vendor library is imported; ``unknown`` is what an
    error we cannot place counts as."""
    if isinstance(exc, _PERMANENT_BUILTINS):
        return "permanent"
    orig = getattr(exc, "orig", None)               # SQLAlchemy DBAPIError wraps the driver's exception
    if getattr(exc, "connection_invalidated", False):
        return "connection_lost"
    if isinstance(orig, BaseException) and orig is not exc:
        return _classify_error(orig, unknown)
    names = {c.__name__ for c in type(exc).__mro__}
    nums, states = _norm_codes(exc)
    reasons = {str(e.get("reason", "")).lower() for e in (getattr(exc, "errors", None) or []) if isinstance(e, dict)}
    try:
        text = str(exc).lower()
    except Exception:  # noqa: BLE001
        text = ""
    if reasons & _BQ_TRANSIENT_REASONS or ("Forbidden" in names and "exceeded rate limits" in text):
        return "transient"                          # BigQuery load-job / table-update rate limits arrive as 403
    if names & _TRANSIENT_NAMES:
        return "transient"
    if nums & _HTTP_TRANSIENT:
        return "transient"
    if nums & _CODES_LOST or any(s.startswith("08") for s in states) or states & _STATES_LOST:
        return "connection_lost"
    if nums & _CODES_TRANSIENT or states & _STATES_TRANSIENT:
        return "transient"
    if nums & _CODES_TIMEOUT or states & _STATES_TIMEOUT:
        return "timeout"
    if names & _LOST_NAMES:
        return "connection_lost"
    if names & _PERMANENT_NAMES:
        return "permanent"
    if names & _DRIVER_ERROR_NAMES:
        if any(m in text for m in _MSG_LOST):
            return "connection_lost"
        if any(m in text for m in _MSG_TRANSIENT):
            return "transient"
        return "permanent"                          # an OperationalError we cannot place (bad password, unknown database ...)
    if isinstance(exc, (TimeoutError, InterruptedError)):
        return "transient"
    if isinstance(exc, OSError):
        import errno as _errno

        lost = {_errno.ECONNRESET, _errno.EPIPE, _errno.ETIMEDOUT, _errno.ECONNREFUSED, _errno.ECONNABORTED, _errno.EHOSTUNREACH,
                _errno.ENETUNREACH, _errno.ENETDOWN}
        return "connection_lost" if getattr(exc, "errno", None) in lost else "permanent"
    return unknown


class _Retrier:
    """Retry with exponential backoff and full jitter. One instance per store; ``sleep`` and ``rng`` are injectable so tests never wait.

    ``run(fn)`` calls ``fn`` up to ``max_attempts`` times. Only the OUTERMOST ``run`` on a thread retries: a ``run`` nested inside ``fn``
    just calls through, so a retried multi-statement unit is retried as a unit and attempts never multiply (3 x 4 = 12).
    ``fn`` must be safe to re-run from the top (the stores make every unit idempotent)."""

    def __init__(self, max_attempts: int = 4, max_backoff_seconds: float = 20.0, *, base_backoff_seconds: float = 0.5,
                 sleep: Any = None, rng: random.Random | None = None):
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ValueError(f"retry_max_attempts must be an integer >= 1, got {max_attempts!r}")
        if isinstance(max_backoff_seconds, bool) or not isinstance(max_backoff_seconds, (int, float)) or max_backoff_seconds < 0 or max_backoff_seconds != max_backoff_seconds:
            raise ValueError(f"retry_max_backoff_seconds must be a number >= 0, got {max_backoff_seconds!r}")
        self.max_attempts, self.max_backoff_seconds, self.base_backoff_seconds = max_attempts, float(max_backoff_seconds), float(base_backoff_seconds)
        self._sleep = sleep or time.sleep
        self._rng = rng or random.Random()
        self._local = threading.local()

    def delay(self, attempt: int) -> float:
        """Full jitter: uniform(0, min(max_backoff, base * 2**(attempt-1))) for the wait after failed attempt number ``attempt``."""
        return self._rng.uniform(0.0, min(self.max_backoff_seconds, self.base_backoff_seconds * (2 ** (attempt - 1))))

    def _give_up(self, exc: BaseException, attempt: int, what: str, kind: str) -> None:
        note = (f"[context_receipt_store] {what} failed after {attempt} attempt(s) of max {self.max_attempts} "
                f"({kind}: {type(exc).__name__}); raising the original error")
        if hasattr(exc, "add_note"):
            exc.add_note(note)
        else:  # Python 3.10
            exc.__notes__ = [*getattr(exc, "__notes__", []), note]
        logger.error("context_receipt_store: %s", note)

    def run(self, fn: Any, *, idempotent: bool = True, what: str = "operation") -> Any:
        if getattr(self._local, "depth", 0):
            return fn()
        self._local.depth = 1
        try:
            attempt = 0
            while True:
                attempt += 1
                try:
                    return fn()
                except Exception as exc:  # noqa: BLE001
                    kind = _classify_error(exc)
                    if kind == "timeout":
                        kind = "transient" if idempotent else "permanent"
                    if kind == "permanent":
                        if attempt > 1:
                            self._give_up(exc, attempt, what, kind)
                        raise
                    if attempt >= self.max_attempts:
                        self._give_up(exc, attempt, what, kind)
                        raise
                    wait = self.delay(attempt)
                    # the exception CLASS only: its message can carry SQL text, parameters or connection details
                    logger.warning("context_receipt_store: transient %s during %s (attempt %d of %d), retrying in %.2fs",
                                   type(exc).__name__, what, attempt, self.max_attempts, wait)
                    self._sleep(wait)
        finally:
            self._local.depth = 0


class BigQueryContextReceiptStore(ContextReceiptStore):
    """Receipts in BigQuery. ``client_factory()`` returns a ``google.cloud.bigquery.Client`` or a context manager yielding one
    (dagster-gcp's ``BigQueryResource.get_client``)."""

    def __init__(self, dataset: str, *, client_factory: Any, table_prefix: str = "", create_tables: bool = True,
                 retry_max_attempts: int = 4, retry_max_backoff_seconds: float = 20.0, retry_sleep: Any = None,
                 retry_rng: random.Random | None = None):
        if not dataset or "." not in dataset.strip("`"):
            raise ValueError("dataset must be 'project.dataset'")
        self._retrier = _Retrier(retry_max_attempts, retry_max_backoff_seconds, sleep=retry_sleep, rng=retry_rng)
        self.dataset = dataset.strip("`")
        self.table_prefix = table_prefix
        self.database_path = f"bigquery://{self.dataset}/{table_prefix}"
        self._client_factory = client_factory
        self._create_tables = create_tables
        self._ready = False
        self._ready_lock = threading.Lock()

    # -- plumbing ---------------------------------------------------------------------------------------------
    def _t(self, name: str) -> str:
        return receipt_table(self.dataset, name, self.table_prefix)

    @contextmanager
    def _client(self) -> Iterator[Any]:
        made = self._client_factory()
        if hasattr(made, "__enter__"):
            with made as client:
                yield client
        else:
            yield made

    @staticmethod
    def _params(bq: Any, params: Mapping[str, Any]) -> list:
        out = []
        for name, value in params.items():
            if isinstance(value, (list, tuple)):
                out.append(bq.ArrayQueryParameter(name, "STRING", [str(v) for v in value]))
            elif isinstance(value, bool):
                out.append(bq.ScalarQueryParameter(name, "BOOL", value))
            elif isinstance(value, int):
                out.append(bq.ScalarQueryParameter(name, "INT64", value))
            elif isinstance(value, float):
                out.append(bq.ScalarQueryParameter(name, "FLOAT64", value))
            elif value is None:
                raise ValueError(f"BigQuery query parameters cannot be NULL (parameter {name!r} is None): "
                                 "write the NULL into the SQL text (IS NULL) instead of binding it")
            else:
                out.append(bq.ScalarQueryParameter(name, "STRING", str(value)))
        return out

    def _prepare(self) -> None:
        """``create_tables=True``: create/upgrade the tables. ``create_tables=False`` (you manage them): run only the column probe, once."""
        if self._create_tables:
            self.ensure_tables()
        else:
            self._verify_columns()

    def _verify_columns(self) -> None:
        with self._ready_lock:
            if self._ready:
                return
            missing, errors = [], []
            for probe, alter in receipt_column_upgrades(self.dataset, self.table_prefix):
                exc = self._probe_failure(probe)
                if exc is not None:
                    missing.append(alter)
                    errors.append(str(exc))
            if missing:
                raise RuntimeError(_missing_columns_message(missing, errors))
            self._ready = True

    def _ddl(self, sql: str) -> None:
        """One DDL / probe statement, retried on transient errors (every statement we send here is safe to re-run)."""
        def run() -> None:
            with self._client() as client:
                client.query(sql).result()
        self._retrier.run(run, what="BigQuery statement")

    def _probe_failure(self, probe: str) -> BaseException | None:
        """None if the probe ran; the error if it failed PERMANENTLY (column missing). A transient failure (already retried) is raised, never
        mistaken for a missing column."""
        try:
            self._ddl(probe)
            return None
        except Exception as exc:  # noqa: BLE001
            if _classify_error(exc) != "permanent":
                raise
            return exc

    def ensure_tables(self) -> None:
        with self._ready_lock:
            if self._ready:
                return
            for ddl in receipt_table_ddl(self.dataset, self.table_prefix):
                self._ddl(ddl)
            for probe, alter in receipt_column_upgrades(self.dataset, self.table_prefix):   # tables made by an older release
                if self._probe_failure(probe) is not None:      # column missing: the probe's SELECT fails
                    try:
                        self._ddl(alter)
                    except Exception:  # noqa: BLE001  (an ALTER retried after a lost ack says 'already exists': fine if the column is there now)
                        if self._probe_failure(probe) is not None:
                            raise
            self._ready = True

    def _query(self, sql: str, **params: Any) -> list:
        from google.cloud import bigquery as bq  # imported lazily: only the BigQuery backend needs it

        self._prepare()

        def run() -> list:
            with self._client() as client:
                job = client.query(sql, job_config=bq.QueryJobConfig(query_parameters=self._params(bq, params)))
                return [dict(r) for r in job.result()]
        return self._retrier.run(run, what="BigQuery query")

    def _load(self, table: str, rows: list, columns: Sequence[tuple], *, explicit_schema: bool = False) -> None:
        """Append ``rows`` (dicts) to ``table`` with a load job. ``columns``: [(name, bigquery_type)].

        By default NO ``schema=`` is sent: a WRITE_APPEND into an existing table uses the table's own schema. Our DDL creates NOT NULL (REQUIRED)
        columns, and a load job whose schema says NULLABLE for them would relax REQUIRED -> NULLABLE, which needs an explicit opt-in
        (``schema_update_options=ALLOW_FIELD_RELAXATION``) and fails otherwise. ``explicit_schema=True`` only for the all-NULLABLE staging table.

        NOT retried by itself: re-running a load whose ack was lost would append the rows twice. Every caller wraps it in a unit that is safe
        to re-run from the top (``record_retrieval``, ``_append_event``, ``_refresh_write``) and that unit owns the retry."""
        if not rows:
            return
        from google.cloud import bigquery as bq

        self._prepare()
        cfg_kw: dict[str, Any] = {"write_disposition": "WRITE_APPEND"}
        if explicit_schema:
            cfg_kw["schema"] = [bq.SchemaField(n, _BQ_TYPES[t]) for n, t in columns]
        cfg = bq.LoadJobConfig(**cfg_kw)
        with self._client() as client:
            client.load_table_from_json(rows, table.strip("`"), job_config=cfg).result()

    @staticmethod
    def _ts(value: Any) -> str:
        return value or _EPOCH

    # -- writes -----------------------------------------------------------------------------------------------
    def record_retrieval(self, *, context_name: str, items: Iterable[Mapping[str, Any]], excluded: Iterable[Mapping[str, Any]] = (),
                         context_version: str | None = None, policy_version: str | None = None, caller_id: str | None = None,
                         purpose: str | None = None, query_hash: str | None = None, eligible_count: int | None = None,
                         excluded_count: int | None = None, dagster_asset_key: str | None = None, dagster_run_id: str | None = None,
                         receipt_id: str | None = None, trace_id: str | None = None, mcp_session_id: str | None = None,
                         mcp_request_id: str | None = None, dagster_partition_key: str | None = None) -> str:
        receipt_id, norm_items, norm_excluded, excluded_count, caller_id, mcp_session_id = self._prepare_retrieval(
            context_name, items, excluded, eligible_count, excluded_count, receipt_id, caller_id, mcp_session_id)
        created_at = self._timestamp()                       # fixed before the retry loop: every attempt writes the same row
        attempts = {"n": 0}

        def write() -> str:
            attempts["n"] += 1
            # One round trip on the happy path: does the receipt exist (duplicate), and did a crashed earlier attempt leave
            # items behind (they are written before the receipt row, which is the commit marker)?
            seen = self._query(
                f"SELECT (SELECT COUNT(1) FROM {self._t('context_receipts')} WHERE receipt_id = @r) AS r, "
                f"(SELECT COUNT(1) FROM {self._t('context_receipt_items')} WHERE receipt_id = @r) AS i, "
                f"(SELECT COUNT(1) FROM {self._t('context_receipt_excluded')} WHERE receipt_id = @r) AS e", r=receipt_id)[0]
            if seen["r"]:
                if attempts["n"] > 1 and self._receipt_is_ours(receipt_id, context_name, query_hash):
                    return receipt_id           # an earlier attempt committed and only its acknowledgement was lost
                raise DuplicateReceiptError(f"receipt already exists: {receipt_id}")
            if seen["i"]:
                self._query(f"DELETE FROM {self._t('context_receipt_items')} WHERE receipt_id = @r", r=receipt_id)
            if seen["e"]:
                self._query(f"DELETE FROM {self._t('context_receipt_excluded')} WHERE receipt_id = @r", r=receipt_id)
            src = ("source_asset_key", "source_version", "source_partition", "source_code_version")
            self._load(self._t("context_receipt_items"), [{"receipt_id": receipt_id, **i} for i in norm_items],
                       [("receipt_id", "STRING"), ("item_id", "STRING"), *[(c, "STRING") for c in src], ("rank", "INT64"), ("score", "FLOAT64"), ("selection", "STRING")])
            self._load(self._t("context_receipt_excluded"), [{"receipt_id": receipt_id, **e} for e in norm_excluded],
                       [("receipt_id", "STRING"), ("item_id", "STRING"), ("reason", "STRING"), *[(c, "STRING") for c in src]])
            values = dict(zip(_BQ_RECEIPT_COLS, (receipt_id, created_at, context_name, context_version, policy_version, caller_id, purpose,
                                                 query_hash, eligible_count, excluded_count, dagster_asset_key, dagster_run_id, trace_id,
                                                 mcp_session_id, mcp_request_id, dagster_partition_key)))
            self._load(self._t("context_receipts"), [values],
                       [(c, "TIMESTAMP" if c == "created_at" else "INT64" if c.endswith("_count") else "STRING") for c in _BQ_RECEIPT_COLS])
            return receipt_id

        self._prepare()
        return self._retrier.run(write, what="record_retrieval")

    def _receipt_is_ours(self, receipt_id: str, context_name: str, query_hash: str | None) -> bool:
        """After a retry found the receipt already there: is it the one we were writing (lost ack) or somebody else's with the same id?"""
        rows = self._query(f"SELECT context_name, query_hash FROM {self._t('context_receipts')} WHERE receipt_id = @r", r=receipt_id)
        return bool(rows) and rows[0]["context_name"] == context_name and rows[0]["query_hash"] == query_hash

    def _append_event(self, receipt_id: str, event_type: str, payload: Mapping[str, Any]) -> None:
        # event_id and timestamp are fixed BEFORE the retry loop, and the table has no uniqueness, so each attempt checks whether
        # this event_id already landed (a load job that succeeded but whose acknowledgement was lost) before loading it.
        row = {"event_id": str(uuid.uuid4()), "receipt_id": receipt_id, "event_type": event_type, "occurred_at": self._timestamp(),
               "payload_json": json.dumps(payload, sort_keys=True, separators=(",", ":"))}

        def write() -> None:
            if not self._query(f"SELECT 1 AS x FROM {self._t('context_receipts')} WHERE receipt_id = @r LIMIT 1", r=receipt_id):
                raise KeyError(f"unknown context receipt: {receipt_id}")
            if self._query(f"SELECT 1 AS x FROM {self._t('context_receipt_events')} WHERE event_id = @e LIMIT 1", e=row["event_id"]):
                return
            self._load(self._t("context_receipt_events"), [row],
                       [("event_id", "STRING"), ("receipt_id", "STRING"), ("event_type", "STRING"), ("occurred_at", "TIMESTAMP"), ("payload_json", "STRING")])

        self._prepare()
        self._retrier.run(write, what="append_event")

    # -- reads ------------------------------------------------------------------------------------------------
    def get_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        rows = self._query(f"SELECT * FROM {self._t('context_receipts')} WHERE receipt_id = @r", r=receipt_id)
        if not rows:
            return None
        items = self._query(
            f"SELECT item_id, source_asset_key, source_version, source_partition, source_code_version, rank, score, selection "
            f"FROM {self._t('context_receipt_items')} WHERE receipt_id = @r ORDER BY rank, item_id", r=receipt_id)
        excluded = self._query(
            f"SELECT item_id, reason, source_asset_key, source_version, source_partition, source_code_version "
            f"FROM {self._t('context_receipt_excluded')} WHERE receipt_id = @r ORDER BY item_id", r=receipt_id)
        events = self._query(
            f"SELECT event_id, event_type, occurred_at, payload_json FROM {self._t('context_receipt_events')} "
            f"WHERE receipt_id = @r ORDER BY occurred_at, event_id", r=receipt_id)
        result = {k: (_bq_iso(v) if k == "created_at" else v) for k, v in rows[0].items()}
        result["items"], result["excluded"] = items, excluded
        result["events"] = [{"event_id": e["event_id"], "event_type": e["event_type"], "occurred_at": _bq_iso(e["occurred_at"]),
                             "payload": json.loads(e["payload_json"])} for e in events]
        return result

    @staticmethod
    def _page(rows: list, key: str, limit: int) -> list:
        """BigQuery has no row position; cursors are microsecond timestamps. A page that ends mid-microsecond would lose the
        rest of that microsecond on resume, so a full page drops its trailing tie group (unless it is the whole page)."""
        if len(rows) < limit:
            return rows
        last = rows[-1][key]
        kept = [r for r in rows if r[key] != last]
        return kept or rows

    def read_since(self, receipt_cursor: int = 0, event_cursor: int = 0, limit: int = 1000) -> dict[str, Any]:
        """Same contract as the SQLite store; cursors are microseconds since the epoch of ``created_at`` / ``occurred_at``."""
        receipts = self._page(self._query(
            f"SELECT UNIX_MICROS(created_at) AS pos, * FROM {self._t('context_receipts')} WHERE UNIX_MICROS(created_at) > @c "
            f"ORDER BY pos, receipt_id LIMIT @n", c=int(receipt_cursor), n=int(limit)), "pos", int(limit))
        ids = [r["receipt_id"] for r in receipts]
        items = self._query(f"SELECT * FROM {self._t('context_receipt_items')} WHERE receipt_id IN UNNEST(@ids)", ids=ids) if ids else []
        excluded = self._query(f"SELECT * FROM {self._t('context_receipt_excluded')} WHERE receipt_id IN UNNEST(@ids)", ids=ids) if ids else []
        events = self._page(self._query(
            f"SELECT UNIX_MICROS(occurred_at) AS pos, event_id, receipt_id, event_type, occurred_at, payload_json "
            f"FROM {self._t('context_receipt_events')} WHERE UNIX_MICROS(occurred_at) > @c ORDER BY pos, event_id LIMIT @n",
            c=int(event_cursor), n=int(limit)), "pos", int(limit))
        outcome_assets: dict[str, list[tuple[str, str | None, str | None]]] = {}
        if any(e["event_type"] == "outcome" for e in events):
            oids = sorted({e["receipt_id"] for e in events if e["event_type"] == "outcome"})
            for row in self._query(
                f"SELECT DISTINCT receipt_id, source_asset_key, source_partition, source_code_version FROM {self._t('context_receipt_items')} "
                f"WHERE receipt_id IN UNNEST(@ids) AND source_asset_key IS NOT NULL", ids=oids):
                outcome_assets.setdefault(row["receipt_id"], []).append((row["source_asset_key"], row["source_partition"], row["source_code_version"]))
        by_receipt: dict[str, dict[str, Any]] = {}
        for row in receipts:
            record = {k: (_bq_iso(v) if k == "created_at" else v) for k, v in row.items() if k != "pos"}
            record["items"], record["excluded"] = [], []
            by_receipt[row["receipt_id"]] = record
        for row in items:
            by_receipt[row["receipt_id"]]["items"].append(row)
        for row in excluded:
            by_receipt[row["receipt_id"]]["excluded"].append(row)
        outcomes = []
        for row in events:
            if row["event_type"] != "outcome":
                continue
            payload = json.loads(row["payload_json"])
            payload["receipt_id"] = row["receipt_id"]
            payload["sources"] = outcome_assets.get(row["receipt_id"], [])
            outcomes.append(payload)
        return {"receipts": [by_receipt[r["receipt_id"]] for r in receipts], "outcomes": outcomes,
                "events": [{**{k: row[k] for k in ("event_id", "receipt_id", "event_type", "payload_json")}, "occurred_at": _bq_iso(row["occurred_at"])} for row in events],
                "receipt_cursor": receipts[-1]["pos"] if receipts else receipt_cursor,
                "event_cursor": events[-1]["pos"] if events else event_cursor}

    def _events_for(self, ids: list, types: str) -> list:
        out: list = []
        for start in range(0, len(ids), 5000):
            out.extend(self._query(
                f"SELECT receipt_id, event_type, payload_json FROM {self._t('context_receipt_events')} "
                f"WHERE event_type IN ({types}) AND receipt_id IN UNNEST(@ids) ORDER BY occurred_at, event_id", ids=ids[start:start + 5000]))
        return out

    def refresh_item_scores(self, prior_strength: float = 5.0) -> int:
        if prior_strength < 0:
            raise ValueError("prior_strength must be >= 0")
        items = self._query(f"SELECT receipt_id, item_id FROM {self._t('context_receipt_items')}")
        events = self._query(
            f"SELECT receipt_id, event_type, payload_json FROM {self._t('context_receipt_events')} "
            f"WHERE event_type IN ('outcome', 'evidence', 'outcome_approval', 'outcome_retraction') ORDER BY occurred_at, event_id")
        stats = _fold_item_scores(items, events)
        now = self._timestamp()
        rows = [{"item_id": item, "retrievals": int(n), "outcome_weight": w, "outcome_sum": total,
                 "prior": total / (w + prior_strength) if (w + prior_strength) else 0.0, "updated_at": now}
                for item, (n, w, total) in stats.items()]
        if not rows:
            return 0
        self._prepare()
        self._retrier.run(lambda: self._refresh_write(rows), what="refresh_item_scores")
        return len(stats)

    def _refresh_write(self, rows: list) -> None:
        """Stage + MERGE as ONE re-runnable unit: each attempt gets a fresh staging table, so a retried attempt can never double-load one
        (that would make the MERGE fail with 'must match at most one source row')."""
        # Per-call staging table (uuid suffix) + one MERGE: readers never see a half-written score table, and concurrent refreshes
        # never share (and interleave rows in) a staging table, which would make the MERGE fail with "must match at most one source row".
        scores = receipt_table(self.dataset, "context_item_scores", self.table_prefix)
        head, _, tail = scores.rpartition("context_item_scores")
        staging = f"{head}context_item_scores_staging_{uuid.uuid4().hex[:12]}{tail}"
        # explicit, all-NULLABLE columns: the staging load below declares NULLABLE fields, and whether CREATE TABLE ... AS SELECT
        # would carry REQUIRED over from the scores table is not something the docs settle
        self._query(f"CREATE TABLE {staging} (item_id STRING, retrievals INT64, outcome_weight FLOAT64, "
                    f"outcome_sum FLOAT64, prior FLOAT64, updated_at TIMESTAMP)")
        try:
            self._load(staging, rows, [("item_id", "STRING"), ("retrievals", "INT64"), ("outcome_weight", "FLOAT64"), ("outcome_sum", "FLOAT64"),
                                       ("prior", "FLOAT64"), ("updated_at", "TIMESTAMP")],
                       explicit_schema=True)
            self._query(
                f"MERGE {self._t('context_item_scores')} t USING {staging} s ON t.item_id = s.item_id "
                f"WHEN MATCHED THEN UPDATE SET retrievals = s.retrievals, outcome_weight = s.outcome_weight, outcome_sum = s.outcome_sum, "
                f"prior = s.prior, updated_at = s.updated_at "
                f"WHEN NOT MATCHED THEN INSERT (item_id, retrievals, outcome_weight, outcome_sum, prior, updated_at) "
                f"VALUES (s.item_id, s.retrievals, s.outcome_weight, s.outcome_sum, s.prior, s.updated_at)")
        finally:
            try:
                self._query(f"DROP TABLE IF EXISTS {staging}")
            except Exception:  # noqa: BLE001  (never mask the real error; a leftover uuid-named staging table is harmless)
                pass


    def get_item_scores(self, item_ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        ids = list(item_ids)
        if not ids:
            return {}
        rows = self._query(f"SELECT * FROM {self._t('context_item_scores')} WHERE item_id IN UNNEST(@ids)", ids=ids)
        return {r["item_id"]: {**r, "updated_at": _bq_iso(r["updated_at"])} for r in rows}

    def item_feedback(self, asset_key: str, *, since: str = "", code_version: str | None = None) -> dict[str, dict[str, Any]]:
        item_where = "i.source_asset_key = @a AND r.created_at >= TIMESTAMP(@since)"
        excl_where = "e.source_asset_key = @a AND r.created_at >= TIMESTAMP(@since)"
        params: dict[str, Any] = {"a": asset_key, "since": self._ts(since)}
        if code_version is not None:
            item_where += " AND COALESCE(i.source_code_version, 'unknown') = @cv"
            excl_where += " AND COALESCE(e.source_code_version, 'unknown') = @cv"
            params["cv"] = code_version
        item_rows = self._query(
            f"SELECT DISTINCT i.receipt_id AS receipt_id, i.item_id AS item_id, r.created_at AS created_at "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id WHERE {item_where}", **params)
        for row in item_rows:
            row["created_at"] = _bq_iso(row["created_at"])
        excl_rows = self._query(
            f"SELECT e.item_id AS item_id, e.reason AS reason FROM {self._t('context_receipt_excluded')} e "
            f"JOIN {self._t('context_receipts')} r ON r.receipt_id = e.receipt_id WHERE {excl_where}", **params)
        events = self._events_for(sorted({r["receipt_id"] for r in item_rows}), "'outcome', 'evidence', 'outcome_approval', 'outcome_retraction'")
        return _fold_item_feedback(item_rows, excl_rows, events)

    def recent_outcomes(self, asset_key: str, *, limit: int = 20, since: str = "") -> list[dict[str, Any]]:
        item_rows = self._query(
            f"SELECT i.receipt_id AS receipt_id, i.item_id AS item_id, i.source_partition AS source_partition "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id "
            f"WHERE i.source_asset_key = @a AND r.created_at >= TIMESTAMP(@since)", a=asset_key, since=self._ts(since))
        ids = sorted({r["receipt_id"] for r in item_rows})
        events: list[Any] = []
        for start in range(0, len(ids), 5000):
            events.extend(self._query(
                f"SELECT receipt_id AS receipt_id, occurred_at AS occurred_at, payload_json AS payload_json "
                f"FROM {self._t('context_receipt_events')} WHERE event_type IN ('outcome', 'outcome_retraction') AND receipt_id IN UNNEST(@ids) "
                f"ORDER BY occurred_at DESC LIMIT @lim", ids=ids[start:start + 5000], lim=limit))
        for ev in events:
            ev["occurred_at"] = _bq_iso(ev["occurred_at"])
        events.sort(key=lambda e: e["occurred_at"], reverse=True)
        return _fold_recent_outcomes(item_rows, events, limit)

    def asset_usage_since(self, asset_key: str, since: str) -> dict[str, Any]:
        rows = self._query(
            f"SELECT i.receipt_id AS receipt_id, i.source_partition AS source_partition, i.source_version AS source_version "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id "
            f"WHERE i.source_asset_key = @a AND r.created_at >= TIMESTAMP(@since)", a=asset_key, since=self._ts(since))
        ids = sorted({r["receipt_id"] for r in rows})
        events = self._events_for(ids, "'outcome', 'output_attached', 'evidence', 'outcome_approval', 'outcome_retraction'")
        return _fold_asset_usage(rows, events, ids)

    def _code_version_rows_events(self, asset_key: str, since: str = "") -> tuple[Any, Any]:
        rows = self._query(
            f"SELECT DISTINCT i.receipt_id AS receipt_id, COALESCE(i.source_code_version, 'unknown') AS cv "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id "
            f"WHERE i.source_asset_key = @a AND r.created_at >= TIMESTAMP(@since)", a=asset_key, since=self._ts(since))
        return rows, self._events_for(sorted({r["receipt_id"] for r in rows}), "'outcome', 'outcome_approval', 'outcome_retraction'")

    def outcome_samples_by_code_version(self, asset_key: str, since: str = "") -> dict[str, list[float]]:
        return _fold_outcome_samples_by_code_version(*self._code_version_rows_events(asset_key, since))

    def outcomes_by_code_version(self, asset_key: str, since: str = "") -> dict[str, dict[str, Any]]:
        return _fold_outcomes_by_code_version(*self._code_version_rows_events(asset_key, since))

    def derive_implicit_outcomes(self, *, window_seconds: float = 120.0, since: str | None = None) -> int:
        rows = self._query(
            f"SELECT receipt_id, created_at, caller_id, mcp_session_id, query_hash FROM {self._t('context_receipts')} "
            f"WHERE mcp_session_id IS NOT NULL AND query_hash IS NOT NULL AND created_at >= TIMESTAMP(@since) ORDER BY created_at, receipt_id",
            since=self._ts(since))
        existing = {json.loads(r["payload_json"]).get("outcome_ref") for r in self._query(
            f"SELECT payload_json FROM {self._t('context_receipt_events')} WHERE event_type = 'outcome'")}
        previous: dict[tuple[str, str | None], Any] = {}
        created = 0
        for row in rows:
            key = (row["mcp_session_id"], row["caller_id"])
            prior = previous.get(key)
            previous[key] = row
            if prior is None or prior["query_hash"] == row["query_hash"]:
                continue
            gap = (_as_datetime(_bq_iso(row["created_at"])) - _as_datetime(_bq_iso(prior["created_at"]))).total_seconds()
            ref = f"implicit:reformulated:{row['receipt_id']}"
            if gap <= window_seconds and ref not in existing:
                self.record_outcome(prior["receipt_id"], signal="reformulated", source="implicit", outcome_ref=ref)
                created += 1
        return created

    def enforce_retention(self, retention_days: Mapping[str, float | None], *, now: datetime | None = None,
                          default_days: float | None = None) -> dict[str, int]:
        limits = {k: float(v) for k, v in retention_days.items() if v}
        if default_days is not None and default_days <= 0:
            raise ValueError("default_days must be positive or None")
        if not limits and not default_days:
            return {"receipts_deleted": 0}
        now = now or datetime.now(timezone.utc)
        cutoff = (now - timedelta(days=min([*limits.values(), *([float(default_days)] if default_days else [])]))).isoformat()
        candidates = self._query(f"SELECT receipt_id, created_at FROM {self._t('context_receipts')} WHERE created_at < TIMESTAMP(@c)", c=cutoff)
        ids = [c["receipt_id"] for c in candidates]
        assets: dict[str, set] = {}
        for start in range(0, len(ids), 5000):
            for row in self._query(
                f"SELECT receipt_id, source_asset_key FROM {self._t('context_receipt_items')} WHERE receipt_id IN UNNEST(@ids) AND source_asset_key IS NOT NULL "
                f"UNION DISTINCT SELECT receipt_id, source_asset_key FROM {self._t('context_receipt_excluded')} WHERE receipt_id IN UNNEST(@ids) AND source_asset_key IS NOT NULL",
                ids=ids[start:start + 5000]):
                assets.setdefault(row["receipt_id"], set()).add(row["source_asset_key"])
        doomed = []
        for row in candidates:
            limit = _receipt_limit(assets.get(row["receipt_id"], ()), limits, default_days)
            if limit and _as_datetime(_bq_iso(row["created_at"])) + timedelta(days=limit) <= now:
                doomed.append(row["receipt_id"])
        self.delete_receipts(doomed)
        return {"receipts_deleted": len(doomed)}

    def delete_receipts(self, receipt_ids: Iterable[str]) -> int:
        ids = sorted({str(i) for i in receipt_ids})
        existed = 0
        for start in range(0, len(ids), 5000):
            batch = ids[start:start + 5000]
            existed += self._query(f"SELECT COUNT(1) AS n FROM {self._t('context_receipts')} WHERE receipt_id IN UNNEST(@ids)", ids=batch)[0]["n"]
            for table in ("context_receipt_events", "context_receipt_excluded", "context_receipt_items", "context_receipts"):
                self._query(f"DELETE FROM {self._t(table)} WHERE receipt_id IN UNNEST(@ids)", ids=batch)
        return existed

    def delete_item_scores(self, item_ids: Iterable[str]) -> int:
        ids = sorted({str(i) for i in item_ids})
        existed = 0
        for start in range(0, len(ids), 5000):
            batch = ids[start:start + 5000]
            existed += self._query(f"SELECT COUNT(1) AS n FROM {self._t('context_item_scores')} WHERE item_id IN UNNEST(@ids)", ids=batch)[0]["n"]
            self._query(f"DELETE FROM {self._t('context_item_scores')} WHERE item_id IN UNNEST(@ids)", ids=batch)
        return existed

    def _selftest_cursors(self) -> tuple[int, int]:
        micros = int((datetime.now(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)) / timedelta(microseconds=1)) - 5_000_000
        return micros, micros

    def find_by_assets(self, targets: Mapping[str, Iterable[str] | None]) -> dict[str, list[str]]:
        exact: set[str] = set()
        unknown: set[str] = set()
        for asset_key, partitions in targets.items():
            rows = self._query(f"SELECT DISTINCT receipt_id, source_partition FROM {self._t('context_receipt_items')} WHERE source_asset_key = @a", a=asset_key)
            wanted = None if partitions is None else set(partitions)
            for row in rows:
                if wanted is None or row["source_partition"] in wanted:
                    exact.add(row["receipt_id"])
                elif row["source_partition"] is None:
                    unknown.add(row["receipt_id"])
        return {"receipt_ids": sorted(exact), "partition_unknown": sorted(unknown - exact)}

    def find_by_item(self, item_id: str) -> list[str]:
        return [r["receipt_id"] for r in self._query(
            f"SELECT DISTINCT receipt_id FROM {self._t('context_receipt_items')} WHERE item_id = @i ORDER BY receipt_id", i=item_id)]

    def find_by_source_asset(self, asset_key: str) -> list[str]:
        return [r["receipt_id"] for r in self._query(
            f"SELECT DISTINCT receipt_id FROM {self._t('context_receipt_items')} WHERE source_asset_key = @a ORDER BY receipt_id", a=asset_key)]

    def receipts_for_partition(self, dagster_asset_key: str, partition_key: str | None) -> list[str]:
        where = "dagster_partition_key IS NULL" if partition_key is None else "dagster_partition_key = @p"
        params = {"a": dagster_asset_key} if partition_key is None else {"a": dagster_asset_key, "p": partition_key}
        return [r["receipt_id"] for r in self._query(
            f"SELECT receipt_id FROM {self._t('context_receipts')} WHERE dagster_asset_key = @a AND {where} ORDER BY receipt_id", **params)]


# ── Generic SQL backend (SQLAlchemy) ─────────────────────────────────────────────────────────────────────
# The same receipts in any database SQLAlchemy can reach: Postgres, MySQL/MariaDB, Snowflake, Databricks, DuckDB, SQLite, ...
# One class, portable SQL (bound parameters, expanding IN lists, no vendor functions); the dialect decides table quoting and
# column types via the canonical block above. The row folding is the shared _fold_* code, so results match the other stores
# (a parity test runs one scenario through each). Writes use one transaction per call where the database has them.

_SQL_DRIVER_HINTS = {  # URL scheme -> what to pip install (these drivers are optional: only the backend you use needs one)
    "postgresql": "sqlalchemy psycopg2-binary (or psycopg[binary])", "postgres": "sqlalchemy psycopg2-binary (or psycopg[binary])", "mysql": "sqlalchemy pymysql",
    "mariadb": "sqlalchemy pymysql", "snowflake": "sqlalchemy snowflake-sqlalchemy", "databricks": "sqlalchemy databricks-sqlalchemy",
    "duckdb": "sqlalchemy duckdb-engine", "sqlite": "sqlalchemy",
}


def _create_sql_engine(url: str, **engine_kwargs: Any) -> Any:
    """``sqlalchemy.create_engine`` with an actionable error when the SQLAlchemy driver for this database is not installed."""
    scheme = url.split(":", 1)[0].split("+", 1)[0].lower()
    hint = _SQL_DRIVER_HINTS.get(scheme)
    try:
        import sqlalchemy

        try:
            return sqlalchemy.create_engine(url, **engine_kwargs)
        except ModuleNotFoundError as exc:
            # SQLAlchemy 2.1 made psycopg (v3) the default for a bare postgresql:// URL; psycopg2-binary users have the older driver
            if scheme in ("postgresql", "postgres") and "+" not in url.split(":", 1)[0] and getattr(exc, "name", "") == "psycopg":
                return sqlalchemy.create_engine("postgresql+psycopg2:" + url.split(":", 1)[1], **engine_kwargs)
            raise
    except (ImportError, Exception) as exc:  # noqa: BLE001  (NoSuchModuleError subclasses Exception, not ImportError)
        missing = isinstance(exc, ImportError) or type(exc).__name__ == "NoSuchModuleError"
        if missing and hint:
            raise ImportError(f"backend: sql with a {scheme!r} URL needs its SQLAlchemy driver, which is not installed: "
                              f"pip install {hint}  (underlying error: {exc})") from exc
        raise


_SQL_DIALECT_NAMES = {"postgresql": "postgres", "postgres": "postgres", "mysql": "mysql", "mariadb": "mysql", "sqlite": "sqlite",
                      "duckdb": "duckdb", "snowflake": "snowflake", "databricks": "databricks"}


# -- SQL execution layer: one SQL text with `:name` / `IN :ids` binds, two ways to run it (SQLAlchemy engine, or a plain PEP-249 connection) --
_PARAMSTYLES = ("qmark", "numeric", "named", "format", "pyformat")
_NAME_START = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_")
_NAME_CHARS = _NAME_START | set("0123456789")


def _convert_sql_params(sql: str, params: Mapping[str, Any] | None, paramstyle: str) -> tuple[str, Any]:
    """Rewrite this store's ``:name`` binds into a PEP-249 ``paramstyle`` and return ``(sql, params)`` (a list for qmark/numeric/format,
    a dict for named/pyformat). A list value expands in place: ``IN :ids`` -> ``IN (?, ?, ?)`` / ``IN (%(ids_0)s, %(ids_1)s, ...)``; an
    empty list becomes ``(NULL)`` (matches nothing). Left untouched: single-quoted strings, double-quoted and backtick identifiers,
    ``--`` and ``/* */`` comments, ``::`` casts and a colon glued to a preceding word (``col:field``, Snowflake path syntax). For
    format/pyformat a literal ``%`` in the SQL is doubled, as those drivers require. Unknown ``:name`` -> ValueError; extra params are
    ignored. Backslash-escaped quotes inside string literals are not understood (this store's own SQL has none)."""
    if paramstyle not in _PARAMSTYLES:
        raise ValueError(f"unsupported paramstyle {paramstyle!r}; supported: {list(_PARAMSTYLES)}")
    # NaN/inf have no portable SQL literal (Snowflake would render a bare `nan` and read it as a column) -> store NULL
    params = {k: (None if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))) else v) for k, v in dict(params or {}).items()}
    escape = paramstyle in ("format", "pyformat")
    out: list[str] = []
    ordered: list[Any] = []
    named: dict[str, Any] = {}

    def place(key: str, value: Any) -> str:
        if paramstyle == "qmark":
            ordered.append(value)
            return "?"
        if paramstyle == "numeric":
            ordered.append(value)
            return f":{len(ordered)}"
        if paramstyle == "format":
            ordered.append(value)
            return "%s"
        named[key] = value
        return f":{key}" if paramstyle == "named" else f"%({key})s"

    def lit(text: str) -> str:
        return text.replace("%", "%%") if escape else text

    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'\"`":
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:   # doubled quote is an escaped quote
                        j += 2
                        continue
                    break
                j += 1
            out.append(lit(sql[i:j + 1]))
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            out.append(lit(sql[i:j]))
            i = j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append(lit(sql[i:j]))
            i = j
        elif c == ":":
            if sql.startswith("::", i):
                out.append("::")
                i += 2
                continue
            j = i + 1
            while j < n and sql[j] in _NAME_CHARS:
                j += 1
            prev_is_word = i > 0 and sql[i - 1] in _NAME_CHARS
            if j == i + 1 or sql[i + 1] not in _NAME_START or prev_is_word:
                out.append(":")
                i += 1
                continue
            name = sql[i + 1:j]
            if name not in params:
                raise ValueError(f"SQL parameter :{name} has no value (given: {sorted(params)})")
            value = params[name]
            if isinstance(value, (list, tuple, set, frozenset)):
                values = list(value)
                if not values:
                    out.append("(NULL)")
                else:
                    keys = [f"{name}_{k}" for k in range(len(values))]
                    clash = [k for k in keys if k in params]
                    if clash:
                        raise ValueError(f"expanded parameter names {clash} collide with existing parameters")
                    out.append("(" + ", ".join(place(k, v) for k, v in zip(keys, values)) + ")")
            else:
                out.append(place(name, value))
            i = j
        else:
            j = i + 1
            while j < n and sql[j] not in "'\"`-/:":
                j += 1
            out.append(lit(sql[i:j]))
            i = j
    return "".join(out), (named if paramstyle in ("named", "pyformat") else ordered)


class _SaTx:
    def __init__(self, conn: Any):
        self._conn = conn

    def execute(self, sql: str, params: Mapping[str, Any] | None = None) -> list:
        import sqlalchemy as sa

        params = dict(params or {})
        stmt = sa.text(sql)
        lists = [k for k, v in params.items() if isinstance(v, (list, tuple))]
        if lists:
            stmt = stmt.bindparams(*[sa.bindparam(k, expanding=True) for k in lists])
        result = self._conn.execute(stmt, params)
        return [dict(r._mapping) for r in result] if result.returns_rows else []

    def executemany(self, sql: str, rows: list) -> None:
        import sqlalchemy as sa

        if rows:
            self._conn.execute(sa.text(sql), rows)


class _SaExecutor:
    """SQLAlchemy engine: one ``engine.begin()`` transaction per ``transaction()``."""

    def __init__(self, engine_getter: Any):
        self._get = engine_getter

    @property
    def engine(self) -> Any:
        return self._get()

    @property
    def dialect_name(self) -> str:
        return self.engine.dialect.name

    @contextmanager
    def transaction(self, single: bool = False) -> Iterator[_SaTx]:
        with self.engine.begin() as conn:
            yield _SaTx(conn)


# How each dialect's DBAPI connection behaves, unless the caller overrides ``transaction_mode``:
#   "dbapi": implicit transaction, ends with conn.commit()/rollback()  (sqlite3, psycopg2, pymysql)
#   "sql":   the connection autocommits, so atomicity is BEGIN ... COMMIT/ROLLBACK statements (snowflake.connector's default is
#            autocommit=True; duckdb autocommits and its rollback() raises when no transaction is active)
#   "none":  no multi-statement transactions at all (Databricks SQL warehouses): every statement stands alone. record_retrieval's
#            ordering (items, then the receipt row last as the commit marker) is what keeps a crashed write invisible.
_MERGE_DIALECTS = ("databricks",)   # refresh_item_scores: staging table + one atomic MERGE (the only dialect here with no transactions)
_TX_MODES = {"sqlite": "dbapi", "postgres": "dbapi", "mysql": "dbapi", "snowflake": "sql", "duckdb": "sql", "databricks": "none"}


def _driver_paramstyle(conn: Any) -> str | None:
    """``paramstyle`` of the driver module that produced ``conn`` (PEP 249 requires it at module level): try the connection class's module
    and each parent package (``snowflake.connector.connection`` -> ``snowflake.connector``), also without a leading underscore (``_duckdb``)."""
    parts = type(conn).__module__.split(".")
    for end in range(len(parts), 0, -1):
        dotted = ".".join(parts[:end])
        for name in (dotted, dotted.lstrip("_")):
            style = getattr(sys.modules.get(name), "paramstyle", None)
            if style in _PARAMSTYLES:
                return style
    return None


class _DbapiTx:
    """One cursor for the whole transaction: ``duckdb``'s ``connection.cursor()`` is a separate connection with its own transaction state,
    so BEGIN / statements / COMMIT must all go through the same cursor object."""

    def __init__(self, conn: Any, paramstyle: str):
        self._conn, self._style, self._cur = conn, paramstyle, None

    def _cursor(self) -> Any:
        if self._cur is None:
            self._cur = self._conn.cursor()
        return self._cur

    def close(self) -> None:
        if self._cur is not None:
            try:
                self._cur.close()
            except Exception:  # noqa: BLE001
                pass
            self._cur = None

    def execute(self, sql: str, params: Mapping[str, Any] | None = None) -> list:
        if params:
            sql, bound = _convert_sql_params(sql, params, self._style)
        else:
            _convert_sql_params(sql, {}, self._style)    # a stray :name with no value is an error, not a silent literal
            bound = None
        cur = self._cursor()
        if bound is None:
            cur.execute(sql)
        else:
            cur.execute(sql, bound)
        if cur.description is None:
            return []
        names = [d[0].lower() for d in cur.description]       # Snowflake reports UPPERCASE
        return [dict(zip(names, row)) for row in cur.fetchall()]

    def executemany(self, sql: str, rows: list) -> None:
        if not rows:
            return
        bound = [_convert_sql_params(sql, r, self._style) for r in rows]
        self._cursor().executemany(bound[0][0], [b[1] for b in bound])


class _DbapiExecutor:
    """A plain PEP-249 connection: ``connect`` is a zero-argument callable returning a connection. One connection per thread (the async
    writer thread and the caller never share one), opened on first use. A connection is discarded (and closed) when a call fails with a
    connection-lost error, when a rollback fails, or when it is older than ``max_age_seconds``; the next call reconnects through the factory."""

    def __init__(self, connect: Any, dialect: str, paramstyle: str | None = None, transaction_mode: str | None = None,
                 max_age_seconds: float | None = None, clock: Any = None):
        if paramstyle is not None and paramstyle not in _PARAMSTYLES:
            raise ValueError(f"unsupported paramstyle {paramstyle!r}; supported: {list(_PARAMSTYLES)}")
        if transaction_mode is not None and transaction_mode not in ("dbapi", "sql", "none"):
            raise ValueError("transaction_mode must be 'dbapi', 'sql' or 'none'")
        if max_age_seconds is not None and (isinstance(max_age_seconds, bool) or not isinstance(max_age_seconds, (int, float)) or max_age_seconds <= 0):
            raise ValueError(f"connection_max_age_seconds must be a positive number or None, got {max_age_seconds!r}")
        self._connect, self.dialect_name = connect, dialect
        self._style = paramstyle
        self._mode = transaction_mode or _TX_MODES.get(dialect, "dbapi")
        self._max_age = max_age_seconds
        self._clock = clock or time.monotonic
        self._local = threading.local()
        self._open: list = []            # every live connection of every thread, so close() can release them all
        self._open_lock = threading.Lock()
        self._generation = 0

    def _conn(self) -> Any:
        local = self._local
        conn = getattr(local, "conn", None)
        if conn is not None and (getattr(local, "gen", None) != self._generation
                                 or (self._max_age is not None and self._clock() - local.born >= self._max_age)):
            self._drop()                 # closed by close() from another thread, or too old: recycle
            conn = None
        if conn is None:
            conn = self._connect()
            try:
                if self._style is None:
                    self._style = _driver_paramstyle(conn)
                    if self._style is None:
                        raise ValueError(f"cannot tell the paramstyle of {type(conn).__module__!r}; pass paramstyle= "
                                         f"(one of {list(_PARAMSTYLES)}; see the driver's docs)")
            except BaseException:
                self._close_quietly(conn)        # never leak a connection we are not going to keep
                raise
            local.conn, local.born, local.gen = conn, self._clock(), self._generation
            with self._open_lock:
                self._open.append(conn)
        return conn

    @staticmethod
    def _close_quietly(conn: Any) -> None:
        try:
            if conn is not None:
                conn.close()
        except Exception:  # noqa: BLE001
            pass

    def _drop(self) -> None:
        conn, self._local.conn = getattr(self._local, "conn", None), None
        if conn is not None:
            with self._open_lock:
                self._open = [c for c in self._open if c is not conn]
        self._close_quietly(conn)

    @contextmanager
    def transaction(self, single: bool = False) -> Iterator[_DbapiTx]:
        conn = self._conn()
        tx = _DbapiTx(conn, self._style)
        use_sql = self._mode == "sql" and not single      # a single statement autocommits: skip two round trips
        try:
            if use_sql:
                tx.execute("BEGIN")
            yield tx
            if use_sql:
                tx.execute("COMMIT")
            elif self._mode == "dbapi":
                conn.commit()
        except BaseException as exc:
            if isinstance(exc, Exception) and _classify_error(exc) == "connection_lost":
                self._drop()      # the session is gone (idle kill, token expiry, network): nothing to roll back, reconnect next time
            else:
                try:
                    if use_sql:
                        tx.execute("ROLLBACK")
                    elif self._mode == "dbapi":
                        conn.rollback()
                except Exception:  # noqa: BLE001
                    self._drop()      # state unknown: reconnect next time
            raise
        finally:
            tx.close()

    def close(self) -> None:
        """Close this thread's connection and every other thread's that is still open (best effort: some drivers, sqlite3 by default, refuse
        to close a connection from a thread other than the one that opened it; the async writer closes its own via ``AsyncReceiptWriter.close``)."""
        self._drop()
        with self._open_lock:
            others, self._open = self._open, []
            self._generation += 1
        for conn in others:
            self._close_quietly(conn)


class SqlContextReceiptStore(ContextReceiptStore):
    """Receipts in a SQL database. ``engine`` is a SQLAlchemy ``Engine`` (or a URL string); ``schema`` is the namespace the five
    tables live in (``database.schema`` for Snowflake, ``catalog.schema`` for Databricks, ``schema`` for Postgres, ``database``
    for MySQL, "" for the connection default)."""

    def __init__(self, engine: Any = None, *, schema: str = "", table_prefix: str = "", dialect: str | None = None, create_tables: bool = True,
                 connection_factory: Any = None, paramstyle: str | None = None, transaction_mode: str | None = None,
                 retry_max_attempts: int = 4, retry_max_backoff_seconds: float = 20.0, retry_sleep: Any = None,
                 retry_rng: random.Random | None = None, connection_max_age_seconds: float | None = None, connection_clock: Any = None):
        """Two ways in, exactly one of:

        ``engine``: a SQLAlchemy Engine, a URL string, or a zero-argument callable returning an Engine (built on first use, so an unset
        environment variable does not break loading the code location). Needs SQLAlchemy plus the dialect's SQLAlchemy driver.

        ``connection_factory``: a zero-argument callable returning a PEP-249 connection (``snowflake.connector.connect``,
        ``databricks.sql.connect``, ``psycopg2.connect``, ``pymysql.connect``, ``sqlite3.connect``, ``duckdb.connect`` ...), no SQLAlchemy.
        ``dialect`` is then required. ``paramstyle`` (qmark/numeric/named/format/pyformat) defaults to the driver module's own
        ``paramstyle``; ``transaction_mode`` ('dbapi'/'sql'/'none') defaults per dialect (see ``_TX_MODES``). One connection is kept per
        thread and opened on first use, discarded and reopened after a connection-lost error or once it is
        ``connection_max_age_seconds`` old (default: never recycled by age). Transient errors are retried (``retry_max_attempts`` attempts,
        exponential backoff with full jitter capped at ``retry_max_backoff_seconds``; see the README table for what counts as transient)."""
        self._retrier = _Retrier(retry_max_attempts, retry_max_backoff_seconds, sleep=retry_sleep, rng=retry_rng)
        if connection_max_age_seconds is not None and (isinstance(connection_max_age_seconds, bool) or not isinstance(connection_max_age_seconds, (int, float)) or connection_max_age_seconds <= 0):
            raise ValueError(f"connection_max_age_seconds must be a positive number or None, got {connection_max_age_seconds!r}")
        self._max_age = connection_max_age_seconds
        if (engine is None) == (connection_factory is None):
            raise ValueError("give exactly one of engine= (SQLAlchemy) or connection_factory= (a PEP-249 connection factory)")
        if dialect is not None and dialect not in _SQL_DIALECT_NAMES:
            raise ValueError(f"unsupported SQL dialect {dialect!r}; supported: {sorted(set(_SQL_DIALECT_NAMES))}")
        self._engine_obj: Any = None
        self._engine_factory: Any = None
        self._owns_engine = False
        self._dbapi: _DbapiExecutor | None = None
        if connection_factory is not None:
            if dialect is None:
                raise ValueError("connection_factory= needs dialect= (one of " + ", ".join(sorted(set(_SQL_DIALECT_NAMES))) + ")")
            self._dbapi = _DbapiExecutor(connection_factory, _SQL_DIALECT_NAMES[dialect], paramstyle, transaction_mode,
                                       max_age_seconds=connection_max_age_seconds, clock=connection_clock)
            self._exec: Any = self._dbapi
        else:
            if paramstyle is not None or transaction_mode is not None:
                raise ValueError("paramstyle= / transaction_mode= apply only to connection_factory=")
            if isinstance(engine, str):
                # pre-ping + recycle: a pooled connection killed while idle is replaced instead of failing the first call after the idle period
                kw = {"pool_pre_ping": True, **({"pool_recycle": int(connection_max_age_seconds)} if connection_max_age_seconds else {})}
                self._engine_factory = lambda url=engine: _create_sql_engine(url, **kw)
                self._owns_engine = True
            elif callable(engine) and not hasattr(engine, "dialect"):
                self._engine_factory = engine
                self._owns_engine = True      # we call the factory, so the engine it returns is ours to dispose
            else:
                self._engine_obj = engine
            self._exec = _SaExecutor(lambda: self._engine)
        self._dialect_override = dialect
        self.schema, self.table_prefix = schema, table_prefix
        self._create_tables = create_tables
        self._ready = False
        self._ready_lock = threading.Lock()
        if self._engine_obj is not None or self._dbapi is not None:
            self.dialect  # fail fast on an unsupported database

    @property
    def _engine(self) -> Any:
        if self._dbapi is not None:
            raise AttributeError("this store runs on a DBAPI connection factory, not a SQLAlchemy engine")
        if self._engine_obj is None:
            self._engine_obj = self._engine_factory()
        return self._engine_obj

    def close(self) -> None:
        """Release connections: every open DBAPI connection (this thread's for certain, other threads' best effort), or the SQLAlchemy engine
        when this store built it from a URL (an engine you passed in is yours to dispose)."""
        if self._dbapi is not None:
            self._dbapi.close()
        elif self._owns_engine and self._engine_obj is not None:
            self._engine_obj.dispose()
            self._engine_obj = None

    @property
    def dialect(self) -> str:  # type: ignore[override]
        name = self._dialect_override or self._exec.dialect_name
        if name not in _SQL_DIALECT_NAMES:
            raise ValueError(f"unsupported SQL dialect {name!r}; supported: {sorted(set(_SQL_DIALECT_NAMES))}")
        return _SQL_DIALECT_NAMES[name]

    @property
    def database_path(self) -> str:  # type: ignore[override]
        return f"sql://{self.schema}/{self.table_prefix}"

    @property
    def _rank(self) -> str:
        return "`rank`" if self.dialect == "mysql" else "rank"     # RANK is reserved in MySQL 8

    # -- plumbing ---------------------------------------------------------------------------------------------
    def _t(self, name: str) -> str:
        return receipt_table(self.schema, name, self.table_prefix, self.dialect)

    def _tsv(self, value: Any) -> Any:
        """A timestamp as this database wants to be handed one."""
        dt = _as_datetime(value)
        if dt is None:
            return None
        dt = dt.astimezone(timezone.utc)
        if self.dialect == "sqlite":
            return dt.strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")             # fixed width: text order == time order
        if self.dialect == "mysql":
            return dt.replace(tzinfo=None)                               # DATETIME(6), UTC by convention
        return dt

    @staticmethod
    def _iso(value: Any) -> Any:
        return _bq_iso(_as_datetime(value)) if value is not None else None

    def _prepare(self) -> None:
        """``create_tables=True``: create/upgrade the tables. ``create_tables=False`` (you manage them): run only the column probe, once."""
        if self._create_tables:
            self.ensure_tables()
        else:
            self._verify_columns()

    def _run_tx(self, sql: str, params: Mapping[str, Any] | None = None, *, what: str = "statement") -> list:
        """One statement in its own transaction, retried on transient errors (callers pass only statements that are safe to re-run)."""
        def run() -> list:
            with self._exec.transaction() as conn:
                return conn.execute(sql, params or {})
        return self._retrier.run(run, what=what)

    def _probe_failure(self, probe: str) -> BaseException | None:
        """None if the probe ran; the error if it failed PERMANENTLY (column missing). A transient failure (already retried) is raised, never
        mistaken for a missing column."""
        try:
            self._run_tx(probe, what="column probe")
            return None
        except Exception as exc:  # noqa: BLE001
            if _classify_error(exc) != "permanent":
                raise
            return exc

    def _verify_columns(self) -> None:
        with self._ready_lock:
            if self._ready:
                return
            missing, errors = [], []
            for probe, alter in receipt_column_upgrades(self.schema, self.table_prefix, self.dialect):
                exc = self._probe_failure(probe)
                if exc is not None:
                    missing.append(alter)
                    errors.append(str(exc))
            if missing:
                raise RuntimeError(_missing_columns_message(missing, errors))
            self._ready = True

    def ensure_tables(self) -> None:
        with self._ready_lock:
            if self._ready:
                return
            ddl_list = receipt_table_ddl(self.schema, self.table_prefix, self.dialect)

            def create() -> None:
                with self._exec.transaction() as conn:
                    for ddl in ddl_list:
                        conn.execute(ddl)
            self._retrier.run(create, what="create tables")
            for probe, alter in receipt_column_upgrades(self.schema, self.table_prefix, self.dialect):   # tables made by an older release
                if self._probe_failure(probe) is not None:      # column missing; the probe has its own transaction (a failed one aborts Postgres')
                    try:
                        self._run_tx(alter, what="add column")
                    except Exception:  # noqa: BLE001  (an ALTER retried after a lost ack says 'already exists': fine if the column is there now)
                        if self._probe_failure(probe) is not None:
                            raise
            if self.dialect in ("postgres", "sqlite", "duckdb"):         # warehouses have no secondary indexes
                for table, cols in (("context_receipts", "receipt_id"), ("context_receipt_items", "item_id"),
                                    ("context_receipt_items", "receipt_id"), ("context_receipt_items", "source_asset_key"),
                                    ("context_receipt_excluded", "receipt_id"), ("context_receipt_events", "receipt_id, occurred_at")):
                    index = f"idx_{self.table_prefix}{table}_{cols.split(',')[0]}".replace(" ", "")
                    try:
                        self._run_tx(f'CREATE INDEX IF NOT EXISTS "{index}" ON {self._t(table)} ({cols})', what="create index")
                    except Exception:  # an index is an optimization, never a reason to fail
                        pass
            self._ready = True

    def _query(self, sql: str, **params: Any) -> list:
        self._prepare()

        def run() -> list:
            with self._exec.transaction(single=True) as conn:
                return conn.execute(sql, params)
        return self._retrier.run(run, what="query")

    def _in_chunks(self, ids: list, size: int | None = None) -> Iterator[list]:
        # databricks-sql-connector's native parameters cap at 255 markers per query: stay well under it there.
        if size is None:
            size = 200 if self.dialect == "databricks" else 500
        for start in range(0, len(ids), size):
            yield ids[start:start + size]

    # -- writes -----------------------------------------------------------------------------------------------
    def record_retrieval(self, *, context_name: str, items: Iterable[Mapping[str, Any]], excluded: Iterable[Mapping[str, Any]] = (),
                         context_version: str | None = None, policy_version: str | None = None, caller_id: str | None = None,
                         purpose: str | None = None, query_hash: str | None = None, eligible_count: int | None = None,
                         excluded_count: int | None = None, dagster_asset_key: str | None = None, dagster_run_id: str | None = None,
                         receipt_id: str | None = None, trace_id: str | None = None, mcp_session_id: str | None = None,
                         mcp_request_id: str | None = None, dagster_partition_key: str | None = None) -> str:
        receipt_id, norm_items, norm_excluded, excluded_count, caller_id, mcp_session_id = self._prepare_retrieval(
            context_name, items, excluded, eligible_count, excluded_count, receipt_id, caller_id, mcp_session_id)
        self._prepare()
        created_at = self._tsv(self._timestamp())       # fixed before the retry loop: every attempt writes the same row
        attempts = {"n": 0}

        def write() -> str:
            attempts["n"] += 1
            with self._exec.transaction() as conn:
                seen = conn.execute(
                    f"SELECT (SELECT COUNT(1) FROM {self._t('context_receipts')} WHERE receipt_id = :r) AS r, "
                    f"(SELECT COUNT(1) FROM {self._t('context_receipt_items')} WHERE receipt_id = :r) AS i, "
                    f"(SELECT COUNT(1) FROM {self._t('context_receipt_excluded')} WHERE receipt_id = :r) AS e", {"r": receipt_id})[0]
                if seen["r"]:
                    if attempts["n"] > 1:
                        row = conn.execute(f"SELECT context_name, query_hash FROM {self._t('context_receipts')} WHERE receipt_id = :r",
                                           {"r": receipt_id})[0]
                        if row["context_name"] == context_name and row["query_hash"] == query_hash:
                            return receipt_id     # an earlier attempt committed and only its acknowledgement was lost
                    raise DuplicateReceiptError(f"receipt already exists: {receipt_id}")
                if seen["i"]:   # leftovers of a crashed earlier attempt (databases without transactions)
                    conn.execute(f"DELETE FROM {self._t('context_receipt_items')} WHERE receipt_id = :r", {"r": receipt_id})
                if seen["e"]:
                    conn.execute(f"DELETE FROM {self._t('context_receipt_excluded')} WHERE receipt_id = :r", {"r": receipt_id})
                if norm_items:
                    conn.executemany(
                        f"INSERT INTO {self._t('context_receipt_items')} (receipt_id, item_id, source_asset_key, source_version, source_partition, "
                        f"source_code_version, {self._rank}, score, selection) VALUES (:receipt_id, :item_id, :source_asset_key, :source_version, "
                        f":source_partition, :source_code_version, :rank, :score, :selection)",
                        [{"receipt_id": receipt_id, **i} for i in norm_items])
                if norm_excluded:
                    conn.executemany(
                        f"INSERT INTO {self._t('context_receipt_excluded')} (receipt_id, item_id, reason, source_asset_key, source_version, "
                        f"source_partition, source_code_version) VALUES (:receipt_id, :item_id, :reason, :source_asset_key, :source_version, "
                        f":source_partition, :source_code_version)",
                        [{"receipt_id": receipt_id, **e} for e in norm_excluded])
                conn.execute(   # the receipt row goes last: it is the commit marker
                    f"INSERT INTO {self._t('context_receipts')} ({', '.join(_BQ_RECEIPT_COLS)}) VALUES ({', '.join(':' + c for c in _BQ_RECEIPT_COLS)})",
                    dict(zip(_BQ_RECEIPT_COLS, (receipt_id, created_at, context_name, context_version, policy_version, caller_id, purpose, query_hash,
                                                eligible_count, excluded_count, dagster_asset_key, dagster_run_id, trace_id, mcp_session_id,
                                                mcp_request_id, dagster_partition_key))))
            return receipt_id

        return self._retrier.run(write, what="record_retrieval")

    def _append_event(self, receipt_id: str, event_type: str, payload: Mapping[str, Any]) -> None:
        self._prepare()
        # event_id and timestamp are fixed BEFORE the retry loop; each attempt checks whether this event_id already landed (a commit whose
        # acknowledgement was lost) in the same transaction as the insert, so a retried event is never duplicated.
        row = {"event_id": str(uuid.uuid4()), "receipt_id": receipt_id, "event_type": event_type,
               "occurred_at": self._tsv(self._timestamp()), "payload_json": json.dumps(payload, sort_keys=True, separators=(",", ":"))}

        def write() -> None:
            with self._exec.transaction() as conn:
                if not conn.execute(f"SELECT 1 AS x FROM {self._t('context_receipts')} WHERE receipt_id = :r LIMIT 1", {"r": receipt_id}):
                    raise KeyError(f"unknown context receipt: {receipt_id}")
                if conn.execute(f"SELECT 1 AS x FROM {self._t('context_receipt_events')} WHERE event_id = :e LIMIT 1", {"e": row["event_id"]}):
                    return
                conn.execute(
                    f"INSERT INTO {self._t('context_receipt_events')} (event_id, receipt_id, event_type, occurred_at, payload_json) "
                    f"VALUES (:event_id, :receipt_id, :event_type, :occurred_at, :payload_json)", row)

        self._retrier.run(write, what="append_event")

    # -- reads ------------------------------------------------------------------------------------------------
    def get_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        rows = self._query(f"SELECT * FROM {self._t('context_receipts')} WHERE receipt_id = :r", r=receipt_id)
        if not rows:
            return None
        items = self._query(
            f"SELECT item_id, source_asset_key, source_version, source_partition, source_code_version, {self._rank} AS rank, score, selection "
            f"FROM {self._t('context_receipt_items')} WHERE receipt_id = :r ORDER BY {self._rank}, item_id", r=receipt_id)
        excluded = self._query(
            f"SELECT item_id, reason, source_asset_key, source_version, source_partition, source_code_version "
            f"FROM {self._t('context_receipt_excluded')} WHERE receipt_id = :r ORDER BY item_id", r=receipt_id)
        events = self._query(
            f"SELECT event_id, event_type, occurred_at, payload_json FROM {self._t('context_receipt_events')} "
            f"WHERE receipt_id = :r ORDER BY occurred_at, event_id", r=receipt_id)
        result = {k: (self._iso(v) if k == "created_at" else v) for k, v in rows[0].items()}
        result["items"], result["excluded"] = items, excluded
        result["events"] = [{"event_id": e["event_id"], "event_type": e["event_type"], "occurred_at": self._iso(e["occurred_at"]),
                             "payload": json.loads(e["payload_json"])} for e in events]
        return result

    @staticmethod
    def _micros(value: Any) -> int:
        return (_as_datetime(value) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)

    def _from_micros(self, micros: int) -> Any:
        return self._tsv(datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=int(micros)))

    def read_since(self, receipt_cursor: int = 0, event_cursor: int = 0, limit: int = 1000) -> dict[str, Any]:
        """Same contract as the SQLite store; cursors are microseconds since the epoch of ``created_at`` / ``occurred_at``."""
        receipts = self._page(self._query(
            f"SELECT * FROM {self._t('context_receipts')} WHERE created_at > :c ORDER BY created_at, receipt_id LIMIT {int(limit)}",
            c=self._from_micros(receipt_cursor)), "created_at", int(limit))
        for row in receipts:
            row["pos"] = self._micros(row["created_at"])
        ids = [r["receipt_id"] for r in receipts]
        items: list = []
        excluded: list = []
        for chunk in self._in_chunks(ids):
            items += self._query(f"SELECT * FROM {self._t('context_receipt_items')} WHERE receipt_id IN :ids", ids=chunk)
            excluded += self._query(f"SELECT * FROM {self._t('context_receipt_excluded')} WHERE receipt_id IN :ids", ids=chunk)
        events = self._page(self._query(
            f"SELECT event_id, receipt_id, event_type, occurred_at, payload_json FROM {self._t('context_receipt_events')} "
            f"WHERE occurred_at > :c ORDER BY occurred_at, event_id LIMIT {int(limit)}", c=self._from_micros(event_cursor)),
            "occurred_at", int(limit))
        for row in events:
            row["pos"] = self._micros(row["occurred_at"])
        outcome_assets: dict[str, list[tuple[str, str | None, str | None]]] = {}
        oids = sorted({e["receipt_id"] for e in events if e["event_type"] == "outcome"})
        for chunk in self._in_chunks(oids):
            for row in self._query(
                f"SELECT DISTINCT receipt_id, source_asset_key, source_partition, source_code_version FROM {self._t('context_receipt_items')} "
                f"WHERE receipt_id IN :ids AND source_asset_key IS NOT NULL", ids=chunk):
                outcome_assets.setdefault(row["receipt_id"], []).append((row["source_asset_key"], row["source_partition"], row["source_code_version"]))
        by_receipt: dict[str, dict[str, Any]] = {}
        for row in receipts:
            record = {k: (self._iso(v) if k == "created_at" else v) for k, v in row.items() if k != "pos"}
            record["items"], record["excluded"] = [], []
            by_receipt[row["receipt_id"]] = record
        for row in items:
            by_receipt[row["receipt_id"]]["items"].append(row)
        for row in excluded:
            by_receipt[row["receipt_id"]]["excluded"].append(row)
        outcomes = []
        for row in events:
            if row["event_type"] != "outcome":
                continue
            payload = json.loads(row["payload_json"])
            payload["receipt_id"] = row["receipt_id"]
            payload["sources"] = outcome_assets.get(row["receipt_id"], [])
            outcomes.append(payload)
        return {"receipts": [by_receipt[r["receipt_id"]] for r in receipts], "outcomes": outcomes,
                "events": [{**{k: row[k] for k in ("event_id", "receipt_id", "event_type", "payload_json")}, "occurred_at": self._iso(row["occurred_at"])}
                           for row in events],
                "receipt_cursor": receipts[-1]["pos"] if receipts else receipt_cursor,
                "event_cursor": events[-1]["pos"] if events else event_cursor}

    @staticmethod
    def _page(rows: list, key: str, limit: int) -> list:
        """Cursors are microsecond timestamps; a full page drops its trailing tie group so no row is lost on resume."""
        if len(rows) < limit:
            return rows
        last = rows[-1][key]
        kept = [r for r in rows if r[key] != last]
        return kept or rows

    def _events_for(self, ids: list, types: str) -> list:
        out: list = []
        for chunk in self._in_chunks(ids):
            out.extend(self._query(
                f"SELECT receipt_id, event_type, payload_json FROM {self._t('context_receipt_events')} "
                f"WHERE event_type IN ({types}) AND receipt_id IN :ids ORDER BY occurred_at, event_id", ids=chunk))
        return out

    def refresh_item_scores(self, prior_strength: float = 5.0) -> int:
        if prior_strength < 0:
            raise ValueError("prior_strength must be >= 0")
        items = self._query(f"SELECT receipt_id, item_id FROM {self._t('context_receipt_items')}")
        events = self._query(
            f"SELECT receipt_id, event_type, payload_json FROM {self._t('context_receipt_events')} "
            f"WHERE event_type IN ('outcome', 'evidence', 'outcome_approval', 'outcome_retraction') ORDER BY occurred_at, event_id")
        stats = _fold_item_scores(items, events)
        now = self._tsv(self._timestamp())
        rows = [{"item_id": item, "retrievals": int(n), "outcome_weight": w, "outcome_sum": total,
                 "prior": total / (w + prior_strength) if (w + prior_strength) else 0.0, "updated_at": now}
                for item, (n, w, total) in stats.items()]
        if rows:
            if self.dialect in _MERGE_DIALECTS:
                self._retrier.run(lambda: self._merge_item_scores(rows), what="refresh_item_scores")   # fresh staging table per attempt
            else:
                # postgres/mysql/snowflake/sqlite/duckdb: delete + insert inside ONE real transaction, so readers never see a half-written
                # table (a crash rolls the whole thing back).
                def write() -> None:        # delete + insert in one transaction: re-running it after a lost commit ack just rewrites the same rows
                    with self._exec.transaction() as conn:
                        for chunk in self._in_chunks([r["item_id"] for r in rows]):
                            conn.execute(f"DELETE FROM {self._t('context_item_scores')} WHERE item_id IN :ids", {"ids": chunk})
                        conn.executemany(
                            f"INSERT INTO {self._t('context_item_scores')} (item_id, retrievals, outcome_weight, outcome_sum, prior, updated_at) "
                            f"VALUES (:item_id, :retrievals, :outcome_weight, :outcome_sum, :prior, :updated_at)", rows)
                self._retrier.run(write, what="refresh_item_scores")
        return len(stats)

    def _merge_item_scores(self, rows: list) -> None:
        """Databricks (no multi-statement transactions): write the new rows to a per-call staging table, then ONE ``MERGE`` into ``context_item_scores``.

        Guarantee: the MERGE is a single atomic statement (Delta transaction / Snowflake statement), so a reader sees the old scores or
        the new ones for the touched items, never a half-written set -- also on Databricks, where this store has no multi-statement
        transactions (``transaction_mode='none'``). A crash before the MERGE leaves ``context_item_scores`` untouched (only the staging
        table can be left behind; its name carries a per-call uuid, so concurrent refreshes never share it). Snowflake does not take
        this path: its connection runs real BEGIN/COMMIT transactions, so delete + insert is already atomic there and a mid-way
        CREATE TABLE would implicitly commit it."""
        scores = self._t("context_item_scores")
        head, _, tail = scores.rpartition("context_item_scores")
        stg = f"{head}context_item_scores_stg_{uuid.uuid4().hex[:12]}{tail}"
        S, _, I, F, T = _RECEIPT_TYPES[self.dialect]
        cols = ("item_id", "retrievals", "outcome_weight", "outcome_sum", "prior", "updated_at")
        self._query(f"CREATE TABLE {stg} (item_id {S}, retrievals {I}, outcome_weight {F}, outcome_sum {F}, prior {F}, updated_at {T})")
        try:
            with self._exec.transaction() as conn:
                for start in range(0, len(rows), 1000):          # 6 markers per row-statement: far under the 255-marker cap
                    conn.executemany(f"INSERT INTO {stg} ({', '.join(cols)}) VALUES (:item_id, :retrievals, :outcome_weight, :outcome_sum, "
                                     f":prior, :updated_at)", rows[start:start + 1000])
                conn.execute(
                    f"MERGE INTO {scores} t USING {stg} s ON t.item_id = s.item_id "
                    f"WHEN MATCHED THEN UPDATE SET retrievals = s.retrievals, outcome_weight = s.outcome_weight, "
                    f"outcome_sum = s.outcome_sum, prior = s.prior, updated_at = s.updated_at "
                    f"WHEN NOT MATCHED THEN INSERT ({', '.join(cols)}) VALUES (s.item_id, s.retrievals, s.outcome_weight, s.outcome_sum, "
                    f"s.prior, s.updated_at)", {})
        finally:
            try:
                self._query(f"DROP TABLE IF EXISTS {stg}")
            except Exception:  # noqa: BLE001  (never mask the real error; a leftover uuid-named staging table is harmless)
                pass

    def get_item_scores(self, item_ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        ids = list(item_ids)
        out: dict[str, dict[str, Any]] = {}
        for chunk in self._in_chunks(ids):
            for r in self._query(f"SELECT * FROM {self._t('context_item_scores')} WHERE item_id IN :ids", ids=chunk):
                out[r["item_id"]] = {**r, "updated_at": self._iso(r["updated_at"])}
        return out

    def item_feedback(self, asset_key: str, *, since: str = "", code_version: str | None = None) -> dict[str, dict[str, Any]]:
        item_where = "i.source_asset_key = :a AND r.created_at >= :since"
        excl_where = "e.source_asset_key = :a AND r.created_at >= :since"
        params: dict[str, Any] = {"a": asset_key, "since": self._tsv(since or _EPOCH)}
        if code_version is not None:
            item_where += " AND COALESCE(i.source_code_version, 'unknown') = :cv"
            excl_where += " AND COALESCE(e.source_code_version, 'unknown') = :cv"
            params["cv"] = code_version
        item_rows = self._query(
            f"SELECT DISTINCT i.receipt_id AS receipt_id, i.item_id AS item_id, r.created_at AS created_at "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id WHERE {item_where}", **params)
        for row in item_rows:
            row["created_at"] = self._iso(row["created_at"])
        excl_rows = self._query(
            f"SELECT e.item_id AS item_id, e.reason AS reason FROM {self._t('context_receipt_excluded')} e "
            f"JOIN {self._t('context_receipts')} r ON r.receipt_id = e.receipt_id WHERE {excl_where}", **params)
        events = self._events_for(sorted({r["receipt_id"] for r in item_rows}), "'outcome', 'evidence', 'outcome_approval', 'outcome_retraction'")
        return _fold_item_feedback(item_rows, excl_rows, events)

    def recent_outcomes(self, asset_key: str, *, limit: int = 20, since: str = "") -> list[dict[str, Any]]:
        item_rows = self._query(
            f"SELECT i.receipt_id AS receipt_id, i.item_id AS item_id, i.source_partition AS source_partition "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id "
            f"WHERE i.source_asset_key = :a AND r.created_at >= :since", a=asset_key, since=self._tsv(since or _EPOCH))
        ids = sorted({r["receipt_id"] for r in item_rows})
        events: list[Any] = []
        for chunk in self._in_chunks(ids):
            events.extend(self._query(
                f"SELECT receipt_id AS receipt_id, occurred_at AS occurred_at, payload_json AS payload_json "
                f"FROM {self._t('context_receipt_events')} WHERE event_type IN ('outcome', 'outcome_retraction') AND receipt_id IN :ids "
                f"ORDER BY occurred_at DESC LIMIT :lim", ids=chunk, lim=limit))
        for ev in events:
            ev["occurred_at"] = self._iso(ev["occurred_at"])
        events.sort(key=lambda e: e["occurred_at"], reverse=True)
        return _fold_recent_outcomes(item_rows, events, limit)

    def asset_usage_since(self, asset_key: str, since: str) -> dict[str, Any]:
        rows = self._query(
            f"SELECT i.receipt_id AS receipt_id, i.source_partition AS source_partition, i.source_version AS source_version "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id "
            f"WHERE i.source_asset_key = :a AND r.created_at >= :since", a=asset_key, since=self._tsv(since or _EPOCH))
        ids = sorted({r["receipt_id"] for r in rows})
        return _fold_asset_usage(rows, self._events_for(ids, "'outcome', 'output_attached', 'evidence', 'outcome_approval', 'outcome_retraction'"), ids)

    def _code_version_rows_events(self, asset_key: str, since: str = "") -> tuple[Any, Any]:
        rows = self._query(
            f"SELECT DISTINCT i.receipt_id AS receipt_id, COALESCE(i.source_code_version, 'unknown') AS cv "
            f"FROM {self._t('context_receipt_items')} i JOIN {self._t('context_receipts')} r ON r.receipt_id = i.receipt_id "
            f"WHERE i.source_asset_key = :a AND r.created_at >= :since", a=asset_key, since=self._tsv(since or _EPOCH))
        return rows, self._events_for(sorted({r["receipt_id"] for r in rows}), "'outcome', 'outcome_approval', 'outcome_retraction'")

    def outcome_samples_by_code_version(self, asset_key: str, since: str = "") -> dict[str, list[float]]:
        return _fold_outcome_samples_by_code_version(*self._code_version_rows_events(asset_key, since))

    def outcomes_by_code_version(self, asset_key: str, since: str = "") -> dict[str, dict[str, Any]]:
        return _fold_outcomes_by_code_version(*self._code_version_rows_events(asset_key, since))

    def derive_implicit_outcomes(self, *, window_seconds: float = 120.0, since: str | None = None) -> int:
        rows = self._query(
            f"SELECT receipt_id, created_at, caller_id, mcp_session_id, query_hash FROM {self._t('context_receipts')} "
            f"WHERE mcp_session_id IS NOT NULL AND query_hash IS NOT NULL AND created_at >= :since ORDER BY created_at, receipt_id",
            since=self._tsv(since or _EPOCH))
        existing = {json.loads(r["payload_json"]).get("outcome_ref") for r in self._query(
            f"SELECT payload_json FROM {self._t('context_receipt_events')} WHERE event_type = 'outcome'")}
        previous: dict[tuple[str, str | None], Any] = {}
        created = 0
        for row in rows:
            key = (row["mcp_session_id"], row["caller_id"])
            prior = previous.get(key)
            previous[key] = row
            if prior is None or prior["query_hash"] == row["query_hash"]:
                continue
            gap = (_as_datetime(row["created_at"]) - _as_datetime(prior["created_at"])).total_seconds()
            ref = f"implicit:reformulated:{row['receipt_id']}"
            if gap <= window_seconds and ref not in existing:
                self.record_outcome(prior["receipt_id"], signal="reformulated", source="implicit", outcome_ref=ref)
                created += 1
        return created

    def enforce_retention(self, retention_days: Mapping[str, float | None], *, now: datetime | None = None,
                          default_days: float | None = None) -> dict[str, int]:
        limits = {k: float(v) for k, v in retention_days.items() if v}
        if default_days is not None and default_days <= 0:
            raise ValueError("default_days must be positive or None")
        if not limits and not default_days:
            return {"receipts_deleted": 0}
        now = now or datetime.now(timezone.utc)
        cutoff = self._tsv(now - timedelta(days=min([*limits.values(), *([float(default_days)] if default_days else [])])))
        candidates = self._query(f"SELECT receipt_id, created_at FROM {self._t('context_receipts')} WHERE created_at < :c", c=cutoff)
        ids = [c["receipt_id"] for c in candidates]
        assets: dict[str, set] = {}
        for chunk in self._in_chunks(ids):
            for row in self._query(
                f"SELECT receipt_id, source_asset_key FROM {self._t('context_receipt_items')} WHERE receipt_id IN :ids AND source_asset_key IS NOT NULL "
                f"UNION SELECT receipt_id, source_asset_key FROM {self._t('context_receipt_excluded')} WHERE receipt_id IN :ids AND source_asset_key IS NOT NULL",
                ids=chunk):
                assets.setdefault(row["receipt_id"], set()).add(row["source_asset_key"])
        doomed = []
        for row in candidates:
            limit = _receipt_limit(assets.get(row["receipt_id"], ()), limits, default_days)
            if limit and _as_datetime(row["created_at"]) + timedelta(days=limit) <= now:
                doomed.append(row["receipt_id"])
        self.delete_receipts(doomed)
        return {"receipts_deleted": len(doomed)}

    def delete_receipts(self, receipt_ids: Iterable[str]) -> int:
        ids = sorted({str(i) for i in receipt_ids})
        existed = 0
        for chunk in self._in_chunks(ids):
            existed += self._query(f"SELECT COUNT(1) AS n FROM {self._t('context_receipts')} WHERE receipt_id IN :ids", ids=chunk)[0]["n"]
        def delete() -> None:        # idempotent: deleting what is already gone is a no-op
            with self._exec.transaction() as conn:
                for chunk in self._in_chunks(ids):
                    for table in ("context_receipt_events", "context_receipt_excluded", "context_receipt_items", "context_receipts"):
                        conn.execute(f"DELETE FROM {self._t(table)} WHERE receipt_id IN :ids", {"ids": chunk})
        self._retrier.run(delete, what="delete_receipts")
        return existed

    def delete_item_scores(self, item_ids: Iterable[str]) -> int:
        ids = sorted({str(i) for i in item_ids})
        existed = 0
        for chunk in self._in_chunks(ids):
            existed += self._query(f"SELECT COUNT(1) AS n FROM {self._t('context_item_scores')} WHERE item_id IN :ids", ids=chunk)[0]["n"]
        def delete() -> None:
            with self._exec.transaction() as conn:
                for chunk in self._in_chunks(ids):
                    conn.execute(f"DELETE FROM {self._t('context_item_scores')} WHERE item_id IN :ids", {"ids": chunk})
        self._retrier.run(delete, what="delete_item_scores")
        return existed

    def _selftest_cursors(self) -> tuple[int, int]:
        micros = int((datetime.now(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)) / timedelta(microseconds=1)) - 5_000_000
        return micros, micros

    def find_by_assets(self, targets: Mapping[str, Iterable[str] | None]) -> dict[str, list[str]]:
        exact: set[str] = set()
        unknown: set[str] = set()
        for asset_key, partitions in targets.items():
            rows = self._query(f"SELECT DISTINCT receipt_id, source_partition FROM {self._t('context_receipt_items')} WHERE source_asset_key = :a", a=asset_key)
            wanted = None if partitions is None else set(partitions)
            for row in rows:
                if wanted is None or row["source_partition"] in wanted:
                    exact.add(row["receipt_id"])
                elif row["source_partition"] is None:
                    unknown.add(row["receipt_id"])
        return {"receipt_ids": sorted(exact), "partition_unknown": sorted(unknown - exact)}

    def find_by_item(self, item_id: str) -> list[str]:
        return [r["receipt_id"] for r in self._query(
            f"SELECT DISTINCT receipt_id FROM {self._t('context_receipt_items')} WHERE item_id = :i ORDER BY receipt_id", i=item_id)]

    def find_by_source_asset(self, asset_key: str) -> list[str]:
        return [r["receipt_id"] for r in self._query(
            f"SELECT DISTINCT receipt_id FROM {self._t('context_receipt_items')} WHERE source_asset_key = :a ORDER BY receipt_id", a=asset_key)]

    def receipts_for_partition(self, dagster_asset_key: str, partition_key: str | None) -> list[str]:
        where = "dagster_partition_key IS NULL" if partition_key is None else "dagster_partition_key = :p"
        params = {"a": dagster_asset_key} if partition_key is None else {"a": dagster_asset_key, "p": partition_key}
        return [r["receipt_id"] for r in self._query(
            f"SELECT receipt_id FROM {self._t('context_receipts')} WHERE dagster_asset_key = :a AND {where} ORDER BY receipt_id", **params)]


class AsyncReceiptWriter:
    """Fire-and-forget receipt writes so the agent never waits on the store.

    Receipt IDs are assigned up front, so ``record_retrieval`` returns instantly and
    later ``attach_output`` / ``record_outcome`` calls can reference it before the
    row is durable. A single worker applies operations in order; operations that fail
    land in ``dead_letters`` for inspection/replay. This is in-process and not
    crash-safe: use a durable outbox/queue when losing receipts on process death is
    unacceptable.

    Retries: the BigQuery and SQL stores retry transient errors themselves (backoff, jitter,
    retry-safe writes), so for them the writer does NOT retry again (``max_retries`` defaults to 0:
    an error that reaches the writer already survived the store's whole retry budget, and retrying
    it would multiply attempts). For a store without its own retry (the SQLite one) ``max_retries``
    defaults to 5. Errors that can never succeed (bad arguments, SQL errors, permission, unknown
    receipt) are dead-lettered immediately either way.
    """

    _OPS = ("record_retrieval", "attach_output", "add_evidence", "record_outcome", "approve_outcome", "retract_outcome")

    def __init__(self, store: ContextReceiptStore, *, max_retries: int | None = None, backoff_seconds: float = 0.1, sleep: Any = None):
        self.store = store
        self.max_retries = (0 if getattr(store, "_retrier", None) is not None else 5) if max_retries is None else max_retries
        self.backoff_seconds = backoff_seconds
        self._sleep = sleep or time.sleep
        self.dead_letters: list[tuple[str, tuple, dict, BaseException]] = []
        self._queue: queue.Queue = queue.Queue()
        self._worker = threading.Thread(target=self._run, daemon=True)
        self._worker.start()
        # The worker thread is a daemon (so it never blocks interpreter exit on its own), which means
        # a short-lived process -- a Dagster run, a stdio MCP subprocess, a seeding script -- can exit
        # the instant its main thread finishes, killing the daemon mid-queue and silently dropping
        # whatever was still queued (the real reported bug: Snowflake had zero rows until flush() was
        # called by hand). register/unregister a plain atexit flush so every writer is safe by
        # default, with no reliance on the caller remembering to flush() or close() itself.
        atexit.register(self.flush)

    def _unregister_atexit_flush(self) -> None:
        try:
            atexit.unregister(self.flush)
        except Exception:  # noqa: BLE001 -- best-effort only; never fail close() over bookkeeping
            pass

    def record_retrieval(self, **kwargs: Any) -> str:
        kwargs["receipt_id"] = kwargs.get("receipt_id") or new_receipt_id()
        self._queue.put(("record_retrieval", (), kwargs))
        return kwargs["receipt_id"]

    def attach_output(self, *args: Any, **kwargs: Any) -> None:
        self._queue.put(("attach_output", args, kwargs))

    def add_evidence(self, *args: Any, **kwargs: Any) -> None:
        self._queue.put(("add_evidence", args, kwargs))

    def record_outcome(self, *args: Any, **kwargs: Any) -> None:
        self._queue.put(("record_outcome", args, kwargs))

    def approve_outcome(self, *args: Any, **kwargs: Any) -> None:
        self._queue.put(("approve_outcome", args, kwargs))

    def retract_outcome(self, *args: Any, **kwargs: Any) -> None:
        self._queue.put(("retract_outcome", args, kwargs))

    def ingest(self, event: Mapping[str, Any]) -> str:
        """Queue a spec-v1 event; assigns a receipt_id to a retrieval event that lacks one."""
        event = dict(event)
        if event.get("type") == "retrieval" and not event.get("receipt_id"):
            event["receipt_id"] = new_receipt_id()
        self._queue.put(("ingest", (event,), {}))
        return event.get("receipt_id", "")

    def flush(self) -> None:
        """Block until everything queued so far has been written or dead-lettered."""
        self._queue.join()

    def close(self) -> None:
        """Flush, then stop the worker; the worker closes the store's connection itself (a driver connection belongs to the thread that opened it)."""
        self._unregister_atexit_flush()
        if self._worker.is_alive():
            self._queue.put(("__close__", (), {}))
            self._worker.join(timeout=30)

    def _run(self) -> None:
        while True:
            op, args, kwargs = self._queue.get()
            try:
                if op == "__close__":
                    try:
                        self.store.close()
                    except Exception:  # noqa: BLE001
                        pass
                    return
                self._apply(op, args, kwargs)
            finally:
                self._queue.task_done()

    def _apply(self, op: str, args: tuple, kwargs: dict) -> None:
        for attempt in range(self.max_retries + 1):
            try:
                getattr(self.store, op)(*args, **kwargs)
                return
            except DuplicateReceiptError:
                return  # an earlier attempt actually committed
            except Exception as exc:
                # known-permanent errors never succeed on retry; anything we cannot place keeps the old benefit of the doubt (retried)
                if attempt == self.max_retries or _classify_error(exc, unknown="transient") == "permanent":
                    self.dead_letters.append((op, args, kwargs, exc))
                    return
                self._sleep(self.backoff_seconds * (2**attempt))


class _AsyncWrites:
    """Mixin: fire-and-forget writes for a store whose writes take long (a warehouse load job takes seconds, so an agent must
    not wait on it).

    Reads are synchronous and see only what the background writer has finished -- call ``flush()`` first when you need
    read-your-writes. Argument errors still raise at the call site (validated before queueing); storage errors that survive
    the writer's retries land in ``dead_letters``. In-process and not crash-safe (see ``AsyncReceiptWriter``)."""

    _sync_cls: Any = None

    def __init__(self, *args: Any, writer_max_retries: int | None = None, writer_backoff_seconds: float = 0.5, writer_sleep: Any = None,
                 **kwargs: Any):
        super().__init__(*args, **kwargs)
        # writer_max_retries=None: 0, because the inner store retries transient errors itself (see AsyncReceiptWriter)
        self._writer = AsyncReceiptWriter(self._sync_cls(*args, **kwargs), max_retries=writer_max_retries,
                                          backoff_seconds=writer_backoff_seconds, sleep=writer_sleep)

    def close(self) -> None:
        """Flush queued writes, close the writer thread's connection, then this store's own."""
        self._writer.close()
        super().close()

    @property
    def dead_letters(self) -> list:
        return self._writer.dead_letters

    def flush(self) -> None:
        self._writer.flush()

    def record_retrieval(self, **kwargs: Any) -> str:
        receipt_id, _items, _excluded, _count, caller_id, session_id = self._prepare_retrieval(
            kwargs.get("context_name"), kwargs.get("items", ()), kwargs.get("excluded", ()), kwargs.get("eligible_count"),
            kwargs.get("excluded_count"), kwargs.get("receipt_id"), kwargs.get("caller_id"), kwargs.get("mcp_session_id"))
        kwargs["items"], kwargs["excluded"] = list(kwargs.get("items", ())), list(kwargs.get("excluded", ()))
        kwargs["receipt_id"] = receipt_id
        if self.pseudonymizing:    # hash before queueing so raw ids never sit in the queue or dead_letters; the inner store has no salt
            kwargs["caller_id"], kwargs["mcp_session_id"] = caller_id, session_id
        return self._writer.record_retrieval(**kwargs)

    def attach_output(self, *args: Any, **kwargs: Any) -> None:
        self._writer.attach_output(*args, **kwargs)

    def add_evidence(self, *args: Any, **kwargs: Any) -> None:
        self._writer.add_evidence(*args, **kwargs)

    def record_outcome(self, *args: Any, **kwargs: Any) -> None:
        self._writer.record_outcome(*args, **kwargs)

    def approve_outcome(self, *args: Any, **kwargs: Any) -> None:
        self._writer.approve_outcome(*args, **kwargs)

    def retract_outcome(self, *args: Any, **kwargs: Any) -> None:
        self._writer.retract_outcome(*args, **kwargs)

    def ingest(self, event: Mapping[str, Any]) -> str:
        if self.pseudonymizing and event.get("type") == "retrieval":
            event = {**event, **{k: self._pseudonym(event[k]) for k in ("caller_id", "mcp_session_id") if event.get(k) is not None}}
        return self._writer.ingest(event)


class AsyncBigQueryContextReceiptStore(_AsyncWrites, BigQueryContextReceiptStore):
    """BigQuery receipts with fire-and-forget writes."""

    _sync_cls = BigQueryContextReceiptStore


class AsyncSqlContextReceiptStore(_AsyncWrites, SqlContextReceiptStore):
    """SQL-database receipts with fire-and-forget writes (worth it for Snowflake/Databricks; unnecessary for a local Postgres)."""

    _sync_cls = SqlContextReceiptStore


def impacted_receipts(
    store: ContextReceiptStore,
    asset_graph: Any,
    asset_key: str,
    partitions: Iterable[str] | None = None,
    *,
    current_time: datetime | None = None,
) -> dict[str, Any]:
    """Recall: receipts that used a bad asset (or partitions of it) or anything downstream.

    ``asset_graph`` is ``defs.resolve_asset_graph()``. Walks child assets, translating the bad
    partitions through each edge's real partition mapping (identity, time-window, all-to-one...),
    then looks up receipts whose items came from any affected asset/partition. Returns
    ``{"affected": {asset_key: [partitions] | None}, "receipt_ids": [...], "partition_unknown": [...]}``
    where ``None`` means every partition. Assets outside the graph are simply not expanded.

    Partition semantics: ``partitions`` and ``affected`` are *source* partitions, matched against each receipt item's
    ``source_partition`` (where a retrieved chunk came from). A receipt's own ``dagster_partition_key`` (the partition of the
    producing rag/agentic asset's run) is separate; look those up with ``store.receipts_for_partition(asset_key, partition)``.
    """
    root = dg.AssetKey.from_user_string(asset_key)
    if not asset_graph.has(root):
        raise KeyError(f"asset not in graph: {asset_key}")
    affected: dict[dg.AssetKey, set[str] | None] = {root: None if partitions is None else set(partitions)}
    frontier = [root]
    while frontier:
        parent = frontier.pop()
        parent_node = asset_graph.get(parent)
        parent_parts = affected[parent]
        for child in parent_node.child_keys:
            child_node = asset_graph.get(child)
            if child_node.partitions_def is None or parent_parts is None or parent_node.partitions_def is None:
                new: set[str] | None = None  # unpartitioned on either side: whole child is affected
            else:
                mapping = asset_graph.get_partition_mapping(child, parent)
                subset = parent_node.partitions_def.empty_subset().with_partition_keys(parent_parts)
                new = set(
                    mapping.get_downstream_partitions_for_partitions(
                        subset, parent_node.partitions_def, child_node.partitions_def, current_time=current_time
                    ).get_partition_keys()
                )
            if child in affected:
                old = affected[child]
                merged = None if (old is None or new is None) else old | new
                if merged == old:
                    continue
                affected[child] = merged
            else:
                affected[child] = new
            frontier.append(child)
    found = store.find_by_assets({k.to_user_string(): v for k, v in affected.items()})
    return {
        "affected": {k.to_user_string(): (None if v is None else sorted(v)) for k, v in affected.items()},
        **found,
    }


@dataclass(frozen=True)
class HealthThresholds:
    max_stale_share: float = 0.1
    min_mean_outcome: float = -0.2
    min_verified_share: float = 0.5
    max_ungrounded_rate: float = 0.1
    min_checked_receipts: int = 5


def _asset_health(
    store: "ContextReceiptStore", instance: Any, asset_key: str, window_hours: float, t: HealthThresholds
) -> dict[str, Any]:
    """One evaluation of a context asset's health over a rolling window: the metrics, and for each of the
    four checks whether it passed, its severity, and its numbers. Shared by the asset checks and
    ``context_health`` so a check and an agent asking "is this context healthy?" can never disagree."""
    key = dg.AssetKey.from_user_string(asset_key)
    since = (datetime.now(timezone.utc) - timedelta(hours=window_hours)).isoformat()
    usage = store.asset_usage_since(asset_key, since)

    judged = stale = 0
    current: dict[str | None, str | None] = {}
    for partition, version in usage["items"]:
        if partition not in current:
            current[partition] = _current_data_version(instance, key, partition)
        if current[partition] is None or version is None:
            continue
        judged += 1
        stale += version != current[partition]
    stale_share = stale / judged if judged else 0.0

    means = usage["outcome_means"]
    judged_outcomes = len(means) >= t.min_checked_receipts
    mean_outcome = sum(means) / len(means) if means else None

    outputs = usage["with_output"]
    verified_share = usage["verified_outputs"] / outputs if outputs else 1.0

    claims = usage["claims_total"]
    ungrounded_rate = usage["claims_ungrounded"] / claims if claims else 0.0

    record = instance.get_latest_data_version_record(key)
    tags = (getattr(getattr(record, "asset_materialization", None), "tags", None) or {}) if record else {}
    return {
        "receipts": usage["receipts"],
        "window_hours": window_hours,
        "current_data_version": tags.get("dagster/data_version"),
        "current_code_version": tags.get("dagster/code_version"),
        "checks": {
            "context_staleness": {
                "passed": stale_share <= t.max_stale_share, "severity": "ERROR",
                "metadata": {"stale_share": round(stale_share, 4), "stale_items": stale, "judged_items": judged,
                             "receipts": usage["receipts"], "window_hours": window_hours}},
            "context_outcome_quality": {
                "passed": (not judged_outcomes) or mean_outcome >= t.min_mean_outcome, "severity": "WARN",
                "metadata": ({"mean_outcome": round(mean_outcome, 4), "outcomes": len(means), "window_hours": window_hours}
                             if judged_outcomes else {"note": "insufficient outcomes to judge", "outcomes": len(means)})},
            "context_verified_share": {
                "passed": verified_share >= t.min_verified_share, "severity": "WARN",
                "metadata": {"verified_share": round(verified_share, 4), "outputs": outputs, "window_hours": window_hours}},
            "context_grounding": {
                "passed": ungrounded_rate <= t.max_ungrounded_rate, "severity": "WARN",
                "metadata": ({"ungrounded_rate": round(ungrounded_rate, 4), "claims": claims,
                              "ungrounded_claims": usage["claims_ungrounded"], "window_hours": window_hours}
                             if claims else {"note": "no claim-level verification reported", "claims": 0})},
        },
    }


def context_health(
    store: "ContextReceiptStore",
    instance: Any,
    asset_keys: Iterable[str],
    *,
    window_hours: float = 24.0,
    thresholds: HealthThresholds | None = None,
) -> dict[str, dict[str, Any]]:
    """Is this context healthy right now? ``{asset_key: {status, checks, current versions, receipts}}``.

    ``status`` is ``unhealthy`` when staleness fails (the ERROR check), ``degraded`` when only WARN checks
    fail, else ``healthy``. Same numbers the asset checks report, so a gateway can put it in results, or an agent
    runtime can degrade, without waiting for someone to look at a red check. In-process: pass the Dagster
    instance and the receipt store; serving it over a network API is a deployment choice outside this module."""
    t = thresholds or HealthThresholds()
    out: dict[str, dict[str, Any]] = {}
    for asset_key in asset_keys:
        health = _asset_health(store, instance, asset_key, window_hours, t)
        failed = {name: c for name, c in health["checks"].items() if not c["passed"]}
        health["status"] = (
            "unhealthy" if any(c["severity"] == "ERROR" for c in failed.values())
            else "degraded" if failed else "healthy")
        health["failing"] = sorted(failed)
        out[asset_key] = health
    return out


def build_usage_checks(
    store: ContextReceiptStore,
    asset_key: str,
    *,
    window_hours: float,
    max_stale_share: float,
    min_mean_outcome: float,
    min_verified_share: float,
    min_checked_receipts: int,
    max_ungrounded_rate: float = 0.1,
) -> list[Any]:
    """Asset checks over receipt data so context debt is a red/green signal on the asset.

    - ``context_staleness`` (ERROR): share of retrieved items served from an out-of-date data version in the
      window must be <= ``max_stale_share``. Items whose current version is unknown are not judged.
    - ``context_outcome_quality`` (WARN): mean outcome across receipts must be >= ``min_mean_outcome``;
      passes with a note below ``min_checked_receipts`` samples.
    - ``context_verified_share`` (WARN): share of outputs whose receipt reached verified or counterfactual
      evidence must be >= ``min_verified_share``; passes when there are no outputs.
    - ``context_grounding`` (WARN): share of claims a verifier reported as ungrounded (evidence ``details``
      ``claims_total`` / ``claims_ungrounded``) must be <= ``max_ungrounded_rate``; passes when no verifier
      has reported claims. The verifier that produces those counts is not part of this module.
    """
    key = dg.AssetKey.from_user_string(asset_key)
    thresholds = HealthThresholds(max_stale_share, min_mean_outcome, min_verified_share, max_ungrounded_rate, min_checked_receipts)

    def make(name: str, description: str):
        @dg.asset_check(asset=key, name=name, description=description)
        def check(context):
            verdict = _asset_health(store, context.instance, asset_key, window_hours, thresholds)["checks"][name]
            return dg.AssetCheckResult(
                passed=verdict["passed"], severity=getattr(dg.AssetCheckSeverity, verdict["severity"]),
                metadata=verdict["metadata"])
        return check

    return [
        make("context_staleness", "Share of context served from an out-of-date version."),
        make("context_outcome_quality", "Mean outcome of answers built from this asset."),
        make("context_verified_share", "Share of outputs whose context reached verified evidence."),
        make("context_grounding", "Share of claims a verifier found ungrounded."),
    ]


def build_maintenance_check(
    store: ContextReceiptStore,
    asset_key: str,
    *,
    window_days: float = 30.0,
    min_retrievals: int = 5,
    min_outcomes: int = 3,
    bad_below: float = -0.3,
    known_item_ids: Any = None,
    dead_after_receipts: int = 50,
) -> Any:
    """WARN-severity asset check ``context_maintenance``: counts of rewrite candidates / dead weight / noisy exclusions
    (``maintenance_report``) in metadata, with the worst few chunk ids listed. It is not "failed" by data quality alone: it is
    WARN, so it never fails a run. ``known_item_ids`` is an iterable or a zero-argument callable returning one; without it
    dead weight is not judged."""
    key = dg.AssetKey.from_user_string(asset_key)

    @dg.asset_check(asset=key, name="context_maintenance", description="Chunks worth rewriting, dead weight and noisy exclusions, from real usage.")
    def check(context):
        known = known_item_ids() if callable(known_item_ids) else known_item_ids
        report = store.maintenance_report(
            asset_key, since=(datetime.now(timezone.utc) - timedelta(days=window_days)).isoformat(), known_item_ids=known,
            min_retrievals=min_retrievals, min_outcomes=min_outcomes, bad_below=bad_below, dead_after_receipts=dead_after_receipts)
        summary = report["summary"]
        dead = report["dead_weight"]
        metadata: dict[str, Any] = {
            "rewrite_candidates": summary["rewrite_candidates"],
            "dead_weight": summary["dead_weight"] if dead is not None else dg.MetadataValue.text(report["dead_weight_reason"] or "not judged"),
            "top_performers": summary["top_performers"], "noisy_exclusions": summary["noisy_exclusions"],
            "receipts_in_window": summary["receipts_in_window"] if summary["receipts_in_window"] is not None else dg.MetadataValue.text("not counted"),
            "window_days": window_days,
            "worst_chunks": dg.MetadataValue.json([r["item_id"] for r in report["rewrite_candidates"][:10]]),
        }
        needs_work = bool(report["rewrite_candidates"] or dead or report["noisy_exclusions"])
        return dg.AssetCheckResult(passed=not needs_work, severity=dg.AssetCheckSeverity.WARN, metadata=metadata)

    return check


def build_selftest_asset(store: ContextReceiptStore, resource_key: str, *, prior_strength: float = 5.0) -> Any:
    """Asset ``<resource_key>_selftest``: runs ``store.selftest()``; one materialization verifies the configured backend.
    Fails (with the step table as metadata) when any step failed."""
    columns = [dg.TableColumn("step", "string"), dg.TableColumn("ok", "bool"), dg.TableColumn("detail", "string")]

    @dg.asset(name=f"{resource_key}_selftest", group_name="context_receipts",
              description="Verifies the configured receipt backend end to end with synthetic receipts it then deletes.")
    def selftest_asset(context: dg.AssetExecutionContext):
        results = store.selftest(prior_strength=prior_strength)
        table = dg.MetadataValue.table(records=[dg.TableRecord(r) for r in results], schema=dg.TableSchema(columns=columns))
        failed = [r for r in results if not r["ok"]]
        metadata = {"steps": table, "passed": len(results) - len(failed), "failed": len(failed), "backend": store.database_path}
        if failed:
            raise dg.Failure(description="receipt store self-test failed: " + "; ".join(f"{r['step']}: {r['detail']}" for r in failed),
                             metadata=metadata)
        return dg.MaterializeResult(metadata=metadata)

    return selftest_asset


def _current_data_version(instance: Any, asset_key: dg.AssetKey, partition: str | None = None) -> str | None:
    """Latest (partition's) materialization data version, or None when unknown (staleness not judged)."""
    record = instance.get_latest_data_version_record(asset_key, partition_key=partition)
    materialization = getattr(record, "asset_materialization", None) if record else None
    if materialization is None:
        return None
    return (materialization.tags or {}).get("dagster/data_version")


def build_usage_sensor(
    store: ContextReceiptStore,
    *,
    name: str,
    interval_seconds: int,
    rebuild_asset_keys: list[str],
    stale_reads_threshold: int,
    prior_strength: float,
    implicit_signals: bool = False,
    reformulation_window_seconds: float = 120.0,
    enforce_retention: bool = False,
    default_retention_days: float | None = None,
    publish_recent_ratings: bool = True,
    recent_ratings_limit: int = 20,
    running: bool = False,
) -> dg.SensorDefinition:
    """Cold-path sensor: tail receipts, report aggregated usage, learn priors, request rebuilds.

    Emits one AssetObservation per source asset per tick (aggregated, never one event
    per receipt, or per (asset, partition) for partitioned sources). ``source_version`` on
    receipt items is compared with the asset's (or that partition's) latest
    ``dagster/data_version``; reads of an older version are *stale reads*. Only assets
    listed in ``rebuild_asset_keys`` can be re-materialized by this sensor.

    When ``publish_recent_ratings`` (default on), each observation's metadata also carries
    ``context_receipts/recent_ratings`` -- ``store.recent_outcomes(asset_key, limit=
    recent_ratings_limit)``, individual rating events (never folded into a mean the way the
    rest of this metadata is), wrapped with a ``schema_version`` so a UI can tell which shape
    it's reading, the same convention ``receipts_feedback`` already uses.
    """
    rebuild_keys = [dg.AssetKey.from_user_string(k) for k in rebuild_asset_keys]

    @dg.sensor(
        name=name,
        minimum_interval_seconds=interval_seconds,
        default_status=dg.DefaultSensorStatus.RUNNING if running else dg.DefaultSensorStatus.STOPPED,
        asset_selection=dg.AssetSelection.assets(*rebuild_keys) if rebuild_keys else None,
        description="Aggregates context receipts onto assets, refreshes item priors, requests rebuilds.",
    )
    def context_receipt_usage_sensor(context: dg.SensorEvaluationContext):
        state = json.loads(context.cursor) if context.cursor else {}
        if enforce_retention:
            policies = context_policies(context.repository_def.asset_graph)
            deleted = store.enforce_retention(
                {k: p.retention_days for k, p in policies.items()}, default_days=default_retention_days)["receipts_deleted"]
            if deleted:
                context.log.info(f"retention: deleted {deleted} receipt(s) past their policy retention")
        if implicit_signals:  # written before reading so they are scored in this same tick
            store.derive_implicit_outcomes(
                window_seconds=reformulation_window_seconds,
                since=(datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
            )
        data = store.read_since(state.get("r", 0), state.get("e", 0))
        # A rating that was taken back has no outcome of its own, but what its assets say about their ratings has to change.
        taken_back = {e["receipt_id"] for e in data["events"] if e["event_type"] == "outcome_retraction"}
        if not data["receipts"] and not data["outcomes"] and not taken_back:
            return dg.SkipReason("no new receipts or outcomes")

        usage: dict[tuple[str, str | None], dict[str, Any]] = {}

        def bucket(key: str, partition: str | None) -> dict[str, Any]:
            return usage.setdefault(
                (key, partition),
                {"retrievals": 0, "receipts": set(), "explored": 0, "excluded": {}, "stale": 0,
                 "outcomes": 0, "outcome_sum": 0.0, "versions": {}, "by_code_version": {}},
            )

        current: dict[tuple[str, str | None], str | None] = {}
        for receipt in data["receipts"]:
            for item in receipt["items"]:
                key = item["source_asset_key"]
                if not key:
                    continue
                part = item.get("source_partition")
                if (key, part) not in current:
                    current[(key, part)] = _current_data_version(
                        context.instance, dg.AssetKey.from_user_string(key), part
                    )
                b = bucket(key, part)
                b["retrievals"] += 1
                b["receipts"].add(receipt["receipt_id"])
                b["explored"] += item["selection"] == "explore"
                version = item["source_version"]
                if current[(key, part)] is not None and version is not None and version != current[(key, part)]:
                    b["stale"] += 1
            for item in receipt["excluded"]:
                if item["source_asset_key"]:
                    reasons = bucket(item["source_asset_key"], item.get("source_partition"))["excluded"]
                    reasons[item["reason"]] = reasons.get(item["reason"], 0) + 1
        for receipt_id in taken_back:
            for item in (store.get_receipt(receipt_id) or {}).get("items") or []:
                if item.get("source_asset_key"):
                    bucket(item["source_asset_key"], item.get("source_partition"))
        for outcome in data["outcomes"]:
            for key, part, code_version in outcome["sources"]:
                b = bucket(key, part)
                b["outcomes"] += 1
                b["outcome_sum"] += outcome["value"]
                cv = b["by_code_version"].setdefault(code_version or "unknown", [0, 0.0])
                cv[0] += 1
                cv[1] += outcome["value"]

        stale_state = state.get("stale", {})
        events, run_requests = [], []
        for (key, part), b in sorted(usage.items(), key=lambda kv: (kv[0][0], kv[0][1] or "")):
            version = current.get((key, part))
            state_key = f"{key}|{part or ''}"
            prior = stale_state.get(state_key, {})
            running = (prior.get("n", 0) if prior.get("v") == version else 0) + b["stale"]
            stale_state[state_key] = {"v": version, "n": running}
            metadata: dict[str, Any] = {
                "context_receipts/retrievals": b["retrievals"],
                "context_receipts/receipts": len(b["receipts"]),
                "context_receipts/explored": b["explored"],
                "context_receipts/stale_reads": b["stale"],
                "context_receipts/stale_reads_since_refresh": running,
                "context_receipts/excluded_by_reason": b["excluded"],
                "context_receipts/outcomes": b["outcomes"],
            }
            if b["outcomes"]:
                metadata["context_receipts/mean_outcome"] = round(b["outcome_sum"] / b["outcomes"], 4)
                metadata["context_receipts/outcomes_by_code_version"] = {
                    cv: {"outcomes": n, "mean_outcome": round(total / n, 4)} for cv, (n, total) in b["by_code_version"].items()
                }
            if version is not None:
                metadata["context_receipts/current_data_version"] = version
            if publish_recent_ratings:
                metadata["context_receipts/recent_ratings"] = {
                    "schema_version": 1,
                    "ratings": store.recent_outcomes(key, limit=recent_ratings_limit),
                }
            asset_key = dg.AssetKey.from_user_string(key)
            events.append(dg.AssetObservation(asset_key=asset_key, partition=part, metadata=metadata))
            if asset_key in rebuild_keys and running >= stale_reads_threshold:
                run_requests.append(
                    dg.RunRequest(
                        run_key=f"context-rebuild:{key}:{part}:{version}",
                        asset_selection=[asset_key],
                        partition_key=part,
                    )
                )

        store.refresh_item_scores(prior_strength)
        cursor = json.dumps(
            {"r": data["receipt_cursor"], "e": data["event_cursor"], "stale": stale_state}, sort_keys=True
        )
        return dg.SensorResult(asset_events=events, run_requests=run_requests, cursor=cursor)

    return context_receipt_usage_sensor


_DBAPI_KINDS: dict[str, dict[str, Any]] = {
    # kind -> dialect, the vendor package to pip install, required keys, other accepted keys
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
# YAML (the real reported ask: identifiers were forced into the config, only secrets had an
# env-var escape hatch). The literal key keeps working unchanged for back-compat.
_ENV_VAR_ALTERNATES = {"account": "account_env_var", "user": "user_env_var"}


def _env_secret(env_var: str, what: str) -> str:
    value = dg.EnvVar(env_var).get_value()
    if not value:
        raise ValueError(f"sql_connection: environment variable {env_var} ({what}) is not set")
    return value


def _resolve_dbapi_value(spec: Mapping[str, Any], key: str, *, what: str) -> Any:
    """``spec[key]`` if given literally, else ``spec[key + "_env_var"]`` resolved from the environment (see
    ``_ENV_VAR_ALTERNATES``); ``None`` if neither was given (the key was optional after all)."""
    if spec.get(key):
        return spec[key]
    env_key = _ENV_VAR_ALTERNATES.get(key)
    if env_key and spec.get(env_key):
        return _env_secret(spec[env_key], what)
    return None


def _build_dbapi_connection(spec: Mapping[str, Any]) -> tuple[Any, str]:
    """``sql_connection`` -> ``(connection_factory, dialect)``. Validates the keys now; imports the vendor connector and reads secrets
    (``*_env_var`` keys, via ``dg.EnvVar(...).get_value()``) only when the factory is first called, so loading a code location needs neither."""
    kind = spec.get("kind")
    if kind not in _DBAPI_KINDS:
        raise ValueError(f"sql_connection.kind must be one of {sorted(_DBAPI_KINDS)}, got {kind!r}")
    info = _DBAPI_KINDS[kind]
    unknown = sorted(set(spec) - {"kind"} - set(info["required"]) - set(info["optional"]))
    if unknown:
        raise ValueError(f"sql_connection (kind: {kind}) has unknown keys {unknown}; accepted: {sorted(set(info['required']) | set(info['optional']))}")
    missing = [
        k for k in info["required"]
        if not spec.get(k) and not spec.get(_ENV_VAR_ALTERNATES.get(k, ""))
    ]
    if missing:
        alt_hint = [f"{k} (or {_ENV_VAR_ALTERNATES[k]})" if k in _ENV_VAR_ALTERNATES else k for k in missing]
        raise ValueError(f"sql_connection (kind: {kind}) requires {alt_hint}")
    if kind == "snowflake" and bool(spec.get("password_env_var")) == bool(spec.get("private_key_env_var")) and spec.get("authenticator") is None:
        raise ValueError("sql_connection (kind: snowflake) needs exactly one of password_env_var or private_key_env_var (or an authenticator)")
    spec = dict(spec)

    def importer(module: str) -> Any:
        try:
            import importlib

            return importlib.import_module(module)
        except ImportError as exc:
            raise ImportError(f"backend: sql with sql_connection kind {kind!r} needs the vendor connector, which is not installed: "
                              f"pip install {info['pip']}  (underlying error: {exc})") from exc

    def factory() -> Any:
        extra = dict(spec.get("connect_args") or {})
        if kind == "snowflake":
            connector = importer("snowflake.connector")
            args: dict[str, Any] = {k: spec[k] for k in ("warehouse", "database", "schema", "role", "authenticator") if spec.get(k)}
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


class ContextReceiptStoreComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a context receipt store for assets and agent gateways."""

    resource_key: str = Field(
        default="context_receipts",
        description="Dagster resource key for the ContextReceiptStore.",
    )
    database_path: str = Field(
        default="./context-receipts.sqlite3",
        description=(
            "SQLite file path for local or single-host prototypes (backend: sqlite). Use backend: bigquery "
            "for receipts shared across hosts."
        ),
    )
    backend: str = Field(
        default="sqlite",
        description="Where receipts live: 'sqlite' (a local file), 'bigquery' (tables in a BigQuery dataset; one load job per receipt part and per event, so only for under ~1,500 receipts+events per day per table -- use sqlite plus ContextReceiptSyncComponent for volume), or 'sql' (Postgres, MySQL, Snowflake, Databricks, DuckDB, through a SQLAlchemy URL or a plain vendor connection). The warehouse backends are shared across hosts and queryable from SQL-mode pipelines.",
    )
    sql_url_env_var: Optional[str] = Field(
        default=None,
        description="backend: sql -- env var holding a SQLAlchemy URL (postgresql://..., mysql+pymysql://..., snowflake://..., databricks://..., duckdb:///file.duckdb). Needs that database's SQLAlchemy driver installed.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    sql_connection: Optional[dict[str, Any]] = Field(
        default=None,
        description=(
            "backend: sql -- connect with the vendor's own Python connector, no SQLAlchemy needed (use this OR sql_url_env_var). "
            "kind: snowflake {account, user, warehouse, database, schema, role, password_env_var or private_key_env_var [+ private_key_passphrase_env_var]} "
            "(pip install snowflake-connector-python, which dagster-snowflake already brings); "
            "kind: databricks {server_hostname, http_path, access_token_env_var, catalog, schema} (pip install databricks-sql-connector); "
            "kind: postgres or mysql {host, port, database, user, password_env_var} (pip install psycopg2-binary or pymysql). "
            "Secrets are read from the named environment variables. Optional connect_args: extra keyword arguments for the connector. "
            "account (snowflake) and user (snowflake/postgres/mysql) may instead be given as account_env_var/user_env_var -- an env var "
            "holding the value -- so an account id or username isn't forced to sit as a literal string in a public repo's YAML; the "
            "literal key keeps working unchanged. {{ env.X }} Jinja templating also resolves these fields at YAML-load time if you prefer "
            "that over a dedicated *_env_var key -- both are real options, pick whichever reads more naturally in your project."
        ),
    )
    sql_schema: str = Field(
        default="",
        description="backend: sql -- namespace holding the five receipt tables: 'database.schema' for Snowflake, 'catalog.schema' for Databricks, 'schema' for Postgres, 'database' for MySQL; empty for the connection default.",
    )
    sql_table_prefix: str = Field(default="", description="backend: sql -- prefix for the five receipt table names.")
    bigquery_dataset: Optional[str] = Field(
        default=None,
        description="backend: bigquery -- 'project.dataset' holding the receipt tables (the dataset must already exist; the tables are created on first use). The same dataset a SQL-mode context_engineering_pipeline `receipts: {dataset: ...}` reads.",
    )
    bigquery_table_prefix: str = Field(default="", description="backend: bigquery -- prefix for the five receipt table names (e.g. 'prod_'), to keep several environments in one dataset.")
    bigquery_location: Optional[str] = Field(default=None, description="backend: bigquery -- BigQuery location, e.g. 'US' or 'EU'.")
    gcp_credentials_env_var: Optional[str] = Field(
        default=None,
        description="backend: bigquery -- env var holding the service-account JSON (base64-encoded, as dagster-gcp expects). Omit to use Application Default Credentials.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    async_writes: bool = Field(
        default=True,
        description="backend: bigquery or sql -- queue writes on a background thread (a load job takes seconds, so an agent should not wait on it). Reads see only finished writes; call flush() for read-your-writes. Not crash-safe.",
    )

    retry_max_attempts: int = Field(
        default=4,
        description="backend: bigquery or sql -- attempts (first try included) for an operation that fails with a transient error (rate limit, 5xx, connection lost, deadlock, serialization failure). 1 disables retries. Permanent errors (syntax, permission, not found, duplicate) are never retried. Writes are retry-safe: a retried receipt or event is never duplicated.",
    )
    retry_max_backoff_seconds: float = Field(
        default=20.0,
        description="backend: bigquery or sql -- ceiling of the exponential backoff between attempts (full jitter: the wait is uniform between 0 and min(this, 0.5 * 2^(attempt-1)) seconds).",
    )
    connection_max_age_seconds: Optional[float] = Field(
        default=None,
        description="backend: sql -- recycle a database connection once it is this many seconds old (guards against idle-session kills on Snowflake, Postgres and Databricks). Empty keeps a connection until it fails; a dead one is always replaced.",
    )
    usage_sensor_enabled: bool = Field(
        default=False,
        description=(
            "Add a sensor that tails receipts, reports aggregated usage as AssetObservations on "
            "the source assets, refreshes learned item priors, and can request rebuilds."
        ),
    )
    usage_sensor_interval_seconds: int = Field(default=60, description="Sensor evaluation interval.")
    usage_sensor_default_status: Literal["stopped", "running"] = Field(
        default="stopped",
        description="Whether the usage sensor starts out running. 'stopped' leaves it to be turned on in Dagster. Somebody turning it on or off there wins.",
    )
    publish_recent_ratings: bool = Field(
        default=True,
        description=(
            "Also include recent_ratings (schema_version 1: receipt_id, occurred_at, signal, value, "
            "outcome_ref, source_partition, item_ids -- never query text or chunk text) in each "
            "AssetObservation's metadata, so a UI can read individual ratings instead of only the "
            "aggregated context_receipts/* counts. recent_ratings_limit bounds how many."
        ),
    )
    recent_ratings_limit: int = Field(default=20, description="Most recent individual ratings to include per asset, when publish_recent_ratings is true.")
    rebuild_asset_keys: list[str] = Field(
        default_factory=list,
        description=(
            "Asset keys (e.g. 'support/tickets') the sensor may re-materialize when stale reads "
            "pile up. Empty means observe only, never trigger runs."
        ),
    )
    stale_reads_threshold: int = Field(
        default=25,
        description="Receipt items served from an out-of-date data version before a rebuild is requested.",
    )
    check_asset_keys: list[str] = Field(
        default_factory=list,
        description=(
            "Asset keys to attach context-health asset checks to (staleness, outcome quality, "
            "verified share). The assets must be defined in the same code location."
        ),
    )
    check_window_hours: float = Field(default=24.0, description="Lookback window for the checks.")
    max_stale_share: float = Field(default=0.1, description="Fail context_staleness above this share of stale reads.")
    min_mean_outcome: float = Field(default=-0.2, description="Warn context_outcome_quality below this mean outcome.")
    min_verified_share: float = Field(default=0.5, description="Warn context_verified_share below this share.")
    min_checked_receipts: int = Field(default=5, description="Outcomes needed before the quality check judges.")
    max_ungrounded_rate: float = Field(default=0.1, description="Warn context_grounding above this share of ungrounded claims (reported by a verifier in evidence details).")
    enforce_retention: bool = Field(
        default=False,
        description=(
            "Have the usage sensor delete receipts past the retention_days declared in the policies of the assets "
            "they used (the shortest applicable retention wins). Reads policies from every context asset in the "
            "code location. This is the only deletion the receipt store performs."
        ),
    )
    default_retention_days: Optional[float] = Field(
        default=None,
        description=(
            "Retention in days for receipts of assets whose context policy declares none (and receipts that touched no asset). "
            "An asset's own retention_days always wins. Applied by the usage sensor only when enforce_retention is true. "
            "None keeps such receipts forever; nothing is deleted by default."
        ),
    )
    pseudonymize_callers: bool = Field(
        default=False,
        description=(
            "Store caller_id and mcp_session_id as a keyed hash (h: + HMAC-SHA256, 32 hex chars) instead of the raw id, in every "
            "backend. Deterministic, so a caller/session still groups. Needs pseudonym_salt_env_var. Existing rows are not rewritten."
        ),
    )
    pseudonym_salt_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding the secret salt for pseudonymize_callers. Changing it breaks continuity with earlier "
            f"receipts. Optional: when pseudonymize_callers is true and this is unset, {_DEFAULT_PSEUDONYM_SALT_ENV_VAR!r} "
            "is used as a conventional fallback -- set that one env var once across every context_receipt_store "
            "deployment in a project instead of wiring a dedicated salt var per component instance. Still requires "
            "the chosen env var to actually be set at runtime; neither name has a baked-in value."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    selftest_asset: bool = Field(
        default=False,
        description=(
            "Off by default -- set to true to add an asset '<resource_key>_selftest' that exercises the "
            "CONFIGURED backend with synthetic receipts (then deletes them) and fails if any step fails. Works "
            "identically regardless of which backend/connection shape is configured (sqlite, bigquery, "
            "backend='sql' via sql_url_env_var, or backend='sql' via sql_connection) -- there is no separate "
            "flag or extra step needed per shape; materialize '<resource_key>_selftest' after setting this true."
        ),
    )
    maintenance_check_asset_keys: list[str] = Field(
        default_factory=list,
        description="Asset keys to attach a WARN-severity 'context_maintenance' check to: counts of chunks worth rewriting, dead weight and noisy exclusions. Never fails a run.",
    )
    maintenance_window_days: float = Field(default=30.0, description="Lookback window for the context_maintenance check.")
    maintenance_min_retrievals: int = Field(default=5, description="A chunk needs this many retrievals before the maintenance check judges it.")
    maintenance_min_outcomes: int = Field(default=3, description="A chunk needs this many rated retrievals before the maintenance check judges it.")
    maintenance_bad_below: float = Field(default=-0.3, description="Chunks whose mean outcome is at or below this are rewrite candidates.")
    implicit_signals_enabled: bool = Field(
        default=False,
        description=(
            "Derive weak implicit outcomes from session behaviour: a caller re-asking within "
            "reformulation_window_seconds with a different query marks the earlier receipt 'reformulated' (-0.2). "
            "A heuristic that needs mcp_session_id and query_hash on receipts; off by default."
        ),
    )
    reformulation_window_seconds: float = Field(default=120.0, description="Max gap between two retrievals to count as a reformulation.")
    score_prior_strength: float = Field(
        default=5.0,
        description="Shrinkage for item quality priors: higher needs more outcome evidence to move a prior.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Context Receipt Store', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if isinstance(self.retry_max_attempts, bool) or self.retry_max_attempts < 1:
            raise ValueError(f"retry_max_attempts must be an integer >= 1, got {self.retry_max_attempts!r}")
        if self.retry_max_backoff_seconds < 0:
            raise ValueError(f"retry_max_backoff_seconds must be >= 0, got {self.retry_max_backoff_seconds!r}")
        if self.connection_max_age_seconds is not None and self.connection_max_age_seconds <= 0:
            raise ValueError(f"connection_max_age_seconds must be positive or empty, got {self.connection_max_age_seconds!r}")
        retry = {"retry_max_attempts": self.retry_max_attempts, "retry_max_backoff_seconds": self.retry_max_backoff_seconds}
        if self.backend == "sqlite":
            store: ContextReceiptStore = ContextReceiptStore(os.path.expanduser(self.database_path))
        elif self.backend == "bigquery":
            if not self.bigquery_dataset:
                raise ValueError("backend: bigquery requires bigquery_dataset ('project.dataset')")
            project = self.bigquery_dataset.strip("`").split(".")[0]
            location, env_var = self.bigquery_location, self.gcp_credentials_env_var

            def client_factory():
                try:
                    from dagster_gcp import BigQueryResource  # dagster-gcp is only needed for this backend
                except ImportError as exc:
                    raise ImportError("backend: bigquery needs dagster-gcp (it brings google-cloud-bigquery): pip install dagster-gcp") from exc

                creds = dg.EnvVar(env_var).get_value() if env_var else None
                return BigQueryResource(project=project, location=location, gcp_credentials=creds).get_client()

            cls = AsyncBigQueryContextReceiptStore if self.async_writes else BigQueryContextReceiptStore
            store = cls(self.bigquery_dataset, client_factory=client_factory, table_prefix=self.bigquery_table_prefix, **retry)
        elif self.backend == "sql":
            if bool(self.sql_url_env_var) == bool(self.sql_connection):
                raise ValueError("backend: sql requires exactly one of sql_url_env_var (the env var holding a SQLAlchemy URL) "
                                 "or sql_connection (the vendor connector settings)")
            cls = AsyncSqlContextReceiptStore if self.async_writes else SqlContextReceiptStore
            if self.sql_connection:
                factory, dialect = _build_dbapi_connection(self.sql_connection)
                store = cls(connection_factory=factory, dialect=dialect, schema=self.sql_schema, table_prefix=self.sql_table_prefix,
                            connection_max_age_seconds=self.connection_max_age_seconds, **retry)
            else:
                url_env = self.sql_url_env_var

                engine_kw: dict[str, Any] = {"pool_pre_ping": True}
                if self.connection_max_age_seconds:
                    engine_kw["pool_recycle"] = int(self.connection_max_age_seconds)

                def engine_factory():
                    return _create_sql_engine(dg.EnvVar(url_env).get_value(), **engine_kw)

                store = cls(engine_factory, schema=self.sql_schema, table_prefix=self.sql_table_prefix,
                            connection_max_age_seconds=self.connection_max_age_seconds, **retry)
        else:
            raise ValueError(f"backend must be 'sqlite', 'bigquery' or 'sql', got {self.backend!r}")
        if self.pseudonymize_callers:
            salt_env = self.pseudonym_salt_env_var or _DEFAULT_PSEUDONYM_SALT_ENV_VAR

            def salt() -> str:
                value = dg.EnvVar(salt_env).get_value()
                if not value:
                    raise ValueError(
                        f"pseudonymize_callers is on but its salt env var ({salt_env!r}, "
                        f"{'from pseudonym_salt_env_var' if self.pseudonym_salt_env_var else 'the conventional default'}) "
                        "is not set"
                    )
                return value

            store.enable_pseudonymization(salt)
        retention_misconfigured = (
            self.default_retention_days is not None
            and self.default_retention_days > 0
            and not (self.enforce_retention and self.usage_sensor_enabled)
        )
        if self.default_retention_days is not None and self.default_retention_days <= 0:
            raise ValueError("default_retention_days must be positive")
        retention_active = self.enforce_retention and self.usage_sensor_enabled
        no_privacy_controls = self.backend in ("bigquery", "sql") and not retention_active and not self.pseudonymize_callers
        # Combined into one warning (never two) regardless of which condition(s) actually apply --
        # a deployment that trips both used to see two separate log.warning calls back to back.
        if retention_misconfigured and no_privacy_controls:
            logger.warning(
                "context_receipt_store (%s): default_retention_days is set but nothing will be deleted (needs "
                "enforce_retention: true and usage_sensor_enabled: true), and receipts in a shared warehouse contain "
                "caller ids and session ids with neither retention nor pseudonymize_callers active; consider "
                "enforce_retention/usage_sensor_enabled and/or pseudonymize_callers: true.", self.backend)
        elif retention_misconfigured:
            logger.warning("default_retention_days is set but nothing will be deleted: it needs enforce_retention: true and usage_sensor_enabled: true")
        elif no_privacy_controls:
            logger.warning(
                "context_receipt_store (%s): receipts in a shared warehouse contain caller ids and session ids, and neither "
                "retention (enforce_retention with usage_sensor_enabled) nor pseudonymize_callers is configured; consider "
                "pseudonymize_callers: true and/or default_retention_days.", self.backend)
        sensors = []
        if self.usage_sensor_enabled:
            sensors.append(
                build_usage_sensor(
                    store,
                    name=f"{self.resource_key}_usage_sensor",
                    interval_seconds=self.usage_sensor_interval_seconds,
                    rebuild_asset_keys=self.rebuild_asset_keys,
                    stale_reads_threshold=self.stale_reads_threshold,
                    prior_strength=self.score_prior_strength,
                    implicit_signals=self.implicit_signals_enabled,
                    enforce_retention=self.enforce_retention,
                    default_retention_days=self.default_retention_days,
                    reformulation_window_seconds=self.reformulation_window_seconds,
                    publish_recent_ratings=self.publish_recent_ratings,
                    recent_ratings_limit=self.recent_ratings_limit,
                    running=self.usage_sensor_default_status == "running",
                )
            )
        checks = [
            check
            for key in self.check_asset_keys
            for check in build_usage_checks(
                store, key,
                window_hours=self.check_window_hours,
                max_stale_share=self.max_stale_share,
                min_mean_outcome=self.min_mean_outcome,
                min_verified_share=self.min_verified_share,
                min_checked_receipts=self.min_checked_receipts,
                max_ungrounded_rate=self.max_ungrounded_rate,
            )
        ]
        checks += [
            build_maintenance_check(
                store, key, window_days=self.maintenance_window_days, min_retrievals=self.maintenance_min_retrievals,
                min_outcomes=self.maintenance_min_outcomes, bad_below=self.maintenance_bad_below)
            for key in self.maintenance_check_asset_keys
        ]
        return dg.Definitions(
            resources={self.resource_key: dg.ResourceDefinition.hardcoded_resource(store)},
            assets=[build_selftest_asset(store, self.resource_key, prior_strength=self.score_prior_strength)] if self.selftest_asset else [],
            sensors=sensors,
            asset_checks=checks,
        )


# ── KnowledgeSearch: the gateway-side counterpart to vector_store_writer/context_engineering_pipeline's
# write_vector_store step and ReceiptMiddleware (fastmcp_receipt_middleware.py) ──────────────────────────
#
# A gateway process (e.g. a FastMCP server) wires these three together: `KnowledgeSearch.search()` embeds
# a query with the SAME provider/model the index was built with, queries the vector store, drops
# quarantined chunks, optionally reorders by learned item priors (`rerank`, defined above), and returns
# both the chunks a tool can answer with AND a `_receipt` dict shaped for
# `ContextReceiptStore.record_retrieval(**receipt)` -- which `ReceiptMiddleware` calls automatically when a
# tool's result carries a `_receipt` key, so a tool implementation never has to call the receipt store
# directly (the "tools stay receipt-agnostic" design `fastmcp_receipt_middleware.py` documents).
#
# `_receipt` never contains the raw query text or any chunk's text/content -- only item IDs,
# source-asset/version references, rank, and score (the same constraint `record_retrieval` itself
# enforces). The query is reduced to `query_hash` (sha256), one-way.
#
# Verified vector-store metadata field names this relies on (same fields `write_vector_store` stamps when
# `stamp_provenance`/`receipts` are configured, confirmed against `assets/ai/context_engineering_pipeline/
# component.py` and `assets/ai/vector_store_writer/component.py`): `chunk_id` or the row's provider-native
# id, `source_asset_key`, `source_version`, `source_code_version`, and `feedback_quarantined`/
# `feedback_prior` (only present once a `receipts` policy has run at least once -- absent on a fresh
# index, treated as not-quarantined/no-prior).
#
# Lives in this same file (not a separate gateway.py) per this repo's own self-containment rule
# (tests/test_self_contained.py: a component dir holds component.py + __init__.py, nothing else).

def _embed_query(query: str, provider: str, model: Optional[str], api_key_env_var: Optional[str], api_base: Optional[str] = None) -> list[float]:
    """Embeds ONE query string with the same provider/model an index was built with --
    mirrors `context_engineering_pipeline`'s own `_do_embed_raw` provider dispatch (single
    query, not batched, since a gateway answers one question at a time)."""
    import os

    if provider == "sentence_transformers":
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError:
            raise ImportError("embed_provider='sentence_transformers' requires: pip install sentence-transformers")
        model_name = model or "all-MiniLM-L6-v2"
        loaded = _embed_query.__dict__.setdefault("loaded", {})  # loading it takes seconds, and a server answers many questions
        if (SentenceTransformer, model_name) not in loaded:
            loaded[SentenceTransformer, model_name] = SentenceTransformer(model_name)
        return loaded[SentenceTransformer, model_name].encode([query], normalize_embeddings=True, show_progress_bar=False)[0].tolist()

    if provider == "openai":
        try:
            import openai
        except ImportError:
            raise ImportError("embed_provider='openai' requires: pip install openai")
        client = openai.OpenAI(api_key=os.environ.get(api_key_env_var or "OPENAI_API_KEY"), **({"base_url": api_base} if api_base else {}))
        resp = client.embeddings.create(model=model or "text-embedding-3-small", input=[query])
        return resp.data[0].embedding

    if provider == "cohere":
        try:
            import cohere
        except ImportError:
            raise ImportError("embed_provider='cohere' requires: pip install cohere")
        client = cohere.Client(api_key=os.environ.get(api_key_env_var or "COHERE_API_KEY"))
        resp = client.embed(texts=[query], model=model or "embed-english-v3.0", input_type="search_query")
        return resp.embeddings[0]

    if provider == "litellm":
        try:
            import litellm
        except ImportError:
            raise ImportError("embed_provider='litellm' requires: pip install litellm")
        api_key = os.environ.get(api_key_env_var) if api_key_env_var else None
        resp = litellm.embedding(model=model or "text-embedding-3-small", input=[query], api_key=api_key, **({"api_base": api_base} if api_base else {}))
        return resp.data[0]["embedding"]

    if provider == "voyage":
        import json as _json
        import urllib.request as _urlreq
        _req = _urlreq.Request("https://api.voyageai.com/v1/embeddings", data=_json.dumps({"input": [query], "model": model or "voyage-4", "input_type": "query"}).encode("utf-8"),
                               headers={"Content-Type": "application/json", "Authorization": "Bearer " + os.environ.get(api_key_env_var or "VOYAGE_API_KEY", "")})
        with _urlreq.urlopen(_req, timeout=60) as _resp:
            return _json.loads(_resp.read())["data"][0]["embedding"]
    raise ValueError(f"KnowledgeSearch: unsupported embed_provider {provider!r}. Valid: sentence_transformers, openai, cohere, litellm, voyage.")


def _build_s3vectors_client(region_name: str) -> Any:
    """Isolated client construction -- tests monkeypatch this to return a fake client instead of calling the real
    (paid, AWS-account-specific) API. Mirrors vector_store_writer's/vector_store_query's own
    `_build_s3vectors_client` (duplicated per this repo's self-contained-component convention)."""
    import boto3

    return boto3.client("s3vectors", region_name=region_name)


class _DemoS3VectorsClient:
    """Deterministic, zero-cost stand-in for `boto3.client("s3vectors")`'s query path. Reads the same local JSON
    file format VectorStoreWriterComponent's demo mode writes, and brute-force cosine-ranks against it."""

    def __init__(self, path: str):
        self._path = path

    def query_vectors(self, vectorBucketName: str, indexName: str, topK: int, queryVector: dict[str, Any],
                       filter: Optional[dict[str, Any]] = None, returnMetadata: bool = True, returnDistance: bool = True, **_kw) -> dict[str, Any]:
        import json
        import math
        import os

        if not os.path.exists(self._path):
            return {"vectors": []}
        with open(self._path, encoding="utf-8") as f:
            data = json.load(f)
        index = (data.get("indexes") or {}).get(indexName, {"vectors": {}})
        query = queryVector["float32"]
        query_norm = math.sqrt(sum(x * x for x in query)) or 1.0

        scored = []
        for key, entry in index["vectors"].items():
            metadata = entry.get("metadata", {})
            if filter and not all(metadata.get(k) == v for k, v in filter.items()):
                continue
            vec = entry["data"]["float32"]
            dot = sum(a * b for a, b in zip(query, vec))
            vec_norm = math.sqrt(sum(x * x for x in vec)) or 1.0
            cosine_distance = 1.0 - (dot / (query_norm * vec_norm))
            scored.append((cosine_distance, key, metadata))

        scored.sort(key=lambda t: t[0])
        results = []
        for distance, key, metadata in scored[:topK]:
            item = {"key": key}
            if returnMetadata:
                item["metadata"] = metadata
            if returnDistance:
                item["distance"] = distance
            results.append(item)
        return {"vectors": results}


def _query_vector_store(
    embedding: list[float], *, provider: str, connection_string: Optional[str], collection_name: str,
    top_k: int, api_key_env_var: Optional[str],
    vector_bucket_name: Optional[str] = None, aws_region: Optional[str] = None, demo_mode: bool = False,
    lancedb_storage_options: Optional[dict] = None, scope: Optional[dict] = None,
) -> list[dict[str, Any]]:
    """Queries chromadb/pinecone/qdrant/faiss/s3vectors/lancedb/pgvector for the nearest `top_k` vectors. Returns a list of
    `{"id", "metadata", "distance_or_score"}` dicts -- the raw provider result, not yet
    quarantine-filtered or reranked (`KnowledgeSearch.search` does that).

    scope (optional) -- {"key": metadata field, "values": [allowed values], "include_unscoped": bool}: the store
    returns only chunks whose `key` is one of `values` (or, with include_unscoped, has no `key` at all). Pushed into
    the query on pgvector, lancedb, qdrant and pinecone (and chromadb without include_unscoped), so a small
    partition in a big collection still fills top_k. faiss, s3vectors and chromadb with include_unscoped can't
    express it and return unfiltered hits: the caller must filter them (KnowledgeSearchResource.search always does)."""
    import os
    if scope is not None and not scope.get("values") and not scope.get("include_unscoped"):
        return []  # nothing this caller may see

    if provider == "chromadb":
        _ready_chromadb()
        import chromadb
        if "://" in (connection_string or ""):  # a server: https://host:port, with ?tenant=...&database=... for Chroma Cloud
            from urllib.parse import parse_qsl, urlsplit
            url = urlsplit(connection_string)
            key = os.environ.get(api_key_env_var or "")
            client = chromadb.HttpClient(
                host=url.hostname, port=url.port or (443 if url.scheme == "https" else 8000), ssl=url.scheme == "https",
                headers={"x-chroma-token": key} if key else {}, **dict(parse_qsl(url.query)))
        else:
            client = chromadb.PersistentClient(path=connection_string or "./chroma_db")
        collection = client.get_collection(name=collection_name)
        where = {scope["key"]: {"$in": list(scope["values"])}} if scope is not None and not scope.get("include_unscoped") else None
        res = collection.query(query_embeddings=[embedding], n_results=top_k, **({"where": where} if where else {}))
        out = []
        for i in range(len(res["ids"][0])):
            out.append({
                "id": res["ids"][0][i],
                "metadata": (res.get("metadatas") or [[]])[0][i] if res.get("metadatas") else {},
                "document": (res.get("documents") or [[]])[0][i] if res.get("documents") else None,
                "score": None,
            })
        return out

    if provider == "pinecone":
        from pinecone import Pinecone
        pc = Pinecone(api_key=os.environ.get(api_key_env_var or "PINECONE_API_KEY"))
        index = pc.Index(collection_name)
        flt = None
        if scope is not None:
            ors = ([{scope["key"]: {"$in": list(scope["values"])}}] if scope.get("values") else []) + (
                [{scope["key"]: {"$exists": False}}] if scope.get("include_unscoped") else [])
            flt = ors[0] if len(ors) == 1 else {"$or": ors}
        resp = index.query(vector=embedding, top_k=top_k, include_metadata=True, **({"filter": flt} if flt else {}))
        return [{"id": m["id"], "metadata": m.get("metadata") or {}, "document": None, "score": m.get("score")} for m in resp["matches"]]

    if provider == "qdrant":
        from qdrant_client import QdrantClient
        where_ = connection_string or "localhost"
        folder = "://" not in where_ and ("/" in where_ or "\\" in where_)
        if folder:
            import time
            if not os.path.isdir(where_):
                raise ValueError(f"KnowledgeSearch: there is no Qdrant folder at {where_!r}. Build the knowledge base first.")
            for attempt in range(40):  # one program at a time can have the folder open, and each has it only briefly
                try:
                    client = QdrantClient(path=where_)
                    break
                except RuntimeError as e:
                    if "already accessed" not in str(e) or attempt == 39:
                        raise
                    time.sleep(0.25)
        else:
            client = QdrantClient(url=where_, api_key=os.environ.get(api_key_env_var) if api_key_env_var else None)
        qfilter = None
        if scope is not None:
            from qdrant_client import models as qm
            should = ([qm.FieldCondition(key=scope["key"], match=qm.MatchAny(any=list(scope["values"])))] if scope.get("values") else []) + (
                [qm.IsEmptyCondition(is_empty=qm.PayloadField(key=scope["key"]))] if scope.get("include_unscoped") else [])
            qfilter = qm.Filter(should=should)
        try:
            hits = client.query_points(collection_name=collection_name, query=embedding, limit=top_k, **({"query_filter": qfilter} if qfilter else {})).points
        finally:
            if folder:
                client.close()
        return [{"id": h.id, "metadata": h.payload or {}, "document": None, "score": h.score} for h in hits]

    if provider == "faiss":
        import faiss
        import pickle
        import numpy as np

        index_path = connection_string or f"./{collection_name}.faiss"
        metadata_path = index_path.replace(".faiss", "_metadata.pkl")
        faiss_index = faiss.read_index(index_path)
        query_vector = np.array([embedding]).astype("float32")
        distances, indices = faiss_index.search(query_vector, top_k)
        with open(metadata_path, "rb") as f:
            metadata = pickle.load(f)
        return [
            {"id": int(doc_idx), "metadata": metadata[doc_idx] if doc_idx < len(metadata) else {}, "document": None, "score": float(distances[0][i])}
            for i, doc_idx in enumerate(indices[0])
        ]

    if provider == "s3vectors":
        if not vector_bucket_name:
            raise ValueError("KnowledgeSearch: provider='s3vectors' requires vector_bucket_name.")
        client = _DemoS3VectorsClient(connection_string or f"./{vector_bucket_name}_{collection_name}_s3vectors_demo.json") if demo_mode else _build_s3vectors_client(aws_region)
        resp = client.query_vectors(
            vectorBucketName=vector_bucket_name, indexName=collection_name, topK=top_k,
            queryVector={"float32": [float(x) for x in embedding]}, returnMetadata=True, returnDistance=True,
        )
        return [{"id": v["key"], "metadata": v.get("metadata") or {}, "document": None, "score": v.get("distance")} for v in resp.get("vectors", [])]

    if provider == "lancedb":
        import lancedb

        db = lancedb.connect(connection_string or "./lancedb_data", storage_options=lancedb_storage_options)
        tbl = db.open_table(collection_name)
        q = tbl.search(embedding)
        if scope is not None:
            key = scope["key"]
            if key in tbl.schema.names:
                conds = []
                if scope.get("values"):
                    conds.append(f"{key} IN (" + ", ".join("'" + str(v).replace("'", "''") + "'" for v in scope["values"]) + ")")
                if scope.get("include_unscoped"):
                    conds.append(f"{key} IS NULL")
                q = q.where(" OR ".join(conds), prefilter=True)
            elif not scope.get("include_unscoped"):
                return []  # no chunk has the scope column, so none is anybody's
        hits_df = q.limit(top_k).to_pandas()
        out = []
        for _, hit in hits_df.iterrows():
            metadata = {c: hit[c] for c in hits_df.columns if c not in ("vector", "_distance")}
            out.append({
                "id": metadata.get("chunk_id"),
                "metadata": metadata,
                "document": None,
                "score": float(hit["_distance"]) if "_distance" in hits_df.columns else None,
            })
        return out

    if provider == "pgvector":
        # Postgres + the pgvector extension, in the table context_engineering_pipeline's write_vector_store op
        # creates (provider='pgvector'): chunk_id, document, metadata JSONB, embedding vector. collection_name is
        # the table ("schema.table" works); api_key_env_var names the env var holding the Postgres URL.
        import json
        try:
            import psycopg
            from psycopg import sql
        except ImportError:
            raise ImportError("provider='pgvector' requires: pip install 'psycopg[binary]'")
        url_var = api_key_env_var or "DATABASE_URL"
        url = os.environ.get(url_var)
        login = {}
        if (connection_string or "").startswith("postgres"):  # the address without its password, which is in the env var
            url, login = connection_string, {"password": url} if url else {}
        if not url:
            raise ValueError(f"KnowledgeSearch: provider='pgvector' reads the Postgres URL from env var {url_var!r}, which is not set.")
        vec = "[" + ",".join(repr(float(x)) for x in embedding) + "]"
        # Several tables, comma-separated (one per source, same embedding model), are searched as one knowledge base:
        # the nearest top_k across all of them.
        tables = [t.strip() for t in collection_name.split(",") if t.strip()]
        where, where_args = sql.SQL(""), []
        if scope is not None:
            conds = []
            if scope.get("values"):
                conds.append(sql.SQL("metadata->>%s = ANY(%s)"))
                where_args += [scope["key"], list(scope["values"])]
            if scope.get("include_unscoped"):
                conds.append(sql.SQL("metadata->>%s IS NULL"))
                where_args.append(scope["key"])
            where = sql.SQL(" WHERE ") + sql.SQL(" OR ").join(conds)
        one = sql.SQL("(SELECT chunk_id, document, metadata, embedding <=> %s::vector AS distance FROM {tbl}{where} ORDER BY distance LIMIT %s)")
        query = (sql.SQL("SELECT * FROM (") + sql.SQL(" UNION ALL ").join(one.format(tbl=sql.Identifier(*t.split(".")), where=where) for t in tables)
                 + sql.SQL(") AS hits ORDER BY distance LIMIT %s"))
        with psycopg.connect(url, **login) as conn:
            if len(tables) > 1:  # a source not built yet (no table) is skipped rather than failing the whole search
                tables = [t for t in tables if conn.execute("SELECT to_regclass(%s)", [t]).fetchone()[0] is not None]
                if not tables:
                    return []
                query = (sql.SQL("SELECT * FROM (") + sql.SQL(" UNION ALL ").join(one.format(tbl=sql.Identifier(*t.split(".")), where=where) for t in tables)
                         + sql.SQL(") AS hits ORDER BY distance LIMIT %s"))
            rows = conn.execute(query, [a for _ in tables for a in (vec, *where_args, top_k)] + [top_k]).fetchall()
        return [
            {"id": r[0], "metadata": r[2] if isinstance(r[2], dict) else json.loads(r[2] or "{}"), "document": r[1], "score": float(r[3])}
            for r in rows
        ]

    raise ValueError(f"KnowledgeSearch: unsupported provider {provider!r}. Valid: chromadb, pinecone, qdrant, faiss, s3vectors, lancedb, pgvector.")


class KnowledgeSearch:
    """Gateway-side helper so a FastMCP (or any other) tool needs no hand-written vector
    search code. Construct once per knowledge base; call `.search(query)` per request.

        knowledge = KnowledgeSearch(
            provider="chromadb", connection_string="./chroma_db", collection_name="kb",
            embed_provider="sentence_transformers", embed_model="all-MiniLM-L6-v2",
        )

        @mcp.tool()
        async def search_knowledge(query: str, caller_id: str, purpose: str) -> dict:
            return knowledge.search(query, context_name="kb", caller_id=caller_id, purpose=purpose)
    """

    def __init__(
        self,
        *,
        provider: str,
        connection_string: Optional[str] = None,
        collection_name: str,
        embed_provider: str = "sentence_transformers",
        embed_model: Optional[str] = None,
        api_key_env_var: Optional[str] = None,
        embed_api_key_env_var: Optional[str] = None,
        text_metadata_key: str = "text",
        exclude_quarantined: bool = True,
        vector_bucket_name: Optional[str] = None,
        aws_region: Optional[str] = None,
        demo_mode: bool = False,
    ):
        self.provider = provider
        self.connection_string = connection_string
        self.collection_name = collection_name
        self.embed_provider = embed_provider
        self.embed_model = embed_model
        self.api_key_env_var = api_key_env_var
        self.embed_api_key_env_var = embed_api_key_env_var
        self.text_metadata_key = text_metadata_key
        self.exclude_quarantined = exclude_quarantined
        self.vector_bucket_name = vector_bucket_name
        self.aws_region = aws_region
        self.demo_mode = demo_mode

    def search(
        self,
        query: str,
        *,
        context_name: str,
        top_k: int = 10,
        purpose: Optional[str] = None,
        priors: Optional[Mapping[str, Mapping[str, Any]]] = None,
        prior_weight: float = 0.2,
    ) -> dict[str, Any]:
        """Returns `{"chunks": [...], "_receipt": {...}}`. `chunks` carries real chunk text
        for the tool/agent to answer with; `_receipt` never does -- pass it straight through
        as a tool's `_receipt` key and `ReceiptMiddleware` records it automatically."""
        embedding = _embed_query(query, self.embed_provider, self.embed_model, self.embed_api_key_env_var)
        raw_hits = _query_vector_store(
            embedding, provider=self.provider, connection_string=self.connection_string,
            collection_name=self.collection_name, top_k=top_k, api_key_env_var=self.api_key_env_var,
            vector_bucket_name=self.vector_bucket_name, aws_region=self.aws_region, demo_mode=self.demo_mode,
        )
        eligible_count = len(raw_hits)

        hits = raw_hits
        if self.exclude_quarantined:
            hits = [h for h in hits if not (h.get("metadata") or {}).get("feedback_quarantined")]

        candidates = [{"item_id": h["id"], "score": h.get("score") if h.get("score") is not None else 0.0} for h in hits]
        if priors:
            ordered = rerank(candidates, priors, top_k=top_k, prior_weight=prior_weight)
            order = [c["item_id"] for c in ordered]
            hits = sorted(hits, key=lambda h: order.index(h["id"]) if h["id"] in order else len(order))[:top_k]
        else:
            hits = hits[:top_k]

        chunks = []
        items = []
        for rank, h in enumerate(hits):
            meta = h.get("metadata") or {}
            text = h.get("document") or meta.get(self.text_metadata_key)
            chunks.append({
                "chunk_id": meta.get("chunk_id", h["id"]),
                "text": text,
                "metadata": {k: v for k, v in meta.items() if k != self.text_metadata_key},
            })
            items.append({
                "item_id": meta.get("chunk_id", h["id"]),
                "source_asset_key": meta.get("source_asset_key"),
                "source_version": meta.get("source_version"),
                "source_code_version": meta.get("source_code_version"),
                "rank": rank,
                "score": h.get("score"),
            })

        return {
            "chunks": chunks,
            "_receipt": {
                "context_name": context_name,
                "purpose": purpose,
                "query_hash": hashlib.sha256(query.encode("utf-8")).hexdigest(),
                "eligible_count": eligible_count,
                "items": items,
            },
        }
