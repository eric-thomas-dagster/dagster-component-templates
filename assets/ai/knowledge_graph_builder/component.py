"""KnowledgeGraphBuilderComponent -- chunk raw text, extract (subject, relation,
object) triples, resolve entity aliases, and write the result into a real graph
store. Same "pipeline component" shape as `context_engineering_pipeline`: one
YAML, a `steps:` list, each step's output is a DataFrame the next step reads
(via `source:`, or the immediately-prior step if omitted).

    type: dagster_community_components.KnowledgeGraphBuilderComponent
    attributes:
      asset_name: support_kg
      upstream_asset_key: raw_support_tickets
      id_column: ticket_id
      text_column: body
      steps:
        - {id: chunks, op: chunk, chunk_size: 1500, chunk_overlap: 150}
        - {id: triples, op: extract, method: llm, model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
        - {id: resolved, op: resolve, min_mentions: 2}
        - {id: graph, op: write_graph, provider: networkx, path: /tmp/support_kg.json}

Shared chunk-id contract: `chunk`'s algorithm, default id scheme
(`{prefix}{source_id}_{index}`), and content_hash formula (sha256 of the
chunk text) are copied verbatim from context_engineering_pipeline's own
chunk op. Given the SAME source text and the SAME chunk_size/chunk_overlap/
preserve_sentences/chunk_id_prefix, both pipelines produce byte-identical
chunk_id and content_hash values for the same chunk -- a vector knowledge
base (context_engineering_pipeline) and this knowledge graph can be joined
by chunk_id (see hybrid_knowledge_search_server). To chunk the corpus only
ONCE and feed both: run context_engineering_pipeline with per_step_ops:
true, then point THIS component's `upstream_asset_key` at that pipeline's
own `<asset_name>_<chunk step id>` per-step asset and start `steps:` with
op='extract' instead of op='chunk' (the first step may be either).

Op coverage:

- chunk:        fixed-size chunking with sentence-boundary snapping and
                configurable overlap -- same output contract as
                context_engineering_pipeline's own chunk op (chunk_id,
                chunk_index, total_chunks, chunk_text, content_hash, plus
                id_column/metadata_columns carried through), reimplemented
                here rather than imported (this repo's standalone-component
                convention). May be omitted -- start `steps:` with
                op='extract' instead when upstream is already chunk-shaped.
- extract:      method='llm' (litellm; any entity_types/relation_types act as
                a closed vocabulary hint) or method='spacy' (free, local,
                dependency-parse-based subject-verb-object extraction over
                named entities -- no API key, modest precision). Each row of
                the output is ONE triple: subject, relation, object,
                subject_type, object_type, confidence, evidence, plus the
                source id_column/chunk_id/content_hash for provenance.
                `entity_schema` (method='llm' only -- spaCy can't produce
                typed field values): a declared {TypeName: {fields: {field:
                {type, required?, values?}}}} schema. The LLM is asked to
                ALSO return subject_fields/object_fields for any entity whose
                type matches a declared key; fields are validated (string/
                number/boolean/enum) and a field not declared for that type
                is silently dropped (the schema is authoritative, not a
                permissive passthrough). `on_invalid_field`: 'drop_field'
                (default, keeps the triple, drops just the bad field),
                'drop_entity' (drops the whole triple), or 'fail' (raises
                immediately, naming the violation). `closed_vocabulary`
                (requires entity_schema): drops any triple whose subject_type
                or object_type isn't a declared key, counted in
                extraction_settings.schema_violations. `lens` (requires
                `lenses: {lens_name: [entity_schema type keys]}` also set,
                and each named key to be a real entity_schema key): narrows
                this step to just that lens's type subset for this run --
                always enforced as closed_vocabulary over the subset,
                regardless of this step's own closed_vocabulary setting. A
                lens is a view over the one shared entity_schema, never a
                second ontology -- the same "one ontology, many lenses"
                knowledge_graph_capture_server's own `lenses` field uses.
- resolve:      always normalizes case/punctuation and merges exact aliases
                within the same entity type; optionally also merges near-
                duplicate names above `embedding_similarity_threshold`
                (cosine similarity of name embeddings), optionally confirmed
                by an LLM adjudication call per candidate pair before
                merging. `min_mentions` drops entities (and their triples)
                seen fewer times than this across the whole run. Also merges
                any subject_fields/object_fields from extract's entity_schema
                across aliased mentions -- first-non-null value per field key
                wins (NOT a conflict-detection system for field VALUES the
                way detect_conflicts handles triple objects; two mentions
                disagreeing on the same field silently keep the first one
                seen -- a real, acknowledged limitation).
- detect_conflicts: optional, goes between resolve and write_graph. Groups
                triples by (subject, relation) and flags any group that
                asserts more than one distinct object -- two sources
                disagreeing about the same fact -- instead of silently
                writing whichever triple happened to be extracted.
                write_graph already keys edges on the full (subject,
                relation, object), so disagreeing triples already coexist as
                separate edges today; this op is what tells you they
                disagree. `timestamp_column` (optional): the most recent
                object per group is marked 'current', older ones
                'superseded'. Without it, the most-mentioned object is
                'majority', the rest 'minority'. A group with one object is
                'sole'. `min_support` (default 1) ignores a competing object
                with fewer than this many mentions. `on_conflict`:
                'annotate' (default, keeps every row, adds
                conflict_group_id/conflict_status/competing_objects
                columns) or 'drop_minority' (keeps only the winning object
                per group). write_graph persists these three columns onto
                the edge itself when present, and reports
                conflict_groups_count/conflicting_edges_count in its
                materialization metadata.
- write_graph:  provider='networkx' (a JSON file at `path`, any fsspec URL --
                's3://bucket/key.json', 'file:///...', or a plain local path,
                so the graph store can live on S3/GCS/etc on Dagster+ Hybrid,
                not only local disk. GraphML is not supported: its
                string-only attributes can't round-trip the list-valued
                provenance fields below without lossy flattening),
                'postgres' (two plain tables, <table_prefix>_nodes and
                <table_prefix>_edges, in any Postgres -- e.g. the same
                database as a pgvector knowledge base; no graph extension
                needed. `url_env_var` names the env var holding the Postgres
                URL (default DATABASE_URL), `table_prefix` defaults to
                'knowledge_graph' and may be schema-qualified; tables are
                created on first write. Same merge rules and sync modes as
                networkx -- it is a lossless copy of that store), 'neo4j',
                'falkordb', 'memgraph' or 'arcadedb' (memgraph/arcadedb use
                the neo4j driver, see _run_graph_query), or 'rdflib' (below).
                `sync_mode`: 'upsert'
                (default, add/update only), 'replace_sources' (also remove
                triples whose source rows are in this run but that this run
                no longer produces -- a shrunk document stops leaving stale
                edges behind), or 'replace_all' (the graph becomes exactly
                this run's triples; refused when partitioned, same rule as
                `vector_store_writer`'s own replace_all). `prune_missing_sources`
                (bool, default False, any sync_mode): also deletes edges whose
                source(s) have disappeared from the upstream data altogether --
                `replace_sources` never catches that case, since a vanished
                source never again appears in this run's ids to trigger it.
                Requires this run's `id_column` values to be the FULL current
                set of valid sources (a complete snapshot, not an incremental
                batch); refused when partitioned, same reason as replace_all.
                provider='rdflib' (quick, write-only addition): real RDF
                (Turtle) at `path` instead of a property graph -- extract's
                native triples are already RDF-shaped. Entities/relations get
                minted URIs under `rdf_namespace` (percent-encoded slugs,
                collision-checked); mention_count/confidence/evidence/
                conflict_status/competing_objects/fields are attached to a
                reified rdf:Statement per edge, not to the subject/object
                directly (the same claims-vs-things distinction behind
                conflict_status itself, expressed with the real RDF
                reification vocabulary). Only `sync_mode: upsert`/`replace_all`
                are supported (no `replace_sources`/`prune_missing_sources` --
                would need per-edge source-set queries at read time). No read/
                query support ships with this: no SPARQL provider on
                `knowledge_graph_search_server`, no `reuse_from` support --
                read the output with `rdflib` or a SPARQL tool directly.
                Also persists any entity_schema fields (from extract, merged
                by resolve) onto each node as a `fields` dict -- networkx
                merges per-key (never clobbers an already-persisted field
                with a missing one); neo4j/falkordb use a simpler whole-blob
                "first write wins" rule (a documented simplification for a
                provider path not exercised against a live server in this
                repo's own tests). `entities_with_fields_count` is reported
                in materialization metadata.

Every edge in the resulting graph carries real provenance: which source
row(s) (`source_ids`), which chunk(s) (`chunk_ids` + `content_hashes`, so a
later run can tell whether a chunk changed), and a verbatim evidence snippet
per chunk (`evidences`) that supported the triple.

Incremental extraction: `extract`'s `reuse_from: {provider, ...}` (same
connection fields as `write_graph`) looks up chunks whose id+content_hash
already have provenance recorded in that graph store and reuses their
previously-extracted triples instead of paying the LLM/spaCy call again --
only new or changed chunks are actually (re-)extracted.
"""
import contextlib
import hashlib
import inspect
import json
import os
import re
import weakref
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    BackfillPolicy,
    Backoff,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    MaterializeResult,
    Output,
    Resolvable,
    RetryPolicy,
    asset,
)
from pydantic import Field


# ─── small, duplicated-not-imported helpers (this repo's standalone-component convention) ───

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


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _chunk_fixed(text: str, chunk_size: int, chunk_overlap: int, preserve_sentences: bool) -> List[str]:
    """Fixed-size chunking with overlap, optionally snapping to a nearby sentence boundary --
    same approach as context_engineering_pipeline's own _chunk_fixed (duplicated, not imported)."""
    chunks: List[str] = []
    start = 0
    text_len = len(text)
    while start < text_len:
        end = start + chunk_size
        if preserve_sentences and end < text_len:
            window = text[max(0, end - 100): min(text_len, end + 100)]
            sentence_ends = [m.end() for m in re.finditer(r"[.!?]\s", window)]
            if sentence_ends:
                closest = min(sentence_ends, key=lambda p: abs((max(0, end - 100) + p) - end))
                end = max(0, end - 100) + closest
        chunk = text[start:end].strip()
        if chunk:
            chunks.append(chunk)
        if end >= text_len:
            break
        start = max(end - chunk_overlap, start + 1)
    return chunks


def _extract_json_block(text: str) -> Any:
    """Parse text as JSON, falling back to the content of a fenced ```json block."""
    text = (text or "").strip()
    try:
        return json.loads(text)
    except Exception:
        pass
    m = re.search(r"```(?:json)?\s*(.*?)```", text, re.DOTALL)
    if m:
        return json.loads(m.group(1).strip())
    raise ValueError(f"no valid JSON found in text: {text[:200]!r}")


# ── extract op: entity_filter='basic' noise reduction ───────────────────────────────────────
# Real production evidence (docs.dagster.io, method='spacy', min_mentions: 2): the top
# "entities" by mention count were "you" (1766), "that" (1208), "we" (689), a zero-width
# space (631), "it" (492), "which" (468) -- every one a pronoun/determiner/stopword or
# invisible character that spaCy's NER didn't recognize as a real entity, so extraction fell
# back to the raw token text. entity_filter='basic' (the extract step's default) drops these
# before they ever reach resolve/write_graph; entity_filter='none' restores the old behavior.
_STOPWORD_ENTITY_BLOCKLIST = {
    "i", "you", "he", "she", "it", "we", "they", "me", "him", "her", "us", "them",
    "this", "that", "these", "those", "who", "whom", "which", "what",
    "a", "an", "the", "some", "any", "no", "all", "each", "every", "either", "neither",
    "my", "your", "his", "its", "our", "their", "mine", "yours", "ours", "theirs",
    "here", "there", "something", "someone", "anything", "anyone", "nothing", "everything",
}


def _entity_text_is_noisy(text: Optional[str], min_entity_chars: int) -> bool:
    """Text-only noise check -- the part of entity_filter='basic' that applies to EVERY
    extract method (method='llm' triples have no POS tags to check; method='spacy' triples
    get this plus the richer POS-based checks in _extract_spacy_sentence below). True when
    `text` is empty/whitespace-only, has no alphabetic character at all (catches a zero-width
    space and other invisible/punctuation-only text), is shorter than `min_entity_chars`, or
    is a common pronoun/determiner/stopword."""
    stripped = (text or "").strip()
    if not stripped:
        return True
    if not any(c.isalpha() for c in stripped):
        return True
    if len(stripped) < min_entity_chars:
        return True
    return stripped.lower() in _STOPWORD_ENTITY_BLOCKLIST


def _is_real_word(lemma: str, vocab) -> bool:
    """Best-effort 'is this verb lemma a real word, not a lemmatizer artifact' check for
    entity_filter='basic'. Always requires the lemma to be alphabetic. Beyond that: only
    meaningful for a spaCy model with real word vectors (en_core_web_md/lg) -- en_core_web_sm
    (this component's default spacy_model) ships with NO word vectors, so `is_oov` is True for
    virtually every token in it regardless of validity, making the check a no-op for sm models
    rather than a false positive flood."""
    if not lemma or not lemma.isalpha():
        return False
    if len(vocab.vectors) == 0:
        return True
    return not vocab[lemma].is_oov


def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource exposing .get_engine() (SQLAlchemy), .get_connection()
    (DBAPI), or .get_client() (vendor client), or a bare SQLAlchemy engine built from
    `database_url_env_var` when no resource is registered. Same helper/contract duplicated
    across every dual-ingestion component in this repo."""
    sql = source_config["sql"]
    resource_key = source_config.get("resource_key")
    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return pd.read_sql(sql, resource.get_engine())
        if hasattr(resource, "get_connection"):
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        if hasattr(resource, "get_client"):
            client = resource.get_client()
            if hasattr(client, "query"):
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
                try:
                    from psycopg2.extras import RealDictCursor
                    rows = client.execute_query(sql, fetch_results=True, cursor_factory=RealDictCursor)
                except ImportError:
                    rows = client.execute_query(sql, fetch_results=True)
                return pd.DataFrame([dict(r) for r in (rows or [])])
            raise ValueError(
                f"resource {resource_key!r}'s get_client() returned {type(client).__name__}, "
                "which this helper doesn't know how to query (no .query()/.to_dataframe() "
                "or .execute_query() method found)."
            )
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy), "
            f".get_connection() (DBAPI), or .get_client() (vendor client); got {type(resource).__name__}"
        )
    env_var = source_config.get("database_url_env_var")
    if env_var:
        from sqlalchemy import create_engine
        url = os.environ.get(env_var, "")
        if not url:
            raise ValueError(f"database_url_env_var {env_var!r} is unset")
        return pd.read_sql(sql, create_engine(url))
    raise ValueError("source requires 'resource_key' OR 'database_url_env_var'")


# ─── execution_mode='sql': in-warehouse extraction + write_graph(provider='sql_tables') ────────
# Same 3 dialects as context_engineering_pipeline (snowflake_cortex/bigquery/databricks); chunks
# are assumed already built by that component's own per_step_ops chunk step (or any table with the
# same id_column/chunk_id/content_hash/text_column shape) -- `source.sql` just SELECTs from it, so
# `steps:` has no 'chunk' op in SQL mode: the first (and only non-write_graph) step is 'extract'.
# Every generated statement is checked for syntactic validity with sqlglot.parse(sql, read=dialect)
# in this component's own tests (the same discipline context_engineering_pipeline's SQL mode
# documents for its own warehouse-function calls); it is not exercised against a live warehouse
# account (none available in this repo's test environment).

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


class _SqlSession:
    """Runs statements through whichever interface the warehouse resource exposes: SQLAlchemy engine, DB-API connection, or a
    BigQuery client (dagster-gcp BigQueryResource: `with resource.get_client() as client`). Duplicated verbatim from
    context_engineering_pipeline's own copy (this repo's standalone-component convention)."""

    def __init__(self, execute, fetch):
        self.execute, self.fetch = execute, fetch


@contextlib.contextmanager
def _sql_session(resource, resource_key: str):
    if hasattr(resource, "get_engine"):
        engine = resource.get_engine()
        with engine.begin() as conn:
            yield _SqlSession(lambda s: conn.exec_driver_sql(s), lambda s: list(conn.exec_driver_sql(s).fetchall()))
    elif hasattr(resource, "get_connection"):
        with resource.get_connection() as conn:
            def run(s):
                if hasattr(conn, "execute"):
                    return conn.execute(s)
                cur = conn.cursor()  # e.g. snowflake-connector connections only have cursors
                cur.execute(s)
                return cur
            yield _SqlSession(run, lambda s: list(run(s).fetchall()))
    elif inspect.isgenerator(resource) or hasattr(resource, "get_client") or hasattr(resource, "query"):
        with _vendor_client_session(resource) as client:
            yield _SqlSession(lambda s: client.query(s).result(), lambda s: list(client.query(s).result()))
    else:
        raise ValueError(f"resource {resource_key!r} must expose .get_engine(), .get_connection() or .get_client() (BigQuery).")


_SQL_DIALECTS = ("snowflake_cortex", "bigquery", "databricks")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE_RE = re.compile(r"^`?[A-Za-z0-9_\-]+`?(\.`?[A-Za-z0-9_\-]+`?){0,3}$")
_BQ_PROJECT_RE = re.compile(r"^[A-Za-z0-9_\-]+$")
_BQ_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")


def _sql_ident(value: Any, what: str) -> str:
    if not isinstance(value, str) or not _IDENT_RE.match(value):
        raise ValueError(f"execution_mode='sql': {what}={value!r} is not a plain identifier (letters, digits, underscore; not starting with a digit)")
    return value


def _sql_table(value: Any, what: str, dialect: Optional[str] = None) -> str:
    if not isinstance(value, str) or not _TABLE_RE.match(value):
        raise ValueError(f"execution_mode='sql': {what}={value!r} is not a valid table reference (up to 4 dot-separated parts of letters, digits, _ or -)")
    if dialect == "bigquery":
        parts = [p.strip("`") for p in value.split(".")]
        ok = len(parts) <= 3 and all(_BQ_NAME_RE.match(p) for p in parts[-2:]) and (len(parts) < 3 or _BQ_PROJECT_RE.match(parts[0]))
        if not ok:
            raise ValueError(f"execution_mode='sql': {what}={value!r} is not a valid BigQuery table reference ([project.]dataset.table; only the "
                             "project id may contain a dash, dataset and table names are letters, digits and _)")
        return "`" + ".".join(parts) + "`"
    return value


def _sql_str(value: Any) -> str:
    """A single-quoted string literal that is safe in BigQuery, Databricks (Spark) and Snowflake (all accept backslash escapes)."""
    s = str(value).replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
    return f"'{s}'"


def _sql_table_columns(session, dialect: str, tbl: str) -> List[str]:
    """Column names of `tbl` in ordinal order, [] when it does not exist (INFORMATION_SCHEMA.COLUMNS, so a missing table is not an exception)."""
    parts = [p.strip("`") for p in tbl.split(".")]
    name, schema = parts[-1], parts[-2] if len(parts) >= 2 else None
    if schema is None:
        if dialect == "bigquery":
            raise ValueError(f"table {tbl!r} has no dataset part; BigQuery tables need dataset.table")
        schema_pred = f"LOWER(table_schema) = LOWER({'CURRENT_SCHEMA()' if dialect == 'snowflake_cortex' else 'current_schema()'})"
    else:
        schema_pred = f"LOWER(table_schema) = LOWER({_sql_str(schema)})"
    if dialect == "bigquery":
        info = (f"`{parts[0]}`." if len(parts) >= 3 else "") + f"{schema}.INFORMATION_SCHEMA.COLUMNS"
    else:
        info = (f"{parts[-3]}." if len(parts) >= 3 else "") + "information_schema.columns"
    return [str(r[0]) for r in session.fetch(
        f"SELECT column_name FROM {info} WHERE {schema_pred} AND LOWER(table_name) = LOWER({_sql_str(name)}) ORDER BY ordinal_position")]


# ── partition-aware source SQL (duplicated verbatim from context_engineering_pipeline's own copy) ──

_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_\-]+)?)\}")


def _sql_placeholders(sql: str) -> List[str]:
    return _PLACEHOLDER_RE.findall(sql.replace("{{", "\0").replace("}}", "\0"))


def _is_partitioned_run(context) -> bool:
    try:
        return bool(context.has_partition_key or context.has_partition_key_range)
    except Exception:
        return False


def _partition_label_and_keys(context) -> Tuple[Optional[str], List[str]]:
    if context.has_partition_key:
        return str(context.partition_key), [str(context.partition_key)]
    if context.has_partition_key_range:
        r = context.partition_key_range
        keys: List[str] = []
        try:
            keys = [str(k) for k in context.assets_def.partitions_def.get_partition_keys_in_range(r)]
        except Exception:
            pass
        return (str(r.start) if r.start == r.end else f"{r.start}..{r.end}"), keys or [str(r.start), str(r.end)]
    return None, []


def _partition_bindings(context) -> Dict[str, str]:
    from dagster import MultiPartitionsDefinition, TimeWindowPartitionsDefinition
    b: Dict[str, str] = {}
    label, _ = _partition_label_and_keys(context)
    if label is None:
        return b
    b["partition_key"] = label
    window = None
    if context.has_partition_key:
        key = context.partition_key
        kbd = getattr(key, "keys_by_dimension", None)
        if kbd:
            for dim, val in kbd.items():
                b[f"partition_key.{dim}"] = str(val)
            pdef = context.assets_def.partitions_def
            if isinstance(pdef, MultiPartitionsDefinition):
                for d in pdef.partitions_defs:
                    if isinstance(d.partitions_def, TimeWindowPartitionsDefinition):
                        window = d.partitions_def.time_window_for_partition_key(kbd[d.name])
                        break
    if window is None:
        try:
            window = context.partition_time_window
        except Exception:
            window = None
    if window is not None:
        b["partition_start"], b["partition_end"] = window.start.isoformat(), window.end.isoformat()
    return b


def _bind_partition_placeholders(sql: str, context, quote, what: str = "source.sql") -> str:
    names = _sql_placeholders(sql)
    partitioned = _is_partitioned_run(context)
    unescape = lambda t: t.replace("{{", "{").replace("}}", "}")  # noqa: E731
    if not names:
        if partitioned:
            context.log.warning(
                f"{what} uses no partition placeholder ({{partition_key}}, {{partition_start}}, {{partition_end}}) but the asset is partitioned: "
                "every partition run reads the FULL source. Add a placeholder to the WHERE clause to read just this partition.")
        return unescape(sql)
    if not partitioned:
        raise ValueError(f"{what} uses partition placeholder(s) {sorted(set(names))} but this run has no partition key (asset is not partitioned, or this is an unpartitioned run)")
    bindings = _partition_bindings(context)
    for n in set(names):
        if n not in bindings:
            raise ValueError(f"{what}: placeholder {{{n}}} is not available for this run; available: {sorted(bindings)}")
        if re.search(rf"[\'\"`]\{{{re.escape(n)}\}}|\{{{re.escape(n)}\}}[\'\"`]", sql):
            raise ValueError(f"{what}: {{{n}}} is replaced by a complete quoted string literal; remove the quotes around it")
    protected = sql.replace("{{", "\0L").replace("}}", "\0R")
    out = _PLACEHOLDER_RE.sub(lambda m: quote(bindings[m.group(1)]), protected)
    return out.replace("\0L", "{").replace("\0R", "}")


def _validate_partition_placeholders(sql: str, partitions_def, what: str = "source.sql") -> None:
    from dagster import MultiPartitionsDefinition, TimeWindowPartitionsDefinition
    names = set(_sql_placeholders(sql))
    if not names:
        return
    if partitions_def is None:
        raise ValueError(f"{what} uses partition placeholder(s) {sorted(names)} but no partitioning is configured (partition_type / partition_dimensions)")
    dims = [d.name for d in partitions_def.partitions_defs] if isinstance(partitions_def, MultiPartitionsDefinition) else []
    timed = isinstance(partitions_def, TimeWindowPartitionsDefinition) or (
        isinstance(partitions_def, MultiPartitionsDefinition) and any(isinstance(d.partitions_def, TimeWindowPartitionsDefinition) for d in partitions_def.partitions_defs))
    for n in sorted(names):
        if n == "partition_key":
            continue
        if n in ("partition_start", "partition_end"):
            if not timed:
                raise ValueError(f"{what}: {{{n}}} needs a time-window partition (daily/weekly/monthly/hourly)")
        elif n.startswith("partition_key.") and n.split(".", 1)[1] in dims:
            continue
        else:
            raise ValueError(f"{what}: unknown placeholder {{{n}}}; valid: partition_key, partition_start, partition_end"
                             + "".join(f", partition_key.{d}" for d in dims))


# ── extract (SQL): warehouse-native LLM completion, one row per chunk, flattened to one row per triple ──

_SQL_EXTRACT_INSTRUCTIONS = (
    "Extract factual relationship triples from the text below. Return ONLY a JSON array, no prose, no "
    "markdown fence. Each element: {{\"subject\": str, \"subject_type\": str, \"relation\": str, "
    "\"object\": str, \"object_type\": str, \"confidence\": float between 0 and 1, \"evidence\": a short "
    "verbatim quote from the text supporting this triple}}. If nothing qualifies, return [].\n\nText:\n"
)


def _sql_entity_schema_prompt_addition(entity_schema: Optional[Dict[str, Any]]) -> str:
    """Additive prompt text asking the model to also populate subject_fields/object_fields per
    declared entity type -- same ontology-description idea as python mode's entity_schema prompt
    extension (commit d4bd33846), reworded for a single CONCAT'd instruction string."""
    if not entity_schema:
        return ""
    lines = []
    for type_name, spec in entity_schema.items():
        fields = (spec or {}).get("fields") or {}
        descs = []
        for fname, fspec in fields.items():
            ftype = (fspec or {}).get("type", "string")
            if ftype == "enum":
                descs.append(f"{fname} (one of: {(fspec or {}).get('values') or []})")
            else:
                descs.append(f"{fname} ({ftype})")
        lines.append(f"{type_name}: {', '.join(descs) if descs else '(no fields)'}")
    schema_text = "; ".join(lines)
    return (
        f" When an entity's type is one of these declared types, also populate subject_fields/"
        f"object_fields with values for that type's declared fields, omitting any you cannot "
        f"determine: {schema_text}. Each element must additionally include \"subject_fields\": "
        f"object and \"object_fields\": object (use {{}} when the type has no declared fields or "
        f"isn't one of these types)."
    )


def _sql_extract_prompt_expr(entity_types: Optional[List[str]], relation_types: Optional[List[str]], text_expr: str,
                              entity_schema: Optional[Dict[str, Any]] = None) -> str:
    """CONCAT of the fixed instructions (+ optional entity/relation type hints, same wording as the
    python-mode _EXTRACT_PROMPT_TEMPLATE, + optional entity_schema field instructions) with the
    chunk text column -- same CONCAT-a-literal-with-a-column shape as context_engineering_pipeline's
    own _sql_enrich_prompt_expr."""
    entity_hint = f" Use only these entity types (or 'OTHER' if none fit): {entity_types}." if entity_types else ""
    relation_hint = f" Use only these relation types (or your own short verb-phrase if none fit): {relation_types}." if relation_types else ""
    schema_hint = _sql_entity_schema_prompt_addition(entity_schema)
    instructions = _SQL_EXTRACT_INSTRUCTIONS + entity_hint + relation_hint + schema_hint
    return f"CONCAT({_sql_str(instructions)}, {text_expr})"


def _sql_field_leaf_expr(dialect: str, side: str, field: str) -> str:
    """Per-dialect expression reading ONE declared field's raw value out of subject_fields/
    object_fields, in whatever scope each dialect's JSON-flattening step already has `t` (snowflake/
    bigquery) or the parsed struct row (databricks) available. `side` is 'subject' or 'object'."""
    if dialect == "snowflake_cortex":
        return f"t.value:{side}_fields:{field}::STRING"
    if dialect == "bigquery":
        return f"JSON_EXTRACT_SCALAR(t, '$.{side}_fields.{field}')"
    if dialect == "databricks":
        return f"t.{side}_fields['{field}']"
    raise ValueError(f"unsupported sql_dialect: {dialect!r}")


def _sql_cleaned_fields_expr(dialect: str, entity_schema: Optional[Dict[str, Any]], side: str, type_col: str) -> str:
    """CASE WHEN {type_col} = 'T1' THEN {cleaned object for T1's declared fields} ... END, built from
    entity_schema at component-config time (Python), not at SQL runtime -- entity_schema is known
    when this string is generated. A field not declared for the matched type is never included
    (schema is authoritative, same rule as python mode); a field failing validation (required-and-
    missing, or an enum value outside `values`) is omitted the same way. Dialect difference, stated
    plainly rather than hidden: Snowflake's OBJECT_CONSTRUCT and Databricks' map_filter+to_json both
    OMIT a null-valued key outright; BigQuery's STRUCT-based TO_JSON_STRING has no built-in "drop
    null key" primitive, so an invalid/missing field there surfaces as an explicit `null` value
    instead of a missing key -- a parsing client should treat the two the same way."""
    if not entity_schema:
        return "NULL"
    when_clauses = []
    for type_name, spec in entity_schema.items():
        fields = (spec or {}).get("fields") or {}
        if not fields:
            when_clauses.append(f"WHEN {type_col} = {_sql_str(type_name)} THEN NULL")
            continue
        pairs = []
        for fname, fspec in fields.items():
            fspec = fspec or {}
            ftype = fspec.get("type", "string")
            raw = _sql_field_leaf_expr(dialect, side, fname)
            if ftype == "enum":
                values = fspec.get("values") or []
                in_list = ", ".join(_sql_str(v) for v in values) or "NULL"
                valid_expr = f"CASE WHEN {raw} IN ({in_list}) THEN {raw} ELSE NULL END"
            elif ftype == "number":
                valid_expr = (f"TRY_CAST({raw} AS FLOAT)" if dialect != "bigquery" else f"SAFE_CAST({raw} AS FLOAT64)")
            elif ftype == "boolean":
                valid_expr = (f"TRY_CAST({raw} AS BOOLEAN)" if dialect != "bigquery" else f"SAFE_CAST({raw} AS BOOL)")
            else:  # string
                valid_expr = raw
            pairs.append((fname, valid_expr))
        if dialect == "snowflake_cortex":
            obj = "OBJECT_CONSTRUCT(" + ", ".join(f"{_sql_str(f)}, {v}" for f, v in pairs) + ")"
        elif dialect == "bigquery":
            obj = f"TO_JSON_STRING(STRUCT(" + ", ".join(f"{v} AS {_sql_ident(f, 'entity_schema field')}" for f, v in pairs) + "))"
        else:  # databricks
            obj = ("to_json(map_filter(map(" + ", ".join(f"{_sql_str(f)}, CAST({v} AS STRING)" for f, v in pairs)
                   + "), (k, v) -> v IS NOT NULL))")
        when_clauses.append(f"WHEN {type_col} = {_sql_str(type_name)} THEN {obj}")
    return "CASE " + " ".join(when_clauses) + " ELSE NULL END"


def _sql_required_fields_ok_expr(dialect: str, entity_schema: Optional[Dict[str, Any]], side: str, type_col: str) -> str:
    """Boolean CASE: TRUE unless the matched type declares a `required` field whose raw value is
    NULL. Only meaningful when on_invalid_field='drop_entity'; unmatched/undeclared types (or no
    entity_schema at all) are always TRUE here -- closed_vocabulary is the separate knob that drops
    an undeclared type at all."""
    if not entity_schema:
        return "TRUE"
    when_clauses = []
    for type_name, spec in entity_schema.items():
        fields = (spec or {}).get("fields") or {}
        required = [f for f, fspec in fields.items() if (fspec or {}).get("required")]
        if not required:
            when_clauses.append(f"WHEN {type_col} = {_sql_str(type_name)} THEN TRUE")
            continue
        checks = " AND ".join(f"{_sql_field_leaf_expr(dialect, side, f)} IS NOT NULL" for f in required)
        when_clauses.append(f"WHEN {type_col} = {_sql_str(type_name)} THEN ({checks})")
    return "CASE " + " ".join(when_clauses) + " ELSE TRUE END"


def _sql_extract_expr(dialect: str, text_expr: str, model: str, entity_types: Optional[List[str]], relation_types: Optional[List[str]]) -> str:
    """Scalar text-generation expression (Snowflake, Databricks). BigQuery's ML.GENERATE_TEXT is a
    TABLE function: see _build_sql_extract_query."""
    prompt = _sql_extract_prompt_expr(entity_types, relation_types, text_expr)
    if dialect == "snowflake_cortex":
        return f"SNOWFLAKE.CORTEX.COMPLETE({_sql_str(model)}, {prompt})"
    if dialect == "databricks":
        return f"ai_query({_sql_str(model)}, {prompt})"
    raise ValueError(f"BigQuery generates text with the ML.GENERATE_TEXT table function, not a scalar expression (dialect={dialect!r})")


def _build_sql_extract_query(
    dialect: str, source_sql: str, id_column: str, text_column: str, model: str,
    entity_types: Optional[List[str]], relation_types: Optional[List[str]],
    min_confidence: float = 0.0, max_triples_per_chunk: Optional[int] = None,
    timestamp_column: Optional[str] = None, entity_schema: Optional[Dict[str, Any]] = None,
    closed_vocabulary: bool = False, on_invalid_field: str = "drop_field",
) -> str:
    """The extract step's full SELECT: one row per (subject, relation, object) triple, columns
    id_column, chunk_id, content_hash, subject, subject_type, relation, object, object_type,
    confidence, evidence, subject_fields, object_fields (+ timestamp_column, when given).
    `source_sql` must already be chunk-shaped (id_column, chunk_id, content_hash, text_column) --
    SQL mode has no 'chunk' op; point it at a per_step_ops chunk table (see the module docstring's
    shared chunk-id contract).

    Malformed model output (not a JSON array) is silently dropped per-chunk, same
    fail-soft behavior as python mode's per-chunk try/except in _extract_llm_call --
    TRY_PARSE_JSON / SAFE.JSON_EXTRACT_ARRAY / from_json's default PERMISSIVE mode all
    turn a bad response into NULL/no-rows instead of failing the whole statement.

    entity_schema: same shape/semantics as python mode's extract.entity_schema (commit d4bd33846) --
    declared typed fields per entity type, validated and cleaned into subject_fields/object_fields
    (a per-dialect JSON string; see _sql_cleaned_fields_expr for the one real cross-dialect
    difference: BigQuery can't omit an invalid/missing field's key outright the way Snowflake/
    Databricks do, so it surfaces as an explicit null instead). closed_vocabulary drops any triple
    whose subject_type/object_type isn't a declared entity_schema key (expressible as a WHERE
    filter). on_invalid_field: 'drop_field' (default) and 'fail' both behave identically in SQL mode
    -- a per-row SQL expression has no way to raise mid-query the way python mode's per-row
    try/except can, so 'fail' silently degrades to 'drop_field' here, logged once by the caller
    (_run_knowledge_graph_sql_mode), not hidden. 'drop_entity' IS fully supported: a required field
    missing for the matched type drops the whole triple, via the same WHERE-filter mechanism as
    closed_vocabulary."""
    if dialect not in _SQL_DIALECTS:
        raise ValueError(f"unsupported sql_dialect: {dialect!r}")
    id_col = _sql_ident(id_column, "id_column")
    text_col = _sql_ident(text_column, "text_column")
    evidence_fallback = f"SUBSTR({text_col}, 1, 300)"
    ts_col = _sql_ident(timestamp_column, "detect_conflicts.timestamp_column") if timestamp_column else None
    ts_select = f", {ts_col}" if ts_col else ""
    ts_carry = f", {ts_col} AS {ts_col}" if ts_col else ""
    drop_entity = on_invalid_field == "drop_entity"

    if dialect == "bigquery":
        if not isinstance(model, str) or not re.match(r"^[A-Za-z0-9_\-./:]+$", model):
            raise ValueError(f"execution_mode='sql': extract model {model!r} is not a valid BigQuery model reference")
        prompt_expr = _sql_extract_prompt_expr(entity_types, relation_types, "prompted.chunk_text", entity_schema)
        subj_type_raw = "JSON_EXTRACT_SCALAR(t, '$.subject_type')"
        obj_type_raw = "JSON_EXTRACT_SCALAR(t, '$.object_type')"
        ctes = [
            ("src", source_sql),
            ("prompted", f"SELECT {id_col}, chunk_id, content_hash{ts_select}, {text_col} AS chunk_text FROM src"),
            ("raw", (f"SELECT chunk_id, ml_generate_text_llm_result AS raw_json\n"
                     f"  FROM ML.GENERATE_TEXT(MODEL `{model}`,\n"
                     f"    (SELECT chunk_id, {prompt_expr} AS prompt FROM prompted),\n"
                     f"    STRUCT(TRUE AS flatten_json_output))")),
            ("joined", (f"SELECT p.{id_col} AS {id_col}, p.chunk_id AS chunk_id, p.content_hash AS content_hash{ts_select},\n"
                        f"         p.chunk_text AS chunk_text, r.raw_json AS raw_json\n"
                        f"  FROM prompted AS p JOIN raw AS r ON r.chunk_id = p.chunk_id")),
            ("flat", (f"SELECT {id_col}, chunk_id, content_hash{ts_select}, chunk_text,\n"
                      f"         JSON_EXTRACT_SCALAR(t, '$.subject') AS subject,\n"
                      f"         {subj_type_raw} AS subject_type,\n"
                      f"         JSON_EXTRACT_SCALAR(t, '$.relation') AS relation,\n"
                      f"         JSON_EXTRACT_SCALAR(t, '$.object') AS object,\n"
                      f"         {obj_type_raw} AS object_type,\n"
                      f"         SAFE_CAST(JSON_EXTRACT_SCALAR(t, '$.confidence') AS FLOAT64) AS confidence,\n"
                      f"         JSON_EXTRACT_SCALAR(t, '$.evidence') AS evidence,\n"
                      f"         {_sql_cleaned_fields_expr(dialect, entity_schema, 'subject', subj_type_raw)} AS subject_fields,\n"
                      f"         {_sql_cleaned_fields_expr(dialect, entity_schema, 'object', obj_type_raw)} AS object_fields,\n"
                      f"         {_sql_required_fields_ok_expr(dialect, entity_schema, 'subject', subj_type_raw)} AS subject_required_ok,\n"
                      f"         {_sql_required_fields_ok_expr(dialect, entity_schema, 'object', obj_type_raw)} AS object_required_ok\n"
                      f"  FROM joined, UNNEST(IFNULL(SAFE.JSON_EXTRACT_ARRAY(raw_json), [])) AS t")),
        ]
        evidence_col = f"COALESCE(evidence, {evidence_fallback})"
    else:
        # _sql_extract_expr's own CONCAT doesn't thread entity_schema through (it's a scalar-expr
        # helper also used standalone); build the CONCAT here directly so the entity_schema prompt
        # addition reaches the model.
        prompt_expr = _sql_extract_prompt_expr(entity_types, relation_types, "prompted.chunk_text", entity_schema)
        if dialect == "snowflake_cortex":
            extract_expr = f"SNOWFLAKE.CORTEX.COMPLETE({_sql_str(model)}, {prompt_expr})"
        else:
            extract_expr = f"ai_query({_sql_str(model)}, {prompt_expr})"
        ctes = [
            ("src", source_sql),
            ("prompted", f"SELECT {id_col}, chunk_id, content_hash{ts_select}, {text_col} AS chunk_text FROM src"),
            ("raw", f"SELECT {id_col}, chunk_id, content_hash{ts_select}, chunk_text, {extract_expr} AS raw_json FROM prompted"),
        ]
        if dialect == "snowflake_cortex":
            subj_type_raw = "t.value:subject_type::STRING"
            obj_type_raw = "t.value:object_type::STRING"
            ctes.append(("parsed", f"SELECT {id_col}, chunk_id, content_hash{ts_select}, chunk_text, TRY_PARSE_JSON(raw_json) AS arr FROM raw"))
            ctes.append(("flat", (
                f"SELECT {id_col}, chunk_id, content_hash{ts_select}, chunk_text,\n"
                f"         t.value:subject::STRING AS subject,\n"
                f"         {subj_type_raw} AS subject_type,\n"
                f"         t.value:relation::STRING AS relation,\n"
                f"         t.value:object::STRING AS object,\n"
                f"         {obj_type_raw} AS object_type,\n"
                f"         t.value:confidence::FLOAT AS confidence,\n"
                f"         t.value:evidence::STRING AS evidence,\n"
                f"         {_sql_cleaned_fields_expr(dialect, entity_schema, 'subject', subj_type_raw)} AS subject_fields,\n"
                f"         {_sql_cleaned_fields_expr(dialect, entity_schema, 'object', obj_type_raw)} AS object_fields,\n"
                f"         {_sql_required_fields_ok_expr(dialect, entity_schema, 'subject', subj_type_raw)} AS subject_required_ok,\n"
                f"         {_sql_required_fields_ok_expr(dialect, entity_schema, 'object', obj_type_raw)} AS object_required_ok\n"
                f"  FROM parsed, LATERAL FLATTEN(input => arr) AS t\n"
                f"  WHERE arr IS NOT NULL AND IS_ARRAY(arr)")))
        else:  # databricks
            fields_map_type = "MAP<STRING,STRING>"
            schema = (
                "ARRAY<STRUCT<subject:STRING,subject_type:STRING,relation:STRING,object:STRING,object_type:STRING,"
                f"confidence:DOUBLE,evidence:STRING,subject_fields:{fields_map_type},object_fields:{fields_map_type}>>"
            )
            subj_type_raw = "t.subject_type"
            obj_type_raw = "t.object_type"
            ctes.append(("parsed", f"SELECT {id_col}, chunk_id, content_hash{ts_select}, chunk_text, from_json(raw_json, {_sql_str(schema)}) AS arr FROM raw"))
            ctes.append(("flat", (
                f"SELECT {id_col}, chunk_id, content_hash{ts_select}, chunk_text,\n"
                f"         t.subject AS subject, t.subject_type AS subject_type, t.relation AS relation,\n"
                f"         t.object AS object, t.object_type AS object_type, t.confidence AS confidence, t.evidence AS evidence,\n"
                f"         {_sql_cleaned_fields_expr(dialect, entity_schema, 'subject', subj_type_raw)} AS subject_fields,\n"
                f"         {_sql_cleaned_fields_expr(dialect, entity_schema, 'object', obj_type_raw)} AS object_fields,\n"
                f"         {_sql_required_fields_ok_expr(dialect, entity_schema, 'subject', subj_type_raw)} AS subject_required_ok,\n"
                f"         {_sql_required_fields_ok_expr(dialect, entity_schema, 'object', obj_type_raw)} AS object_required_ok\n"
                f"  FROM parsed LATERAL VIEW explode(arr) AS t")))
        evidence_col = f"COALESCE(evidence, {evidence_fallback})"

    with_ = ",\n".join(f"{n} AS (\n  {b}\n)" for n, b in ctes)
    where = ["subject IS NOT NULL", "relation IS NOT NULL", "object IS NOT NULL"]
    if min_confidence:
        where.append(f"(confidence IS NULL OR confidence >= {float(min_confidence)})")
    if entity_schema and closed_vocabulary:
        declared = ", ".join(_sql_str(t) for t in entity_schema)
        where.append(f"subject_type IN ({declared})")
        where.append(f"object_type IN ({declared})")
    if entity_schema and drop_entity:
        where.append("subject_required_ok")
        where.append("object_required_ok")
    final = (f"SELECT {id_col}, chunk_id, content_hash{ts_carry}, subject, subject_type, relation, object, object_type,\n"
             f"         confidence, {evidence_col} AS evidence, subject_fields, object_fields\n"
             f"  FROM flat\n  WHERE {' AND '.join(where)}")
    if max_triples_per_chunk is not None:
        final = (f"SELECT * FROM (\n  SELECT *, ROW_NUMBER() OVER (PARTITION BY chunk_id ORDER BY confidence DESC NULLS LAST) AS rn\n"
                 f"  FROM (\n  {final}\n  )\n) WHERE rn <= {int(max_triples_per_chunk)}")
    return f"WITH {with_}\n{final}"


# ── write_graph (SQL, provider='sql_tables'): MERGE this run's triples into two persistent tables ──
# <output_table>_nodes (id, name, type, mentions) and <output_table>_edges (source, target, relation,
# chunk_ids, evidence, confidence, mention_count). id == name (no alias-merging/normalization in SQL
# mode -- that's the python-mode 'resolve' step; node identity here is the exact subject/object
# string, same as running write_graph directly without a prior resolve step). Like python mode's own
# upsert, MATCHED rows are REPLACED with this run's aggregates (not accumulated with history) --
# only sync_mode='upsert' (default) and 'replace_all' (refused when partitioned) are supported;
# 'replace_sources' would need per-source-row provenance tracking this schema doesn't keep (edges
# only carry an aggregate chunk_ids array, not a separate per-source_id breakdown) -- use
# execution_mode='python' for that.

_SQL_TYPES = {
    "snowflake_cortex": {"string": "STRING", "array_string": "ARRAY", "float": "FLOAT", "int": "NUMBER"},
    "bigquery": {"string": "STRING", "array_string": "ARRAY<STRING>", "float": "FLOAT64", "int": "INT64"},
    "databricks": {"string": "STRING", "array_string": "ARRAY<STRING>", "float": "DOUBLE", "int": "BIGINT"},
}


def _sql_nodes_edges_table_names(output_table: str, dialect: str) -> Tuple[str, str]:
    return (_sql_table(f"{output_table}_nodes", "write_graph.output_table", dialect),
            _sql_table(f"{output_table}_edges", "write_graph.output_table", dialect))


def _build_sql_create_nodes_table(dialect: str, nodes_tbl: str) -> str:
    t = _SQL_TYPES[dialect]
    return f"CREATE TABLE IF NOT EXISTS {nodes_tbl} (id {t['string']}, name {t['string']}, type {t['string']}, mentions {t['int']}, fields {t['string']})"


def _build_sql_create_edges_table(dialect: str, edges_tbl: str) -> str:
    t = _SQL_TYPES[dialect]
    return (f"CREATE TABLE IF NOT EXISTS {edges_tbl} (source {t['string']}, target {t['string']}, relation {t['string']}, "
            f"chunk_ids {t['array_string']}, evidence {t['string']}, confidence {t['float']}, mention_count {t['int']}, "
            f"conflict_group_id {t['string']}, conflict_status {t['string']}, competing_objects {t['string']})")


def _sql_add_columns_if_missing(session, dialect: str, tbl: str, columns: Dict[str, str]) -> None:
    """Migrates an existing table (created before fields/conflict_* existed) by adding whichever of
    `columns` ({name: sql_type}) are missing -- checked via real INFORMATION_SCHEMA introspection
    (_sql_table_columns), not a dialect's own ADD COLUMN IF NOT EXISTS syntax (support for that
    varies enough across these 3 dialects, especially Databricks/Spark's older ADD COLUMNS, that
    checking first is the only confirmed-safe approach)."""
    existing = {c.lower() for c in _sql_table_columns(session, dialect, tbl)}
    missing = {name: typ for name, typ in columns.items() if name.lower() not in existing}
    if not missing:
        return
    if dialect == "databricks":
        cols = ", ".join(f"{name} {typ}" for name, typ in missing.items())
        session.execute(f"ALTER TABLE {tbl} ADD COLUMNS ({cols})")
    else:
        for name, typ in missing.items():
            session.execute(f"ALTER TABLE {tbl} ADD COLUMN {name} {typ}")


def _build_sql_nodes_agg_query(staging_tbl: str) -> str:
    return (f"SELECT name, MAX(type) AS type, COUNT(*) AS mentions, MAX(fields) AS fields FROM (\n"
            f"  SELECT subject AS name, subject_type AS type, subject_fields AS fields FROM {staging_tbl}\n"
            f"  UNION ALL\n"
            f"  SELECT object AS name, object_type AS type, object_fields AS fields FROM {staging_tbl}\n"
            f") AS n\n  GROUP BY name")


def _build_sql_edges_agg_query(dialect: str, staging_tbl: str, timestamp_column: Optional[str] = None) -> str:
    array_agg = "collect_list(chunk_id)" if dialect == "databricks" else "ARRAY_AGG(chunk_id)"
    ts_select = f",\n         MAX({_sql_ident(timestamp_column, 'detect_conflicts.timestamp_column')}) AS latest_ts" if timestamp_column else ""
    return (f"SELECT subject AS source, object AS target, relation,\n"
            f"         {array_agg} AS chunk_ids, MAX(evidence) AS evidence,\n"
            f"         MAX(confidence) AS confidence, COUNT(*) AS mention_count{ts_select}\n"
            f"  FROM {staging_tbl}\n  GROUP BY subject, object, relation")


def _sql_group_id_expr(dialect: str, source_expr: str, relation_expr: str) -> str:
    pair = f"CONCAT({source_expr}, '|', {relation_expr})" if dialect != "snowflake_cortex" else f"{source_expr} || '|' || {relation_expr}"
    if dialect == "bigquery":
        return f"TO_HEX(MD5({pair}))"
    if dialect == "databricks":
        return f"md5({pair})"
    return f"MD5({pair})"  # snowflake_cortex: MD5() already returns a hex string


def _build_sql_detect_conflicts_query(dialect: str, edges_agg_sql: str, timestamp_column: Optional[str], min_support: int) -> str:
    """Wraps an edges-aggregate query (see _build_sql_edges_agg_query, called with the SAME
    timestamp_column when one is given) with conflict_group_id/conflict_status/competing_objects --
    same decision rule as python mode's _do_detect_conflicts (commit e6243a1dd): a (subject,
    relation) group with more than one distinct object meeting min_support is a real conflict; the
    newest object (by timestamp_column, when given) is 'current' and the rest 'superseded', else
    the most-mentioned object is 'majority' and the rest 'minority'. A group with 0 or 1 qualifying
    objects is 'sole'. Ties broken deterministically by `target` ascending."""
    rank_basis = "latest_ts" if timestamp_column else "mention_count"
    winner_status, loser_status = ("current", "superseded") if timestamp_column else ("majority", "minority")
    if dialect == "snowflake_cortex":
        competitor_obj = "OBJECT_CONSTRUCT('object', ws2.target, 'mention_count', ws2.mention_count, 'status', ws2.conflict_status)"
        competing_expr = f"(SELECT TO_JSON(ARRAY_AGG({competitor_obj})) FROM with_status ws2 WHERE ws2.source = ws.source AND ws2.relation = ws.relation AND ws2.target <> ws.target AND ws2.mention_count >= {int(min_support)})"
    elif dialect == "bigquery":
        # BigQuery allows a correlated ARRAY() subquery directly as a selected expression.
        competing_expr = (f"TO_JSON_STRING(ARRAY(SELECT AS STRUCT ws2.target AS object, ws2.mention_count AS mention_count, ws2.conflict_status AS status\n"
                          f"  FROM with_status ws2 WHERE ws2.source = ws.source AND ws2.relation = ws.relation AND ws2.target != ws.target AND ws2.mention_count >= {int(min_support)}))")
    else:  # databricks
        competitor_obj = "named_struct('object', ws2.target, 'mention_count', ws2.mention_count, 'status', ws2.conflict_status)"
        competing_expr = f"(SELECT to_json(collect_list({competitor_obj})) FROM with_status ws2 WHERE ws2.source = ws.source AND ws2.relation = ws.relation AND ws2.target != ws.target AND ws2.mention_count >= {int(min_support)})"
    group_id_expr = _sql_group_id_expr(dialect, "ws.source", "ws.relation")
    return (
        f"WITH edges_agg AS (\n  {edges_agg_sql}\n),\n"
        f"qualifying_counts AS (\n"
        f"  SELECT source, relation, COUNT(*) AS n_qualifying\n"
        f"  FROM edges_agg WHERE mention_count >= {int(min_support)}\n"
        f"  GROUP BY source, relation\n),\n"
        f"winners AS (\n"
        f"  SELECT source, relation, target AS winner_target FROM (\n"
        f"    SELECT source, relation, target,\n"
        f"      ROW_NUMBER() OVER (PARTITION BY source, relation ORDER BY {rank_basis} DESC, target ASC) AS rn\n"
        f"    FROM edges_agg WHERE mention_count >= {int(min_support)}\n"
        f"  ) t WHERE rn = 1\n),\n"
        f"with_status AS (\n"
        f"  SELECT e.*, COALESCE(qc.n_qualifying, 0) AS n_qualifying,\n"
        f"    CASE WHEN COALESCE(qc.n_qualifying, 0) <= 1 THEN 'sole'\n"
        f"         WHEN e.target = w.winner_target THEN {_sql_str(winner_status)}\n"
        f"         ELSE {_sql_str(loser_status)} END AS conflict_status\n"
        f"  FROM edges_agg e\n"
        f"  LEFT JOIN qualifying_counts qc ON qc.source = e.source AND qc.relation = e.relation\n"
        f"  LEFT JOIN winners w ON w.source = e.source AND w.relation = e.relation\n)\n"
        f"SELECT ws.source, ws.target, ws.relation, ws.chunk_ids, ws.evidence, ws.confidence, ws.mention_count,\n"
        f"  {group_id_expr} AS conflict_group_id, ws.conflict_status AS conflict_status,\n"
        f"  {competing_expr} AS competing_objects\n"
        f"FROM with_status ws"
    )


def _build_sql_nodes_merge(nodes_tbl: str, agg_sql: str) -> str:
    return (f"MERGE INTO {nodes_tbl} AS tgt\n"
            f"USING (\n  {agg_sql}\n) AS src\n"
            f"ON tgt.id = src.name\n"
            f"WHEN MATCHED THEN UPDATE SET type = src.type, mentions = src.mentions, fields = COALESCE(src.fields, tgt.fields)\n"
            f"WHEN NOT MATCHED THEN INSERT (id, name, type, mentions, fields) VALUES (src.name, src.name, src.type, src.mentions, src.fields)")


def _build_sql_edges_merge(edges_tbl: str, agg_sql: str) -> str:
    return (f"MERGE INTO {edges_tbl} AS tgt\n"
            f"USING (\n  {agg_sql}\n) AS src\n"
            f"ON tgt.source = src.source AND tgt.target = src.target AND tgt.relation = src.relation\n"
            f"WHEN MATCHED THEN UPDATE SET chunk_ids = src.chunk_ids, evidence = src.evidence, confidence = src.confidence, mention_count = src.mention_count,\n"
            f"  conflict_group_id = src.conflict_group_id, conflict_status = src.conflict_status, competing_objects = src.competing_objects\n"
            f"WHEN NOT MATCHED THEN INSERT (source, target, relation, chunk_ids, evidence, confidence, mention_count, conflict_group_id, conflict_status, competing_objects)\n"
            f"  VALUES (src.source, src.target, src.relation, src.chunk_ids, src.evidence, src.confidence, src.mention_count, src.conflict_group_id, src.conflict_status, src.competing_objects)")


def _build_sql_graph_preview_queries(nodes_tbl: str, edges_tbl: str, limit: int) -> Tuple[str, str]:
    """(top-nodes-by-degree query, edges-among-those-nodes query) -- same two-query shape as the
    python-mode neo4j/falkordb preview (_compute_graph_preview): degree = how many edges (in the
    FULL persisted graph, not just this run) touch the node, since write_graph's upsert replaces
    each edge's own row but leaves every OTHER edge (and hence every other node's degree) as is."""
    nodes_q = (
        f"WITH deg AS (\n"
        f"  SELECT name, COUNT(*) AS degree FROM (\n"
        f"    SELECT source AS name FROM {edges_tbl}\n    UNION ALL\n    SELECT target AS name FROM {edges_tbl}\n"
        f"  ) AS t\n  GROUP BY name\n)\n"
        f"SELECT n.id AS id, n.name AS name, n.type AS type, n.mentions AS mentions, COALESCE(d.degree, 0) AS degree\n"
        f"FROM {nodes_tbl} AS n LEFT JOIN deg AS d ON d.name = n.id\n"
        f"ORDER BY degree DESC LIMIT {int(limit)}"
    )
    return nodes_q, (
        f"SELECT source, target, relation, mention_count AS weight\n"
        f"FROM {edges_tbl}\n"
        f"WHERE source IN ({{names}}) AND target IN ({{names}})"
    )


def _do_write_graph_sql(session, dialect: str, staging_tbl: str, output_table: str, sync_mode: str,
                        partitioned: bool, preview_max_nodes: int, context, prune_missing_sources: bool = False,
                        detect_conflicts_cfg: Optional[dict] = None) -> Dict[str, Any]:
    if sync_mode == "replace_sources":
        raise ValueError(
            "execution_mode='sql': sync_mode='replace_sources' is not supported -- the sql_tables "
            "schema keeps only an aggregate chunk_ids array per edge, not a per-source_id "
            "breakdown, so there's no way to tell whether a source row's contribution should be "
            "removed without re-deriving it. Use 'upsert' or 'replace_all', or execution_mode='python'."
        )
    if prune_missing_sources:
        raise ValueError(
            "execution_mode='sql': prune_missing_sources is not supported -- same reason as "
            "sync_mode='replace_sources': the sql_tables schema keeps only an aggregate chunk_ids "
            "array per edge, not a per-source_id breakdown, so there's no way to tell whether an "
            "edge's sources have all disappeared. Use execution_mode='python' instead."
        )
    if sync_mode not in ("upsert", "replace_all"):
        raise ValueError(f"execution_mode='sql': sync_mode must be 'upsert' or 'replace_all', got {sync_mode!r}.")
    if sync_mode == "replace_all" and partitioned:
        raise ValueError("execution_mode='sql': sync_mode='replace_all' would delete other partitions' nodes/edges; use 'upsert'.")

    nodes_tbl, edges_tbl = _sql_nodes_edges_table_names(output_table, dialect)
    context.log.info(f"execution_mode='sql' write_graph ({dialect}): merging into {nodes_tbl} / {edges_tbl} (sync_mode={sync_mode})")
    session.execute(_build_sql_create_nodes_table(dialect, nodes_tbl))
    session.execute(_build_sql_create_edges_table(dialect, edges_tbl))
    t = _SQL_TYPES[dialect]
    _sql_add_columns_if_missing(session, dialect, nodes_tbl, {"fields": t["string"]})
    _sql_add_columns_if_missing(session, dialect, edges_tbl, {
        "conflict_group_id": t["string"], "conflict_status": t["string"], "competing_objects": t["string"],
    })
    if sync_mode == "replace_all":
        session.execute(f"DELETE FROM {nodes_tbl}")
        session.execute(f"DELETE FROM {edges_tbl}")
    session.execute(_build_sql_nodes_merge(nodes_tbl, _build_sql_nodes_agg_query(staging_tbl)))

    timestamp_column = (detect_conflicts_cfg or {}).get("timestamp_column")
    min_support = int((detect_conflicts_cfg or {}).get("min_support", 1))
    edges_agg = _build_sql_edges_agg_query(dialect, staging_tbl, timestamp_column if detect_conflicts_cfg else None)
    if detect_conflicts_cfg is not None:
        edges_final = _build_sql_detect_conflicts_query(dialect, edges_agg, timestamp_column, min_support)
    else:
        null_str = f"CAST(NULL AS {t['string']})"
        edges_final = (f"SELECT *, {null_str} AS conflict_group_id, {null_str} AS conflict_status, {null_str} AS competing_objects\n"
                       f"FROM (\n  {edges_agg}\n) AS e")
    session.execute(_build_sql_edges_merge(edges_tbl, edges_final))

    conflict_groups_count = 0
    conflicting_edges_count = 0
    if detect_conflicts_cfg is not None:
        conflict_groups_count = int(session.fetch(
            f"SELECT COUNT(DISTINCT conflict_group_id) FROM {edges_tbl} WHERE conflict_status NOT IN ('sole')"
        )[0][0])
        conflicting_edges_count = int(session.fetch(
            f"SELECT COUNT(*) FROM {edges_tbl} WHERE conflict_status IN ('minority', 'superseded')"
        )[0][0])

    node_count = int(session.fetch(f"SELECT COUNT(*) FROM {nodes_tbl}")[0][0])
    edge_count = int(session.fetch(f"SELECT COUNT(*) FROM {edges_tbl}")[0][0])
    chunk_count = int(session.fetch(f"SELECT COUNT(DISTINCT chunk_id) FROM {staging_tbl}")[0][0])
    entities_linked_to_chunks = int(session.fetch(
        f"SELECT COUNT(DISTINCT name) FROM (SELECT subject AS name FROM {staging_tbl} UNION ALL SELECT object AS name FROM {staging_tbl}) AS t"
    )[0][0])

    preview_max_nodes = max(0, int(preview_max_nodes))
    nodes_q, edges_q_template = _build_sql_graph_preview_queries(nodes_tbl, edges_tbl, max(preview_max_nodes, 20))
    node_rows = session.fetch(nodes_q)
    # column order from _build_sql_graph_preview_queries' SELECT: id, name, type, mentions, degree
    all_top = [{"id": r[0], "name": r[1], "type": r[2], "mentions": r[3], "degree": r[4]} for r in node_rows]
    top_entities = [(r["name"], r["degree"]) for r in all_top[:20]]
    preview_nodes = all_top[:preview_max_nodes]
    preview_edges: List[Dict[str, Any]] = []
    if preview_nodes:
        names = ", ".join(_sql_str(n["name"]) for n in preview_nodes)
        edge_rows = session.fetch(edges_q_template.format(names=names))
        preview_edges = [{"source": r[0], "target": r[1], "relation": r[2], "weight": r[3]} for r in edge_rows]
    graph_preview = {
        "nodes": [{"id": n["id"], "name": n["name"], "type": n["type"], "mentions": n["mentions"]} for n in preview_nodes],
        "edges": preview_edges,
    }
    preview_truncated = node_count > len(preview_nodes)

    return {
        "node_count": node_count, "edge_count": edge_count, "chunk_count": chunk_count,
        "entities_linked_to_chunks": entities_linked_to_chunks, "top_entities": top_entities,
        "store_location": f"{nodes_tbl} / {edges_tbl}", "sync_mode": sync_mode, "provider": "sql_tables",
        "graph_preview": graph_preview, "preview_truncated": preview_truncated,
        "conflict_groups_count": conflict_groups_count, "conflicting_edges_count": conflicting_edges_count,
    }


def _run_knowledge_graph_sql_mode(
    context, steps_cfg: List[dict], source_cfg: dict, dialect: str, id_column: str, text_column: str, partitioned: bool,
) -> "Output":
    extract_step, write_step = steps_cfg[0], steps_cfg[-1]
    detect_conflicts_cfg = steps_cfg[1] if len(steps_cfg) == 3 else None
    model = extract_step.get("model")
    if not model:
        raise ValueError("execution_mode='sql': the extract step requires `model` (a warehouse-native model identifier -- e.g. 'llama3.1-70b' for snowflake_cortex, 'databricks-meta-llama-3-1-70b-instruct' for databricks, 'project.dataset.model' for bigquery).")
    provider = write_step.get("provider", "sql_tables")
    if provider != "sql_tables":
        raise ValueError(f"execution_mode='sql': write_graph step's provider must be 'sql_tables', got {provider!r}.")
    output_table = write_step.get("output_table")
    if not output_table:
        raise ValueError("execution_mode='sql': the write_graph step requires `output_table` (base name -- writes <output_table>_nodes and <output_table>_edges).")
    sync_mode = write_step.get("sync_mode", "upsert")

    resource_key = source_cfg.get("resource_key")
    if not resource_key or source_cfg.get("kind") != "warehouse_query":
        raise ValueError("execution_mode='sql' requires `source: {kind: warehouse_query, resource_key: ..., sql: ...}` pointing at a chunk-shaped table (id_column, chunk_id, content_hash, text_column).")
    resource = getattr(context.resources, resource_key)
    bound_sql = _bind_partition_placeholders(source_cfg["sql"], context, _sql_str)

    entity_schema = extract_step.get("entity_schema")
    closed_vocabulary = bool(extract_step.get("closed_vocabulary", False))
    on_invalid_field = extract_step.get("on_invalid_field", "drop_field")
    if on_invalid_field not in ("drop_field", "drop_entity", "fail"):
        raise ValueError(f"execution_mode='sql': extract.on_invalid_field must be 'drop_field', 'drop_entity', or 'fail', got {on_invalid_field!r}.")
    if on_invalid_field == "fail" and entity_schema:
        context.log.warning(
            "execution_mode='sql': on_invalid_field='fail' cannot raise mid-query the way python mode's "
            "per-row try/except can -- a SQL expression has no runtime exception for 'this value failed "
            "validation'. Degrading to 'drop_field' behavior (the invalid/missing field is silently "
            "omitted from subject_fields/object_fields, the triple itself is kept)."
        )
    timestamp_column = (detect_conflicts_cfg or {}).get("timestamp_column")

    extract_query = _build_sql_extract_query(
        dialect, bound_sql, id_column, text_column, model,
        extract_step.get("entity_types"), extract_step.get("relation_types"),
        float(extract_step.get("min_confidence", 0.0)), extract_step.get("max_triples_per_chunk"),
        timestamp_column, entity_schema, closed_vocabulary, on_invalid_field,
    )

    import uuid
    staging_tbl = _sql_table(f"{output_table}_staging_{uuid.uuid4().hex[:8]}", "write_graph.output_table", dialect)
    with _sql_session(resource, resource_key) as session:
        context.log.info(f"execution_mode='sql' ({dialect}): extracting triples into staging table {staging_tbl}")
        try:
            session.execute(f"CREATE OR REPLACE TABLE {staging_tbl} AS\n{extract_query}")
            stats = _do_write_graph_sql(session, dialect, staging_tbl, output_table, sync_mode, partitioned,
                                        int(write_step.get("preview_max_nodes", 60)), context,
                                        prune_missing_sources=bool(write_step.get("prune_missing_sources", False)),
                                        detect_conflicts_cfg=detect_conflicts_cfg)
        finally:
            with contextlib.suppress(Exception):
                session.execute(f"DROP TABLE IF EXISTS {staging_tbl}")

    metadata: Dict[str, Any] = {
        "n_steps": MetadataValue.int(len(steps_cfg)),
        "step_chain": MetadataValue.text(" → ".join(s["id"] for s in steps_cfg)),
        "execution_mode": MetadataValue.text("sql"),
        "sql_dialect": MetadataValue.text(dialect),
        "node_count": MetadataValue.int(stats["node_count"]),
        "edge_count": MetadataValue.int(stats["edge_count"]),
        "chunk_count": MetadataValue.int(stats["chunk_count"]),
        "entities_linked_to_chunks": MetadataValue.int(stats["entities_linked_to_chunks"]),
        "top_entities": MetadataValue.json(stats["top_entities"]),
        "graph_location": MetadataValue.text(stats["store_location"]),
        "sync_mode": MetadataValue.text(stats["sync_mode"]),
        "graph_preview": MetadataValue.json(stats["graph_preview"]),
        "preview_truncated": MetadataValue.bool(bool(stats["preview_truncated"])),
        "conflict_groups_count": MetadataValue.int(stats["conflict_groups_count"]),
        "conflicting_edges_count": MetadataValue.int(stats["conflicting_edges_count"]),
    }
    return Output(value=None, metadata=metadata)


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


# ─── quarantine check (quarantine_source) ──────────────────────────────────────────────────

def _quarantined_chunk_ids_from_chromadb(connection_string: Optional[str], collection_name: str, chunk_ids: List[str], connection=None) -> set:
    """Point-checks a batch of chunk ids against a chromadb collection's own
    feedback_quarantined metadata (the same flag context_engineering_pipeline's receipts
    policy stamps, and the same point-lookup-by-id pattern hybrid_knowledge_search_server
    uses for its own graph-expansion quarantine check) -- only chromadb is supported today,
    a documented limitation, not a silent no-op dressed up as a pass."""
    if not chunk_ids:
        return set()
    if connection:
        client = _store_client(connection)
    else:
        _ready_chromadb()
        import chromadb
        client = chromadb.PersistentClient(path=connection_string or "./chroma_db")
    collection = client.get_collection(name=collection_name)
    out: set = set()
    ids = [str(c) for c in chunk_ids]
    for i in range(0, len(ids), 500):
        got = collection.get(ids=ids[i:i + 500], include=["metadatas"])
        for cid, meta in zip(got["ids"], got.get("metadatas") or []):
            if (meta or {}).get("feedback_quarantined"):
                out.add(cid)
    return out


def _quarantined_chunk_ids_from_pgvector(url_env_var: Optional[str], collection_name: str, chunk_ids: List[str], connection=None) -> set:
    """Same check against a pgvector table written by context_engineering_pipeline's write_vector_store
    (provider: pgvector): chunk_id primary key, metadata JSONB carrying feedback_quarantined as a boolean."""
    if not chunk_ids:
        return set()
    import os
    import psycopg
    from psycopg import sql
    url_var = url_env_var or "DATABASE_URL"
    url = connection.connection_string if connection else os.environ.get(url_var)
    if not url:
        raise ValueError(f"env var {url_var!r} (the Postgres URL) is not set")
    ids = [str(c) for c in chunk_ids]
    out: set = set()
    stmt = sql.SQL("SELECT chunk_id FROM {} WHERE chunk_id = ANY(%s) AND (metadata->>'feedback_quarantined') = 'true'").format(
        sql.Identifier(*collection_name.split(".")))
    with psycopg.connect(_psycopg_url(url)) as conn:
        for i in range(0, len(ids), 1000):
            out.update(r[0] for r in conn.execute(stmt, (ids[i:i + 1000],)).fetchall())
    return out


def _drop_quarantined_chunks(df: pd.DataFrame, quarantine_source: Optional[dict], context) -> pd.DataFrame:
    """No-op unless quarantine_source is set and df already has a chunk_id column -- called at
    every point a chunk_id column first becomes available (pre-chunked upstream, and this
    component's own chunk step), so a quarantined chunk is dropped before any extraction work
    is spent on it, regardless of which path produced the chunk ids."""
    if not quarantine_source or "chunk_id" not in df.columns or df.empty:
        return df
    provider = quarantine_source.get("provider", "chromadb")
    if provider not in ("chromadb", "pgvector"):
        context.log.warning(
            f"knowledge_graph_builder: quarantine_source.provider={provider!r} is not supported "
            "for the quarantine check (only 'chromadb' and 'pgvector') -- no chunks were filtered."
        )
        return df
    if not quarantine_source.get("collection_name"):
        raise ValueError("knowledge_graph_builder: quarantine_source requires collection_name.")
    connection = _store(context, quarantine_source.get("resource_key"), provider)
    try:
        if provider == "pgvector":
            quarantined = _quarantined_chunk_ids_from_pgvector(
                quarantine_source.get("api_key_env_var"), quarantine_source["collection_name"],
                df["chunk_id"].astype(str).tolist(), connection,
            )
        else:
            quarantined = _quarantined_chunk_ids_from_chromadb(
                quarantine_source.get("connection_string"), quarantine_source["collection_name"],
                df["chunk_id"].astype(str).tolist(), connection,
            )
    except Exception as e:  # noqa: BLE001 -- never fail the whole build over a quarantine lookup
        context.log.warning(f"knowledge_graph_builder: could not check quarantine status ({type(e).__name__}: {e}) -- no chunks were filtered.")
        return df
    if not quarantined:
        return df
    before = len(df)
    out = df[~df["chunk_id"].astype(str).isin(quarantined)].reset_index(drop=True)
    context.log.info(f"knowledge_graph_builder: dropped {before - len(out)} quarantined chunk(s) before graph extraction.")
    return out


# ─── chunk op ──────────────────────────────────────────────────────────────────────────────

def _do_chunk(df: pd.DataFrame, step: dict, id_column: str, text_column: str, metadata_columns: List[str], context) -> pd.DataFrame:
    """Knobs: chunk_size (default 1500 chars -- graph extraction wants more context per chunk
    than a typical retrieval chunk), chunk_overlap (default 150), preserve_sentences (default
    True), min_chunk_chars, chunk_id_prefix, output_column (default chunk_text)."""
    chunk_size = int(step.get("chunk_size", 1500))
    chunk_overlap = int(step.get("chunk_overlap", 150))
    if chunk_overlap >= chunk_size:
        raise ValueError("chunk op: chunk_overlap must be smaller than chunk_size")
    preserve_sentences = step.get("preserve_sentences", True)
    out_text_col = step.get("output_column", "chunk_text")
    min_chars = int(step.get("min_chunk_chars", 0))
    id_prefix = str(step.get("chunk_id_prefix") or "")

    rows: List[Dict[str, Any]] = []
    skipped = 0
    for _, row in df.iterrows():
        source_id = row[id_column]
        text = str(row[text_column]) if pd.notna(row[text_column]) else ""
        if not text.strip():
            skipped += 1
            continue
        pieces = [c for c in _chunk_fixed(text, chunk_size, chunk_overlap, preserve_sentences) if len(c) >= min_chars]
        seen_ids: set = set()
        for i, chunk_text in enumerate(pieces):
            record: Dict[str, Any] = {id_column: source_id}
            for col in metadata_columns:
                if col in df.columns:
                    record[col] = row[col]
            digest = _sha256(chunk_text)
            chunk_id = f"{id_prefix}{source_id}_{i}"
            if chunk_id in seen_ids:
                chunk_id = f"{chunk_id}-{i}"
            seen_ids.add(chunk_id)
            record.update({
                "chunk_id": chunk_id,
                "chunk_index": i,
                "total_chunks": len(pieces),
                out_text_col: chunk_text,
                "content_hash": digest,
            })
            rows.append(record)
    if skipped:
        context.log.warning(f"chunk: skipped {skipped} row(s) with empty {text_column!r}")
    out = pd.DataFrame(rows)
    out.attrs["stats"] = {"document_count": len(df), "chunk_count": len(out)}
    return out


# ─── extract op ────────────────────────────────────────────────────────────────────────────

_EXTRACT_PROMPT_TEMPLATE = """Extract factual relationship triples from the text below. Return ONLY a \
JSON array, no prose, no markdown fence. Each element: {{"subject": str, "subject_type": str, \
"relation": str, "object": str, "object_type": str, "confidence": float between 0 and 1, \
"evidence": a short verbatim quote from the text supporting this triple}}.
{entity_hint}{relation_hint}{schema_hint}
If nothing qualifies, return [].

Text:
\"\"\"
{text}
\"\"\""""

_ENTITY_SCHEMA_HINT_TEMPLATE = """
This text may also describe entities of these declared types, each with declared fields. For \
every subject/object whose type matches one of these, ALSO return "subject_fields"/"object_fields" \
(JSON objects) with values for any of that type's fields you find evidence for in the text -- \
omit a field entirely (don't guess) if the text doesn't support a value for it. Entities of other \
types need no subject_fields/object_fields (use {{}} or omit).

Declared types and fields:
{schema_description}"""


def _describe_entity_schema(entity_schema: Dict[str, Dict[str, Any]]) -> str:
    lines = []
    for etype, spec in (entity_schema or {}).items():
        fields = (spec or {}).get("fields") or {}
        field_descs = []
        for fname, fspec in fields.items():
            fspec = fspec or {}
            ftype = fspec.get("type", "string")
            bits = [f"enum: {', '.join(str(v) for v in fspec['values'])}"] if ftype == "enum" and fspec.get("values") else [ftype]
            if fspec.get("required"):
                bits.append("required")
            field_descs.append(f"{fname} ({', '.join(bits)})")
        lines.append(f"- {etype}: {', '.join(field_descs) if field_descs else '(no fields declared)'}")
    return "\n".join(lines)


# ─── entity_schema validation (shared by extract and, duplicated per this repo's convention, by
# knowledge_graph_capture_server) ───────────────────────────────────────────────────────────────
# BEGIN entity_schema-validation (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _validate_entity_fields(
    entity_type: Optional[str], raw_fields: Optional[dict], entity_schema: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], List[str]]:
    """Validates raw_fields against entity_schema[entity_type]['fields'] (a no-op, ({}, []), when
    entity_type isn't a declared key -- closed_vocabulary handles "undeclared type" separately).
    A declared field missing from raw_fields is a violation only if required=True. A field in
    raw_fields but NOT declared for this type is silently dropped, not a violation -- the schema
    is authoritative for what gets persisted, not a permissive passthrough."""
    if not entity_schema or not entity_type or entity_type not in entity_schema:
        return {}, []
    declared = (entity_schema.get(entity_type) or {}).get("fields") or {}
    raw_fields = raw_fields if isinstance(raw_fields, dict) else {}
    cleaned: Dict[str, Any] = {}
    violations: List[str] = []
    for field_name, spec in declared.items():
        spec = spec or {}
        ftype = spec.get("type", "string")
        if field_name not in raw_fields or raw_fields[field_name] is None:
            if spec.get("required"):
                violations.append(f"{entity_type}.{field_name}: required field missing")
            continue
        value = raw_fields[field_name]
        if ftype == "string":
            if not isinstance(value, str):
                violations.append(f"{entity_type}.{field_name}: expected string, got {type(value).__name__}")
                continue
            cleaned[field_name] = value
        elif ftype == "number":
            if isinstance(value, bool):
                violations.append(f"{entity_type}.{field_name}: expected number, got bool")
                continue
            if isinstance(value, (int, float)):
                cleaned[field_name] = value
            elif isinstance(value, str):
                try:
                    cleaned[field_name] = float(value) if "." in value else int(value)
                except ValueError:
                    violations.append(f"{entity_type}.{field_name}: expected number, got {value!r}")
                    continue
            else:
                violations.append(f"{entity_type}.{field_name}: expected number, got {type(value).__name__}")
                continue
        elif ftype == "boolean":
            if isinstance(value, bool):
                cleaned[field_name] = value
            elif isinstance(value, str) and value.strip().lower() in ("true", "false"):
                cleaned[field_name] = value.strip().lower() == "true"
            else:
                violations.append(f"{entity_type}.{field_name}: expected boolean, got {value!r}")
                continue
        elif ftype == "enum":
            values = spec.get("values") or []
            if value not in values:
                violations.append(f"{entity_type}.{field_name}: {value!r} not in declared enum values {values!r}")
                continue
            cleaned[field_name] = value
        else:
            violations.append(f"{entity_type}.{field_name}: unsupported declared field type {ftype!r} (must be string/number/boolean/enum)")
            continue
    return cleaned, violations
# END entity_schema-validation


def _extract_llm_call(text: str, *, model: str, api_key_env_var: Optional[str], login: Optional[dict] = None, entity_types: Optional[List[str]],
                       relation_types: Optional[List[str]], entity_schema: Optional[Dict[str, Any]] = None,
                       temperature: float = 0.0) -> List[Dict[str, Any]]:
    import litellm
    entity_hint = f"\nUse only these entity types (or 'OTHER' if none fit): {entity_types}." if entity_types else ""
    relation_hint = f"\nUse only these relation types (or your own short verb-phrase if none fit): {relation_types}." if relation_types else ""
    schema_hint = _ENTITY_SCHEMA_HINT_TEMPLATE.format(schema_description=_describe_entity_schema(entity_schema)) if entity_schema else ""
    prompt = _EXTRACT_PROMPT_TEMPLATE.format(entity_hint=entity_hint, relation_hint=relation_hint, schema_hint=schema_hint, text=text)
    login = login or {"api_key": os.environ.get(api_key_env_var) if api_key_env_var else None}
    resp = litellm.completion(
        model=model, messages=[{"role": "user", "content": prompt}], temperature=temperature,
        drop_params=True,  # the newest Claude models take no temperature
        **login,
    )
    content = resp.choices[0].message.content or "[]"
    parsed = _extract_json_block(content)
    if not isinstance(parsed, list):
        raise ValueError(f"extract op (llm): model did not return a JSON array: {content[:200]!r}")
    return parsed


class _ExtractCheckpoint:
    """`extract`'s optional `checkpoint: {provider: postgres|sqlite, ...}`: one row per chunk the LLM
    has processed -- INCLUDING chunks that yielded no triples -- keyed by chunk_id, with the chunk's
    content_hash and a fingerprint of the extraction settings. Rows are written in batches while
    extraction runs, so:

      * a failed or retried run resumes where it stopped instead of paying for every chunk again;
      * chunks that came back empty are not re-sent to the model on every run (`reuse_from` only
        remembers chunks that produced at least one triple, because it reads the written graph).

    A row is only reused when chunk_id, content_hash AND the settings fingerprint (model, entity /
    relation types, entity_schema) all match, so editing the chunk or the prompt re-extracts it.
    Stored triples are the model's raw output; filters (min_confidence, entity_filter, ...) are
    re-applied on reuse, so changing a filter needs no re-extraction."""

    _IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")

    def __init__(self, cfg: Dict[str, Any], fingerprint: str):
        self.provider = cfg.get("provider", "postgres")
        self.fingerprint = fingerprint
        self.flush_every = max(1, int(cfg.get("flush_every", 100)))
        self._buf: List[Tuple[str, str, str]] = []
        table = cfg.get("table") or "kg_extract_checkpoint"
        if not self._IDENT.match(table):
            raise ValueError(f"extract checkpoint: table {table!r} must be a plain [schema.]name identifier.")
        if self.provider == "postgres":
            import psycopg
            from psycopg import sql as _sql
            env = cfg.get("url_env_var")
            if cfg.get("connection"):
                url = cfg["connection"].connection_string
            else:
                url = os.environ.get(env) if env else None
            if not url:
                raise ValueError(f"extract checkpoint: provider postgres needs url_env_var set to a Postgres URL (got {env!r}).")
            self._conn = psycopg.connect(_psycopg_url(url), autocommit=True)
            self._tbl = _sql.Identifier(*table.split("."))
            self._sql = _sql
            self._ph = "%s"
        elif self.provider == "sqlite":
            import sqlite3
            path = cfg.get("path")
            if not path:
                raise ValueError("extract checkpoint: provider sqlite needs `path`.")
            self._conn = sqlite3.connect(path, check_same_thread=False)
            self._tbl = table.replace(".", "_")
            self._ph = "?"
        else:
            raise ValueError(f"extract checkpoint: provider must be 'postgres' or 'sqlite', got {self.provider!r}.")
        self._exec(
            "CREATE TABLE IF NOT EXISTS {t} (chunk_id TEXT PRIMARY KEY, content_hash TEXT, "
            "fingerprint TEXT, triples TEXT, extracted_at TEXT)"
        )

    def _q(self, template: str):
        if self.provider == "postgres":
            return self._sql.SQL(template).format(t=self._tbl)
        return template.format(t=self._tbl)

    def _exec(self, template: str, params=None, many: bool = False):
        cur = self._conn.cursor()
        q = self._q(template)
        if many:
            cur.executemany(q, params)
        else:
            cur.execute(q, params or ())
        if self.provider == "sqlite":
            self._conn.commit()
        return cur

    def load(self, hashes: Dict[str, str]) -> Dict[str, list]:
        """chunk_id -> stored triples, for chunks whose content_hash and fingerprint still match."""
        out: Dict[str, list] = {}
        ids = list(hashes)
        step = 5000 if self.provider == "postgres" else 500
        for k in range(0, len(ids), step):
            batch = ids[k:k + step]
            if self.provider == "postgres":
                cur = self._exec("SELECT chunk_id, content_hash, fingerprint, triples FROM {t} WHERE chunk_id = ANY(%s)", (batch,))
            else:
                marks = ",".join("?" * len(batch))
                cur = self._exec("SELECT chunk_id, content_hash, fingerprint, triples FROM {t} WHERE chunk_id IN (" + marks + ")", batch)
            for cid, h, fp, triples in cur.fetchall():
                if h == hashes.get(cid) and fp == self.fingerprint:
                    try:
                        out[cid] = json.loads(triples) or []
                    except (TypeError, ValueError):
                        continue
        return out

    def add(self, chunk_id: str, content_hash: str, triples: list) -> None:
        self._buf.append((chunk_id, content_hash, json.dumps(triples, default=str)))
        if len(self._buf) >= self.flush_every:
            self.flush()

    def flush(self) -> None:
        if not self._buf:
            return
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc).isoformat()
        ph = self._ph
        rows = [(c, h, self.fingerprint, t, now) for c, h, t in self._buf]
        self._exec(
            "INSERT INTO {t} (chunk_id, content_hash, fingerprint, triples, extracted_at) "
            f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}) ON CONFLICT (chunk_id) DO UPDATE SET "
            "content_hash = excluded.content_hash, fingerprint = excluded.fingerprint, "
            "triples = excluded.triples, extracted_at = excluded.extracted_at",
            rows, many=True,
        )
        self._buf = []

    def close(self) -> None:
        try:
            self.flush()
        finally:
            self._conn.close()


def _extract_fingerprint(step: dict) -> str:
    keys = ("method", "model", "entity_types", "relation_types", "entity_schema", "closed_vocabulary", "lens", "lenses")
    return _sha256(json.dumps({k: step.get(k) for k in keys}, sort_keys=True, default=str))[:16]


def _extract_llm(df: pd.DataFrame, step: dict, id_column: str, text_column: str, context) -> pd.DataFrame:
    model = step.get("model")
    if not model:
        raise ValueError("extract op method='llm' requires `model` (a litellm model string).")
    api_key_env_var = step.get("api_key_env_var")
    entity_types = step.get("entity_types")
    relation_types = step.get("relation_types")
    entity_schema = step.get("entity_schema")
    closed_vocabulary = bool(step.get("closed_vocabulary", False))
    on_invalid_field = step.get("on_invalid_field", "drop_field")
    min_confidence = float(step.get("min_confidence", 0.0))
    max_triples_per_chunk = step.get("max_triples_per_chunk")
    entity_filter = step.get("entity_filter", "basic")
    if entity_filter not in ("basic", "none"):
        raise ValueError(f"extract op: entity_filter must be 'basic' or 'none', got {entity_filter!r}")
    min_entity_chars = int(step.get("min_entity_chars", 3))

    rows: List[Dict[str, Any]] = []
    errors = 0
    entities_filtered = 0
    triples_filtered = 0
    schema_violations = 0
    # One LLM call per chunk, run concurrently (`max_concurrency`, default 8): the calls are independent and
    # network-bound, so a sequential loop over a few thousand chunks took over an hour for no reason.
    from concurrent.futures import ThreadPoolExecutor
    max_concurrency = max(1, int(step.get("max_concurrency", 8)))

    def _call(text: str):
        try:
            return _extract_llm_call(
                text, model=model, api_key_env_var=api_key_env_var, login=step.get("login"),
                entity_types=entity_types, relation_types=relation_types, entity_schema=entity_schema,
            ), None
        except Exception as e:  # noqa: BLE001 -- one bad chunk must not fail the whole extraction run
            return None, e

    _texts = {i: (str(r[text_column]) if pd.notna(r.get(text_column)) else "") for i, r in df.iterrows()}
    _todo = [i for i, t in _texts.items() if t.strip()]
    _results: Dict[Any, Any] = {}

    # Optional checkpoint (see _ExtractCheckpoint): reuse chunks a previous run already sent to the
    # model, empty results included, and record each new result as it arrives.
    ckpt: Optional[_ExtractCheckpoint] = None
    _cids: Dict[Any, str] = {}
    _hashes: Dict[Any, str] = {}
    if step.get("checkpoint") and _todo:
        if "chunk_id" not in df.columns:
            context.log.warning("extract checkpoint: upstream has no chunk_id column; checkpointing is off for this run.")
        else:
            ckpt = _ExtractCheckpoint(step["checkpoint"], _extract_fingerprint(step))
            for i in _todo:
                _cids[i] = str(df.at[i, "chunk_id"])
                h = df.at[i, "content_hash"] if "content_hash" in df.columns else None
                _hashes[i] = str(h) if h is not None and pd.notna(h) else _sha256(_texts[i])
            cached = ckpt.load({_cids[i]: _hashes[i] for i in _todo})
            empty = 0
            for i in _todo:
                if _cids[i] in cached:
                    _results[i] = (cached[_cids[i]], None)
                    empty += int(not cached[_cids[i]])
            if cached:
                context.log.info(
                    f"extract checkpoint: {len(cached):,} chunk(s) already extracted by an earlier run "
                    f"({empty:,} of them had no triples); skipping them."
                )

    # Progress: one log line every `progress_log_seconds` (default 30) or `progress_log_every`
    # chunks (default 250), whichever comes first, so a long extraction isn't silent until the end.
    import time as _time
    from concurrent.futures import as_completed
    _pending = [i for i in _todo if i not in _results]
    log_every_s = float(step.get("progress_log_seconds", 30))
    log_every_n = max(1, int(step.get("progress_log_every", 250)))
    _total, _done, _failed = len(_pending), 0, 0
    _t0 = _last_t = _time.monotonic()
    _last_n = 0
    if _total:
        context.log.info(f"extract (llm): sending {_total:,} chunk(s) to {model} ({max_concurrency} at a time)")
    try:
        with ThreadPoolExecutor(max_workers=max_concurrency) as _pool:
            _futs = {_pool.submit(_call, _texts[i]): i for i in _pending}
            for _f in as_completed(_futs):
                i = _futs[_f]
                res = _f.result()
                _results[i] = res
                _done += 1
                if res[1] is not None:
                    _failed += 1
                elif ckpt is not None:
                    ckpt.add(_cids[i], _hashes[i], res[0] or [])
                _now = _time.monotonic()
                if _done == _total or _done - _last_n >= log_every_n or _now - _last_t >= log_every_s:
                    _elapsed = _now - _t0
                    _rate = _done / _elapsed if _elapsed >= 1 else None
                    _msg = f"extract (llm): {_done:,}/{_total:,} chunks ({100 * _done / _total:.0f}%), {_failed} failed"
                    if _rate:
                        _msg += f", {_rate:.1f}/s"
                    if _done == _total:
                        _msg += f", done in {int(_elapsed // 60)}m {int(_elapsed % 60)}s"
                    elif _rate:
                        _eta = (_total - _done) / _rate
                        _msg += f", about {int(_eta // 60)}m {int(_eta % 60)}s left"
                    context.log.info(_msg)
                    _last_t, _last_n = _now, _done
    finally:
        if ckpt is not None:
            ckpt.close()
    for i, row in df.iterrows():
        if i not in _results:
            continue
        triples, err = _results[i]
        text = _texts[i]
        if err is not None:
            errors += 1
            context.log.warning(f"extract (llm): chunk {row.get('chunk_id')!r} failed: {type(err).__name__}: {err}")
            continue
        if max_triples_per_chunk is not None:
            triples = triples[: int(max_triples_per_chunk)]
        for t in triples:
            if not isinstance(t, dict) or not t.get("subject") or not t.get("object") or not t.get("relation"):
                continue
            confidence = t.get("confidence")
            try:
                confidence = float(confidence) if confidence is not None else None
            except (TypeError, ValueError):
                confidence = None
            if confidence is not None and confidence < min_confidence:
                continue
            subject_text, object_text = str(t["subject"]).strip(), str(t["object"]).strip()
            if entity_filter == "basic":
                subj_noisy = _entity_text_is_noisy(subject_text, min_entity_chars)
                obj_noisy = _entity_text_is_noisy(object_text, min_entity_chars)
                if subj_noisy or obj_noisy:
                    entities_filtered += int(subj_noisy) + int(obj_noisy)
                    triples_filtered += 1
                    continue
            subject_type = (str(t["subject_type"]).strip() if t.get("subject_type") else None)
            object_type = (str(t["object_type"]).strip() if t.get("object_type") else None)
            subject_fields: Optional[Dict[str, Any]] = None
            object_fields: Optional[Dict[str, Any]] = None
            if entity_schema:
                if closed_vocabulary and (subject_type not in entity_schema or object_type not in entity_schema):
                    schema_violations += 1
                    continue
                cleaned_s, violations_s = _validate_entity_fields(subject_type, t.get("subject_fields"), entity_schema)
                cleaned_o, violations_o = _validate_entity_fields(object_type, t.get("object_fields"), entity_schema)
                violations = violations_s + violations_o
                if violations:
                    schema_violations += len(violations)
                    if on_invalid_field == "fail":
                        raise ValueError(f"extract op: entity_schema violation(s): {violations}")
                    if on_invalid_field == "drop_entity":
                        continue
                    # 'drop_field' (default): keep the triple, cleaned_s/cleaned_o already have the bad field(s) stripped
                subject_fields = cleaned_s or None
                object_fields = cleaned_o or None
            new_row = {
                id_column: row[id_column],
                "chunk_id": row.get("chunk_id"),
                "content_hash": row.get("content_hash"),
                "subject": subject_text,
                "subject_type": subject_type,
                "relation": str(t["relation"]).strip(),
                "object": object_text,
                "object_type": object_type,
                "confidence": confidence,
                "evidence": (str(t.get("evidence")).strip() if t.get("evidence") else text[:300]),
            }
            if entity_schema:
                new_row["subject_fields"] = subject_fields
                new_row["object_fields"] = object_fields
            rows.append(new_row)
    if errors:
        context.log.warning(f"extract (llm): {errors} chunk(s) failed extraction and were skipped")
    out = pd.DataFrame(rows)
    filter_counts = {"entities_filtered": entities_filtered, "triples_filtered": triples_filtered, "relations_filtered": 0}
    if entity_schema:
        # Only present when entity_schema is configured, so a run with it unset keeps today's
        # exact filter_counts shape (no new key appears unasked-for).
        filter_counts["schema_violations"] = schema_violations
    out.attrs["filter_counts"] = filter_counts
    return out


def _load_spacy(spacy_model: str):
    try:
        import spacy
    except ImportError:
        raise ImportError("extract op method='spacy' requires: pip install spacy")
    try:
        return spacy.load(spacy_model)
    except OSError:
        raise OSError(
            f"spaCy model {spacy_model!r} is not downloaded. Run: python -m spacy download {spacy_model}"
        )


def _entity_span_at(token, ents) -> Optional[Any]:
    for ent in ents:
        if ent.start <= token.i < ent.end:
            return ent
    return None


_DEFAULT_ENTITY_TYPE_MAP = {"PROPN": "product", "NOUN": "concept"}


_IES_TO_IE_REAL_LEMMAS = {"die", "tie", "lie", "vie", "untie", "retie"}


def _relation_text(token, vocab) -> Tuple[str, bool]:
    """Builds the relation text for one verb: its lemma (corrected for the "-ies"->"-ie" artifact
    below, or trusted via `_is_real_word` otherwise), else the raw surface verb form -- a mangled
    lemma ("dependencie", "instal", "partition" from a clipped or bare-verb lemmatization) is
    never silently used, but the triple is no longer dropped for it either; the plain surface
    word is still a perfectly usable relation. Appends a phrasal particle or preposition child's
    own surface text when the verb has one: "depend" + "on" -> "depend on", "install" + "with" ->
    "install with", "look" + "up" -> "look up". Returns (relation_text, is_non_alphabetic) --
    only a relation with NO alphabetic character at all (vanishingly rare) is still dropped."""
    base = token.lemma_
    surface = token.text.lower()
    if surface.endswith("ies") and base.lower().endswith("ie") and base.lower() not in _IES_TO_IE_REAL_LEMMAS:
        # Real production evidence: a noun ("dependencies", "proxies", "dictionaries", ...)
        # whose dependency role got it parsed as this sentence's verb (this function is only
        # ever called on a token spaCy's dependency parser already tagged pos_="VERB" -- its
        # own POS tag can't be checked here to tell a genuine verb from a mistagged noun, so
        # this leans on English morphology instead: no correct lemma ends in "-ie" from an
        # "-ies" surface form except the closed set of short irregular verbs above (die/tie/
        # lie/vie); every other "-ies" word's correct lemma ends in "-y" ("dependency",
        # "proxy", "dictionary"). en_core_web_sm has no word vectors, so _is_real_word (below)
        # is a documented no-op there -- this check doesn't need vectors either way.
        base = base[:-2] + "y"
    elif vocab is not None and not _is_real_word(base, vocab):
        base = surface
    particle = next((c for c in token.children if c.dep_ in ("prt", "prep")), None)
    if particle is not None:
        base = f"{base} {particle.text.lower()}"
    return base, not any(ch.isalpha() for ch in base)


def _maybe_lemmatize_entity(text: str, ent, head, lemmatize: bool) -> Tuple[str, str]:
    """Returns (final_text, surface_text) for one entity. Lemmatizes + casefolds only a plain
    (non-NER) NOUN head ("assets" -> "asset", "libraries" -> "library") -- a proper noun's lemma
    is usually identical or a wrong guess, so PROPN heads and any NER-recognized span are left
    exactly as spaCy surfaced them. `surface_text` is always the pre-lemmatization form (even
    when unchanged), so a caller can track it as an alias regardless of whether this entity was
    actually lemmatized."""
    if lemmatize and ent is None and head.pos_ == "NOUN":
        return head.lemma_.lower(), text
    return text, text


def _extract_spacy_sentence(
    sent,
    ents,
    entity_filter: str = "basic",
    min_entity_chars: int = 3,
    entity_pos: Tuple[str, ...] = ("PROPN", "NOUN"),
    vocab=None,
    lemmatize_entities: bool = True,
    entity_type_map: Optional[Dict[str, str]] = None,
) -> Tuple[List[Dict[str, Any]], int, int, int]:
    """Dependency-parse SVO extraction: for each verb, pair its nsubj/nsubjpass child with its
    dobj/attr/oprd child (or, failing that, the object of its first prepositional child). Simple
    and local, not a calibrated extractor -- documented as heuristic, no confidence is reported.

    entity_filter='basic' (default): an entity is kept only if its head token's POS is in
    `entity_pos` (PROPN/NOUN by default -- this alone excludes PRON/DET, so "you"/"that"/"this"
    never qualify as entities), it isn't a stop word, and its text passes the same length/alpha/
    stopword-blocklist check used by the llm extractor (`_entity_text_is_noisy`). The entity's
    "head" is `ent.root` when spaCy's NER recognized it as a named-entity span, or the raw token
    itself when extraction fell back to a bare dependency-parse child (the common case for the
    noise this filter targets -- a pronoun subject is never a named entity, so it only ever
    reaches this check as a raw token).

    `lemmatize_entities` (default True): see `_maybe_lemmatize_entity`.

    Entity typing: when spaCy's NER recognized a named-entity span, its own label is used
    (unchanged behavior). Otherwise (a plain dependency-parse token, no NER recognition --
    today's only case this function ever produces, since no other PERSON/ORG/etc-style type
    exists for it) the head token's POS is looked up in `entity_type_map` (default
    `_DEFAULT_ENTITY_TYPE_MAP`: PROPN -> 'product', NOUN -> 'concept') so every node gets SOME
    type instead of being left untyped -- a UI graph view otherwise has no colors to show, and
    `extract.entity_types` does nothing on this path (it's an LLM-prompt hint, meaningless
    without NER).

    Returns (triples, entities_filtered, triples_filtered, relations_filtered)."""
    type_map = entity_type_map if entity_type_map is not None else _DEFAULT_ENTITY_TYPE_MAP
    triples = []
    entities_filtered = 0
    triples_filtered = 0
    relations_filtered = 0
    for token in sent:
        if token.pos_ != "VERB":
            continue
        subj = next((c for c in token.children if c.dep_ in ("nsubj", "nsubjpass")), None)
        obj = next((c for c in token.children if c.dep_ in ("dobj", "attr", "oprd")), None)
        if obj is None:
            prep = next((c for c in token.children if c.dep_ == "prep"), None)
            if prep is not None:
                obj = next((c for c in prep.children if c.dep_ == "pobj"), None)
        if subj is None or obj is None:
            continue
        subj_ent = _entity_span_at(subj, ents)
        obj_ent = _entity_span_at(obj, ents)
        subj_head = subj_ent.root if subj_ent is not None else subj
        obj_head = obj_ent.root if obj_ent is not None else obj
        subject_text = subj_ent.text if subj_ent is not None else subj.text
        object_text = obj_ent.text if obj_ent is not None else obj.text

        if entity_filter == "basic":
            subj_noisy = (
                _entity_text_is_noisy(subject_text, min_entity_chars)
                or subj_head.is_stop
                or subj_head.pos_ not in entity_pos
            )
            obj_noisy = (
                _entity_text_is_noisy(object_text, min_entity_chars)
                or obj_head.is_stop
                or obj_head.pos_ not in entity_pos
            )
            if subj_noisy or obj_noisy:
                entities_filtered += int(subj_noisy) + int(obj_noisy)
                triples_filtered += 1
                continue

        relation, relation_is_bad = _relation_text(token, vocab)
        if relation_is_bad:
            relations_filtered += 1
            continue

        subject_final, subject_surface = _maybe_lemmatize_entity(subject_text, subj_ent, subj_head, lemmatize_entities)
        object_final, object_surface = _maybe_lemmatize_entity(object_text, obj_ent, obj_head, lemmatize_entities)

        triples.append({
            "subject": subject_final,
            "subject_surface": subject_surface,
            "subject_type": subj_ent.label_ if subj_ent is not None else type_map.get(subj_head.pos_),
            "relation": relation,
            "object": object_final,
            "object_surface": object_surface,
            "object_type": obj_ent.label_ if obj_ent is not None else type_map.get(obj_head.pos_),
            "evidence": sent.text.strip()[:300],
        })
    return triples, entities_filtered, triples_filtered, relations_filtered


def _extract_spacy(df: pd.DataFrame, step: dict, id_column: str, text_column: str, context) -> pd.DataFrame:
    if step.get("min_confidence") is not None:
        context.log.warning("extract (spacy): min_confidence is ignored -- spaCy's dependency-parse extraction reports no calibrated confidence.")
    nlp = _load_spacy(step.get("spacy_model", "en_core_web_sm"))
    max_triples_per_chunk = step.get("max_triples_per_chunk")
    entity_filter = step.get("entity_filter", "basic")
    if entity_filter not in ("basic", "none"):
        raise ValueError(f"extract op: entity_filter must be 'basic' or 'none', got {entity_filter!r}")
    min_entity_chars = int(step.get("min_entity_chars", 3))
    entity_pos = tuple(step.get("entity_pos") or ("PROPN", "NOUN"))
    lemmatize_entities = bool(step.get("lemmatize_entities", True))
    entity_type_map = step.get("entity_type_map") or _DEFAULT_ENTITY_TYPE_MAP

    rows: List[Dict[str, Any]] = []
    entities_filtered = 0
    triples_filtered = 0
    relations_filtered = 0
    for _, row in df.iterrows():
        text = str(row[text_column]) if pd.notna(row.get(text_column)) else ""
        if not text.strip():
            continue
        doc = nlp(text)
        triples: List[Dict[str, Any]] = []
        for sent in doc.sents:
            sent_triples, sent_entities_filtered, sent_triples_filtered, sent_relations_filtered = _extract_spacy_sentence(
                sent, list(doc.ents), entity_filter=entity_filter, min_entity_chars=min_entity_chars,
                entity_pos=entity_pos, vocab=nlp.vocab, lemmatize_entities=lemmatize_entities,
                entity_type_map=entity_type_map,
            )
            triples.extend(sent_triples)
            entities_filtered += sent_entities_filtered
            triples_filtered += sent_triples_filtered
            relations_filtered += sent_relations_filtered
            if max_triples_per_chunk is not None and len(triples) >= int(max_triples_per_chunk):
                break
        if max_triples_per_chunk is not None:
            triples = triples[: int(max_triples_per_chunk)]
        for t in triples:
            rows.append({
                id_column: row[id_column],
                "chunk_id": row.get("chunk_id"),
                "content_hash": row.get("content_hash"),
                "subject": t["subject"], "subject_surface": t["subject_surface"], "subject_type": t["subject_type"],
                "relation": t["relation"],
                "object": t["object"], "object_surface": t["object_surface"], "object_type": t["object_type"],
                "confidence": None,
                "evidence": t["evidence"],
            })
    out = pd.DataFrame(rows)
    out.attrs["filter_counts"] = {
        "entities_filtered": entities_filtered, "triples_filtered": triples_filtered,
        "relations_filtered": relations_filtered,
    }
    return out


def _reuse_extraction(step: dict, chunk_ids_with_hash: Dict[str, str], id_column: str, context) -> Tuple[pd.DataFrame, set]:
    """Looks up `step['reuse_from']` (same connection shape as write_graph) for chunks whose
    chunk_id+content_hash already exist in the graph store, and returns their previously-written
    triples plus the set of chunk_ids that were successfully reused (skip re-extracting those)."""
    cfg = step.get("reuse_from")
    if not cfg:
        return pd.DataFrame(), set()
    provider = cfg.get("provider", "networkx")
    try:
        rows = _graph_store_triples_for_chunks(provider, cfg, chunk_ids_with_hash, id_column)
    except Exception as e:  # noqa: BLE001 -- a store that isn't reachable/doesn't exist yet must not fail the run
        context.log.warning(f"extract reuse_from: could not read existing graph ({type(e).__name__}: {e}); extracting everything.")
        return pd.DataFrame(), set()
    reused_ids = {r["chunk_id"] for r in rows}
    context.log.info(f"extract reuse_from: reused {len(reused_ids)} unchanged chunk(s) from the existing graph.")
    return pd.DataFrame(rows), reused_ids


def _do_extract(df: pd.DataFrame, step: dict, id_column: str, context) -> pd.DataFrame:
    method = step.get("method", "llm")
    if method not in ("llm", "spacy"):
        raise ValueError(f"extract op: method must be 'llm' or 'spacy', got {method!r}")
    text_column = step.get("text_column", "chunk_text")
    if text_column not in df.columns:
        raise ValueError(f"extract op: text_column={text_column!r} not in upstream columns: {list(df.columns)}")
    entity_schema = step.get("entity_schema")
    if entity_schema and method == "spacy":
        raise ValueError(
            "extract op: entity_schema requires method='llm' -- spaCy can't produce typed field "
            "values, only entity/relation labels."
        )
    if step.get("closed_vocabulary") and not entity_schema:
        raise ValueError("extract op: closed_vocabulary=True requires entity_schema to also be set.")
    lens = step.get("lens")
    if lens is not None:
        # A lens is a NARROWER VIEW over the one shared entity_schema, never a separate
        # ontology ("one ontology, many lenses") -- it always acts as closed_vocabulary over
        # just that lens's declared type subset, regardless of this step's own
        # closed_vocabulary setting, the same rule knowledge_graph_capture_server's
        # `_resolve_entity_schema_for_lens` applies.
        if not entity_schema:
            raise ValueError("extract op: `lens` requires `entity_schema` to also be set.")
        lenses = step.get("lenses")
        if not lenses or lens not in lenses:
            raise ValueError(f"extract op: lens {lens!r} is not a declared key in `lenses`.")
        bad = [t for t in lenses[lens] if t not in entity_schema]
        if bad:
            raise ValueError(f"extract op: lens {lens!r} names type(s) {bad!r} not declared in `entity_schema`.")
        entity_schema = {t: spec for t, spec in entity_schema.items() if t in set(lenses[lens])}
        step = dict(step)
        step["entity_schema"] = entity_schema
        step["closed_vocabulary"] = True
    on_invalid_field = step.get("on_invalid_field", "drop_field")
    if on_invalid_field not in ("drop_field", "drop_entity", "fail"):
        raise ValueError(f"extract op: on_invalid_field must be 'drop_field', 'drop_entity', or 'fail', got {on_invalid_field!r}")

    to_extract = df
    reused_df = pd.DataFrame()
    if step.get("reuse_from") and "content_hash" in df.columns and "chunk_id" in df.columns:
        chunk_hashes = dict(zip(df["chunk_id"], df["content_hash"]))
        reused_df, reused_ids = _reuse_extraction(step, chunk_hashes, id_column, context)
        if reused_ids:
            to_extract = df[~df["chunk_id"].isin(reused_ids)]

    fresh_df = (_extract_llm if method == "llm" else _extract_spacy)(to_extract, step, id_column, text_column, context)
    filter_counts = fresh_df.attrs.get("filter_counts", {"entities_filtered": 0, "triples_filtered": 0})
    out = pd.concat([reused_df, fresh_df], ignore_index=True) if len(reused_df) else fresh_df
    out.attrs["stats"] = {
        "chunks_extracted": len(to_extract), "chunks_reused": len(df) - len(to_extract), "triple_count": len(out),
        "extraction_method": method,
        "chunks_total": len(df),
        "chunks_with_triples": int(out["chunk_id"].nunique()) if len(out) and "chunk_id" in out.columns else 0,
    }
    out.attrs["filter_counts"] = filter_counts
    return out


# ─── resolve op ────────────────────────────────────────────────────────────────────────────

def _normalize_entity_key(name: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", str(name).lower())).strip()


# BEGIN embed-helpers (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _embed_texts(texts: List[str], provider: str, model: Optional[str], api_key_env_var: Optional[str],
                 login: Optional[dict] = None) -> List[List[float]]:
    """login: the api_key and api_base of a model connection, used instead of api_key_env_var."""
    if provider == "sentence_transformers":
        from sentence_transformers import SentenceTransformer
        return SentenceTransformer(model or "all-MiniLM-L6-v2").encode(texts, normalize_embeddings=True, show_progress_bar=False).tolist()
    if provider == "openai":
        import openai
        client = openai.OpenAI(api_key=login["api_key"], base_url=login.get("api_base")) if login else openai.OpenAI(
            api_key=os.environ.get(api_key_env_var or "OPENAI_API_KEY"))
        resp = client.embeddings.create(model=model or "text-embedding-3-small", input=texts)
        return [d.embedding for d in resp.data]
    if provider == "cohere":
        import cohere
        client = cohere.Client(api_key=login["api_key"] if login else os.environ.get(api_key_env_var or "COHERE_API_KEY"))
        resp = client.embed(texts=texts, model=model or "embed-english-v3.0", input_type="clustering")
        return list(resp.embeddings)
    if provider == "litellm":
        import litellm
        login = login or {"api_key": os.environ.get(api_key_env_var) if api_key_env_var else None}
        resp = litellm.embedding(model=model or "text-embedding-3-small", input=texts, **login)
        return [d["embedding"] for d in resp.data]
    if provider == "voyage":
        import json as _json
        import urllib.request as _urlreq
        _out: List[List[float]] = []
        for _i in range(0, len(texts), 128):
            _req = _urlreq.Request("https://api.voyageai.com/v1/embeddings", data=_json.dumps({"input": texts[_i:_i + 128], "model": model or "voyage-4"}).encode("utf-8"),
                                   headers={"Content-Type": "application/json", "Authorization": "Bearer " + (login["api_key"] if login else os.environ.get(api_key_env_var or "VOYAGE_API_KEY", ""))})
            with _urlreq.urlopen(_req, timeout=120) as _resp:
                _out.extend(d["embedding"] for d in sorted(_json.loads(_resp.read())["data"], key=lambda d: d["index"]))
        return _out
    raise ValueError(f"resolve op: unsupported embed_provider {provider!r}. Valid: sentence_transformers, openai, cohere, litellm, voyage.")
# END embed-helpers


def _llm_adjudicate_merge(name_a: str, name_b: str, entity_type: Optional[str], model: str, api_key_env_var: Optional[str],
                          login: Optional[dict] = None) -> bool:
    import litellm
    login = login or {"api_key": os.environ.get(api_key_env_var) if api_key_env_var else None}
    type_hint = f" (both tagged as type {entity_type!r})" if entity_type else ""
    prompt = (
        f"Are '{name_a}' and '{name_b}'{type_hint} the same real-world entity? "
        "Answer with exactly one word: yes or no."
    )
    resp = litellm.completion(model=model, messages=[{"role": "user", "content": prompt}], temperature=0.0, max_tokens=5, drop_params=True, **login)
    return "yes" in (resp.choices[0].message.content or "").strip().lower()


# BEGIN cosine-helper (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _cosine(a: List[float], b: List[float]) -> float:
    import math
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)) or 1.0, math.sqrt(sum(y * y for y in b)) or 1.0
    return dot / (na * nb)
# END cosine-helper


def _append_review_jsonl(path: str, record: Dict[str, Any]) -> None:
    """Append one JSON record as a line to `path` (JSONL), creating parent dirs if needed.
    Always append-mode -- never truncates a pre-existing log across multiple resolve runs."""
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


def _do_resolve(df: pd.DataFrame, step: dict, context) -> pd.DataFrame:
    """Always merges exact normalized aliases (case/punctuation-insensitive) within the same
    type bucket; optionally also merges near-duplicate names above `embedding_similarity_threshold`
    (cosine similarity, within the same type bucket, O(n^2) over unique names -- capped by
    max_entities_for_embedding_resolve, default 500, to keep this bounded), optionally confirmed
    per candidate pair by an LLM (llm_adjudication=True, adjudication_model/
    adjudication_api_key_env_var). `min_mentions` drops any entity (and every triple
    referencing it) with fewer than that many total mentions.

    Calibration review logging: a naive embedding_similarity_threshold cutoff produces both
    false negatives (truly-the-same entities whose names don't embed as similar) and false
    positives (superficially-similar-but-different entities that do) -- there is no built-in
    way to tell how well-calibrated a given threshold is without human review. When
    `review_margin` is set (requires `embedding_similarity_threshold`), every candidate pair
    whose cosine score falls within `[embedding_threshold - review_margin, embedding_threshold
    + review_margin]` is appended as one JSON record to `review_output_path` (JSONL, append
    mode) -- regardless of which side of the threshold it landed on, so the uncertain band
    gets sampled rather than only merged or only rejected pairs. Each record intentionally has
    no `label` field: a human fills that in afterward (one of 'belongs'/'doesnt'/'cant_tell')
    on a copy of the file, which the sibling `embedding_merge_calibration_check` component
    then reads back to report precision/recall/F1 at the threshold actually used, plus a
    threshold-sweep recommendation.

    Field merging (when extract's entity_schema produced subject_fields/object_fields): every
    mention's validated fields are merged into the group's final entity record, first-non-null
    value per field key wins. This is NOT a conflict-detection system the way detect_conflicts
    handles disagreeing triple objects -- two mentions asserting different values for the same
    field (e.g. Hypothesis.domain) never surface as a conflict, the first one seen silently wins.
    A real, acknowledged limitation, not an oversight."""
    required = ("subject", "relation", "object")
    for col in required:
        if col not in df.columns:
            raise ValueError(f"resolve op: column {col!r} not in upstream columns: {list(df.columns)}")
    if df.empty:
        df = df.copy()
        df.attrs["entities"] = {}
        return df

    min_mentions = int(step.get("min_mentions", 1))
    embedding_threshold = step.get("embedding_similarity_threshold")
    max_entities_for_embedding_resolve = int(step.get("max_entities_for_embedding_resolve", 500))
    llm_adjudication = bool(step.get("llm_adjudication", False))
    review_margin = step.get("review_margin")
    review_output_path = step.get("review_output_path")

    if review_margin is not None and embedding_threshold is None:
        raise ValueError(
            "resolve op: `review_margin` requires `embedding_similarity_threshold` to also be set "
            "-- the review band is centered on that threshold."
        )
    if review_margin is not None and not review_output_path:
        raise ValueError(
            "resolve op: `review_margin` requires `review_output_path` (a JSONL file path to "
            "append uncertain-band candidate pairs to)."
        )

    # mention occurrences: every (name, type, surface) appearance as a subject or object.
    # `surface` is the pre-lemmatization text (extract's own subject_surface/object_surface
    # columns, when the extract step is 'spacy' with lemmatize_entities=True) -- falls back to
    # `name` itself when those columns don't exist (llm method, or an un-lemmatized entity),
    # which reproduces today's exact alias behavior for anything not freshly lemmatized.
    occurrences: List[Tuple[str, Optional[str], str, Optional[dict]]] = []
    for _, row in df.iterrows():
        occurrences.append((row["subject"], row.get("subject_type"), row.get("subject_surface") or row["subject"], row.get("subject_fields")))
        occurrences.append((row["object"], row.get("object_type"), row.get("object_surface") or row["object"], row.get("object_fields")))

    groups: Dict[Tuple[str, str], Dict[str, Any]] = {}  # (normalized_key, type_bucket) -> {names: Counter, surfaces: set, mention_count, fields}
    from collections import Counter
    for name, etype, surface, fields in occurrences:
        type_bucket = etype or ""
        key = (_normalize_entity_key(name), type_bucket)
        g = groups.setdefault(key, {"names": Counter(), "surfaces": set(), "mention_count": 0, "type": etype, "fields": {}})
        g["names"][str(name)] += 1
        g["surfaces"].add(str(surface))
        g["mention_count"] += 1
        if etype and not g["type"]:
            g["type"] = etype
        # Not a conflict-detection system for field VALUES the way detect_conflicts handles triple
        # objects -- first-non-null value seen for a given field key wins, silently. A real,
        # acknowledged limitation: two mentions disagreeing on e.g. Hypothesis.domain never
        # surfaces as a conflict the way two triples disagreeing on an object does.
        if isinstance(fields, dict):
            for fk, fv in fields.items():
                if fv is not None and fk not in g["fields"]:
                    g["fields"][fk] = fv

    canonical: Dict[Tuple[str, str], str] = {k: g["names"].most_common(1)[0][0] for k, g in groups.items()}
    group_keys = list(groups.keys())

    # optional embedding-similarity merge within the same type bucket, union-find over group_keys
    parent = {k: k for k in group_keys}

    def find(k):
        while parent[k] != k:
            parent[k] = parent[parent[k]]
            k = parent[k]
        return k

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    if embedding_threshold is not None and len(group_keys) > 1:
        if len(group_keys) > max_entities_for_embedding_resolve:
            context.log.warning(
                f"resolve: {len(group_keys)} unique entities exceeds max_entities_for_embedding_resolve="
                f"{max_entities_for_embedding_resolve}; skipping embedding-similarity merge for this run."
            )
        else:
            by_bucket: Dict[str, List[Tuple[str, str]]] = {}
            for k in group_keys:
                by_bucket.setdefault(k[1], []).append(k)
            embed_provider = step.get("embed_provider", "sentence_transformers")
            embed_model = step.get("embed_model")
            embed_api_key_env_var = step.get("embed_api_key_env_var")
            adjudication_model = step.get("adjudication_model")
            adjudication_api_key_env_var = step.get("adjudication_api_key_env_var")
            for bucket_keys in by_bucket.values():
                if len(bucket_keys) < 2:
                    continue
                names = [canonical[k] for k in bucket_keys]
                vectors = _embed_texts(names, embed_provider, embed_model, embed_api_key_env_var, step.get("embed_login"))
                for i in range(len(bucket_keys)):
                    for j in range(i + 1, len(bucket_keys)):
                        score = float(_cosine(vectors[i], vectors[j]))
                        in_review_band = review_margin is not None and (
                            (float(embedding_threshold) - float(review_margin))
                            <= score
                            <= (float(embedding_threshold) + float(review_margin))
                        )

                        def _log_review_pair(merged: bool, llm_result: Optional[bool]) -> None:
                            _append_review_jsonl(review_output_path, {
                                "name_a": names[i],
                                "name_b": names[j],
                                "entity_type": bucket_keys[i][1] or None,
                                "cosine_score": score,
                                "merged": merged,
                                "llm_adjudication_result": llm_result,
                                "run_id": getattr(context, "run_id", None),
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                            })

                        if score < float(embedding_threshold):
                            if in_review_band:
                                _log_review_pair(merged=False, llm_result=None)
                            continue
                        llm_result = None
                        should_merge = True
                        if llm_adjudication:
                            if not adjudication_model:
                                raise ValueError("resolve op: llm_adjudication=True requires `adjudication_model`.")
                            llm_result = _llm_adjudicate_merge(names[i], names[j], bucket_keys[i][1] or None, adjudication_model, adjudication_api_key_env_var, step.get("login"))
                            should_merge = llm_result
                        if in_review_band:
                            _log_review_pair(merged=bool(should_merge), llm_result=llm_result)
                        if should_merge:
                            union(bucket_keys[i], bucket_keys[j])

    # final canonical name/type/mention_count/aliases per merged group
    merged: Dict[str, Dict[str, Any]] = {}
    key_to_final: Dict[Tuple[str, str], str] = {}
    for k in group_keys:
        root = find(k)
        root_group = groups[root]
        final_name = canonical[root]
        key_to_final[k] = final_name
        m = merged.setdefault(final_name, {"type": root_group["type"], "aliases": set(), "mention_count": 0, "fields": {}})
        m["aliases"].update(groups[k]["surfaces"])
        m["mention_count"] += groups[k]["mention_count"]
        for fk, fv in groups[k]["fields"].items():  # first-non-null-wins across merged groups too (see note above)
            if fk not in m["fields"]:
                m["fields"][fk] = fv

    kept_entities = {name for name, m in merged.items() if m["mention_count"] >= min_mentions}

    out_rows = []
    for _, row in df.iterrows():
        s_key = (_normalize_entity_key(row["subject"]), row.get("subject_type") or "")
        o_key = (_normalize_entity_key(row["object"]), row.get("object_type") or "")
        s_final, o_final = key_to_final[s_key], key_to_final[o_key]
        if s_final not in kept_entities or o_final not in kept_entities:
            continue
        new_row = row.to_dict()
        new_row["subject"], new_row["object"] = s_final, o_final
        new_row["subject_type"], new_row["object_type"] = merged[s_final]["type"], merged[o_final]["type"]
        out_rows.append(new_row)

    out = pd.DataFrame(out_rows, columns=df.columns)
    out.attrs["entities"] = {
        name: {"type": m["type"], "aliases": sorted(m["aliases"]), "mention_count": m["mention_count"], "fields": (m["fields"] or None)}
        for name, m in merged.items() if name in kept_entities
    }
    out.attrs["stats"] = {
        "entities_before": len(groups), "entities_after": len(kept_entities),
        "triples_before": len(df), "triples_after": len(out),
    }
    return out


# ─── conflict detection (op: detect_conflicts) ──────────────────────────────────────────────

def _do_detect_conflicts(df: pd.DataFrame, step: dict, context) -> pd.DataFrame:
    """Groups triples by (subject, relation) and flags any group asserting more than one distinct
    object -- two sources disagreeing about the same fact (e.g. two support tickets naming a
    different region for the same customer) -- instead of silently keeping whichever triple
    happened to be extracted. write_graph already keys edges on the full (subject, relation,
    object), so disagreeing triples already coexist as separate edges today; this op is what
    marks them as disagreeing, so a consumer (knowledge_graph_search_server, an agent) can see it
    instead of picking one at random.

    `timestamp_column` (optional): a column holding when each row's source was authored/updated,
    parsed with `pandas.to_datetime`. When set, the object with the latest timestamp in a
    conflicting group is marked 'current' and every other distinct object in that group is
    'superseded'. Without it (or when no row in the group has a parseable timestamp), the
    most-mentioned object is 'majority' and the rest are 'minority' (ties keep the first-seen
    object as the winner). A group with exactly one distinct object (after `min_support`
    filtering) is 'sole' -- today's implicit behavior, now labeled explicitly.

    `min_support` (default 1): a competing object needs at least this many mentions within its
    group to count toward whether the group conflicts at all. A group where every other object
    falls below this is still 'sole' -- raise this to ignore a single noisy extraction outvoted
    by everything else, without dropping it from the graph entirely (it's still written, with
    whatever status the group resolves to, just excluded from the support tally).

    `on_conflict`: 'annotate' (default) keeps every row and adds the three columns below.
    'drop_minority' instead keeps only the winning ('sole'/'current'/'majority') rows per group
    and drops the rest -- use this when write_graph should only ever store one answer per
    (subject, relation), at the cost of losing the disagreement itself from the graph.

    Added columns: `conflict_group_id` (stable sha256 of the normalized subject+relation, so
    write_graph's edge upsert sees the same id across runs), `conflict_status` ('sole' | 'current'
    | 'superseded' | 'majority' | 'minority'), `competing_objects` (list of the OTHER distinct
    objects in this row's group, each `{object, mention_count, status}` -- empty for 'sole').
    """
    required = ("subject", "relation", "object")
    for col in required:
        if col not in df.columns:
            raise ValueError(f"detect_conflicts op: column {col!r} not in upstream columns: {list(df.columns)}")

    timestamp_column = step.get("timestamp_column")
    min_support = int(step.get("min_support", 1))
    on_conflict = step.get("on_conflict", "annotate")
    if on_conflict not in ("annotate", "drop_minority"):
        raise ValueError(f"detect_conflicts op: on_conflict must be 'annotate' or 'drop_minority', got {on_conflict!r}")
    if timestamp_column is not None and timestamp_column not in df.columns:
        raise ValueError(f"detect_conflicts op: timestamp_column={timestamp_column!r} not in upstream columns: {list(df.columns)}")

    work = df.reset_index(drop=True).copy()
    if work.empty:
        work["conflict_group_id"] = pd.Series(dtype="object")
        work["conflict_status"] = pd.Series(dtype="object")
        work["competing_objects"] = pd.Series(dtype="object")
        work.attrs["stats"] = {"conflict_groups": 0, "conflicting_edges": 0, "dropped_minority_rows": 0}
        if "entities" in df.attrs:
            work.attrs["entities"] = df.attrs["entities"]
        return work

    # (normalized subject, normalized relation) -> {rows: [row index,...], object_counts: {object: n},
    # object_latest_ts: {object: Timestamp}}
    groups: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for i, row in work.iterrows():
        gk = (_normalize_entity_key(row["subject"]), _normalize_entity_key(row["relation"]))
        g = groups.setdefault(gk, {"rows": [], "object_counts": {}, "object_latest_ts": {}})
        g["rows"].append(i)
        obj = row["object"]
        g["object_counts"][obj] = g["object_counts"].get(obj, 0) + 1
        if timestamp_column is not None:
            ts = pd.to_datetime(row.get(timestamp_column), errors="coerce", utc=True)
            if pd.notna(ts):
                prev = g["object_latest_ts"].get(obj)
                if prev is None or ts > prev:
                    g["object_latest_ts"][obj] = ts

    statuses: List[Optional[str]] = [None] * len(work)
    competing: List[Any] = [None] * len(work)
    group_id_col: List[Optional[str]] = [None] * len(work)
    conflict_groups = 0
    conflicting_edges = 0

    for gk, g in groups.items():
        gid = _sha256(f"{gk[0]}\x1f{gk[1]}")[:16]
        object_counts = g["object_counts"]
        qualifying = {o: c for o, c in object_counts.items() if c >= min_support}

        if len(qualifying) <= 1:
            for i in g["rows"]:
                statuses[i], competing[i], group_id_col[i] = "sole", [], gid
            continue

        conflict_groups += 1
        latest_ts = g["object_latest_ts"]
        if timestamp_column is not None and latest_ts:
            winner = max(latest_ts, key=lambda o: latest_ts[o])
            winner_status, loser_status = "current", "superseded"
        else:
            winner = max(qualifying, key=lambda o: qualifying[o])
            winner_status, loser_status = "majority", "minority"

        for i in g["rows"]:
            obj = work.at[i, "object"]
            group_id_col[i] = gid
            if obj == winner:
                statuses[i] = winner_status
            else:
                statuses[i] = loser_status
                conflicting_edges += 1
            competing[i] = [
                {"object": o, "mention_count": c, "status": (winner_status if o == winner else loser_status)}
                for o, c in object_counts.items() if o != obj
            ]

    work["conflict_group_id"] = group_id_col
    work["conflict_status"] = statuses
    work["competing_objects"] = competing

    dropped = 0
    if on_conflict == "drop_minority":
        before = len(work)
        work = work[work["conflict_status"].isin(("sole", "current", "majority"))].reset_index(drop=True)
        dropped = before - len(work)

    work.attrs["stats"] = {
        "conflict_groups": conflict_groups, "conflicting_edges": conflicting_edges,
        "dropped_minority_rows": dropped,
    }
    if "entities" in df.attrs:
        work.attrs["entities"] = df.attrs["entities"]
    return work


# BEGIN postgres graph store helper (inlined per component; keep copies identical, see tests/test_postgres_graph_store_drift.py)
# provider='postgres': the knowledge graph lives in two plain Postgres tables, so it can sit in the
# same database as a pgvector knowledge base (or any managed Postgres -- Neon, Supabase, RDS, Cloud
# SQL) with no graph extension to install:
#   <table_prefix>_nodes (graph, name, type, attrs JSONB, position)  PRIMARY KEY (graph, name)
#   <table_prefix>_edges (id, graph, source, target, relation, attrs JSONB)
# `attrs` holds every other node/edge property exactly as the networkx store keeps it (aliases,
# mention_count, fields; confidence, chunk_ids, source_ids, content_hashes, evidences, timestamps,
# conflict_*), so the two stores are lossless copies of each other. `graph` is the graph_name, so
# several graphs can share one pair of tables. The graph is read into a networkx MultiDiGraph
# and every write is read-modify-write in ONE transaction under a transaction-scoped advisory lock
# keyed on the tables and graph name: concurrent writers (partitioned runs, a live capture server)
# wait for each other instead of losing each other's updates. Connection: `url_env_var` names the
# env var holding the Postgres URL (default DATABASE_URL), never the URL itself.

def _pg_graph_tables(table_prefix):
    import re
    prefix = table_prefix or "knowledge_graph"
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", prefix):
        raise ValueError(
            f"provider='postgres': table_prefix={prefix!r} must be a plain identifier or schema.identifier "
            "(letters, digits, underscore; not starting with a digit)."
        )
    parts = prefix.split(".")
    return tuple(parts[:-1] + [parts[-1] + "_nodes"]), tuple(parts[:-1] + [parts[-1] + "_edges"])


def _psycopg_url(url: str) -> str:
    """psycopg takes postgresql:// URLs; the same env var often holds SQLAlchemy's postgresql+psycopg:// form
    (the receipt store reads it through SQLAlchemy), so drop the +driver part."""
    import re as _re
    return _re.sub(r"^postgres(?:ql)?\+[A-Za-z0-9_]+://", "postgresql://", url.strip())


def _pg_graph_url(cfg):
    import os
    if cfg.get("connection"):
        return _psycopg_url(cfg["connection"].connection_string)
    var = cfg.get("url_env_var") or "DATABASE_URL"
    url = os.environ.get(var)
    if not url:
        raise ValueError(f"provider='postgres': env var {var!r} (the Postgres URL) is not set or is empty.")
    return _psycopg_url(url)


def _pg_graph_ensure_tables(conn, nodes_t, edges_t):
    from psycopg import sql
    conn.execute(sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} (graph text NOT NULL, name text NOT NULL, type text, "
        "attrs jsonb NOT NULL DEFAULT '{{}}'::jsonb, position integer, PRIMARY KEY (graph, name))"
    ).format(sql.Identifier(*nodes_t)))
    conn.execute(sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} (id bigserial PRIMARY KEY, graph text NOT NULL, source text NOT NULL, "
        "target text NOT NULL, relation text, attrs jsonb NOT NULL DEFAULT '{{}}'::jsonb)"
    ).format(sql.Identifier(*edges_t)))
    for col in ("source", "target"):
        conn.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (graph, {})").format(
            sql.Identifier(f"{edges_t[-1]}_{col}_idx"), sql.Identifier(*edges_t), sql.Identifier(col)))


def _pg_graph_read(conn, nodes_t, edges_t, graph_name):
    import networkx as nx
    from psycopg import sql
    g = nx.MultiDiGraph()
    for name, type_, attrs in conn.execute(
            sql.SQL("SELECT name, type, attrs FROM {} WHERE graph = %s ORDER BY position, name").format(sql.Identifier(*nodes_t)),
            (graph_name,)).fetchall():
        data = dict(attrs or {})
        data["type"] = type_
        g.add_node(name, **data)
    for source, target, relation, attrs in conn.execute(
            sql.SQL("SELECT source, target, relation, attrs FROM {} WHERE graph = %s ORDER BY id").format(sql.Identifier(*edges_t)),
            (graph_name,)).fetchall():
        data = dict(attrs or {})
        data["relation"] = relation
        g.add_edge(source, target, **data)
    return g


def _pg_graph_write(conn, nodes_t, edges_t, graph_name, g):
    from psycopg import sql
    from psycopg.types.json import Jsonb
    conn.execute(sql.SQL("DELETE FROM {} WHERE graph = %s").format(sql.Identifier(*edges_t)), (graph_name,))
    conn.execute(sql.SQL("DELETE FROM {} WHERE graph = %s").format(sql.Identifier(*nodes_t)), (graph_name,))
    with conn.cursor() as cur:
        # position keeps networkx's node order, so ties in degree/mention rankings come back the same.
        node_rows = [(graph_name, name, data.get("type"), Jsonb({k: v for k, v in data.items() if k != "type"}), i)
                     for i, (name, data) in enumerate(g.nodes(data=True))]
        if node_rows:
            cur.executemany(sql.SQL("INSERT INTO {} (graph, name, type, attrs, position) VALUES (%s, %s, %s, %s, %s)").format(
                sql.Identifier(*nodes_t)), node_rows)
        edge_rows = [(graph_name, u, v, data.get("relation"), Jsonb({k: val for k, val in data.items() if k != "relation"}))
                     for u, v, data in g.edges(data=True)]
        if edge_rows:
            cur.executemany(sql.SQL("INSERT INTO {} (graph, source, target, relation, attrs) VALUES (%s, %s, %s, %s, %s)").format(
                sql.Identifier(*edges_t)), edge_rows)


def _pg_graph_load(cfg, graph_name):
    """Read-only: the stored graph as a networkx MultiDiGraph (empty when the tables don't exist yet)."""
    import networkx as nx
    import psycopg
    nodes_t, edges_t = _pg_graph_tables(cfg.get("table_prefix"))
    with psycopg.connect(_pg_graph_url(cfg)) as conn:
        exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
                              (".".join(nodes_t), ".".join(edges_t))).fetchone()[0]
        if not exists:
            return nx.MultiDiGraph()
        return _pg_graph_read(conn, nodes_t, edges_t, graph_name)


import contextlib as _pg_contextlib  # noqa: E402


@_pg_contextlib.contextmanager
def _pg_graph_session(cfg, graph_name):
    """Read-modify-write: yields the stored graph (networkx MultiDiGraph); when the block exits
    cleanly the stored graph is replaced with it, in the same transaction that read it. An error
    inside the block rolls everything back and leaves the stored graph untouched."""
    import psycopg
    nodes_t, edges_t = _pg_graph_tables(cfg.get("table_prefix"))
    with psycopg.connect(_pg_graph_url(cfg)) as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                         (f"knowledge_graph:{'.'.join(nodes_t)}:{graph_name}",))
            _pg_graph_ensure_tables(conn, nodes_t, edges_t)
            g = _pg_graph_read(conn, nodes_t, edges_t, graph_name)
            yield g
            _pg_graph_write(conn, nodes_t, edges_t, graph_name, g)
# END postgres graph store helper


# ─── graph store I/O (networkx / postgres / neo4j / falkordb / memgraph / arcadedb / rdflib) ──

@contextlib.contextmanager
def _networkx_store_session(provider: str, cfg: dict, graph_name: str):
    """networkx and postgres share one in-memory merge path: yields a networkx MultiDiGraph and
    persists it on clean exit (the JSON file at `path`, or the two Postgres tables)."""
    if provider == "postgres":
        with _pg_graph_session(cfg, graph_name) as g:
            yield g
        return
    path = cfg.get("path") or f"./{graph_name}.json"
    g = _build_networkx_graph(path)
    yield g
    _save_networkx_graph(g, path)



def _edge_key(subject: str, relation: str, obj: str) -> str:
    return f"{subject}\x1f{relation}\x1f{obj}"


def _build_networkx_graph(path: str):
    """`path` is any fsspec URL ('s3://bucket/key.json', 'file:///...', or a plain local path --
    confirmed against the same `fsspec.core.url_to_fs(path)` convention checkpoint's own
    `_resolve_context_sha(kind='file')` uses), so the graph store can live on S3/GCS/etc on
    Dagster+ Hybrid, not only on local disk."""
    import fsspec
    import networkx as nx
    fs, p = fsspec.core.url_to_fs(path)
    if not fs.exists(p):
        return nx.MultiDiGraph()
    with fs.open(p, "r", encoding="utf-8") as f:
        data = json.load(f)
    return nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")


def _save_networkx_graph(g, path: str) -> None:
    import fsspec
    import networkx as nx
    data = nx.node_link_data(g, edges="edges")
    fs, p = fsspec.core.url_to_fs(path)
    parent = p.rsplit("/", 1)[0] if "/" in p else ""
    if parent:
        try:
            fs.makedirs(parent, exist_ok=True)
        except Exception:  # noqa: BLE001 -- some fsspec filesystems (memory://, s3) don't need/support this
            pass
    with fs.open(p, "w", encoding="utf-8") as f:
        json.dump(data, f)


# ─── rdflib (write-only, quick support: provider='rdflib') ─────────────────────────────────
# Real RDF output (Turtle) instead of a property graph. extract's native triples are already
# RDF-shaped (subject, relation, object); this provider mints real URIs for entities/relations
# and reifies each edge as its own rdf:Statement node so provenance (mention_count, confidence,
# evidence, conflict_status, competing_objects, fields) lives on the STATEMENT, not on the
# subject or object directly -- the same "claims are not the things they're about" principle
# behind this file's own conflict_status/competing_objects design, expressed with the real,
# standard RDF reification vocabulary (rdf:Statement/rdf:subject/rdf:predicate/rdf:object)
# instead of a bespoke one. No read/query support ships with this -- use rdflib or a SPARQL
# tool directly against the output file; knowledge_graph_search_server has no RDF/SPARQL
# provider today. sync_mode: 'upsert' (default) and 'replace_all' only -- 'replace_sources'
# and prune_missing_sources would need per-edge source-set tracking at read time (a SPARQL
# query per edge to inspect its reified source_ids), out of scope for this quick addition.

_RDFLIB_DEFAULT_NAMESPACE = "http://dagster-community-components/kg/"


def _rdflib_slug(name: str) -> str:
    """URL-safe slug for minting a URI from an entity/relation name. Percent-encodes everything
    outside [A-Za-z0-9_-] so two different names can never collide into the same slug by having
    their non-alphanumeric characters silently stripped -- collision is instead detected
    explicitly by the caller, which tracks slug -> original name and raises on a mismatch."""
    import urllib.parse
    return urllib.parse.quote(name, safe="")


def _build_rdflib_graph(path: str):
    import fsspec
    import rdflib
    g = rdflib.Graph()
    fs, p = fsspec.core.url_to_fs(path)
    if fs.exists(p):
        with fs.open(p, "r", encoding="utf-8") as f:
            g.parse(f, format="turtle")
    return g


def _save_rdflib_graph(g, path: str) -> None:
    import fsspec
    fs, p = fsspec.core.url_to_fs(path)
    parent = p.rsplit("/", 1)[0] if "/" in p else ""
    if parent:
        try:
            fs.makedirs(parent, exist_ok=True)
        except Exception:  # noqa: BLE001 -- some fsspec filesystems (memory://, s3) don't need/support this
            pass
    with fs.open(p, "w", encoding="utf-8") as f:
        f.write(g.serialize(format="turtle"))


def _do_write_graph_rdflib(g, nodes: Dict[str, Dict[str, Any]], edges: Dict[Tuple[str, str, str], Dict[str, Any]],
                            namespace: str, sync_mode: str) -> None:
    """Mutates `g` in place: mints entity/relation URIs (raising on a slug collision between two
    distinct names), writes rdfs:label for the original name, and reifies each edge as its own
    rdf:Statement carrying mention_count/confidence/evidence (first evidence only -- a JSON array
    of all evidences would need a non-literal RDF list for full fidelity, out of scope for this
    quick addition, see module docstring) and, when present, conflict_group_id/conflict_status/
    competing_objects (JSON-encoded as a plain string literal, same simplification already used
    for neo4j/falkordb's own competing_objects property) and fields (same, JSON-encoded)."""
    from rdflib import BNode, Graph, Literal, Namespace, RDF, RDFS, URIRef
    from rdflib.namespace import XSD

    if sync_mode == "replace_all":
        g.remove((None, None, None))

    NS = Namespace(namespace)
    ENTITY_TYPE = NS["Entity"]
    slug_to_name: Dict[str, str] = {}
    uri_by_name: Dict[str, URIRef] = {}

    def _entity_uri(name: str) -> "URIRef":
        if name in uri_by_name:
            return uri_by_name[name]
        slug = _rdflib_slug(name)
        existing = slug_to_name.get(slug)
        if existing is not None and existing != name:
            raise ValueError(
                f"write_graph op provider='rdflib': entity names {existing!r} and {name!r} both slug to "
                f"{slug!r} -- cannot mint distinct URIs for them. Rename one, or choose a disambiguating "
                f"rdf_namespace scheme upstream."
            )
        slug_to_name[slug] = name
        uri = URIRef(namespace + "entity/" + slug)
        uri_by_name[name] = uri
        if (uri, RDFS.label, Literal(name)) not in g:
            g.add((uri, RDFS.label, Literal(name)))
        g.add((uri, RDF.type, ENTITY_TYPE))
        return uri

    relation_slug_to_text: Dict[str, str] = {}

    def _relation_uri(relation: str) -> "URIRef":
        slug = _rdflib_slug(relation)
        existing = relation_slug_to_text.get(slug)
        if existing is not None and existing != relation:
            raise ValueError(
                f"write_graph op provider='rdflib': relation names {existing!r} and {relation!r} both slug to "
                f"{slug!r} -- cannot mint distinct predicate URIs for them."
            )
        relation_slug_to_text[slug] = relation
        uri = URIRef(namespace + "relation/" + slug)
        if (uri, RDFS.label, Literal(relation)) not in g:
            g.add((uri, RDFS.label, Literal(relation)))
        return uri

    # Nodes: type + aliases + fields as properties directly on the entity URI (not reified --
    # these describe the thing itself, unlike edge-level provenance, which describes a claim).
    for name, n in nodes.items():
        uri = _entity_uri(name)
        if n.get("type"):
            g.set((uri, NS["entityType"], Literal(n["type"])))
        for alias in sorted(n.get("aliases") or []):
            g.add((uri, NS["alias"], Literal(alias)))
        if n.get("fields"):
            g.set((uri, NS["fields"], Literal(json.dumps(n["fields"]), datatype=XSD.string)))
        g.set((uri, NS["mentionCount"], Literal(n["mention_count"], datatype=XSD.integer)))

    # Edges: the real (subject, relation, object) triple, plus a reified rd:Statement node
    # carrying this edge's own provenance. Re-running over unchanged content replaces the prior
    # statement node for the same (s, r, o) rather than duplicating it (upsert semantics).
    for (s, r, o), e in edges.items():
        s_uri, o_uri = _entity_uri(s), _entity_uri(o)
        r_uri = _relation_uri(r)
        g.set((s_uri, r_uri, o_uri))  # the real domain assertion

        stmt = BNode()
        # Remove any prior reification for this exact (s, r, o) before re-adding (upsert, not append).
        for prior_stmt in list(g.subjects(RDF.subject, s_uri)):
            if (prior_stmt, RDF.predicate, r_uri) in g and (prior_stmt, RDF.object, o_uri) in g:
                g.remove((prior_stmt, None, None))
        g.add((stmt, RDF.type, RDF.Statement))
        g.add((stmt, RDF.subject, s_uri))
        g.add((stmt, RDF.predicate, r_uri))
        g.add((stmt, RDF.object, o_uri))
        g.add((stmt, NS["mentionCount"], Literal(e["mention_count"], datatype=XSD.integer)))
        if e.get("confidence") is not None:
            g.add((stmt, NS["confidence"], Literal(float(e["confidence"]), datatype=XSD.double)))
        first_evidence = next((ev for ev in (e.get("evidences") or []) if ev), None)
        if first_evidence:
            g.add((stmt, NS["evidence"], Literal(first_evidence)))
        if e.get("conflict_group_id"):
            g.add((stmt, NS["conflictGroupId"], Literal(e["conflict_group_id"])))
        if e.get("conflict_status"):
            g.add((stmt, NS["conflictStatus"], Literal(e["conflict_status"])))
        if e.get("competing_objects"):
            g.add((stmt, NS["competingObjects"], Literal(json.dumps(e["competing_objects"]), datatype=XSD.string)))


def _graph_store_triples_for_chunks(provider: str, cfg: dict, chunk_hashes: Dict[str, str], id_column: str) -> List[Dict[str, Any]]:
    """Returns previously-written triple rows (same shape _do_extract produces) for every
    chunk_id in `chunk_hashes` whose stored content_hash still matches."""
    chunk_ids = set(chunk_hashes)
    if not chunk_ids:
        return []
    if provider in ("networkx", "postgres"):
        if provider == "postgres":
            g = _pg_graph_load(cfg, cfg.get("graph_name", "knowledge_graph"))
        else:
            g = _build_networkx_graph(cfg.get("path") or f"./{cfg.get('graph_name', 'knowledge_graph')}.json")
        rows = []
        for u, v, data in g.edges(data=True):
            for i, cid in enumerate(data.get("chunk_ids") or []):
                if cid in chunk_ids and (data.get("content_hashes") or [None])[i] == chunk_hashes[cid]:
                    rows.append({
                        id_column: (data.get("source_ids") or [None])[i], "chunk_id": cid,
                        "content_hash": chunk_hashes[cid], "subject": u, "object": v,
                        "subject_type": g.nodes[u].get("type"), "object_type": g.nodes[v].get("type"),
                        "relation": data.get("relation"), "confidence": data.get("confidence"),
                        "evidence": (data.get("evidences") or [None])[i],
                    })
        return rows
    if provider in ("neo4j", "falkordb", "memgraph", "arcadedb"):
        graph_name = cfg.get("graph_name", "knowledge_graph")
        query = (
            "MATCH (a)-[r]->(b) UNWIND range(0, size(r.chunk_ids) - 1) AS i "
            "WITH a, b, r, i WHERE r.chunk_ids[i] IN $chunk_ids AND r.graph = $graph_name "
            "RETURN a.name AS subject, a.type AS subject_type, b.name AS object, b.type AS object_type, "
            "r.relation AS relation, r.confidence AS confidence, r.chunk_ids[i] AS chunk_id, "
            "r.source_ids[i] AS source_id, r.content_hashes[i] AS content_hash, r.evidences[i] AS evidence"
        )
        params = {"chunk_ids": list(chunk_ids), "graph_name": graph_name}
        records = _run_graph_query(provider, cfg, query, params)
        return [
            {id_column: r["source_id"], "chunk_id": r["chunk_id"], "content_hash": r["content_hash"],
             "subject": r["subject"], "subject_type": r["subject_type"], "relation": r["relation"],
             "object": r["object"], "object_type": r["object_type"], "confidence": r["confidence"],
             "evidence": r["evidence"]}
            for r in records if r.get("content_hash") == chunk_hashes.get(r.get("chunk_id"))
        ]
    raise ValueError(
        f"extract op reuse_from: provider {provider!r} is not supported here. Valid: networkx, postgres, neo4j, falkordb, memgraph, arcadedb -- "
        "'rdflib' is a valid write_graph provider but reuse_from's incremental-extraction lookup isn't implemented "
        "for it (quick/write-only addition, see write_graph's own module docstring)."
    )


def _build_neo4j_driver(uri: str, username: Optional[str], password: Optional[str]):
    from neo4j import GraphDatabase
    auth = (username, password) if username else None
    return GraphDatabase.driver(uri, auth=auth)


def _build_falkordb_graph(host: str, port: int, username: Optional[str], password: Optional[str], graph_name: str):
    from falkordb import FalkorDB
    db = FalkorDB(host=host, port=port, username=username, password=password)
    return db.select_graph(graph_name)


def _run_graph_query(provider: str, cfg: dict, query: str, params: dict) -> List[Dict[str, Any]]:
    """'memgraph' and 'arcadedb' are NOT separate drivers -- both speak Bolt+plain-openCypher through
    this exact same `neo4j` package, confirmed live this session against real `memgraph/memgraph` and
    `arcadedata/arcadedb` Docker images (every Cypher shape this file emits -- MERGE/MATCH/OPTIONAL
    MATCH, inline relationship property filters, ON CREATE/ON MATCH SET, list- and JSON-string-valued
    properties -- round-tripped correctly against both, unmodified). The one real difference is
    `database`: Memgraph is single-database and REJECTS a named database argument (confirmed:
    `session(database="neo4j")` raises "Tried to retrieve an unknown database" against a real
    Memgraph instance) -- omit it for memgraph. ArcadeDB does not auto-provision a default database
    the way Neo4j does -- `database` must name one you already created (e.g. via its HTTP API,
    `POST /api/v1/server` with `{"command": "create database <name>"}`) before this can connect."""
    if provider in ("neo4j", "memgraph", "arcadedb"):
        connection = cfg.get("connection")
        if connection:
            driver = connection.get_driver()
            configured_db = cfg.get("database") or (None if provider == "memgraph" else connection.database)
        else:
            uri = cfg.get("uri")
            if not uri:
                raise ValueError(f"write_graph op provider={provider!r} requires `uri`, or a connection in graph_resource_key.")
            username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else None
            password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
            driver = _build_neo4j_driver(uri, username, password)
            configured_db = cfg.get("database")
        if provider == "memgraph":
            if configured_db:
                raise ValueError(f"write_graph op provider='memgraph' does not support a named `database` ({configured_db!r} given) -- Memgraph is single-database; omit `database`.")
            database = None
        elif provider == "arcadedb":
            if not configured_db:
                raise ValueError("write_graph op provider='arcadedb' requires `database` -- ArcadeDB does not auto-provision a default database; create one first and name it here.")
            database = configured_db
        else:
            database = configured_db or "neo4j"
        try:
            with driver.session(database=database) as session:
                result = session.run(query, params)
                return [dict(r) for r in result]
        finally:
            driver.close()
    if provider == "falkordb":
        if cfg.get("connection"):
            g = cfg["connection"].get_client().select_graph(cfg.get("graph_name", "knowledge_graph"))
        else:
            host = cfg.get("host", "localhost")
            port = int(cfg.get("port", 6379))
            username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else None
            password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
            g = _build_falkordb_graph(host, port, username, password, cfg.get("graph_name", "knowledge_graph"))
        result = g.query(query, params)
        columns = getattr(result, "header", None)
        if columns:
            col_names = [c[1] if isinstance(c, (list, tuple)) else c for c in columns]
            return [dict(zip(col_names, row)) for row in result.result_set]
        return [dict(zip(params.keys(), row)) for row in result.result_set]  # best-effort fallback
    raise ValueError(f"unsupported provider {provider!r}")


def _compute_graph_preview(provider: str, step: dict, graph_name: str, max_nodes: int, node_count: int, g=None) -> Dict[str, Any]:
    """Bounded {nodes, edges} preview for run-metadata display: the top `max_nodes` nodes by
    degree and the edges among them only -- a full graph dump would blow past Dagster+'s
    metadata-size limits for any real-sized graph. `truncated` is true whenever the graph has
    more nodes than fit in the preview."""
    max_nodes = max(0, int(max_nodes))
    if provider in ("networkx", "postgres"):
        degrees = dict(g.degree())
        top = sorted(degrees.items(), key=lambda kv: -kv[1])[:max_nodes]
        top_names = {name for name, _ in top}
        nodes = [
            {"id": name, "name": name, "type": g.nodes[name].get("type"), "mentions": g.nodes[name].get("mention_count")}
            for name, _ in top
        ]
        edges = [
            {"source": u, "target": v, "relation": data.get("relation"), "weight": data.get("mention_count", 1)}
            for u, v, data in g.edges(data=True) if u in top_names and v in top_names
        ]
        return {"nodes": nodes, "edges": edges, "truncated": node_count > len(nodes)}
    if provider in ("neo4j", "falkordb", "memgraph", "arcadedb"):
        node_rows = _run_graph_query(
            provider, step,
            "MATCH (n {graph: $graph_name}) OPTIONAL MATCH (n)-[r {graph: $graph_name}]-() "
            f"WITH n, count(r) AS degree RETURN n.name AS name, n.type AS type, "
            f"n.mention_count AS mentions, degree ORDER BY degree DESC LIMIT {max_nodes}",
            {"graph_name": graph_name},
        )
        top_names = [r["name"] for r in node_rows]
        nodes = [{"id": r["name"], "name": r["name"], "type": r.get("type"), "mentions": r.get("mentions")} for r in node_rows]
        edge_rows = []
        if top_names:
            edge_rows = _run_graph_query(
                provider, step,
                "MATCH (a {graph: $graph_name})-[r {graph: $graph_name}]->(b {graph: $graph_name}) "
                "WHERE a.name IN $names AND b.name IN $names "
                "RETURN a.name AS source, b.name AS target, r.relation AS relation, r.mention_count AS weight",
                {"graph_name": graph_name, "names": top_names},
            )
        edges = [{"source": r["source"], "target": r["target"], "relation": r.get("relation"), "weight": r.get("weight")} for r in edge_rows]
        return {"nodes": nodes, "edges": edges, "truncated": node_count > len(nodes)}
    if provider == "rdflib":
        from rdflib import Namespace, RDF, RDFS
        NS = Namespace(step.get("rdf_namespace", _RDFLIB_DEFAULT_NAMESPACE))
        label = {s: str(o) for s, o in g.subject_objects(RDFS.label)}
        own_mentions = {s: int(o) for s, o in g.subject_objects(NS["mentionCount"])}
        degree: Dict[Any, int] = {}
        real_edges = []  # (subject_uri, object_uri, relation_label)
        for stmt in g.subjects(RDF.type, RDF.Statement):
            s_uri, p_uri, o_uri = g.value(stmt, RDF.subject), g.value(stmt, RDF.predicate), g.value(stmt, RDF.object)
            if s_uri is None or p_uri is None or o_uri is None:
                continue
            degree[s_uri] = degree.get(s_uri, 0) + 1
            degree[o_uri] = degree.get(o_uri, 0) + 1
            real_edges.append((s_uri, o_uri, label.get(p_uri, str(p_uri))))
        top = sorted(degree.items(), key=lambda kv: -kv[1])[:max_nodes]
        top_uris = {uri for uri, _ in top}
        nodes = [
            {"id": label.get(uri, str(uri)), "name": label.get(uri, str(uri)), "type": None, "mentions": own_mentions.get(uri, deg)}
            for uri, deg in top
        ]
        edges = [
            {"source": label.get(s, str(s)), "target": label.get(o, str(o)), "relation": rel, "weight": 1}
            for s, o, rel in real_edges if s in top_uris and o in top_uris
        ]
        return {"nodes": nodes, "edges": edges, "truncated": node_count > len(nodes)}
    raise ValueError(f"unsupported provider {provider!r}")


def _do_write_graph(df: pd.DataFrame, step: dict, id_column: str, context, partitioned: bool) -> pd.DataFrame:
    """Knobs: provider (networkx|postgres|neo4j|falkordb|memgraph|arcadedb|rdflib), sync_mode (upsert default | replace_sources |
    replace_all -- refused when partitioned), prune_missing_sources, graph_name, plus provider
    connection fields (see the module docstring). Merges this run's triples into node/edge
    provenance: mention_count, aliases (nodes); chunk_ids/source_ids/content_hashes/evidences
    parallel arrays (edges).

    ``prune_missing_sources`` (default False) is a different cleanup than ``sync_mode='replace_sources'``:
    that mode only touches edges whose source IS present this run (replacing stale ones with fresh
    ones); it never deletes an edge whose source has disappeared from the upstream data entirely, since
    a vanished source never again shows up in ``source_ids_this_run`` to trigger it -- those edges
    orphan forever. ``prune_missing_sources`` instead treats this run's ``id_column`` values as the
    FULL current universe of valid sources (so it requires the upstream query/asset to be a complete
    snapshot, not an incremental batch) and deletes any edge whose ``source_ids`` are entirely outside
    that set, then any node left with no edges. An edge that mixes a still-valid source with a vanished
    one is left alone (conservative: only act when every one of its sources is confirmed gone)."""
    provider = step.get("provider", "networkx")
    sync_mode = step.get("sync_mode", "upsert")
    prune_missing_sources = bool(step.get("prune_missing_sources", False))
    if sync_mode not in ("upsert", "replace_sources", "replace_all"):
        raise ValueError(f"write_graph op: sync_mode must be upsert, replace_sources or replace_all, got {sync_mode!r}")
    if sync_mode == "replace_all" and partitioned:
        raise ValueError("write_graph op: sync_mode='replace_all' would delete other partitions' triples; use replace_sources or upsert.")
    if prune_missing_sources and partitioned:
        raise ValueError(
            "write_graph op: prune_missing_sources would delete other partitions' triples (this run's id_column "
            "values are only this partition's sources, not the full universe); use it only unpartitioned."
        )
    if step.get("provider", "networkx") == "rdflib":
        if sync_mode == "replace_sources":
            raise ValueError(
                "write_graph op provider='rdflib': sync_mode='replace_sources' is not supported -- it would need "
                "per-edge source-set tracking at read time (a query per reified statement), out of scope for this "
                "quick addition. Use 'upsert' or 'replace_all'."
            )
        if prune_missing_sources:
            raise ValueError("write_graph op provider='rdflib': prune_missing_sources is not supported, same reason as sync_mode='replace_sources'.")
    required = ("subject", "relation", "object")
    for col in required:
        if col not in df.columns:
            raise ValueError(f"write_graph op: column {col!r} not in upstream columns: {list(df.columns)}")
    graph_name = step.get("graph_name", "knowledge_graph")
    # resolve's own computed alias sets (name -> {"aliases": [...], ...}), when resolve was the
    # immediately-prior step -- seeds each node's aliases with every surface form resolve merged
    # into it, instead of just the final canonical name. A no-op (falls back to {name}, today's
    # behavior) when write_graph follows extract directly with no resolve step in between.
    resolved_entities = df.attrs.get("entities") or {}

    # Aggregate this run's rows into one record per unique (subject, relation, object).
    edges: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    nodes: Dict[str, Dict[str, Any]] = {}
    source_ids_this_run: set = set()
    has_conflict_cols = "conflict_status" in df.columns
    conflict_groups_seen: set = set()
    conflicting_edge_keys: set = set()
    timestamp_column = step.get("timestamp_column")
    if timestamp_column is not None and timestamp_column not in df.columns:
        raise ValueError(f"write_graph op: timestamp_column={timestamp_column!r} not in upstream columns: {list(df.columns)}")
    now_iso = datetime.now(timezone.utc).isoformat()
    for _, row in df.iterrows():
        s, r, o = row["subject"], row["relation"], row["object"]
        key = (s, r, o)
        e = edges.setdefault(key, {"confidence": None, "mention_count": 0, "chunk_ids": [], "source_ids": [], "content_hashes": [], "evidences": [],
                                    "timestamps": [], "conflict_group_id": None, "conflict_status": None, "competing_objects": None})
        e["mention_count"] += 1
        conf = row.get("confidence")
        if conf is not None and (e["confidence"] is None or conf > e["confidence"]):
            e["confidence"] = conf
        cid, sid, chash, ev = row.get("chunk_id"), row.get(id_column), row.get("content_hash"), row.get("evidence")
        if cid is not None:
            e["chunk_ids"].append(cid)
            e["source_ids"].append(sid)
            e["content_hashes"].append(chash)
            e["evidences"].append((str(ev)[:500] if ev is not None else None))
        # `timestamps` is a parallel array like the others above, but it is NEVER left empty: a
        # value is recorded for every mention, column-supplied ("valid_at" -- when the fact was
        # actually true/relevant) when timestamp_column is set, else this write's own wall-clock
        # time ("created_at" -- when it was recorded). This is what lets detect_conflicts and a
        # live capture later tell 'current'/'superseded' apart instead of only 'majority'/
        # 'minority' -- see the module docstring's "per-mention timestamps" note.
        if timestamp_column is not None:
            ts_val = row.get(timestamp_column)
            ts = pd.to_datetime(ts_val, errors="coerce", utc=True) if ts_val is not None else None
            e["timestamps"].append(ts.isoformat() if ts is not None and pd.notna(ts) else now_iso)
        else:
            e["timestamps"].append(now_iso)
        if sid is not None:
            source_ids_this_run.add(sid)
        if has_conflict_cols:
            cstatus, cgid, comp = row.get("conflict_status"), row.get("conflict_group_id"), row.get("competing_objects")
            if cstatus is not None:
                e["conflict_status"] = cstatus
                e["conflict_group_id"] = cgid
                if comp:
                    e["competing_objects"] = comp
                if cgid and cstatus != "sole":
                    conflict_groups_seen.add(cgid)
                if cstatus in ("minority", "superseded"):
                    conflicting_edge_keys.add(key)
        for name, etype, row_fields in (
            (s, row.get("subject_type"), row.get("subject_fields")),
            (o, row.get("object_type"), row.get("object_fields")),
        ):
            if name not in nodes:
                seed_aliases = set(resolved_entities.get(name, {}).get("aliases") or [name])
                seed_fields = dict(resolved_entities.get(name, {}).get("fields") or {})
                nodes[name] = {"type": None, "aliases": seed_aliases, "mention_count": 0, "fields": seed_fields}
            n = nodes[name]
            n["mention_count"] += 1
            if etype and not n["type"]:
                n["type"] = etype
            # Same no-resolve-step fallback as aliases above: when write_graph follows extract
            # directly (resolve never ran), subject_fields/object_fields on the row itself are
            # the only source of fields -- first-non-null-wins per key, same rule resolve uses.
            if isinstance(row_fields, dict):
                for fk, fv in row_fields.items():
                    if fv is not None and fk not in n["fields"]:
                        n["fields"][fk] = fv

    if provider in ("networkx", "postgres"):
        path = step.get("path") or f"./{graph_name}.json"
        with _networkx_store_session(provider, step, graph_name) as g:
            if sync_mode == "replace_all":
                g.clear()
            elif sync_mode == "replace_sources" and source_ids_this_run:
                for u, v, k, data in list(g.edges(keys=True, data=True)):
                    sids = set(data.get("source_ids") or [])
                    if sids and sids <= source_ids_this_run and (u, data.get("relation"), v) not in edges:
                        g.remove_edge(u, v, key=k)
                for n in [n for n in g.nodes if g.degree(n) == 0]:
                    g.remove_node(n)
            for name, n in nodes.items():
                if g.has_node(name):
                    existing = g.nodes[name]
                    existing["type"] = n["type"] or existing.get("type")
                    existing["aliases"] = sorted(set(existing.get("aliases") or []) | n["aliases"])
                    existing["mention_count"] = n["mention_count"]
                    # Never clobber an already-persisted field with a missing/None one from a run
                    # that didn't supply it -- this run's fields only ADD keys the graph doesn't
                    # already have, same first-non-null-wins spirit as resolve's own field merge.
                    existing_fields = dict(existing.get("fields") or {})
                    for fk, fv in n["fields"].items():
                        if fk not in existing_fields and fv is not None:
                            existing_fields[fk] = fv
                    existing["fields"] = existing_fields
                else:
                    g.add_node(name, type=n["type"], aliases=sorted(n["aliases"]), mention_count=n["mention_count"], fields=dict(n["fields"]))
            for (s, r, o), e in edges.items():
                removed = [k for u, v, k, d in g.edges(keys=True, data=True) if u == s and v == o and d.get("relation") == r]
                for k in removed:
                    g.remove_edge(s, o, key=k)
                g.add_edge(s, o, relation=r, confidence=e["confidence"], mention_count=e["mention_count"],
                           chunk_ids=e["chunk_ids"], source_ids=e["source_ids"], content_hashes=e["content_hashes"],
                           evidences=e["evidences"], timestamps=e["timestamps"], conflict_group_id=e["conflict_group_id"],
                           conflict_status=e["conflict_status"], competing_objects=e["competing_objects"])
            if prune_missing_sources and source_ids_this_run:
                for u, v, k, data in list(g.edges(keys=True, data=True)):
                    sids = set(data.get("source_ids") or [])
                    if sids and sids.isdisjoint(source_ids_this_run):
                        g.remove_edge(u, v, key=k)
                for n in [n for n in g.nodes if g.degree(n) == 0]:
                    g.remove_node(n)
        node_count, edge_count = g.number_of_nodes(), g.number_of_edges()
        degrees = dict(g.degree())
        top_entities = sorted(degrees.items(), key=lambda kv: -kv[1])[:20]
        store_location = (f"postgres:{'.'.join(_pg_graph_tables(step.get('table_prefix'))[0])[:-len('_nodes')]}:{graph_name}"
                          if provider == "postgres" else path)
        preview_g = g

    elif provider == "rdflib":
        from rdflib import RDF
        path = step.get("path") or f"./{graph_name}.ttl"
        namespace = step.get("rdf_namespace", _RDFLIB_DEFAULT_NAMESPACE)
        g = _build_rdflib_graph(path)
        _do_write_graph_rdflib(g, nodes, edges, namespace, sync_mode)
        _save_rdflib_graph(g, path)
        from rdflib import Namespace as _Ns
        entity_type = _Ns(namespace)["Entity"]
        node_count = len(set(g.subjects(RDF.type, entity_type)))
        edge_count = len(set(g.subjects(RDF.type, RDF.Statement)))
        top_entities = sorted(((name, n["mention_count"]) for name, n in nodes.items()), key=lambda kv: -kv[1])[:20]
        store_location = path
        preview_g = g

    elif provider in ("neo4j", "falkordb", "memgraph", "arcadedb"):
        if sync_mode == "replace_all":
            _run_graph_query(provider, step, "MATCH (n {graph: $graph_name}) DETACH DELETE n", {"graph_name": graph_name})
        for name, n in nodes.items():
            if n["fields"]:
                # Simplified vs. networkx's per-KEY merge above: here it's whole-blob, "first
                # written blob wins" (coalesce never overwrites an existing n.fields with this
                # run's) -- a documented simplification for this provider path, which (like the
                # rest of its graph I/O) isn't exercised against a live server in this repo's own
                # tests. Only used at all when this run actually has fields to write, so a run
                # with no entity_schema configured sends the EXACT same query as before.
                _run_graph_query(
                    provider, step,
                    "MERGE (n:Entity {name: $name, graph: $graph_name}) "
                    "ON CREATE SET n.type = $type, n.aliases = $aliases, n.mention_count = $mention_count, n.fields = $fields "
                    "ON MATCH SET n.type = coalesce($type, n.type), n.aliases = $aliases, n.mention_count = $mention_count, "
                    "n.fields = coalesce(n.fields, $fields)",
                    {"name": name, "graph_name": graph_name, "type": n["type"], "aliases": sorted(n["aliases"]),
                     "mention_count": n["mention_count"], "fields": json.dumps(n["fields"])},
                )
            else:
                _run_graph_query(
                    provider, step,
                    "MERGE (n:Entity {name: $name, graph: $graph_name}) "
                    "ON CREATE SET n.type = $type, n.aliases = $aliases, n.mention_count = $mention_count "
                    "ON MATCH SET n.type = coalesce($type, n.type), n.aliases = $aliases, n.mention_count = $mention_count",
                    {"name": name, "graph_name": graph_name, "type": n["type"], "aliases": sorted(n["aliases"]), "mention_count": n["mention_count"]},
                )
        new_edge_keys = []
        for (s, r, o), e in edges.items():
            ekey = _edge_key(s, r, o)
            new_edge_keys.append(ekey)
            _run_graph_query(
                provider, step,
                "MATCH (a:Entity {name: $s, graph: $graph_name}), (b:Entity {name: $o, graph: $graph_name}) "
                "MERGE (a)-[rel:RELATION {relation: $r, graph: $graph_name}]->(b) "
                "SET rel.edge_key = $ekey, rel.confidence = $confidence, rel.mention_count = $mention_count, "
                "rel.chunk_ids = $chunk_ids, rel.source_ids = $source_ids, rel.content_hashes = $content_hashes, "
                "rel.evidences = $evidences, rel.timestamps = $timestamps, rel.conflict_group_id = $conflict_group_id, "
                "rel.conflict_status = $conflict_status, rel.competing_objects = $competing_objects",
                {"s": s, "o": o, "r": r, "graph_name": graph_name, "ekey": ekey, "confidence": e["confidence"],
                 "mention_count": e["mention_count"], "chunk_ids": e["chunk_ids"], "source_ids": e["source_ids"],
                 "content_hashes": e["content_hashes"], "evidences": e["evidences"], "timestamps": e["timestamps"],
                 "conflict_group_id": e["conflict_group_id"], "conflict_status": e["conflict_status"],
                 # Neo4j/FalkorDB properties can't hold a list of maps -- JSON-encode as a string.
                 "competing_objects": (json.dumps(e["competing_objects"]) if e["competing_objects"] else None)},
            )
        if sync_mode == "replace_sources" and source_ids_this_run:
            _run_graph_query(
                provider, step,
                "MATCH (a)-[r {graph: $graph_name}]->(b) WHERE any(sid IN r.source_ids WHERE sid IN $source_ids) "
                "AND NOT r.edge_key IN $new_edge_keys DELETE r",
                {"graph_name": graph_name, "source_ids": list(source_ids_this_run), "new_edge_keys": new_edge_keys},
            )
            _run_graph_query(
                provider, step,
                "MATCH (n {graph: $graph_name}) WHERE NOT (n)--() DETACH DELETE n",
                {"graph_name": graph_name},
            )
        if prune_missing_sources and source_ids_this_run:
            _run_graph_query(
                provider, step,
                "MATCH (a)-[r {graph: $graph_name}]->(b) WHERE size(r.source_ids) > 0 "
                "AND NOT any(sid IN r.source_ids WHERE sid IN $source_ids) DELETE r",
                {"graph_name": graph_name, "source_ids": list(source_ids_this_run)},
            )
            _run_graph_query(
                provider, step,
                "MATCH (n {graph: $graph_name}) WHERE NOT (n)--() DETACH DELETE n",
                {"graph_name": graph_name},
            )
        counts = _run_graph_query(
            provider, step,
            "MATCH (n {graph: $graph_name}) WITH count(n) AS nodes "
            "OPTIONAL MATCH ()-[r {graph: $graph_name}]->() RETURN nodes, count(r) AS edges",
            {"graph_name": graph_name},
        )
        node_count = counts[0]["nodes"] if counts else len(nodes)
        edge_count = counts[0]["edges"] if counts else len(edges)
        top_entities = sorted(nodes.items(), key=lambda kv: -kv[1]["mention_count"])[:20]
        top_entities = [(name, n["mention_count"]) for name, n in top_entities]
        store_location = f"{provider}:{graph_name}"
        preview_g = None
    else:
        raise ValueError(f"write_graph op: unsupported provider {provider!r}. Valid: networkx, postgres, neo4j, falkordb, memgraph, arcadedb, rdflib.")

    preview_max_nodes = int(step.get("preview_max_nodes", 60))
    graph_preview = _compute_graph_preview(provider, step, graph_name, preview_max_nodes, node_count, g=preview_g)

    entities_this_run = set(nodes)
    chunk_ids_this_run = {cid for e in edges.values() for cid in e["chunk_ids"]}

    out = df.copy()
    out.attrs["stats"] = {
        "node_count": node_count, "edge_count": edge_count, "top_entities": top_entities,
        "store_location": store_location, "sync_mode": sync_mode, "provider": provider,
        "prune_missing_sources": prune_missing_sources,
        "chunk_count": len(chunk_ids_this_run), "entities_linked_to_chunks": len(entities_this_run),
        "graph_preview": {"nodes": graph_preview["nodes"], "edges": graph_preview["edges"]},
        "preview_truncated": graph_preview["truncated"],
        "conflict_groups_count": len(conflict_groups_seen), "conflicting_edges_count": len(conflicting_edge_keys),
        "entities_with_fields_count": sum(1 for n in nodes.values() if n["fields"]),
    }
    return out


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END scaffold partitions-def builder


def _coverage_check_result(coverage: Dict[str, Any], cfg: Dict[str, Any]):
    """`graph_coverage` check verdict from the numbers the build recorded (see coverage_check)."""
    failures: List[str] = []
    y = coverage.get("chunk_yield")
    if cfg.get("min_chunk_yield") is not None:
        if y is None:
            failures.append("no chunks were extracted, so chunk yield is unknown")
        elif y < float(cfg["min_chunk_yield"]):
            failures.append(f"only {y:.0%} of chunks produced a relation (minimum {float(cfg['min_chunk_yield']):.0%})")
    for key, label in (("min_nodes", "node_count"), ("min_edges", "edge_count")):
        if cfg.get(key) is not None:
            got = coverage.get(label)
            if got is None or got < int(cfg[key]):
                failures.append(f"{label} {got} < {key} {int(cfg[key])}")
    md: Dict[str, Any] = {k: v for k, v in coverage.items() if isinstance(v, (int, float))}
    if "chunk_yield" in md:
        md["chunk_yield"] = round(md["chunk_yield"], 4)
    if failures:
        md["reason"] = "; ".join(failures)
    return AssetCheckResult(
        check_name="graph_coverage", passed=not failures, metadata=md,
        severity=AssetCheckSeverity.WARN if cfg.get("severity") == "warn" else AssetCheckSeverity.ERROR,
    )


# BEGIN model login (inlined per component; keep copies identical, see tests/test_model_connections.py)
def _model_login(context, resource_key, api_key_env_var=None, api_base_env_var=None, sdk=False, required=False) -> dict:
    """How to sign in to the model: its api_key and api_base, as far as they are known.

    They come from the connection chosen in resource_key, or else from the environment variables. sdk=True names them the
    way the clients of OpenAI and Anthropic do (base_url); without it they are what LiteLLM takes."""
    import os

    if resource_key:
        connection = getattr(context.resources, resource_key)
        login = connection.login() if hasattr(connection, "login") else {
            "api_key": connection.api_key, "api_base": getattr(connection, "base_url", None)}
    else:
        login = {"api_key": os.environ.get(api_key_env_var or ""), "api_base": os.environ.get(api_base_env_var or "")}
        if required and not login["api_key"]:
            raise ValueError(f"Environment variable {api_key_env_var!r} is not set. Set it, or choose a connection.")
    if sdk:
        login = {"api_key": login.get("api_key"), "base_url": login.get("api_base")}
    return {name: value for name, value in login.items() if value}
# END model login


# BEGIN store connection (inlined per component; keep copies identical, see tests/test_store_connections.py)
_STORE_TYPES = {
    "chromadb": "ChromaResource", "pinecone": "PineconeResource", "qdrant": "QdrantResource", "weaviate": "WeaviateResource",
    "pgvector": "PostgresResource", "postgres": "PostgresResource", "falkordb": "FalkorDBResource",
    "neo4j": "Neo4jResource", "memgraph": "Neo4jResource", "arcadedb": "Neo4jResource",
}


def _store(context, resource_key, provider):
    """The connection chosen in resource_key, checked against the store that the settings name."""
    if not resource_key:
        return None
    connection = getattr(context.resources, resource_key)
    names = {c.__name__ for c in type(connection).__mro__}
    wanted = _STORE_TYPES.get(provider)
    if wanted is None:
        raise ValueError(f"{provider!r} doesn't use a connection. Remove {resource_key!r}, or change the provider.")
    if wanted not in names and names & set(_STORE_TYPES.values()):
        raise ValueError(f"{provider!r} needs a {wanted} connection, but {resource_key!r} is a {type(connection).__name__}.")
    return connection


def _store_client(connection):
    """The client of a Chroma, Qdrant or Pinecone connection."""
    client = connection.get_client()
    return client.__enter__() if hasattr(client, "__enter__") and hasattr(client, "gen") else client
# END store connection


def _graph_store(cfg: dict, context, resource_key: Optional[str]) -> dict:
    """cfg with the graph connection in it. The kind of connection says which graph store it is when cfg doesn't."""
    if not resource_key:
        return cfg
    names = {c.__name__ for c in type(getattr(context.resources, resource_key)).__mro__}
    provider = cfg.get("provider") or next((p for p in ("neo4j", "falkordb", "postgres") if _STORE_TYPES[p] in names), "neo4j")
    return {**cfg, "provider": provider, "connection": _store(context, resource_key, provider)}


def _connect_step(step: dict, context, graph: Optional[str], llm: Optional[str], embedding: Optional[str]) -> dict:
    """The step's settings, with the connections it uses in them. A copy: the settings themselves are used for fingerprints."""
    step = dict(step)
    if step["op"] in ("extract", "resolve") and llm:
        step["login"] = _model_login(context, llm)
    if step["op"] == "resolve" and embedding:
        step["embed_login"] = _model_login(context, embedding)
    if step["op"] == "write_graph":
        step = _graph_store(step, context, graph)
    if step["op"] == "extract" and step.get("reuse_from"):
        step["reuse_from"] = _graph_store(step["reuse_from"], context, graph)
    checkpoint = step.get("checkpoint")
    if step["op"] == "extract" and checkpoint and checkpoint.get("resource_key"):
        step["checkpoint"] = {**checkpoint, "connection": _store(context, checkpoint["resource_key"], checkpoint.get("provider", "postgres"))}
    return step


class KnowledgeGraphBuilderComponent(Component, Model, Resolvable):
    """Chunk text, extract (subject, relation, object) triples, resolve entity aliases, and
    write a provenance-carrying knowledge graph -- one YAML, a `steps:` list."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame of raw text rows. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull raw text rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )
    id_column: Union[str, int] = Field(description="Column uniquely identifying each source row -- threaded through to every triple as provenance.")
    text_column: Union[str, int] = Field(description="Column containing the raw text to chunk.")
    metadata_columns: Optional[List[str]] = Field(default=None, description="Additional source columns carried forward onto every chunk row.")
    max_source_rows: Optional[int] = Field(
        default=None,
        description="Safety cap on source rows processed per materialize. Pair with partitioning to bound each run to a slice of a large corpus.",
    )
    quarantine_source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Point this at the SAME chromadb collection or pgvector table a context_engineering_pipeline "
            "receipts: quarantine policy writes feedback_quarantined=true into (chunk ids "
            "must match -- see this file's module docstring on byte-identical chunk ids), "
            "and any chunk already quarantined on the vector side is dropped before graph "
            "extraction -- this is the ONLY source of truth consulted here (no separate "
            "threshold is recomputed from raw receipts; this component has no other receipts "
            "connection). Fields: provider ('chromadb' (default) or 'pgvector'), "
            "collection_name (required; the table for pgvector, 'schema.table' works), "
            "resource_key (a Chroma or Postgres connection set up once in this project, instead of the next two), "
            "connection_string (chromadb path), api_key_env_var (pgvector: env var holding "
            "the Postgres URL, default DATABASE_URL). Leave unset to skip the check entirely (the default)."
        ),
    )
    graph_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the graph database connection to write to, set up once in this project: Neo4j (also for Memgraph and ArcadeDB), FalkorDB or Postgres. It is used instead of the address and login in the write_graph step, which then needs no provider.")
    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Used to extract relations and to judge which names mean the same. Its key and address are used instead of api_key_env_var.")
    embedding_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Used to compare names, when the resolve step has an embed_provider that needs a login. Its key and address are used instead of embed_api_key_env_var.")
    steps: List[Dict[str, Any]] = Field(
        description=(
            "Ordered list of {id, op, ...op-specific fields} dicts. Each step's `source:` names a prior "
            "step's id to read from; defaults to the immediately preceding step. The first step must be "
            "op='chunk'. Valid ops: 'chunk', 'extract' (method: llm|spacy; entity_schema: Optional[Dict] -- "
            "method='llm' only -- declared {TypeName: {fields: {field: {type, required?, values?}}}}, "
            "enforced on every extracted entity whose type matches a declared key (field types: string/"
            "number/boolean/enum); on_invalid_field: 'drop_field' (default)|'drop_entity'|'fail'; "
            "closed_vocabulary: bool, requires entity_schema, drops any triple whose type isn't declared; "
            "lens: Optional[str], requires lenses: {lens_name: [entity_schema type keys]} also set -- "
            "narrows this step to just that lens's type subset, always as closed_vocabulary over it), "
            "'resolve' (embedding_similarity_"
            "threshold: Optional[float] cosine cutoff for near-duplicate name merging; review_margin: "
            "Optional[float], requires embedding_similarity_threshold -- logs every candidate pair whose "
            "cosine score falls within [threshold - review_margin, threshold + review_margin] to "
            "review_output_path, regardless of merge outcome, for human belongs/doesn't/can't-tell "
            "labeling and later calibration via the embedding_merge_calibration_check component; "
            "review_output_path: str, required when review_margin is set -- JSONL file path, appended to), "
            "'detect_conflicts' (optional, between resolve and write_graph -- flags any (subject, relation) "
            "group that asserts more than one distinct object: timestamp_column: Optional[str] marks the "
            "newest object 'current' and the rest 'superseded', else the most-mentioned object is 'majority' "
            "and the rest 'minority'; min_support: int, default 1, mentions a competing object needs to count; "
            "on_conflict: 'annotate' (default, keeps every row, adds conflict_group_id/conflict_status/"
            "competing_objects columns) or 'drop_minority' (keeps only the winning row per group)), "
            "'write_graph' (provider: networkx|postgres|neo4j|falkordb|memgraph|arcadedb|rdflib, "
            "sync_mode: upsert|replace_sources|replace_all "
            "('rdflib' only supports upsert/replace_all), "
            "prune_missing_sources: bool -- unlike replace_sources, also deletes edges whose sources "
            "have vanished from this run entirely; refused when partitioned; provider='networkx's `path` "
            "is any fsspec URL, e.g. 's3://bucket/key.json', not only a local path; provider='postgres' "
            "stores the graph in two plain tables, <table_prefix>_nodes/_edges (`table_prefix` default "
            "'knowledge_graph', may be schema-qualified; created on first write), in any Postgres -- e.g. "
            "the same database as a pgvector knowledge base, no graph extension needed; `url_env_var` "
            "names the env var holding the Postgres URL (default DATABASE_URL); same merge rules and "
            "sync modes as networkx; memgraph/arcadedb use the neo4j driver and connection fields; provider='rdflib' "
            "writes real RDF/Turtle instead of a property graph, write-only, no read/query support -- "
            "see the module docstring's Op coverage section; `rdf_namespace`: str, base URI namespace "
            "entities/relations are minted under; `timestamp_column`: Optional[str], same column a "
            "prior detect_conflicts step may already use -- read per-mention and persisted onto every "
            "edge's `timestamps` array (its own 'valid_at'); when unset, every mention still gets a "
            "timestamp, this write's own wall-clock time ('created_at'). This is what lets a later "
            "detect_conflicts run, or a live knowledge_graph_capture_server call, tell 'current' from "
            "'superseded' instead of only 'majority'/'minority' -- see the module docstring). "
            "execution_mode='sql' instead requires exactly [extract, write_graph(provider=sql_tables)] "
            "-- see `execution_mode`."
        )
    )
    execution_mode: str = Field(
        default="python",
        description=(
            "'python' (default): extract/resolve run in-process (litellm or spaCy), write_graph stores "
            "into networkx/postgres/neo4j/falkordb/memgraph/arcadedb/rdflib. 'sql': extract runs as a warehouse-native LLM completion "
            "(SNOWFLAKE.CORTEX.COMPLETE / ai_query / ML.GENERATE_TEXT) over a `source:` SQL query that "
            "must already be chunk-shaped (id_column, chunk_id, content_hash, text_column -- e.g. "
            "context_engineering_pipeline's own per_step_ops chunk table); write_graph's only supported "
            "provider is 'sql_tables' (two warehouse tables, <output_table>_nodes/_edges). No 'chunk' or "
            "'resolve' op in SQL mode (chunking is assumed done upstream; alias-merging isn't available)."
        ),
    )
    sql_dialect: Optional[str] = Field(
        default=None,
        description="Required when execution_mode='sql'. Same 3 dialects as context_engineering_pipeline's own execution_mode='sql': 'snowflake_cortex', 'bigquery', 'databricks'.",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['ai', 'knowledge-graph'] if unset.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")

    output_mode: Literal["dataframe", "metadata_only"] = Field(
        default="dataframe",
        description=(
            "'dataframe' (default): the asset's value is the final step's triples DataFrame, saved by the "
            "IO manager. 'metadata_only': record node/edge counts and samples as metadata and save no "
            "value -- use it when the graph lives in a store (write_graph) and nothing downstream loads "
            "this asset's value. It avoids a large IO-manager write at the end of a long run."
        ),
    )

    coverage_check: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Adds a `graph_coverage` asset check that fails when the graph comes out thin -- e.g. the model "
            "returned no relations for most chunks. Keys (all optional): min_chunk_yield (share of chunks "
            "that produced at least one relation, 0-1), min_nodes, min_edges, severity ('error' default | "
            "'warn'), blocking (default false). The yield is reported as metadata whether or not this is set."
        ),
    )

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'/'weekly'/'monthly'/'hourly'/'cron'/'static'/'multi'/'dynamic'/None.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition_type='cron' keys.")
    partition_end_offset: int = Field(default=0, description="0 (default) excludes the current, in-progress time window; 1 includes it.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for time-based partitions (defaults to UTC).")
    partition_start: Optional[str] = Field(default=None, description="Partition start date (ISO). Required for time-based types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static/multi partitioning.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition.")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec. Overrides the flat partition fields.")
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None, description="Backfill execution strategy for a partitioned asset.")
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="For backfill_policy='multi_run' only.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "deps", "metadata_columns"), csv=("partition_values",), tags=("asset_tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Knowledge Graph Builder", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        steps_cfg = list(self.steps or [])
        if not steps_cfg:
            raise ValueError("knowledge_graph_builder requires at least one step in `steps:`.")
        execution_mode = self.execution_mode
        if execution_mode not in ("python", "sql"):
            raise ValueError(f"knowledge_graph_builder: execution_mode must be 'python' or 'sql', got {execution_mode!r}.")

        if execution_mode == "sql":
            if self.sql_dialect not in _SQL_DIALECTS:
                raise ValueError(
                    "knowledge_graph_builder: execution_mode='sql' requires sql_dialect to be one of: "
                    "'snowflake_cortex', 'bigquery', 'databricks'."
                )
            valid_sql_shape = (
                len(steps_cfg) == 2 and steps_cfg[0].get("op") == "extract" and steps_cfg[1].get("op") == "write_graph"
            ) or (
                len(steps_cfg) == 3 and steps_cfg[0].get("op") == "extract" and steps_cfg[1].get("op") == "detect_conflicts"
                and steps_cfg[2].get("op") == "write_graph"
            )
            if not valid_sql_shape:
                raise ValueError(
                    "knowledge_graph_builder: execution_mode='sql' requires either two steps "
                    "[{op: extract, ...}, {op: write_graph, provider: sql_tables, ...}] or three steps "
                    "[{op: extract, ...}, {op: detect_conflicts, ...}, {op: write_graph, provider: sql_tables, "
                    "...}] -- no 'chunk' op (chunking is assumed already done upstream, see the module "
                    "docstring's shared chunk-id contract) and no 'resolve' op (alias-merging isn't "
                    "available in SQL mode)."
                )
            if any("id" not in s for s in steps_cfg):
                raise ValueError("every step needs {id, op}; got: " + str(steps_cfg))
            if steps_cfg[0].get("method", "llm") != "llm":
                raise ValueError(
                    "knowledge_graph_builder: execution_mode='sql' only supports extract method='llm' (a "
                    "warehouse-native model) -- spaCy is a local python library, not available server-side."
                )
            if steps_cfg[-1].get("provider", "sql_tables") != "sql_tables":
                raise ValueError(
                    f"knowledge_graph_builder: execution_mode='sql' requires the write_graph step's "
                    f"provider to be 'sql_tables', got {steps_cfg[-1].get('provider')!r}."
                )
            if self.upstream_asset_key:
                raise ValueError("knowledge_graph_builder: execution_mode='sql' does not read from `upstream_asset_key` -- set `source` instead (there's no DataFrame to hand to a SQL engine).")
            if not self.source or self.source.get("kind") != "warehouse_query":
                raise ValueError(
                    "knowledge_graph_builder: execution_mode='sql' requires `source: {kind: warehouse_query, "
                    "resource_key: ..., sql: ...}` pointing at a chunk-shaped table (id_column, chunk_id, "
                    "content_hash, text_column)."
                )
            first_op = "extract"
        else:
            first_op = steps_cfg[0].get("op")
            if first_op not in ("chunk", "extract"):
                raise ValueError(
                    "knowledge_graph_builder: the first step must be op='chunk', or op='extract' when "
                    "`upstream_asset_key` already points at a pre-chunked asset (e.g. context_engineering_pipeline's "
                    "own chunk step with per_step_ops=True) -- see the module docstring's shared chunk-id contract."
                )
            valid_ops = {"chunk", "extract", "resolve", "detect_conflicts", "write_graph"}
            for s in steps_cfg:
                if "id" not in s or "op" not in s:
                    raise ValueError(f"every step needs {{id, op}}; got: {s}")
                if s["op"] not in valid_ops:
                    raise ValueError(f"step {s['id']!r} op={s['op']!r} unsupported. Valid: {sorted(valid_ops)}")
            if bool(self.upstream_asset_key) == bool(self.source):
                raise ValueError("knowledge_graph_builder: set exactly one of `upstream_asset_key` or `source`.")

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        if execution_mode == "sql" and self.source.get("sql"):
            _validate_partition_placeholders(self.source["sql"], partitions_def)
        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        id_column = self.id_column
        text_column = self.text_column
        metadata_columns = self.metadata_columns or []
        max_source_rows = self.max_source_rows
        quarantine_source = self.quarantine_source
        graph_resource_key, llm_resource_key = self.graph_resource_key, self.llm_resource_key
        embedding_resource_key = self.embedding_resource_key
        _connections = {graph_resource_key, llm_resource_key, embedding_resource_key}
        for _cfg in [self.source, quarantine_source, *(s.get("checkpoint") for s in steps_cfg)]:
            _connections.add((_cfg or {}).get("resource_key"))
        if execution_mode == "sql" and (graph_resource_key or llm_resource_key or embedding_resource_key):
            raise ValueError("execution_mode='sql' runs inside the warehouse of `source`: graph_resource_key, llm_resource_key and embedding_resource_key don't apply.")
        source_cfg = self.source
        upstream_asset_key = self.upstream_asset_key
        partitioned = partitions_def is not None
        pre_chunked = first_op == "extract"
        sql_dialect = self.sql_dialect
        output_mode = self.output_mode
        coverage_cfg = dict(self.coverage_check) if self.coverage_check is not None else None
        if coverage_cfg is not None:
            unknown = set(coverage_cfg) - {"min_chunk_yield", "min_nodes", "min_edges", "severity", "blocking"}
            if unknown:
                raise ValueError(f"coverage_check: unknown key(s) {sorted(unknown)}")
            if coverage_cfg.get("severity", "error") not in ("error", "warn"):
                raise ValueError("coverage_check.severity must be 'error' or 'warn'")
            if execution_mode == "sql":
                raise ValueError("coverage_check is python execution_mode only (sql mode reports no per-chunk stats).")
        _asset_key = AssetKey.from_user_string(asset_name)
        check_specs = (
            [AssetCheckSpec(name="graph_coverage", asset=_asset_key, blocking=bool(coverage_cfg.get("blocking", False)),
                            description="Fails when too few chunks produced relations, or the graph has too few nodes/edges.")]
            if coverage_cfg is not None else None
        )

        tags = dict(self.asset_tags or {})
        for k in (self.kinds or ["ai", "knowledge-graph"]):
            tags[f"dagster/kind/{k}"] = ""
        tags.setdefault("dagster-community/knowledge-graph", "true")

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Knowledge graph pipeline: {' → '.join(s['id'] for s in steps_cfg)}",
            group_name=self.group_name,
            tags=tags,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            retry_policy=retry_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            ins=({"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))} if upstream_asset_key else None),
            required_resource_keys={k for k in _connections if k},
            check_specs=check_specs,
        )
        def _asset(context: AssetExecutionContext, **kwargs):
            coverage: Dict[str, Any] = {}
            yield _build(context, coverage, **kwargs)
            if coverage_cfg is not None:
                yield _coverage_check_result(coverage, coverage_cfg)

        def _build(context: AssetExecutionContext, coverage: Dict[str, Any], **kwargs):
            if execution_mode == "sql":
                return _run_knowledge_graph_sql_mode(context, steps_cfg, source_cfg, sql_dialect, id_column, text_column, partitioned)
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream_df = _ingest_warehouse_query(source_cfg, context)
            else:
                upstream_df = upstream
                if hasattr(upstream_df, "value") and hasattr(upstream_df, "metadata"):
                    upstream_df = upstream_df.value
                if isinstance(upstream_df, dict):
                    _frames = [v for v in upstream_df.values() if isinstance(v, pd.DataFrame)]
                    upstream_df = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
                    # A partitioned upstream (e.g. weekly crawl snapshots) repeats the same chunk once per
                    # partition: keep the newest copy of each chunk_id so every chunk is extracted once.
                    if "chunk_id" in upstream_df.columns and upstream_df["chunk_id"].duplicated().any():
                        _before = len(upstream_df)
                        upstream_df = upstream_df.drop_duplicates(subset=["chunk_id"], keep="last").reset_index(drop=True)
                        context.log.info(f"Dropped {_before - len(upstream_df)} duplicate chunk_ids across {len(_frames)} upstream partitions")
            if id_column not in upstream_df.columns:
                raise ValueError(f"id_column={id_column!r} not in upstream: {list(upstream_df.columns)}")
            if pre_chunked:
                if "chunk_id" not in upstream_df.columns:
                    raise ValueError(
                        "knowledge_graph_builder: the first step is op='extract' (pre-chunked upstream), but "
                        f"upstream has no 'chunk_id' column (columns: {list(upstream_df.columns)}). Point "
                        "upstream_asset_key at a chunk-shaped asset (e.g. a chunk op's own output, or "
                        "context_engineering_pipeline's <asset_name>_<chunk step id> per-step asset)."
                    )
            elif text_column not in upstream_df.columns:
                raise ValueError(f"text_column={text_column!r} not in upstream: {list(upstream_df.columns)}")
            source_rows_available = len(upstream_df)
            if max_source_rows is not None and source_rows_available > max_source_rows:
                context.log.warning(f"max_source_rows={max_source_rows} < {source_rows_available} available -- truncating this run.")
                upstream_df = upstream_df.head(max_source_rows)
            upstream_df = _drop_quarantined_chunks(upstream_df, quarantine_source, context)

            state: Dict[str, pd.DataFrame] = {}
            prev_id: Optional[str] = None
            extraction_settings: Dict[str, Any] = {}
            for step in steps_cfg:
                step = _connect_step(step, context, graph_resource_key, llm_resource_key, embedding_resource_key)
                step_id, op = step["id"], step["op"]
                source_id = step.get("source", prev_id)
                df_in = upstream_df if source_id is None else state[source_id]
                if op == "chunk":
                    df_out = _do_chunk(df_in, step, id_column, text_column, metadata_columns, context)
                    df_out = _drop_quarantined_chunks(df_out, quarantine_source, context)
                elif op == "extract":
                    df_out = _do_extract(df_in, step, id_column, context)
                    _xs = df_out.attrs.get("stats") or {}
                    coverage["chunks_total"] = coverage.get("chunks_total", 0) + int(_xs.get("chunks_total", 0))
                    coverage["chunks_with_triples"] = coverage.get("chunks_with_triples", 0) + int(_xs.get("chunks_with_triples", 0))
                    filter_counts = df_out.attrs.get("filter_counts") or {}
                    extraction_settings = {
                        "method": step.get("method", "llm"), "model": step.get("model"),
                        "entity_types": step.get("entity_types"), "relation_types": step.get("relation_types"),
                        "entity_filter": step.get("entity_filter", "basic"),
                        "lemmatize_entities": step.get("lemmatize_entities", True),
                        "entities_filtered": filter_counts.get("entities_filtered", 0),
                        "triples_filtered": filter_counts.get("triples_filtered", 0),
                        "relations_filtered": filter_counts.get("relations_filtered", 0),
                        "schema_violations": filter_counts.get("schema_violations", 0),
                    }
                elif op == "resolve":
                    df_out = _do_resolve(df_in, step, context)
                elif op == "detect_conflicts":
                    df_out = _do_detect_conflicts(df_in, step, context)
                else:  # write_graph
                    df_out = _do_write_graph(df_in, step, id_column, context, partitioned)
                state[step_id] = df_out
                prev_id = step_id

            final_df = state[prev_id]
            final_stats = final_df.attrs.get("stats") or {}
            metadata: Dict[str, Any] = {
                "dagster/row_count": MetadataValue.int(len(final_df)),
                "source_rows": MetadataValue.int(len(upstream_df)),
                "n_steps": MetadataValue.int(len(steps_cfg)),
                "step_chain": MetadataValue.text(" → ".join(s["id"] for s in steps_cfg)),
                "extraction_settings": MetadataValue.json(extraction_settings),
            }
            if coverage.get("chunks_total"):
                coverage["chunk_yield"] = coverage["chunks_with_triples"] / coverage["chunks_total"]
                metadata["chunk_yield"] = MetadataValue.float(round(coverage["chunk_yield"], 4))
                metadata["chunks_with_relations"] = MetadataValue.int(coverage["chunks_with_triples"])
                metadata["chunks_total"] = MetadataValue.int(coverage["chunks_total"])
            if "node_count" in final_stats:
                coverage["node_count"], coverage["edge_count"] = final_stats["node_count"], final_stats["edge_count"]
                metadata["node_count"] = MetadataValue.int(final_stats["node_count"])
                metadata["edge_count"] = MetadataValue.int(final_stats["edge_count"])
                metadata["chunk_count"] = MetadataValue.int(final_stats.get("chunk_count", 0))
                metadata["entities_linked_to_chunks"] = MetadataValue.int(final_stats.get("entities_linked_to_chunks", 0))
                metadata["top_entities"] = MetadataValue.json(final_stats.get("top_entities"))
                metadata["graph_location"] = MetadataValue.text(str(final_stats.get("store_location")))
                metadata["sync_mode"] = MetadataValue.text(str(final_stats.get("sync_mode")))
                metadata["prune_missing_sources"] = MetadataValue.bool(bool(final_stats.get("prune_missing_sources")))
                metadata["graph_preview"] = MetadataValue.json(final_stats.get("graph_preview"))
                metadata["preview_truncated"] = MetadataValue.bool(bool(final_stats.get("preview_truncated")))
                metadata["conflict_groups_count"] = MetadataValue.int(final_stats.get("conflict_groups_count", 0))
                metadata["conflicting_edges_count"] = MetadataValue.int(final_stats.get("conflicting_edges_count", 0))
                metadata["entities_with_fields_count"] = MetadataValue.int(final_stats.get("entities_with_fields_count", 0))
            sample_cols = [c for c in ("subject", "relation", "object", "confidence") if c in final_df.columns]
            if sample_cols:
                metadata["sample_triples"] = MetadataValue.json(final_df[sample_cols].head(10).to_dict("records"))
            if output_mode == "metadata_only":
                return MaterializeResult(metadata=metadata)
            return Output(value=final_df, metadata=metadata)

        return Definitions(assets=[_asset])
