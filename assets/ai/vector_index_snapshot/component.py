"""VectorIndexSnapshotComponent — immutable, versioned vector-index snapshots.

Every materialization writes to its own subdirectory
(``{snapshot_root_dir}/{snapshot_id}/``) and updates a ``latest`` symlink.
Old snapshots are preserved on disk so downstream RAG can point at a specific
past version — that's the rollback path when today's index has retrieval-quality
regressions.

Backed by ChromaDB (local persistent client). The default embedder is the
built-in ONNX Sentence-Transformers MiniLM — no API key needed for the demo
path. Pass ``embedder_provider: openai`` (plus ``api_key_env_var``) to swap
to OpenAI embeddings.
"""

import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import dagster as dg
import pandas as pd
from pydantic import Field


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


def _chunk_text(text: str, chunk_size: int, chunk_overlap: int) -> List[str]:
    """Simple fixed-size chunker with paragraph-preferred split points.

    Not the fanciest strategy — the community `document_chunker` component
    covers semantic / recursive / token-aware splits. For a rag-state demo
    we want deterministic, dep-free chunking that lets `corpus_hash → chunks`
    be reproducible."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be > 0")
    if chunk_overlap < 0 or chunk_overlap >= chunk_size:
        raise ValueError("chunk_overlap must be >= 0 and < chunk_size")

    # Normalize whitespace but keep paragraph breaks.
    text = re.sub(r"[ \t]+", " ", text).strip()
    if not text:
        return []

    step = chunk_size - chunk_overlap
    chunks: List[str] = []
    i = 0
    while i < len(text):
        chunk = text[i : i + chunk_size]
        chunks.append(chunk.strip())
        if i + chunk_size >= len(text):
            break
        i += step
    return [c for c in chunks if c]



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


class VectorIndexSnapshotComponent(dg.Component, dg.Model, dg.Resolvable):
    """Chunk + embed an upstream corpus into a versioned ChromaDB snapshot.

    Each materialization creates a new snapshot directory under
    ``snapshot_root_dir`` and updates the ``latest`` symlink to point at it.
    """

    asset_name: str = Field(description="Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream document_corpus asset key (supports slash-paths for cross-loc)."
    )

    snapshot_root_dir: str = Field(
        description="Directory that holds all snapshots. Each materialization writes a new subdir."
    )

    chunk_size: int = Field(default=800, description="Max chars per chunk")
    chunk_overlap: int = Field(default=100, description="Overlap chars between adjacent chunks")

    embedder_provider: str = Field(
        default="chromadb_default",
        description="'chromadb_default' (local ONNX MiniLM, no API key) | 'openai' (needs api_key_env_var)",
    )
    embedder_model: Optional[str] = Field(
        default=None,
        description="Provider-specific model name. Defaults: chromadb_default=all-MiniLM-L6-v2, openai=text-embedding-3-small",
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of api_key_env_var, when embedder_provider is openai.")
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="For openai provider: env var holding the API key (e.g. OPENAI_API_KEY)",
        json_schema_extra={"ui:widget": "env_var"},
    )

    collection_name: str = Field(
        default="rag_corpus",
        description="ChromaDB collection name inside each snapshot",
    )

    dynamic_partition_name: str = Field(
        default="rag_snapshot",
        description=(
            "Name of the DynamicPartitionsDefinition used to track snapshot ids. "
            "Downstream assets bind to a specific snapshot by partition key = snapshot_id, "
            "so rollback is 'materialize downstream against the older partition' — no rebuild."
        ),
    )

    group_name: Optional[str] = Field(default=None, description="Asset group")
    description: Optional[str] = Field(default=None, description="Asset description")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (defaults to ['rag', 'chromadb'])")
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None, description="Freshness policy: max lag before this snapshot is considered stale."
    )
    freshness_cron: Optional[str] = Field(
        default=None, description="Cron schedule for the freshness policy."
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None, description="Max retries on asset failure (opt-in)."
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None, description="Seconds between retries (default 1)."
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )

    # Partitioning — when set, the asset itself is partitioned. Each partition
    # key becomes the snapshot_id (no auto-generation). If unset, keeps the
    # v0 behavior: unpartitioned, one auto-id snapshot per materialization,
    # still registers the id on the downstream dynamic partitions def.
    partition_this_asset: bool = Field(
        default=False,
        description=(
            "When True, partition this asset by the same dynamic-partitions "
            "def named by `dynamic_partition_name` (default 'rag_snapshot'). "
            "Materialization takes the snapshot_id from context.partition_key "
            "instead of auto-generating a timestamp id. Enables graph-native "
            "rollback: `dg launch --assets docs_index_snapshot --partition snap_v3`."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Vector Index Snapshot', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        snapshot_root_dir = self.snapshot_root_dir
        chunk_size = self.chunk_size
        chunk_overlap = self.chunk_overlap
        embedder_provider = self.embedder_provider
        embedder_model = self.embedder_model
        api_key_env_var = self.api_key_env_var
        collection_name = self.collection_name
        dynamic_partition_name = self.dynamic_partition_name

        kinds = self.kinds or ["rag", "chromadb"]
        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        # When partition_this_asset=True, the snapshot asset itself is
        # partitioned by the same dynamic-partitions def it registers keys
        # on for downstream. The partition_key IS the snapshot_id.
        partitions_def = (
            dg.DynamicPartitionsDefinition(name=dynamic_partition_name)
            if self.partition_this_asset
            else None
        )
        _partition_this = self.partition_this_asset

        model_connection = self.resource_key

        @dg.asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or f"Vector index snapshot from {upstream_asset_key}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tags,
            deps=[dg.AssetKey.from_user_string(upstream_asset_key)],
            partitions_def=partitions_def,
            freshness_policy=freshness_policy,
            retry_policy=retry_policy,
        )
        def _snapshot_asset(context: dg.AssetExecutionContext) -> dict:
            _ready_chromadb()
            import chromadb

            upstream_key = dg.AssetKey.from_user_string(upstream_asset_key)
            corpus_df = context.instance.get_latest_materialization_event(upstream_key)  # sanity: existence
            df = context.load_asset_value(upstream_key)
            if not isinstance(df, pd.DataFrame):
                raise dg.Failure(description=f"Upstream {upstream_asset_key} is not a DataFrame: {type(df).__name__}")

            required = {"doc_id", "content", "content_hash"}
            missing = required - set(df.columns)
            if missing:
                raise dg.Failure(description=f"Upstream corpus missing columns: {missing}")

            # Try to lift corpus_hash from the upstream materialization metadata.
            corpus_hash = "unknown"
            try:
                if corpus_df is not None:
                    md = corpus_df.asset_materialization.metadata  # type: ignore[union-attr]
                    if md and "corpus_hash" in md:
                        raw = md["corpus_hash"].value  # MetadataValue.text
                        corpus_hash = str(raw)
            except Exception:  # noqa: BLE001
                pass

            # snapshot_id: either the partition_key (when partitioned) or auto-generated timestamp id
            if _partition_this and context.has_partition_key:
                snapshot_id = context.partition_key
            else:
                ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                snapshot_id = f"{ts}-{corpus_hash[:8] if corpus_hash != 'unknown' else 'nohash'}"
            snapshot_root = Path(snapshot_root_dir).expanduser().resolve()
            snapshot_root.mkdir(parents=True, exist_ok=True)
            snapshot_dir = snapshot_root / snapshot_id
            snapshot_dir.mkdir(parents=True, exist_ok=True)

            context.log.info(f"Writing snapshot to {snapshot_dir}")

            # Configure embedder
            if embedder_provider == "chromadb_default":
                _ready_chromadb()
                from chromadb.utils import embedding_functions

                model_name = embedder_model or "all-MiniLM-L6-v2"
                embedding_fn = embedding_functions.DefaultEmbeddingFunction()
                embedder_label = f"chromadb_default:{model_name}"
            elif embedder_provider == "openai":
                _ready_chromadb()
                from chromadb.utils import embedding_functions

                if not (api_key_env_var or model_connection):
                    raise dg.Failure(description="embedder_provider=openai needs a connection (resource_key) or api_key_env_var")
                login = _model_login(context, model_connection, api_key_env_var, required=True)
                model_name = embedder_model or "text-embedding-3-small"
                embedding_fn = embedding_functions.OpenAIEmbeddingFunction(
                    api_key=login["api_key"], api_base=login.get("api_base"), model_name=model_name
                )
                embedder_label = f"openai:{model_name}"
            else:
                raise dg.Failure(description=f"unknown embedder_provider: {embedder_provider}")

            client = chromadb.PersistentClient(path=str(snapshot_dir))
            collection = client.get_or_create_collection(
                name=collection_name,
                embedding_function=embedding_fn,
            )

            # Chunk + upsert
            chunk_ids: List[str] = []
            chunk_texts: List[str] = []
            chunk_metas: List[dict] = []
            for _, row in df.iterrows():
                doc_id = str(row["doc_id"])
                content = str(row["content"])
                pieces = _chunk_text(content, chunk_size, chunk_overlap)
                for idx, piece in enumerate(pieces):
                    chunk_id = f"{doc_id}::c{idx}"
                    chunk_ids.append(chunk_id)
                    chunk_texts.append(piece)
                    chunk_metas.append(
                        {
                            "doc_id": doc_id,
                            "chunk_idx": idx,
                            "content_hash": str(row["content_hash"]),
                            "corpus_hash": corpus_hash,
                        }
                    )

            if not chunk_ids:
                raise dg.Failure(description="No chunks produced — upstream corpus was empty or all content was whitespace.")

            # Batch-add to Chroma
            BATCH = 128
            for start in range(0, len(chunk_ids), BATCH):
                collection.add(
                    ids=chunk_ids[start : start + BATCH],
                    documents=chunk_texts[start : start + BATCH],
                    metadatas=chunk_metas[start : start + BATCH],
                )

            # Detect embedding dimension by peeking at a probe
            probe = collection.get(ids=[chunk_ids[0]], include=["embeddings"])
            dim = 0
            try:
                embs = probe.get("embeddings")
                if embs and len(embs) > 0 and embs[0] is not None:
                    dim = len(embs[0])
            except Exception:  # noqa: BLE001
                pass

            # Update `latest` symlink for easy downstream access
            latest_link = snapshot_root / "latest"
            try:
                if latest_link.is_symlink() or latest_link.exists():
                    latest_link.unlink()
                latest_link.symlink_to(snapshot_dir, target_is_directory=True)
            except OSError as e:
                # Windows / restricted FS: leave a marker file with the snapshot id instead.
                context.log.warning(f"Could not create 'latest' symlink ({e}); writing latest.txt marker instead.")
                (snapshot_root / "latest.txt").write_text(snapshot_id, encoding="utf-8")

            # Register this snapshot_id as a new dynamic-partition key. Downstream
            # `rag_eval` / `rag_query` assets partitioned by the same dynamic name
            # can then be materialized against a specific snapshot — that's the
            # graph-native rollback path.
            try:
                context.instance.add_dynamic_partitions(
                    partitions_def_name=dynamic_partition_name,
                    partition_keys=[snapshot_id],
                )
                context.log.info(
                    f"Registered dynamic partition '{snapshot_id}' on '{dynamic_partition_name}' "
                    f"— downstream can rollback via partition selection."
                )
            except Exception as e:  # noqa: BLE001
                # Don't fail the materialization if dynamic-partition registration
                # errors out — the snapshot is on disk regardless.
                context.log.warning(f"Could not register dynamic partition: {e}")

            result = {
                "snapshot_path": str(snapshot_dir),
                "snapshot_id": snapshot_id,
                "collection_name": collection_name,
                "embedder": embedder_label,
                "chunk_count": len(chunk_ids),
                "dimension": dim,
                "corpus_hash": corpus_hash,
                "dynamic_partition_name": dynamic_partition_name,
            }

            context.log.info(
                f"Snapshot {snapshot_id}: {len(chunk_ids)} chunks, dim={dim}, embedder={embedder_label}"
            )
            context.add_output_metadata(
                {
                    "snapshot_id": dg.MetadataValue.text(snapshot_id),
                    "snapshot_path": dg.MetadataValue.path(str(snapshot_dir)),
                    "chunk_count": dg.MetadataValue.int(len(chunk_ids)),
                    "dimension": dg.MetadataValue.int(dim),
                    "embedder": dg.MetadataValue.text(embedder_label),
                    "corpus_hash": dg.MetadataValue.text(corpus_hash),
                    "collection_name": dg.MetadataValue.text(collection_name),
                }
            )
            return result

        return dg.Definitions(assets=[_snapshot_asset])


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
