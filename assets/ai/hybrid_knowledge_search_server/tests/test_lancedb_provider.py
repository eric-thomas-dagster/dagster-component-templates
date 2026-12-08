"""Committed test for HybridKnowledgeSearchServerComponent's new provider='lancedb' support
(item 13 of a reported feedback doc). Real (embedded, local) lancedb table + real
sentence-transformers embeddings -- no mocking, same testability tier this component's own
chromadb+networkx test already uses. Only the vector side is exercised here (no graph), since
lancedb support is purely a `_query_vector_store` provider branch -- the graph/hybrid-merge
logic is provider-agnostic and already covered by the chromadb test."""
import pandas as pd
import pytest

from .conftest import load_component_module

RESOURCE_CLS = "HybridKnowledgeSearchResource"

CHUNK_C1 = "Alice works at Acme Corp."
CHUNK_C2 = "Bob founded Beta Inc."

lancedb = pytest.importorskip("lancedb")


@pytest.fixture()
def mod():
    return load_component_module()


def _build_lancedb(path: str, table_name: str, ids=("c1", "c2"), texts=(CHUNK_C1, CHUNK_C2)):
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer("all-MiniLM-L6-v2")
    embeddings = model.encode(list(texts), normalize_embeddings=True, show_progress_bar=False).tolist()
    db = lancedb.connect(path)
    df = pd.DataFrame({"chunk_id": list(ids), "vector": embeddings, "chunk_text": list(texts)})
    db.create_table(table_name, df, mode="overwrite")


def test_lancedb_vector_search_finds_the_right_chunk_with_real_embeddings(mod, tmp_path):
    lance_path = str(tmp_path / "lance")
    _build_lancedb(lance_path, "support_kb")
    cls = getattr(mod, RESOURCE_CLS)
    resource = cls(vector_store={"provider": "lancedb", "connection_string": lance_path, "collection_name": "support_kb"})

    hits, eligible = resource._vector_search("Who works at Acme?", top_k=1)
    # eligible_count is the raw pre-quarantine-filter hit count; _vector_search over-fetches
    # (top_k * _QUARANTINE_OVERSAMPLE) so quarantine filtering can't silently shrink below top_k
    # (see _QUARANTINE_OVERSAMPLE's own comment) -- with only 2 rows in this table, both come back.
    assert eligible == 2
    assert len(hits) == 1
    assert hits[0]["chunk_id"] == "c1"
    assert hits[0]["text"] == CHUNK_C1


def test_lancedb_storage_options_threaded_through_vector_cfg(mod):
    cls = getattr(mod, RESOURCE_CLS)
    resource = cls(vector_store={
        "provider": "lancedb", "collection_name": "kb",
        "lancedb_storage_options": {"aws_access_key_id": "AKIA...", "region": "us-east-1"},
    })
    assert resource._vector_cfg()["lancedb_storage_options"] == {"aws_access_key_id": "AKIA...", "region": "us-east-1"}


def test_unsupported_provider_error_message_lists_lancedb(mod):
    with pytest.raises(ValueError, match="lancedb"):
        mod._query_vector_store(
            [0.1, 0.2], provider="not_a_real_provider", connection_string=None,
            collection_name="kb", top_k=5, api_key_env_var=None,
        )
