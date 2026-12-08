"""Committed test for KnowledgeSearchResource's new provider='lancedb' support (item 9 of the
Hooli feedback doc against 0.10.211: only the hybrid server supported lancedb; this plain server
had no provider branch for it at all). Real (embedded, local) lancedb table + real
sentence-transformers embeddings -- same testability tier the chromadb test already uses, and the
same fixture shape as hybrid_knowledge_search_server's own test_lancedb_provider.py."""
import pandas as pd
import pytest

lancedb = pytest.importorskip("lancedb")

CHUNK_C1 = "Alice works at Acme Corp."
CHUNK_C2 = "Bob founded Beta Inc."


def _build_lancedb(path: str, table_name: str, ids=("c1", "c2"), texts=(CHUNK_C1, CHUNK_C2), extra_cols=None):
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer("all-MiniLM-L6-v2")
    embeddings = model.encode(list(texts), normalize_embeddings=True, show_progress_bar=False).tolist()
    data = {"chunk_id": list(ids), "vector": embeddings, "chunk_text": list(texts)}
    data.update(extra_cols or {})
    db = lancedb.connect(path)
    df = pd.DataFrame(data)
    db.create_table(table_name, df, mode="overwrite")


def test_lancedb_vector_search_finds_the_right_chunk_with_real_embeddings(mod, tmp_path):
    lance_path = str(tmp_path / "lance")
    _build_lancedb(lance_path, "support_kb")
    resource = mod.KnowledgeSearchResource(provider="lancedb", connection_string=lance_path, collection_name="support_kb")

    result = resource.search("Who works at Acme?", top_k=1)
    assert result["chunks"][0]["chunk_id"] == "c1"
    assert result["chunks"][0]["text"] == CHUNK_C1


def test_lancedb_storage_options_passed_through(mod, monkeypatch):
    captured = {}

    def fake_query(embedding, **kw):
        captured.update(kw)
        return []

    monkeypatch.setattr(mod, "_query_vector_store", fake_query)
    resource = mod.KnowledgeSearchResource(
        provider="lancedb", collection_name="kb", lancedb_storage_options={"aws_access_key_id": "AKIA...", "region": "us-east-1"},
    )
    resource.search("q", top_k=1)
    assert captured["lancedb_storage_options"] == {"aws_access_key_id": "AKIA...", "region": "us-east-1"}


def test_unsupported_provider_error_message_lists_lancedb(mod):
    with pytest.raises(ValueError, match="lancedb"):
        mod._query_vector_store(
            [0.1, 0.2], provider="not_a_real_provider", connection_string=None,
            collection_name="kb", top_k=5, api_key_env_var=None,
        )
