"""Committed test for the s3vectors demo_mode warning (item 13 of a reported feedback doc): on
Dagster+ Hybrid, provider='s3vectors' silently defaulting demo_mode=true means a search queries a
local JSON-file fake instead of a real AWS account, with no error -- a working-looking knowledge
base that's actually empty/stale. This component now logs one warning (de-duped per
bucket/collection, not per query) the first time that combination runs. demo_mode itself still
defaults to true (a deliberate, repo-wide convention shared with vector_store_writer/query and
knowledge_search_server -- not changed here); only the missing visibility is fixed."""
import logging

import pytest

from .conftest import load_component_module

RESOURCE_CLS = "HybridKnowledgeSearchResource"


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture(autouse=True)
def _reset_warned_set(mod):
    mod._S3VECTORS_DEMO_MODE_WARNED.clear()
    yield
    mod._S3VECTORS_DEMO_MODE_WARNED.clear()


def test_demo_mode_true_logs_a_warning(mod, caplog):
    cls = getattr(mod, RESOURCE_CLS)
    resource = cls(vector_store={
        "provider": "s3vectors", "collection_name": "kb", "vector_bucket_name": "my-bucket",
        "demo_mode": True,
    })
    with caplog.at_level(logging.WARNING):
        resource._vector_search("anything", top_k=1)
    assert any("demo_mode" in r.getMessage() and "my-bucket" in r.getMessage() for r in caplog.records)


def test_warning_fires_only_once_per_bucket_and_collection(mod, caplog):
    cls = getattr(mod, RESOURCE_CLS)
    resource = cls(vector_store={
        "provider": "s3vectors", "collection_name": "kb", "vector_bucket_name": "my-bucket",
        "demo_mode": True,
    })
    with caplog.at_level(logging.WARNING):
        resource._vector_search("q1", top_k=1)
        resource._vector_search("q2", top_k=1)
        resource._vector_search("q3", top_k=1)
    warnings = [r for r in caplog.records if "demo_mode" in r.getMessage()]
    assert len(warnings) == 1


def test_demo_mode_false_does_not_warn(mod, caplog):
    cls = getattr(mod, RESOURCE_CLS)
    resource = cls(vector_store={
        "provider": "s3vectors", "collection_name": "kb", "vector_bucket_name": "my-bucket",
        "demo_mode": False, "aws_region": "us-east-1",
    })

    def _fake_build_client(region_name):
        class _Stub:
            def query_vectors(self, **kw):
                return {"vectors": []}
        return _Stub()

    mod._build_s3vectors_client = _fake_build_client
    with caplog.at_level(logging.WARNING):
        resource._vector_search("anything", top_k=1)
    assert not any("demo_mode" in r.getMessage() for r in caplog.records)


def test_non_s3vectors_provider_never_warns(mod, tmp_path, caplog):
    import chromadb
    from sentence_transformers import SentenceTransformer

    chroma_path = str(tmp_path / "chroma")
    model = SentenceTransformer("all-MiniLM-L6-v2")
    emb = model.encode(["hello"], normalize_embeddings=True, show_progress_bar=False).tolist()
    client = chromadb.PersistentClient(path=chroma_path)
    collection = client.get_or_create_collection(name="support_kb")
    collection.upsert(ids=["c1"], embeddings=emb, documents=["hello"], metadatas=[{"chunk_id": "c1"}])

    cls = getattr(mod, RESOURCE_CLS)
    resource = cls(vector_store={"provider": "chromadb", "connection_string": chroma_path, "collection_name": "support_kb"})
    with caplog.at_level(logging.WARNING):
        resource._vector_search("hello", top_k=1)
    assert not any("demo_mode" in r.getMessage() for r in caplog.records)
