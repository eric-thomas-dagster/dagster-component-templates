"""A knowledge base, a search of it and a graph from it agree with each other, through one saved connection. Chroma and Qdrant are
run for real (in a folder); Pinecone and the models are replaced."""
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_store_connections import _connection, _env, _Index, _run

DOCS = pd.DataFrame({"doc_id": ["a", "b"], "content": ["Apples grow on trees.", "Bears live in caves."], "title": ["A", "B"]})


@pytest.fixture
def models(monkeypatch):
    """An embedding that tells apples from bears, and a model that finds one relation in each passage."""
    import numpy as np

    class SentenceTransformer:
        def __init__(self, *_, **__):
            pass

        def encode(self, texts, **_):
            one = lambda t: np.array([1.0, 0.0] if "apple" in t.lower() else [0.0, 1.0])
            return one(texts) if isinstance(texts, str) else np.array([one(t) for t in texts])

    monkeypatch.setitem(sys.modules, "sentence_transformers", SimpleNamespace(SentenceTransformer=SentenceTransformer))
    asked = []

    def completion(messages, **_):
        asked.append(messages[-1]["content"])
        thing, place = ("Apples", "Trees") if "Apples grow" in asked[-1] else ("Bears", "Caves")
        said = json.dumps([{"subject": thing, "subject_type": "thing", "relation": "found_in", "object": place, "object_type": "place"}])
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=said))], usage=None)

    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(completion=completion))
    return asked


def _knowledge_base(provider, shared):
    return _run("context_engineering_pipeline", {
        "asset_name": "docs_kb", "upstream_asset_key": "docs", "id_column": "doc_id", "text_column": "content", "metadata_columns": ["title"],
        "vector_store_resource_key": "shared",
        "steps": [{"id": "chunks", "op": "chunk"}, {"id": "embedded", "op": "embed", "provider": "sentence_transformers"},
                  {"id": "indexed", "op": "write_vector_store", "provider": provider, "collection_name": "docs-kb"}],
    }, DOCS, shared=shared).output_for_node("docs_kb")


def _passages(provider, shared):
    answered = _run("rag_pipeline", {
        "asset_name": "ask", "upstream_asset_key": "questions", "query_column": "query", "vector_store_resource_key": "shared",
        "retrievers": {"kb": {"kind": provider, "collection_name": "docs-kb", "embedding": {"provider": "sentence_transformers"}}},
        "steps": [{"id": "found", "op": "retrieve", "retriever": "kb", "top_k": 1}],
    }, pd.DataFrame({"query": ["what about apples?"]}), shared=shared).output_for_node("ask")
    return answered.to_string()


@pytest.mark.parametrize("provider, kind, path", [("qdrant", "qdrant", "q"), ("chromadb", "chroma", "c")])
def test_a_knowledge_base_in_an_empty_store_can_be_searched(tmp_path, models, provider, kind, path):
    pytest.importorskip("qdrant_client"); pytest.importorskip("dagster_qdrant"); pytest.importorskip("chromadb"); pytest.importorskip("dagster_chroma")
    shared = _connection(kind, local_path=str(tmp_path / path))
    _knowledge_base(provider, shared)
    _knowledge_base(provider, shared)  # a rebuild finds the collection there
    assert "Apples grow on trees." in _passages(provider, shared)


def test_a_knowledge_base_in_a_new_pinecone_index_can_be_searched(monkeypatch, models):
    made, index = {}, _Index()
    client = SimpleNamespace(has_index=lambda name: name in made, create_index=lambda name, **kw: made.update({name: kw}), Index=lambda name: made[name] and index)
    monkeypatch.setitem(sys.modules, "pinecone", SimpleNamespace(Pinecone=lambda api_key: client, ServerlessSpec=lambda **kw: kw))
    shared = _connection("pinecone", api_key_env_var=_env(monkeypatch, "SHARED_PINECONE", "k"))
    _knowledge_base("pinecone", shared)
    assert made == {"docs-kb": {"dimension": 2, "metric": "cosine", "spec": {"cloud": "aws", "region": "us-east-1"}}}
    assert "Apples grow on trees." in _passages("pinecone", shared)


def test_a_graph_reads_the_passages_of_a_knowledge_base(tmp_path, models):
    pytest.importorskip("networkx"); pytest.importorskip("chromadb"); pytest.importorskip("dagster_chroma")
    passages = _knowledge_base("chromadb", _connection("chroma", local_path=str(tmp_path / "c")))
    _run("knowledge_graph_builder", {
        "asset_name": "docs_graph", "upstream_asset_key": "docs_kb", "id_column": "doc_id", "text_column": "chunk_text",
        "steps": [{"id": "relations", "op": "extract", "method": "llm", "model": "m"}, {"id": "merged", "op": "resolve"},
                  {"id": "graph", "op": "write_graph", "provider": "networkx", "graph_name": "docs_graph", "path": str(tmp_path / "g.json")}],
    }, passages)
    saved = (tmp_path / "g.json").read_text(encoding="utf-8")
    assert "Apples" in saved and "Caves" in saved and all(chunk in saved for chunk in passages["chunk_id"])
