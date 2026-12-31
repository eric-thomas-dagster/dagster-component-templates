"""rerank_model: the passages found by vector and graph search are re-ranked by a litellm rerank
model, and each passage's score becomes the reranker's relevance score. The store and graph are
real (chromadb + networkx, as in the main tests); only the paid reranker is stubbed."""
import sys
import types

import pytest

from .conftest import load_component_module

CHUNK_C1 = "Alice works at Acme Corp."
CHUNK_C2 = "Bob founded Beta Inc."


def _hit(cid, text, score):
    return {"chunk_id": cid, "text": text, "score": score, "source": "kb", "doc_id": "d-" + cid}


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def make(mod, tmp_path, monkeypatch):
    monkeypatch.setenv("COHERE_API_KEY", "x")
    # The vector side is stubbed: nearest first, as a store returns it.
    monkeypatch.setattr(
        mod.HybridKnowledgeSearchResource, "_vector_search",
        lambda self, query, top_k, scope: ([_hit("c1", CHUNK_C1, 0.9), _hit("c2", CHUNK_C2, 0.4)], 2),
    )

    def build(**kw):
        return mod.HybridKnowledgeSearchResource(
            vector_store={"provider": "chromadb", "collection_name": "support_kb"},
            graph={"provider": "networkx", "path": str(tmp_path / "kg.json"), "graph_name": "support_kg"},
            **kw,
        )

    return build


def _fake_litellm(monkeypatch, relevance_by_text):
    calls = []

    def rerank(model, query, documents, api_key=None):
        calls.append({"model": model, "query": query, "documents": list(documents), "api_key": api_key})
        return types.SimpleNamespace(results=[
            {"index": i, "relevance_score": relevance_by_text.get(d, 0.0)} for i, d in enumerate(documents)
        ])

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(rerank=rerank))
    return calls


def test_rerank_reorders_passages_and_replaces_their_scores(make, monkeypatch):
    calls = _fake_litellm(monkeypatch, {CHUNK_C2: 0.95, CHUNK_C1: 0.10})
    out = make(rerank_model="cohere/rerank-english-v3.0").search("Where does Alice work?", top_k=2, mode="vector")
    assert [p["chunk_id"] for p in out["passages"]] == ["c2", "c1"]
    assert [p["score"] for p in out["passages"]] == [0.95, 0.10]
    assert calls[0]["query"] == "Where does Alice work?"
    assert calls[0]["api_key"] == "x"


def test_without_a_rerank_model_nothing_is_reranked(make, monkeypatch):
    calls = _fake_litellm(monkeypatch, {})
    out = make().search("Where does Alice work?", top_k=2, mode="vector")
    assert out["passages"][0]["chunk_id"] == "c1"
    assert calls == []


def test_a_missing_rerank_key_fails_clearly(make, monkeypatch):
    monkeypatch.delenv("COHERE_API_KEY")
    _fake_litellm(monkeypatch, {})
    with pytest.raises(ValueError, match="COHERE_API_KEY"):
        make(rerank_model="m").search("Alice", top_k=2, mode="vector")


def test_the_stdio_server_gets_the_rerank_settings(mod, tmp_path):
    comp = mod.HybridKnowledgeSearchServerComponent(
        vector_store={"collection_name": "x"},
        graph={"provider": "networkx", "path": str(tmp_path / "kg.json")},
        mcp_server_resource_key="hybrid_mcp",
        rerank_model="cohere/rerank-english-v3.0", rerank_api_key_env_var="MY_RERANK_KEY",
    )
    server = comp.build_defs(None).resources["hybrid_mcp"]
    assert server.env["HYBRID_KG_SEARCH_RERANK_MODEL"] == "cohere/rerank-english-v3.0"
    assert server.env["HYBRID_KG_SEARCH_RERANK_API_KEY_ENV_VAR"] == "MY_RERANK_KEY"
    assert "MY_RERANK_KEY" in server.live_env_passthrough


# ─── llm/<chat model>: a chat model scores the passages ────────────────────

def _fake_chat(monkeypatch, reply):
    calls = []

    def completion(model, messages, temperature=None, api_key=None):
        calls.append({"model": model, "prompt": messages[0]["content"], "api_key": api_key})
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=types.SimpleNamespace(content=reply))])

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(completion=completion))
    return calls


def test_a_chat_model_can_score_the_passages(mod, monkeypatch):
    calls = _fake_chat(monkeypatch, "Scores: [0.2, 0.9, 1.5]")
    scores = mod._apply_rerank_model("refund?", ["a", "b", "c"], "llm/gpt-4o-mini", "OPENAI_API_KEY")
    assert scores == [0.2, 0.9, 1.0]  # clamped to 0-1
    assert calls[0]["model"] == "gpt-4o-mini"
    assert "Question: refund?" in calls[0]["prompt"]
    assert "[2] c" in calls[0]["prompt"]


def test_a_malformed_chat_reply_raises_instead_of_keeping_the_old_order(mod, monkeypatch):
    for reply in ("no numbers here", "[0.1, 0.2]", '["a", "b", "c"]'):
        _fake_chat(monkeypatch, reply)
        with pytest.raises(ValueError, match="JSON array of 3 numbers"):
            mod._apply_rerank_model("q", ["a", "b", "c"], "llm/gpt-4o-mini", "OPENAI_API_KEY")


def test_a_model_that_takes_no_temperature_is_asked_without_one(mod, monkeypatch):
    calls = []

    def completion(**call):
        calls.append("temperature" in call)
        if "temperature" in call:
            raise ValueError("claude-haiku-5-5 does not support temperature=0. Only temperature=1 is supported.")
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=types.SimpleNamespace(content="[0.1, 0.9]"))])

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(completion=completion))
    for _ in range(2):
        assert mod._apply_rerank_model("q", ["a", "b"], "llm/anthropic/claude-haiku-5-5", "ANTHROPIC_API_KEY") == [0.1, 0.9]
    assert calls == [True, False, False]


def test_another_failure_is_not_hidden(mod, monkeypatch):
    def completion(**call):
        raise ValueError("invalid api key")

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(completion=completion))
    with pytest.raises(ValueError, match="invalid api key"):
        mod._apply_rerank_model("q", ["a"], "llm/gpt-4o-mini", "OPENAI_API_KEY")
