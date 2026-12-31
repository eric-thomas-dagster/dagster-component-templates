"""rerank_model: the nearest chunks are re-ranked by a litellm rerank model before the top_k are
returned, and each chunk's score becomes the reranker's relevance score. The vector store and the
embedder are stubbed; the reranker itself is stubbed at litellm's boundary (a paid API)."""
import sys
import types

import pytest

HITS = [  # nearest first, as the vector store returns them
    {"id": "a", "score": 0.10, "document": "weather is sunny", "metadata": {"chunk_id": "a"}},
    {"id": "b", "score": 0.20, "document": "refund policy is 30 days", "metadata": {"chunk_id": "b"}},
    {"id": "c", "score": 0.30, "document": "shipping takes a week", "metadata": {"chunk_id": "c", "feedback_quarantined": True}},
    {"id": "d", "score": 0.40, "document": "returns need a receipt", "metadata": {"chunk_id": "d"}},
]


@pytest.fixture()
def resource(mod, monkeypatch):
    monkeypatch.setattr(mod, "_embed_query", lambda *a, **k: [1.0])
    monkeypatch.setattr(mod, "_query_vector_store", lambda *a, **k: [dict(h) for h in HITS])
    monkeypatch.setenv("COHERE_API_KEY", "x")

    def make(**kw):
        return mod.KnowledgeSearchResource(collection_name="kb", embed_api_key_env_var=None, **kw)

    return make


def _fake_litellm(monkeypatch, relevance_by_text):
    calls = []

    def rerank(model, query, documents, api_key=None):
        calls.append({"model": model, "query": query, "documents": list(documents), "api_key": api_key})
        return types.SimpleNamespace(results=[
            {"index": i, "relevance_score": relevance_by_text.get(d, 0.0)} for i, d in enumerate(documents)
        ])

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(rerank=rerank))
    return calls


def test_without_a_rerank_model_the_stores_order_and_scores_are_kept(resource):
    out = resource().search("refund", top_k=2)
    assert [c["chunk_id"] for c in out["chunks"]] == ["a", "b"]
    assert [c["score"] for c in out["chunks"]] == [0.10, 0.20]


def test_rerank_promotes_a_chunk_the_embedding_ranked_low(resource, monkeypatch):
    calls = _fake_litellm(monkeypatch, {"returns need a receipt": 0.9, "refund policy is 30 days": 0.8})
    out = resource(rerank_model="cohere/rerank-english-v3.0").search("refund", top_k=2)
    assert [c["chunk_id"] for c in out["chunks"]] == ["d", "b"]
    assert [c["score"] for c in out["chunks"]] == [0.9, 0.8]
    assert calls[0]["model"] == "cohere/rerank-english-v3.0"
    assert calls[0]["query"] == "refund"
    assert calls[0]["api_key"] == "x"


def test_quarantined_chunks_never_reach_the_reranker(resource, monkeypatch):
    calls = _fake_litellm(monkeypatch, {})
    resource(rerank_model="m").search("refund", top_k=3)
    assert "shipping takes a week" not in calls[0]["documents"]


def test_a_missing_rerank_key_fails_clearly(resource, monkeypatch):
    monkeypatch.delenv("COHERE_API_KEY")
    _fake_litellm(monkeypatch, {})
    with pytest.raises(Exception, match="COHERE_API_KEY"):
        resource(rerank_model="m").search("refund", top_k=2)


def test_the_stdio_server_gets_the_rerank_settings(mod):
    comp = mod.KnowledgeSearchServerComponent(
        collection_name="kb", mcp_server_resource_key="kb_tools",
        rerank_model="cohere/rerank-english-v3.0", rerank_api_key_env_var="MY_RERANK_KEY",
    )
    defs = comp.build_defs(None)
    server = defs.resources["kb_tools"]
    assert server.env["KNOWLEDGE_SEARCH_RERANK_MODEL"] == "cohere/rerank-english-v3.0"
    assert server.env["KNOWLEDGE_SEARCH_RERANK_API_KEY_ENV_VAR"] == "MY_RERANK_KEY"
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
