"""Per-user scoping: a search returns only the caller's chunks, shared chunks and (optionally) chunks with no owner.
The caller's identity is set by the server (scope_user / KNOWLEDGE_SEARCH_SCOPE_USER), never by the agent, and a
missing or unresolved identity fails closed to shared chunks only. Embeddings are stubbed with fixed vectors so the
tests check the filtering itself, against a real embedded LanceDB table where the filter is pushed into the query."""
import json
import sys
import types

import pandas as pd
import pytest

Q = [1.0, 0.0, 0.0]


def _near(i):  # vectors close to Q, the first ones closest
    return [1.0, 0.001 * (i + 1), 0.0]


@pytest.fixture()
def stub_embed(mod, monkeypatch):
    monkeypatch.setattr(mod, "_embed_query", lambda *a, **k: Q)
    return mod


def _lance(path, rows, with_owner=True):
    lancedb = pytest.importorskip("lancedb")
    data = {"chunk_id": [r[0] for r in rows], "vector": [r[2] for r in rows], "chunk_text": [r[0] + " text" for r in rows]}
    if with_owner:
        data["owner"] = [r[1] for r in rows]
    lancedb.connect(path).create_table("kb", pd.DataFrame(data), mode="overwrite")


def _res(mod, path, **kw):
    kw.setdefault("scope_shared_values", ["everyone"])
    return mod.KnowledgeSearchResource(provider="lancedb", connection_string=path, collection_name="kb",
                                       scope_metadata_key="owner", **kw)


ROWS = [  # bob's chunk is nearest to the query, so an unfiltered search would hand it to anyone
    ("bob-1", "bob@acme.com", _near(0)),
    ("ann-1", "ann@acme.com", _near(1)),
    ("shared-1", "everyone", _near(2)),
    ("open-1", None, _near(3)),
]


def ids(result):
    return [c["chunk_id"] for c in result["chunks"]]


def test_caller_sees_own_shared_and_unowned_chunks_only(stub_embed, tmp_path):
    p = str(tmp_path / "l")
    _lance(p, ROWS)
    r = _res(stub_embed, p, scope_user="ann@acme.com")
    assert ids(r.search("q", top_k=10)) == ["ann-1", "shared-1", "open-1"]
    assert ids(r.search("q", top_k=10, scope_user="bob@acme.com")) == ["bob-1", "shared-1", "open-1"]


def test_identity_is_case_insensitive(stub_embed, tmp_path):
    p = str(tmp_path / "l")
    _lance(p, ROWS)
    assert "ann-1" in ids(_res(stub_embed, p, scope_user="  Ann@ACME.com ").search("q", top_k=10))


@pytest.mark.parametrize("user", [None, "", "{tag.requester_email}"])
def test_no_identity_fails_closed_to_shared_chunks(stub_embed, tmp_path, user):
    p = str(tmp_path / "l")
    _lance(p, ROWS)
    assert ids(_res(stub_embed, p, scope_user=user).search("q", top_k=10)) == ["shared-1", "open-1"]


def test_include_unscoped_false_makes_every_chunk_opt_in(stub_embed, tmp_path):
    p = str(tmp_path / "l")
    _lance(p, ROWS)
    r = _res(stub_embed, p, scope_user="ann@acme.com", scope_include_unscoped=False)
    assert ids(r.search("q", top_k=10)) == ["ann-1", "shared-1"]
    r = _res(stub_embed, p, scope_include_unscoped=False)
    assert ids(r.search("q", top_k=10)) == ["shared-1"]


def test_small_partition_fills_top_k_because_the_filter_is_pushed_into_the_store(stub_embed, tmp_path):
    # 60 of bob's chunks nearer than ann's only one: a filter applied after a top_k*5 fetch would find nothing.
    p = str(tmp_path / "l")
    _lance(p, [(f"bob-{i}", "bob@acme.com", _near(i)) for i in range(60)] + [("ann-1", "ann@acme.com", _near(99))])
    r = _res(stub_embed, p, scope_user="ann@acme.com", scope_include_unscoped=False, scope_shared_values=[])
    assert ids(r.search("q", top_k=1)) == ["ann-1"]


def test_table_without_the_scope_column(stub_embed, tmp_path):
    p = str(tmp_path / "l")
    _lance(p, ROWS, with_owner=False)
    assert len(_res(stub_embed, p, scope_user="ann@acme.com").search("q", top_k=10)["chunks"]) == 4
    assert _res(stub_embed, p, scope_user="ann@acme.com", scope_include_unscoped=False).search("q", top_k=10)["chunks"] == []


def test_hits_are_filtered_even_when_the_store_ignores_the_scope(stub_embed, monkeypatch):
    # faiss / s3vectors can't filter in the store: every hit still goes through the check, after a bigger over-fetch.
    seen = {}

    def everything(embedding, **kw):
        seen.update(kw)
        return [{"id": i, "metadata": {"chunk_id": i, "owner": o, "chunk_text": i}, "document": None, "score": 0.1}
                for i, o, _ in ROWS]

    monkeypatch.setattr(stub_embed, "_query_vector_store", everything)
    r = stub_embed.KnowledgeSearchResource(provider="faiss", collection_name="kb", scope_metadata_key="owner", scope_user="ann@acme.com")
    assert ids(r.search("q", top_k=2)) == ["ann-1", "open-1"]
    assert seen["top_k"] == 2 * stub_embed._QUARANTINE_OVERSAMPLE * stub_embed._SCOPE_POSTFILTER_OVERSAMPLE
    assert seen["scope"] == {"key": "owner", "values": ["ann@acme.com"], "include_unscoped": True}


def test_no_scope_configured_changes_nothing(stub_embed, monkeypatch):
    seen = {}
    monkeypatch.setattr(stub_embed, "_query_vector_store", lambda e, **kw: seen.update(kw) or [])
    stub_embed.KnowledgeSearchResource(provider="lancedb", collection_name="kb").search("q", top_k=3)
    assert seen["scope"] is None and seen["top_k"] == 3 * stub_embed._QUARANTINE_OVERSAMPLE


def test_pinecone_and_qdrant_get_the_filter(mod, monkeypatch):
    calls = {}

    class Index:
        def query(self, **kw):
            calls["pinecone"] = kw
            return {"matches": []}

    monkeypatch.setitem(sys.modules, "pinecone", types.SimpleNamespace(Pinecone=lambda api_key=None: types.SimpleNamespace(Index=lambda n: Index())))
    scope = {"key": "owner", "values": ["ann@acme.com", "everyone"], "include_unscoped": True}
    mod._query_vector_store(Q, provider="pinecone", connection_string=None, collection_name="kb", top_k=3, api_key_env_var=None, scope=scope)
    assert calls["pinecone"]["filter"] == {"$or": [{"owner": {"$in": ["ann@acme.com", "everyone"]}}, {"owner": {"$exists": False}}]}

    qm = pytest.importorskip("qdrant_client.models")

    class QC:
        def __init__(self, **kw):
            pass

        def query_points(self, **kw):
            calls["qdrant"] = kw
            return types.SimpleNamespace(points=[])

    monkeypatch.setitem(sys.modules, "qdrant_client", types.SimpleNamespace(QdrantClient=QC, models=qm))
    mod._query_vector_store(Q, provider="qdrant", connection_string=None, collection_name="kb", top_k=3, api_key_env_var=None, scope=scope)
    should = calls["qdrant"]["query_filter"].should
    assert should[0].key == "owner" and list(should[0].match.any) == ["ann@acme.com", "everyone"]
    assert should[1].is_empty.key == "owner"


def test_nothing_visible_returns_without_querying(mod):
    scope = {"key": "owner", "values": [], "include_unscoped": False}
    assert mod._query_vector_store(Q, provider="pinecone", connection_string=None, collection_name="kb", top_k=3,
                                   api_key_env_var=None, scope=scope) == []


def test_pgvector_query_binds_the_scope_in_order(mod, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    captured = {}

    class Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, query, args=None):
            captured["sql"], captured["args"] = query, args
            return types.SimpleNamespace(fetchall=lambda: [("ann-1", "t", {"owner": "ann@acme.com"}, 0.1)])

    monkeypatch.setattr(psycopg, "connect", lambda url: Conn())
    monkeypatch.setenv("DATABASE_URL", "postgresql://example/db")
    scope = {"key": "owner", "values": ["ann@acme.com"], "include_unscoped": True}
    hits = mod._query_vector_store(Q, provider="pgvector", connection_string=None, collection_name="public.kb", top_k=3,
                                   api_key_env_var=None, scope=scope)
    assert hits[0]["id"] == "ann-1"
    text = captured["sql"].as_string(None)
    assert "WHERE metadata->>%s = ANY(%s) OR metadata->>%s IS NULL ORDER BY" in text
    assert text.count("%s") == len(captured["args"])
    assert captured["args"][1:] == ["owner", ["ann@acme.com"], "owner", 3, 3]


def test_mcp_server_takes_identity_from_its_env_not_the_tool(mod, monkeypatch):
    import inspect
    tool_src = inspect.getsource(mod.build_mcp_server)
    # no user argument for the agent to set: the caller comes from the server (stdio env) or the request (HTTP headers)
    assert "def search_knowledge(query: str, ctx: _Ctx, top_k: int = 5) -> dict:" in tool_src
    assert "user" not in tool_src.split("def search_knowledge(")[1].split(")")[0]
    built = {}
    for k, v in {"KNOWLEDGE_SEARCH_COLLECTION_NAME": "kb", "KNOWLEDGE_SEARCH_PROVIDER": "lancedb",
                 "KNOWLEDGE_SEARCH_SCOPE_KEY": "owner", "KNOWLEDGE_SEARCH_SCOPE_USER": "ann@acme.com",
                 "KNOWLEDGE_SEARCH_SCOPE_SHARED_VALUES_JSON": json.dumps(["everyone"]),
                 "KNOWLEDGE_SEARCH_SCOPE_INCLUDE_UNSCOPED": "0"}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(mod, "build_mcp_server", lambda res, identity=None: (built.__setitem__("r", res), types.SimpleNamespace(run=lambda **k: None))[1])
    mod.main([])
    r = built["r"]
    assert (r.scope_metadata_key, r.scope_user, r.scope_shared_values, r.scope_include_unscoped) == ("owner", "ann@acme.com", ["everyone"], False)


def test_component_wires_scope_into_the_mcp_server_env(mod):
    c = mod.KnowledgeSearchServerComponent(collection_name="kb", provider="lancedb", mcp_server_resource_key="kb_mcp",
                                           scope_metadata_key="owner", scope_user_template="{tag.requester_email}",
                                           scope_shared_values=["everyone"])
    defs = c.build_defs(None)
    env = defs.resources["kb_mcp"].env
    assert env["KNOWLEDGE_SEARCH_SCOPE_KEY"] == "owner" and env["KNOWLEDGE_SEARCH_SCOPE_USER"] == "{tag.requester_email}"
    assert json.loads(env["KNOWLEDGE_SEARCH_SCOPE_SHARED_VALUES_JSON"]) == ["everyone"] and env["KNOWLEDGE_SEARCH_SCOPE_INCLUDE_UNSCOPED"] == "1"
    res = defs.resources[c.resource_key]
    assert res.scope_metadata_key == "owner" and res.scope_user is None


def test_validation(mod):
    with pytest.raises(Exception, match="plain field name"):
        mod.KnowledgeSearchResource(collection_name="kb", scope_metadata_key="owner; drop table")
    with pytest.raises(Exception, match="needs scope_metadata_key"):
        mod.KnowledgeSearchServerComponent(collection_name="kb", scope_user_template="{tag.user}")
