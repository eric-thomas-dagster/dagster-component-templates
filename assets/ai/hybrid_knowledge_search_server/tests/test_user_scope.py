"""Per-user scoping on the hybrid server: every path (vector hits, chunks reached through the graph, triples, the
chunk tools) only returns chunks the caller may see, and the raw entity tools are refused because entity names and
evidence come from everyone's chunks. Real embedded LanceDB + a real networkx graph file; embeddings are stubbed
with fixed vectors."""
import json

import networkx as nx
import pandas as pd
import pytest

from .conftest import load_component_module

Q = [1.0, 0.0, 0.0]


@pytest.fixture()
def mod(monkeypatch):
    m = load_component_module()
    monkeypatch.setattr(m, "_embed_query", lambda *a, **k: Q)
    return m


CHUNKS = [  # (chunk_id, owner, vector, text) -- bob's private note is nearest the query
    ("bob-1", "bob@acme.com", [1.0, 0.001, 0.0], "Bob thinks the Falcon deal is a mistake."),
    ("ann-1", "ann@acme.com", [1.0, 0.002, 0.0], "Ann plans to acquire Falcon."),
    ("pub-1", None, [1.0, 0.003, 0.0], "Falcon makes delivery drones."),
]


def _build(tmp_path):
    lancedb = pytest.importorskip("lancedb")
    lance = str(tmp_path / "lance")
    lancedb.connect(lance).create_table("kb", pd.DataFrame({
        "chunk_id": [c[0] for c in CHUNKS], "owner": [c[1] for c in CHUNKS],
        "vector": [c[2] for c in CHUNKS], "chunk_text": [c[3] for c in CHUNKS]}), mode="overwrite")
    g = nx.MultiDiGraph()
    for n, t in (("Ann", "PERSON"), ("Bob", "PERSON"), ("Falcon", "ORG"), ("Drones", "PRODUCT")):
        g.add_node(n, type=t, aliases=[n], mention_count=1)
    for s, rel, o, cid in (("Ann", "acquires", "Falcon", "ann-1"), ("Bob", "doubts", "Falcon", "bob-1"), ("Falcon", "makes", "Drones", "pub-1")):
        g.add_edge(s, o, relation=rel, confidence=0.9, mention_count=1, chunk_ids=[cid], source_ids=[cid],
                   content_hashes=["h"], evidences=[next(c[3] for c in CHUNKS if c[0] == cid)])
    path = str(tmp_path / "kg.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(nx.node_link_data(g, edges="edges"), f)
    return lance, path


def _res(mod, tmp_path, **kw):
    lance, graph = _build(tmp_path)
    return mod.HybridKnowledgeSearchResource(
        vector_store={"provider": "lancedb", "connection_string": lance, "collection_name": "kb"},
        graph={"provider": "networkx", "path": graph}, scope_metadata_key="owner", **kw)


def _seen(result):
    cids = {p["chunk_id"] for p in result["passages"]} | {t["chunk_id"] for t in result["triples"]}
    text = json.dumps(result)
    return cids, text


@pytest.mark.parametrize("mode", ["hybrid", "graph", "vector"])
def test_every_search_mode_returns_only_the_callers_chunks(mod, tmp_path, mode):
    r = _res(mod, tmp_path, scope_user="ann@acme.com")
    cids, text = _seen(r.search("Falcon", top_k=5, hops=2, mode=mode))
    assert "bob-1" not in cids and "mistake" not in text and "doubts" not in text
    assert "ann-1" in cids
    if mode != "vector":
        assert "pub-1" in cids  # reached through the graph, owner checked in LanceDB


@pytest.mark.parametrize("user", [None, "{tag.requester_email}"])
def test_no_identity_gets_shared_chunks_only(mod, tmp_path, user):
    cids, _ = _seen(_res(mod, tmp_path, scope_user=user).search("Falcon", top_k=5, hops=2))
    assert cids == {"pub-1"}


def test_chunk_tools_are_filtered(mod, tmp_path):
    r = _res(mod, tmp_path, scope_user="ann@acme.com")
    assert r.get_chunks_for_entity("Falcon")["chunk_ids"] == ["ann-1", "pub-1"]
    assert r.get_graph_context("bob-1") == {"chunk_id": "bob-1", "entities": [], "triples": []}
    assert r.get_graph_context("ann-1")["triples"][0]["relation"] == "acquires"
    assert r.get_chunks_for_entity("Falcon", scope_user="bob@acme.com")["chunk_ids"] == ["bob-1", "pub-1"]


@pytest.mark.parametrize("call", [
    lambda r: r.search_entities("Falcon"), lambda r: r.get_entity("Bob"),
    lambda r: r.get_neighbors("Falcon"), lambda r: r.find_path("Ann", "Bob")])
def test_raw_entity_tools_are_refused(mod, tmp_path, call):
    with pytest.raises(ValueError, match="not available with per-user scoping"):
        call(_res(mod, tmp_path, scope_user="ann@acme.com"))


def test_mcp_server_doesnt_offer_the_entity_tools_under_scoping(mod, tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(mod, "_register_entity_tools", lambda mcp, res: calls.append(res))
    pytest.importorskip("mcp")
    mod.build_mcp_server(_res(mod, tmp_path, scope_user="ann@acme.com"))
    assert calls == []
    mod.build_mcp_server(mod.HybridKnowledgeSearchResource(vector_store={"collection_name": "kb"}))
    assert len(calls) == 1


def test_graph_only_chunks_are_dropped_when_the_owner_cant_be_checked(mod, tmp_path, monkeypatch):
    lance, graph = _build(tmp_path)
    # qdrant has no owner lookup here: graph-only chunks (pub-1) can't be checked, so they're dropped.
    monkeypatch.setattr(mod, "_query_vector_store", lambda e, **kw: [
        {"id": "ann-1", "metadata": {"chunk_id": "ann-1", "owner": "ann@acme.com", "chunk_text": "a"}, "document": None, "score": 0.9}])
    r = mod.HybridKnowledgeSearchResource(vector_store={"provider": "qdrant", "collection_name": "kb"},
                                          graph={"provider": "networkx", "path": graph},
                                          scope_metadata_key="owner", scope_user="ann@acme.com")
    cids, _ = _seen(r.search("Falcon", top_k=5, hops=2))
    assert cids == {"ann-1"}
    # and a lookup that fails (pgvector with no URL) trusts nothing
    monkeypatch.delenv("DATABASE_URL", raising=False)
    r2 = mod.HybridKnowledgeSearchResource(vector_store={"provider": "pgvector", "collection_name": "kb"},
                                           scope_metadata_key="owner", scope_user="ann@acme.com")
    assert r2._visible_chunks(["ann-1"], r2._scope()) == set()


def test_unscoped_server_is_unchanged(mod, tmp_path):
    lance, graph = _build(tmp_path)
    r = mod.HybridKnowledgeSearchResource(vector_store={"provider": "lancedb", "connection_string": lance, "collection_name": "kb"},
                                          graph={"provider": "networkx", "path": graph})
    assert r.search_entities("Falcon")["entities"][0]["name"] == "Falcon"
    assert r.get_chunks_for_entity("Falcon")["chunk_ids"] == ["ann-1", "bob-1", "pub-1"]
    cids, _ = _seen(r.search("Falcon", top_k=5, hops=2))
    assert cids == {"ann-1", "bob-1", "pub-1"}


def test_component_wires_scope_into_the_mcp_env_and_main(mod, monkeypatch):
    c = mod.HybridKnowledgeSearchServerComponent(vector_store={"collection_name": "kb"}, mcp_server_resource_key="kb_mcp",
                                                 scope_metadata_key="owner", scope_user_template="{tag.requester_email}",
                                                 scope_shared_values=["everyone"])
    defs = c.build_defs(None)
    env = defs.resources["kb_mcp"].env
    assert env["HYBRID_KG_SEARCH_SCOPE_KEY"] == "owner" and env["HYBRID_KG_SEARCH_SCOPE_USER"] == "{tag.requester_email}"
    assert defs.resources[c.resource_key].scope_metadata_key == "owner"
    built = {}
    monkeypatch.setattr(mod, "build_mcp_server", lambda res: (built.__setitem__("r", res), type("S", (), {"run": lambda self, **k: None})())[1])
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setenv("HYBRID_KG_SEARCH_VECTOR_COLLECTION_NAME", "kb")
    monkeypatch.setenv("HYBRID_KG_SEARCH_SCOPE_USER", "ann@acme.com")
    mod.main([])
    r = built["r"]
    assert (r.scope_metadata_key, r.scope_user, r.scope_shared_values, r.scope_include_unscoped) == ("owner", "ann@acme.com", ["everyone"], True)


def test_validation(mod):
    with pytest.raises(Exception, match="plain field name"):
        mod.HybridKnowledgeSearchResource(scope_metadata_key="a b")
    with pytest.raises(Exception, match="needs scope_metadata_key"):
        mod.HybridKnowledgeSearchServerComponent(vector_store={"collection_name": "kb"}, scope_user_template="{tag.u}")
