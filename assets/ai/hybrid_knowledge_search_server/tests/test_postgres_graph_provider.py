"""graph.provider='postgres' against a real Postgres: every graph tool answers exactly as
graph.provider='networkx' does over the same graph, and the in-memory copy refreshes on the
postgres_refresh_seconds window.

Uses KG_TEST_POSTGRES_URL when set; otherwise starts a throwaway local server with `pgserver`.
Skipped when neither is available."""
import json
import os
import uuid

import pytest

from .conftest import load_component_module

psycopg = pytest.importorskip("psycopg")
nx = pytest.importorskip("networkx")


@pytest.fixture(scope="module")
def pg_url(tmp_path_factory):
    url = os.environ.get("KG_TEST_POSTGRES_URL")
    if url:
        yield url
        return
    pgserver = pytest.importorskip("pgserver")
    yield pgserver.get_server(str(tmp_path_factory.mktemp("pgdata")), cleanup_mode="stop").get_uri()


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def pg(pg_url, monkeypatch):
    monkeypatch.setenv("KG_TEST_PG_URL", pg_url)
    prefix = f"zz_kgh_{uuid.uuid4().hex[:10]}"
    yield {"url_env_var": "KG_TEST_PG_URL", "table_prefix": prefix}
    with psycopg.connect(pg_url, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {prefix}_nodes, {prefix}_edges")


def _graph():
    g = nx.MultiDiGraph()
    for name, typ in [("Alice", "PERSON"), ("Acme Corp", "ORG"), ("Bob", "PERSON"), ("Beta Inc", "ORG"), ("Carol", "PERSON")]:
        g.add_node(name, type=typ, aliases=[name], mention_count=1, fields={"team": "core"} if name == "Alice" else {})
    g.add_edge("Alice", "Acme Corp", relation="works_at", confidence=0.9, mention_count=1,
               chunk_ids=["c1"], source_ids=["d1"], content_hashes=["h1"], evidences=["Alice works at Acme Corp."])
    g.add_edge("Bob", "Beta Inc", relation="founded", confidence=0.8, mention_count=2,
               chunk_ids=["c2"], source_ids=["d2"], content_hashes=["h2"], evidences=["Bob founded Beta Inc."])
    g.add_edge("Carol", "Acme Corp", relation="works_at", confidence=0.7, mention_count=1,
               chunk_ids=["c3"], source_ids=["d3"], content_hashes=["h3"], evidences=["Carol works at Acme Corp."])
    g.add_edge("Carol", "Bob", relation="knows", confidence=0.6, mention_count=1,
               chunk_ids=["c3"], source_ids=["d3"], content_hashes=["h3"], evidences=["Carol knows Bob."])
    return g


@pytest.fixture()
def pair(mod, pg, tmp_path):
    g = _graph()
    path = str(tmp_path / "kg.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(nx.node_link_data(g, edges="edges"), f)
    with mod._pg_graph_session(pg, "support_kg") as pg_g:
        pg_g.update(g)
    nx_res = mod.HybridKnowledgeSearchResource(graph={"provider": "networkx", "path": path, "graph_name": "support_kg"})
    pg_res = mod.HybridKnowledgeSearchResource(graph={"provider": "postgres", "graph_name": "support_kg", **pg})
    return nx_res, pg_res


@pytest.mark.parametrize("call", [
    lambda r: r.search_entities("acme"),
    lambda r: r.search_entities("person", type="PERSON"),
    lambda r: r.get_entity("Alice"),
    lambda r: r.get_entity("Nobody"),
    lambda r: r.get_neighbors("Acme Corp", hops=2),
    lambda r: r.get_neighbors("Carol", relation="works_at"),
    lambda r: r.find_path("Alice", "Beta Inc"),
    lambda r: r.get_chunks_for_entity("Carol"),
    lambda r: r.search("Acme Corp", mode="graph"),
])
def test_graph_tools_match_networkx(pair, call):
    nx_res, pg_res = pair
    assert call(pg_res) == call(nx_res)


def test_refresh_window_picks_up_new_facts(mod, pg, pair):
    _, pg_res = pair
    assert pg_res.get_entity("Dave").get("error")
    with mod._pg_graph_session(pg, "support_kg") as g:
        g.add_node("Dave", type="PERSON", aliases=["Dave"], mention_count=1, fields={})
    assert pg_res.get_entity("Dave").get("error")  # still the cached copy (default 60s window)
    fresh = mod.HybridKnowledgeSearchResource(graph={"provider": "postgres", "graph_name": "support_kg", "postgres_refresh_seconds": 0, **pg})
    assert fresh.get_entity("Dave")["name"] == "Dave"


def test_component_passes_postgres_settings_to_mcp_env(mod, pg):
    comp = mod.HybridKnowledgeSearchServerComponent(
        mcp_server_resource_key="hybrid_mcp",
        vector_store={"provider": "chromadb", "collection_name": "support_kb"},
        graph={"provider": "postgres", "postgres_refresh_seconds": 5, **pg},
    )
    env = comp.build_defs(None).resources["hybrid_mcp"].env
    assert env["HYBRID_KG_SEARCH_GRAPH_PROVIDER"] == "postgres"
    assert env["HYBRID_KG_SEARCH_GRAPH_URL_ENV_VAR"] == pg["url_env_var"]
    assert env["HYBRID_KG_SEARCH_GRAPH_TABLE_PREFIX"] == pg["table_prefix"]
    assert env["HYBRID_KG_SEARCH_GRAPH_POSTGRES_REFRESH_SECONDS"] == "5"


def test_parity_cases_return_real_answers(pair):
    """Guards the parity test above against both sides agreeing on an error."""
    _, pg_res = pair
    assert {e["name"] for e in pg_res.search_entities("acme")["entities"]} == {"Acme Corp"}
    assert pg_res.get_entity("Alice")["relations"]
    assert "error" not in pg_res.find_path("Alice", "Beta Inc")
    assert pg_res.get_chunks_for_entity("Carol").get("chunks") or pg_res.get_chunks_for_entity("Carol").get("chunk_ids")
    assert "error" not in pg_res.search("Acme Corp", mode="graph")
