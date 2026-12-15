"""provider='postgres' against a real Postgres: capture_triple / capture auto-discovery leave the
graph exactly as provider='networkx' does, captures land in the same tables knowledge_graph_builder
writes and knowledge_graph_search_server reads, and concurrent captures don't lose each other.

Uses KG_TEST_POSTGRES_URL when set; otherwise starts a throwaway local server with `pgserver`.
Skipped when neither is available."""
import importlib.util
import json
import os
import pathlib
import threading
import uuid

import pandas as pd
import pytest

from .conftest import load_component_module

psycopg = pytest.importorskip("psycopg")
pytest.importorskip("networkx")

AI = pathlib.Path(__file__).resolve().parents[2]


def _load(rel, name):
    spec = importlib.util.spec_from_file_location(name, AI / rel / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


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
    prefix = f"zz_kgc_{uuid.uuid4().hex[:10]}"
    yield {"url_env_var": "KG_TEST_PG_URL", "table_prefix": prefix}
    with psycopg.connect(pg_url, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {prefix}_nodes, {prefix}_edges")


CAPTURES = [
    dict(subject="checkout-api", relation="caused_by", object="db pool exhaustion", subject_type="Service", object_type="RootCause",
         confidence=0.9, evidence="pool at 100%", source="INC-1", valid_at="2024-01-01T00:00:00Z"),
    dict(subject="checkout-api", relation="caused_by", object="bad deploy", subject_type="Service", object_type="RootCause",
         confidence=0.7, evidence="rollback fixed it", source="INC-2", valid_at="2024-02-01T00:00:00Z"),
    dict(subject="checkout-api", relation="caused_by", object="db pool exhaustion", subject_type="Service", object_type="RootCause",
         confidence=0.8, evidence="again", source="INC-3", valid_at="2024-03-01T00:00:00Z"),
    dict(subject="INC-3", relation="resolved_by", object="raise pool size", subject_type="Incident", object_type="Remediation",
         source="INC-3", valid_at="2024-03-01T00:00:00Z"),
]
VOLATILE = {"chunk_ids", "content_hashes", "timestamps"}  # per-capture ids / write times


def _snapshot(g):
    nodes = {n: dict(d) for n, d in g.nodes(data=True)}
    # json with sorted keys: JSONB keeps object keys in its own order, so compare values, not key order.
    edges = sorted((u, v, json.dumps({k: val for k, val in d.items() if k not in VOLATILE}, sort_keys=True)) for u, v, d in g.edges(data=True))
    return nodes, edges


def _strip(result):
    return {k: v for k, v in result.items() if k not in VOLATILE}


def test_captures_match_networkx(mod, pg, tmp_path):
    nx_res = mod.KnowledgeGraphCaptureResource(provider="networkx", path=str(tmp_path / "kg.json"))
    pg_res = mod.KnowledgeGraphCaptureResource(provider="postgres", **pg)
    for c in CAPTURES:
        assert _strip(pg_res.capture_triple(**c)) == _strip(nx_res.capture_triple(**c))
    g_nx = mod._build_networkx_graph(str(tmp_path / "kg.json"))
    g_pg = mod._pg_graph_load(pg, "knowledge_graph")
    assert _snapshot(g_pg) == _snapshot(g_nx)
    assert g_pg.number_of_edges() == 3


def test_auto_discovery_writes_its_edge_to_postgres(mod, pg, monkeypatch):
    """Same setup as the networkx auto-discovery test, with the graph seeded into Postgres."""
    with mod._pg_graph_session(pg, "knowledge_graph") as g:
        for n in ("NewThing", "CloseMatch", "FarMatch", "Unrelated"):
            g.add_node(n, type=None, aliases=[n], mention_count=1, fields={})
    vectors = {"NewThing": [1.0, 0.0], "CloseMatch": [0.99, 0.01], "FarMatch": [0.7, 0.3], "Unrelated": [0.0, 1.0]}
    monkeypatch.setattr(mod, "_embed_texts", lambda texts, provider, model, api_key_env_var: [vectors[t] for t in texts])
    res = mod.KnowledgeGraphCaptureResource(provider="postgres", auto_discover=True, auto_link_z_min=0.5, **pg)
    out = res._run_auto_discovery("NewThing", None)
    linked = {c["other"] for c in out["linked"]}
    assert "CloseMatch" in linked and "Unrelated" not in linked
    g = mod._pg_graph_load(pg, "knowledge_graph")
    edge = list(g.get_edge_data("NewThing", "CloseMatch").values())[0]
    assert (edge["method"], edge["channel"]) == ("auto-discovered", "embedding")


def test_builder_capture_and_search_share_the_same_tables(mod, pg):
    """The self-improving loop on Postgres: builder seeds the graph, the agent captures a new fact,
    the search server sees it on its next read."""
    builder = _load("knowledge_graph_builder", "kgb_for_capture_tests")
    search = _load("knowledge_graph_search_server", "kgs_for_capture_tests")

    class _Logger:
        class log:
            warning = info = staticmethod(lambda msg: None)

    seed = pd.DataFrame([{"subject": "checkout-api", "subject_type": "Service", "relation": "depends_on", "object": "orders-db",
                          "object_type": "Database", "chunk_id": "c1", "content_hash": "h1", "doc_id": "runbook.md",
                          "evidence": "checkout reads orders-db", "confidence": 0.9}])
    builder._do_write_graph(seed, {"provider": "postgres", "graph_name": "sre", **pg}, "doc_id", _Logger(), partitioned=False)
    mod.KnowledgeGraphCaptureResource(provider="postgres", graph_name="sre", **pg).capture_triple(**CAPTURES[0])
    reader = search.KnowledgeGraphSearchResource(provider="postgres", graph_name="sre", postgres_refresh_seconds=0, **pg)
    rels = {(r["relation"], r["other"]) for r in reader.get_entity("checkout-api")["relations"]}
    assert ("depends_on", "orders-db") in rels and ("caused_by", "db pool exhaustion") in rels
    # and the builder's next upsert keeps the captured fact
    builder._do_write_graph(seed, {"provider": "postgres", "graph_name": "sre", **pg}, "doc_id", _Logger(), partitioned=False)
    assert mod._pg_graph_load(pg, "sre").has_edge("checkout-api", "db pool exhaustion")


def test_concurrent_captures_are_all_kept(mod, pg):
    res = mod.KnowledgeGraphCaptureResource(provider="postgres", **pg)
    errors = []

    def cap(i):
        try:
            out = res.capture_triple(subject=f"svc-{i}", relation="owned_by", object=f"team-{i}", source=f"INC-{i}")
            assert out.get("written"), out
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=cap, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert mod._pg_graph_load(pg, "knowledge_graph").number_of_edges() == 8


def test_component_passes_postgres_settings_to_resource(mod, pg):
    comp = mod.KnowledgeGraphCaptureServerComponent(provider="postgres", mcp_server_resource_key="cap_mcp", **pg)
    res = comp.build_defs(None).resources["knowledge_graph_capture"]
    assert (res.provider, res.url_env_var, res.table_prefix) == ("postgres", pg["url_env_var"], pg["table_prefix"])
