"""write_graph provider='postgres' against a real Postgres.

Uses KG_TEST_POSTGRES_URL when set (any Postgres you can create tables in); otherwise starts a
throwaway local server with `pgserver` (pip install pgserver). Skipped when neither is available.
Every test writes under its own table_prefix, and the same triples go through provider='networkx'
too: the postgres store must be a lossless copy of the networkx one (same nodes, same edges, same
properties) under every sync_mode.
"""
import os
import threading
import uuid

import pandas as pd
import pytest

from .conftest import load_component_module

psycopg = pytest.importorskip("psycopg")
pytest.importorskip("networkx")


@pytest.fixture(scope="module")
def pg_url(tmp_path_factory):
    url = os.environ.get("KG_TEST_POSTGRES_URL")
    if url:
        yield url
        return
    pgserver = pytest.importorskip("pgserver")
    srv = pgserver.get_server(str(tmp_path_factory.mktemp("pgdata")), cleanup_mode="stop")
    yield srv.get_uri()


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def pg(pg_url, monkeypatch):
    """A step config pointing at a fresh table_prefix; drops its tables afterwards."""
    monkeypatch.setenv("KG_TEST_PG_URL", pg_url)
    prefix = f"zz_kg_{uuid.uuid4().hex[:10]}"
    yield {"provider": "postgres", "url_env_var": "KG_TEST_PG_URL", "table_prefix": prefix}
    with psycopg.connect(pg_url, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {prefix}_nodes, {prefix}_edges")


class _Logger:
    class log:
        @staticmethod
        def warning(msg):
            pass

        @staticmethod
        def info(msg):
            pass


def _df(rows):
    return pd.DataFrame([{"subject_type": "ORG", "object_type": "PERSON", "confidence": 0.9, "ts": "2024-01-01", **r} for r in rows])


RUN1 = [
    {"subject": "Acme", "relation": "employs", "object": "Alice", "evidence": "e1", "chunk_id": "c1", "content_hash": "h1", "doc_id": "d1",
     "subject_fields": {"hq": "Seattle"}},
    {"subject": "Acme", "relation": "employs", "object": "Bob", "evidence": "e2", "chunk_id": "c2", "content_hash": "h2", "doc_id": "d1"},
    {"subject": "Beta", "relation": "employs", "object": "Carol", "evidence": "e3", "chunk_id": "c3", "content_hash": "h3", "doc_id": "d2"},
]
RUN2 = [  # d1 shrank (Bob gone), d2 unchanged-but-absent, d3 new
    {"subject": "Acme", "relation": "employs", "object": "Alice", "evidence": "e1b", "chunk_id": "c1", "content_hash": "h1b", "doc_id": "d1",
     "subject_fields": {"founded": 1999}},
    {"subject": "Gamma", "relation": "acquired", "object": "Acme", "evidence": "e4", "chunk_id": "c4", "content_hash": "h4", "doc_id": "d3",
     "object_type": "ORG"},
]


def _snapshot(g):
    nodes = {n: dict(d) for n, d in g.nodes(data=True)}
    edges = sorted((u, v, sorted((k, repr(val)) for k, val in d.items())) for u, v, d in g.edges(data=True))
    return nodes, edges


def _both(mod, tmp_path, pg, runs, **step):
    """Run the same sequence of writes through networkx and postgres; return both graphs."""
    nx_step = {"provider": "networkx", "path": str(tmp_path / "kg.json"), "timestamp_column": "ts", **step}
    pg_step = {**pg, "timestamp_column": "ts", **step}
    outs = []
    for rows in runs:
        mod._do_write_graph(_df(rows), nx_step, "doc_id", _Logger(), partitioned=False)
        outs.append(mod._do_write_graph(_df(rows), pg_step, "doc_id", _Logger(), partitioned=False))
    return mod._build_networkx_graph(nx_step["path"]), mod._pg_graph_load(pg, "knowledge_graph"), outs


@pytest.mark.parametrize("sync_mode", ["upsert", "replace_sources", "replace_all"])
def test_postgres_matches_networkx_for_every_sync_mode(mod, tmp_path, pg, sync_mode):
    g_nx, g_pg, outs = _both(mod, tmp_path, pg, [RUN1, RUN2], sync_mode=sync_mode)
    assert _snapshot(g_pg) == _snapshot(g_nx)
    assert g_pg.number_of_edges() > 0
    stats = outs[-1].attrs["stats"]
    assert (stats["node_count"], stats["edge_count"]) == (g_nx.number_of_nodes(), g_nx.number_of_edges())
    assert stats["store_location"] == f"postgres:{pg['table_prefix']}:knowledge_graph"
    assert stats["graph_preview"]["nodes"]


def test_postgres_matches_networkx_with_prune_missing_sources(mod, tmp_path, pg):
    g_nx, g_pg, _ = _both(mod, tmp_path, pg, [RUN1, RUN2], prune_missing_sources=True)
    assert _snapshot(g_pg) == _snapshot(g_nx)
    assert "Carol" not in g_pg  # d2 vanished from the snapshot


def test_upsert_merges_fields_per_key_and_keeps_provenance(mod, tmp_path, pg):
    _, g_pg, _ = _both(mod, tmp_path, pg, [RUN1, RUN2])
    assert g_pg.nodes["Acme"]["fields"] == {"hq": "Seattle", "founded": 1999}
    edge = list(g_pg.get_edge_data("Acme", "Alice").values())[0]
    assert edge["relation"] == "employs" and edge["chunk_ids"] == ["c1"] and edge["content_hashes"] == ["h1b"]
    assert edge["evidences"] == ["e1b"] and edge["source_ids"] == ["d1"] and edge["timestamps"]


def test_rows_are_queryable_with_plain_sql(mod, pg, pg_url):
    mod._do_write_graph(_df(RUN1), {**pg, "graph_name": "support"}, "doc_id", _Logger(), partitioned=False)
    p = pg["table_prefix"]
    with psycopg.connect(pg_url) as c:
        rows = c.execute(f"SELECT source, relation, target, attrs->'chunk_ids' FROM {p}_edges WHERE graph = 'support' ORDER BY id").fetchall()
        node = c.execute(f"SELECT type, attrs->>'mention_count' FROM {p}_nodes WHERE graph = 'support' AND name = 'Acme'").fetchone()
    assert [r[:3] for r in rows] == [("Acme", "employs", "Alice"), ("Acme", "employs", "Bob"), ("Beta", "employs", "Carol")]
    assert rows[0][3] == ["c1"]
    assert node == ("ORG", "2")


def test_graph_names_share_tables_without_colliding(mod, pg):
    mod._do_write_graph(_df(RUN1), {**pg, "graph_name": "a"}, "doc_id", _Logger(), partitioned=False)
    mod._do_write_graph(_df(RUN2), {**pg, "graph_name": "b", "sync_mode": "replace_all"}, "doc_id", _Logger(), partitioned=False)
    assert set(mod._pg_graph_load(pg, "a").nodes) == {"Acme", "Alice", "Bob", "Beta", "Carol"}
    assert set(mod._pg_graph_load(pg, "b").nodes) == {"Acme", "Alice", "Gamma"}


def test_reuse_from_postgres_returns_unchanged_chunks_only(mod, pg):
    mod._do_write_graph(_df(RUN1), dict(pg), "doc_id", _Logger(), partitioned=False)
    rows = mod._graph_store_triples_for_chunks("postgres", dict(pg), {"c1": "h1", "c2": "CHANGED"}, "doc_id")
    assert [(r["chunk_id"], r["subject"], r["object"], r["doc_id"], r["evidence"]) for r in rows] == [("c1", "Acme", "Alice", "d1", "e1")]


def test_reading_before_any_write_is_an_empty_graph_and_creates_nothing(mod, pg, pg_url):
    assert mod._pg_graph_load(pg, "knowledge_graph").number_of_nodes() == 0
    assert mod._graph_store_triples_for_chunks("postgres", dict(pg), {"c1": "h1"}, "doc_id") == []
    with psycopg.connect(pg_url) as c:
        assert c.execute("SELECT to_regclass(%s)", (pg["table_prefix"] + "_nodes",)).fetchone()[0] is None


def test_error_inside_a_session_leaves_the_stored_graph_untouched(mod, pg):
    mod._do_write_graph(_df(RUN1), dict(pg), "doc_id", _Logger(), partitioned=False)
    before = _snapshot(mod._pg_graph_load(pg, "knowledge_graph"))
    with pytest.raises(RuntimeError):
        with mod._pg_graph_session(pg, "knowledge_graph") as g:
            g.clear()
            raise RuntimeError("boom")
    assert _snapshot(mod._pg_graph_load(pg, "knowledge_graph")) == before


def test_concurrent_writers_do_not_lose_updates(mod, pg):
    """Partitioned runs upsert into the same graph at once: the advisory lock serializes the
    read-modify-write, so every writer's edges survive."""
    errors = []

    def write(i):
        try:
            rows = [{"subject": f"Org{i}", "relation": "employs", "object": f"Person{i}", "evidence": "e", "chunk_id": f"c{i}",
                     "content_hash": "h", "doc_id": f"d{i}"}]
            mod._do_write_graph(_df(rows), dict(pg), "doc_id", _Logger(), partitioned=True)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=write, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert mod._pg_graph_load(pg, "knowledge_graph").number_of_edges() == 6


def test_schema_qualified_table_prefix(mod, pg, pg_url):
    schema = "zz_kgschema_" + uuid.uuid4().hex[:6]
    with psycopg.connect(pg_url, autocommit=True) as c:
        c.execute(f"CREATE SCHEMA {schema}")
    try:
        step = {**pg, "table_prefix": f"{schema}.graph"}
        mod._do_write_graph(_df(RUN1), step, "doc_id", _Logger(), partitioned=False)
        assert mod._pg_graph_load(step, "knowledge_graph").number_of_edges() == 3
    finally:
        with psycopg.connect(pg_url, autocommit=True) as c:
            c.execute(f"DROP SCHEMA {schema} CASCADE")


def test_bad_table_prefix_and_missing_url_are_clear_errors(mod, pg, monkeypatch):
    with pytest.raises(ValueError, match="table_prefix"):
        mod._do_write_graph(_df(RUN1), {**pg, "table_prefix": "kg; DROP TABLE x"}, "doc_id", _Logger(), partitioned=False)
    monkeypatch.delenv("KG_TEST_PG_URL")
    with pytest.raises(ValueError, match="KG_TEST_PG_URL"):
        mod._do_write_graph(_df(RUN1), dict(pg), "doc_id", _Logger(), partitioned=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with pytest.raises(ValueError, match="DATABASE_URL"):
        mod._pg_graph_load({"table_prefix": "x"}, "knowledge_graph")
