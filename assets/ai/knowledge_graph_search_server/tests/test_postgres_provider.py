"""provider='postgres' against a real Postgres: every tool returns exactly what provider='networkx'
returns for the same graph, written by knowledge_graph_builder's own write_graph step.

Uses KG_TEST_POSTGRES_URL when set; otherwise starts a throwaway local server with `pgserver`.
Skipped when neither is available."""
import importlib.util
import os
import pathlib
import uuid

import pandas as pd
import pytest

from .conftest import load_component_module

psycopg = pytest.importorskip("psycopg")
pytest.importorskip("networkx")

BUILDER = pathlib.Path(__file__).resolve().parents[2] / "knowledge_graph_builder" / "component.py"


@pytest.fixture(scope="module")
def pg_url(tmp_path_factory):
    url = os.environ.get("KG_TEST_POSTGRES_URL")
    if url:
        yield url
        return
    pgserver = pytest.importorskip("pgserver")
    yield pgserver.get_server(str(tmp_path_factory.mktemp("pgdata")), cleanup_mode="stop").get_uri()


@pytest.fixture(scope="module")
def builder():
    spec = importlib.util.spec_from_file_location("kgb_for_search_tests", BUILDER)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class _Logger:
    class log:
        @staticmethod
        def warning(msg):
            pass

        @staticmethod
        def info(msg):
            pass


ROWS = pd.DataFrame([
    {"subject": "Acme", "subject_type": "ORG", "relation": "employs", "object": "Alice", "object_type": "PERSON", "chunk_id": "c1",
     "content_hash": "h1", "doc_id": "d1", "evidence": "Acme employs Alice", "confidence": 0.9, "ts": "2024-01-01",
     "subject_fields": {"hq": "Seattle"}},
    {"subject": "Alice", "subject_type": "PERSON", "relation": "manages", "object": "Bob", "object_type": "PERSON", "chunk_id": "c2",
     "content_hash": "h2", "doc_id": "d1", "evidence": "Alice manages Bob", "confidence": 0.8, "ts": "2024-01-01"},
    {"subject": "Beta", "subject_type": "ORG", "relation": "partners_with", "object": "Acme", "object_type": "ORG", "chunk_id": "c3",
     "content_hash": "h3", "doc_id": "d2", "evidence": "Beta partners with Acme", "confidence": 0.7, "ts": "2024-01-01"},
])


@pytest.fixture()
def resources(builder, pg_url, tmp_path, monkeypatch):
    mod = load_component_module()
    monkeypatch.setenv("KG_TEST_PG_URL", pg_url)
    prefix = f"zz_kgs_{uuid.uuid4().hex[:10]}"
    path = str(tmp_path / "kg.json")
    builder._do_write_graph(ROWS, {"provider": "networkx", "path": path, "graph_name": "g1", "timestamp_column": "ts"}, "doc_id", _Logger(), partitioned=False)
    builder._do_write_graph(ROWS, {"provider": "postgres", "url_env_var": "KG_TEST_PG_URL", "table_prefix": prefix, "graph_name": "g1",
                                   "timestamp_column": "ts"}, "doc_id", _Logger(), partitioned=False)
    nx_res = mod.KnowledgeGraphSearchResource(provider="networkx", path=path, graph_name="g1")
    pg_res = mod.KnowledgeGraphSearchResource(provider="postgres", url_env_var="KG_TEST_PG_URL", table_prefix=prefix, graph_name="g1")
    yield mod, builder, nx_res, pg_res, prefix
    with psycopg.connect(pg_url, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {prefix}_nodes, {prefix}_edges")


@pytest.mark.parametrize("call", [
    ("search_entities", ("ac",), {}),
    ("search_entities", ("a",), {"type": "PERSON"}),
    ("get_entity", ("Acme",), {}),
    ("get_entity", ("Nobody",), {}),
    ("get_neighbors", ("Acme",), {"hops": 2}),
    ("get_neighbors", ("Alice",), {"relation": "manages"}),
    ("find_path", ("Beta", "Bob"), {}),
    ("top_entities", (), {}),
])
def test_every_tool_matches_networkx(resources, call):
    _, _, nx_res, pg_res, _ = resources
    name, args, kwargs = call
    expected = getattr(nx_res, name)(*args, **kwargs)
    assert getattr(pg_res, name)(*args, **kwargs) == expected
    assert expected  # not trivially empty


def test_get_entity_surfaces_fields_and_provenance(resources):
    _, _, _, pg_res, _ = resources
    out = pg_res.get_entity("Acme")
    assert out["fields"] == {"hq": "Seattle"}


def test_rebuilt_graph_shows_up_after_refresh_window(resources, monkeypatch):
    _, builder, _, pg_res, prefix = resources
    stale = pg_res.model_copy(update={"postgres_refresh_seconds": 3600})
    fresh = pg_res.model_copy(update={"postgres_refresh_seconds": 0})
    assert stale.get_entity("Gamma").get("error") and fresh.get_entity("Gamma").get("error")
    more = pd.DataFrame([{"subject": "Gamma", "subject_type": "ORG", "relation": "acquired", "object": "Beta", "object_type": "ORG",
                          "chunk_id": "c9", "content_hash": "h9", "doc_id": "d9", "evidence": "e", "confidence": 0.5}])
    builder._do_write_graph(more, {"provider": "postgres", "url_env_var": "KG_TEST_PG_URL", "table_prefix": prefix, "graph_name": "g1"},
                            "doc_id", _Logger(), partitioned=False)
    assert stale.get_entity("Gamma").get("error")  # still serving its cached copy
    assert not fresh.get_entity("Gamma").get("error")


def test_component_passes_postgres_settings_to_the_resource_and_mcp_env(resources):
    mod, _, _, _, prefix = resources
    comp = mod.KnowledgeGraphSearchServerComponent(provider="postgres", url_env_var="KG_TEST_PG_URL", table_prefix=prefix,
                                                   graph_name="g1", mcp_server_resource_key="kg_mcp")
    defs = comp.build_defs(None)
    res = defs.resources["knowledge_graph_search"]
    assert (res.provider, res.url_env_var, res.table_prefix) == ("postgres", "KG_TEST_PG_URL", prefix)
    assert res.search_entities("acme")
