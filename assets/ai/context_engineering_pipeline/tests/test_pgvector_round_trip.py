"""write_vector_store provider='pgvector' -> knowledge_search_server's search, against a real local Postgres
with the vector extension (pgserver bundles both). Skipped where pgserver or psycopg isn't installed."""
import importlib.util
import logging
import pathlib

import pandas as pd
import pytest

pgserver = pytest.importorskip("pgserver")
pytest.importorskip("psycopg")

HERE = pathlib.Path(__file__).resolve().parent.parent
ROOT = HERE.parent.parent.parent


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Ctx:
    log = logging.getLogger("test_pgvector")


def _frame(rows):
    return pd.DataFrame(
        [{"chunk_id": c, "chunk_text": t, "embedding": e, "source_id": s, "url": f"https://docs/{s}"} for c, t, e, s in rows]
    )


def test_write_resync_and_search(tmp_path, monkeypatch):
    cep = _load("cep_pgv", HERE / "component.py")
    kss = _load("kss_pgv", ROOT / "assets" / "ai" / "knowledge_search_server" / "component.py")
    srv = pgserver.get_server(str(tmp_path / "pg"), cleanup_mode="stop")
    monkeypatch.setenv("KB_DB_URL", srv.get_uri())
    step = {"op": "write_vector_store", "provider": "pgvector", "collection_name": "public.kb", "api_key_env_var": "KB_DB_URL"}

    cep._do_write_vector_store(
        _frame([("a1", "partitions", [1, 0, 0], "a"), ("a2", "old chunk", [0, 1, 0], "a"), ("b1", "sensors", [0, 0, 1], "b")]),
        step, "source_id", _Ctx(),
    )
    # Document "a" shrinks to one chunk: replace_sources removes a2 and leaves document "b" alone.
    cep._do_write_vector_store(_frame([("a1", "partitions v2", [1, 0.1, 0], "a")]), step, "source_id", _Ctx())

    hits = kss._query_vector_store(
        [1, 0, 0], provider="pgvector", connection_string=None, collection_name="public.kb", top_k=5, api_key_env_var="KB_DB_URL",
    )
    assert [h["id"] for h in hits] == ["a1", "b1"]
    assert hits[0]["document"] == "partitions v2"
    assert hits[0]["metadata"]["url"] == "https://docs/a"
    assert hits[0]["score"] < hits[1]["score"]  # cosine distance: nearest first
