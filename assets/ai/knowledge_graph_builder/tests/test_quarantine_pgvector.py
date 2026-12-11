"""quarantine_source with provider: pgvector, against a stand-in psycopg that evaluates the
lookup over an in-memory table (chunk_id -> metadata), the shape write_vector_store writes."""
import sys
import types

import pandas as pd

from .conftest import load_component_module


def fake_psycopg(table: dict, seen: list):
    sql_mod = types.ModuleType("psycopg.sql")

    class _SQL:
        def __init__(self, text):
            self.text = text

        def format(self, *ident):
            seen.append((self.text, ident))
            return self

    sql_mod.SQL = _SQL
    sql_mod.Identifier = lambda *parts: ".".join(parts)

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, stmt, params):
            ids = params[0] if isinstance(params[0], list) else [params[0]]
            rows = [(i,) for i in ids if (table.get(i) or {}).get("feedback_quarantined") is True]
            if "= %s" in stmt.text:  # point lookup: one boolean
                rows = [(bool(rows),)] if params[0] in table else []
            return types.SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: rows[0] if rows else None)

    mod = types.ModuleType("psycopg")
    mod.connect = lambda url: _Conn()
    mod.sql = sql_mod
    return {"psycopg": mod, "psycopg.sql": sql_mod}


def test_pgvector_quarantine_source_drops_flagged_chunks(monkeypatch):
    mod = load_component_module()
    seen: list = []
    for k, v in fake_psycopg({"d1_0": {"feedback_quarantined": True}, "d2_0": {"feedback_quarantined": False}, "d3_0": {}}, seen).items():
        monkeypatch.setitem(sys.modules, k, v)
    monkeypatch.setenv("KB_URL", "postgresql://example/db")
    df = pd.DataFrame({"chunk_id": ["d1_0", "d2_0", "d3_0"], "chunk_text": ["a", "b", "c"]})
    log = types.SimpleNamespace(info=lambda *_: None, warning=lambda m: (_ for _ in ()).throw(AssertionError(m)))
    out = mod._drop_quarantined_chunks(df, {"provider": "pgvector", "collection_name": "public.kb", "api_key_env_var": "KB_URL"},
                                       types.SimpleNamespace(log=log))
    assert out["chunk_id"].tolist() == ["d2_0", "d3_0"]
    assert seen and seen[0][1] == ("public.kb",)


def test_pgvector_quarantine_source_without_url_filters_nothing(monkeypatch):
    mod = load_component_module()
    for k, v in fake_psycopg({"d1_0": {"feedback_quarantined": True}}, []).items():
        monkeypatch.setitem(sys.modules, k, v)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    warnings: list = []
    df = pd.DataFrame({"chunk_id": ["d1_0"], "chunk_text": ["a"]})
    out = mod._drop_quarantined_chunks(df, {"provider": "pgvector", "collection_name": "kb"},
                                       types.SimpleNamespace(log=types.SimpleNamespace(info=print, warning=warnings.append)))
    assert out["chunk_id"].tolist() == ["d1_0"] and warnings
