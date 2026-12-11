"""Graph-only chunks are point-checked against a pgvector table's feedback_quarantined flag."""
import importlib.util
import pathlib
import sys
import types


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("hybrid_kss_component", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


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


def test_graph_only_chunk_quarantine_reads_pgvector(monkeypatch):
    mod = _load()
    for k, v in fake_psycopg({"q_0": {"feedback_quarantined": True}, "ok_0": {"feedback_quarantined": False}}, []).items():
        monkeypatch.setitem(sys.modules, k, v)
    monkeypatch.setenv("KB_URL", "postgresql://example/db")
    cls = next(v for v in vars(mod).values() if isinstance(v, type) and hasattr(v, "_graph_only_chunk_is_quarantined"))
    fake_self = types.SimpleNamespace(_vector_cfg=lambda: {"provider": "pgvector", "collection_name": "public.kb", "api_key_env_var": "KB_URL"})
    check = cls._graph_only_chunk_is_quarantined
    assert check(fake_self, "q_0") is True
    assert check(fake_self, "ok_0") is False
    assert check(fake_self, "missing_0") is False
    monkeypatch.delenv("KB_URL")
    assert check(fake_self, "q_0") is False  # no URL: best effort, never fails search
