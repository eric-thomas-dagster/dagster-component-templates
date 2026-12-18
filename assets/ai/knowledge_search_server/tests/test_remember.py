"""remember / forget: personal notes saved under the caller's server-fixed identity, against a real SQLite table."""
import asyncio
import sqlite3

import pytest


@pytest.fixture()
def notes(tmp_path, monkeypatch):
    path = tmp_path / "notes.db"
    monkeypatch.setenv("NOTES_URL", f"sqlite:///{path.as_posix()}")
    return path


def _res(mod, **kw):
    base = dict(collection_name="kb", provider="lancedb", scope_metadata_key="owner", remember_sql_url_env_var="NOTES_URL")
    return mod.KnowledgeSearchResource(**{**base, **kw})


def _rows(path):
    with sqlite3.connect(path) as c:
        return c.execute("SELECT owner, note, run_id FROM personal_notes ORDER BY created_at").fetchall()


def test_remember_saves_under_the_callers_identity(mod, notes):
    out = _res(mod, scope_user=" Ann@Acme.com", run_id="r1").remember("  I prefer weekly summaries  ")
    assert out["saved"] and out["owner"] == "ann@acme.com" and len(out["note_id"]) == 32
    assert _rows(notes) == [("ann@acme.com", "I prefer weekly summaries", "r1")]


def test_no_identity_saves_nothing(mod, notes):
    for user in (None, "", "{tag.chat/user}"):
        with pytest.raises(ValueError, match="don't know who is asking"):
            _res(mod, scope_user=user).remember("x")
    assert not notes.exists() or _rows(notes) == []


def test_in_process_caller_overrides(mod, notes):
    _res(mod, scope_user="ann@acme.com").remember("bob's note", scope_user="bob@acme.com")
    assert _rows(notes)[0][0] == "bob@acme.com"


def test_forget_only_deletes_your_own(mod, notes):
    nid = _res(mod, scope_user="ann@acme.com").remember("mine")["note_id"]
    assert _res(mod, scope_user="bob@acme.com").forget(nid)["deleted"] is False
    assert len(_rows(notes)) == 1
    assert _res(mod, scope_user="ann@acme.com").forget(nid)["deleted"] is True
    assert _rows(notes) == []


def test_note_and_config_checks(mod, notes, monkeypatch):
    r = _res(mod, scope_user="ann@acme.com")
    with pytest.raises(ValueError, match="empty"):
        r.remember("   ")
    with pytest.raises(ValueError, match="under 2000"):
        r.remember("x" * 2001)
    with pytest.raises(ValueError, match="not configured"):
        _res(mod, scope_user="a@b.c", remember_sql_url_env_var=None).remember("x")
    with pytest.raises(ValueError, match="per-user scoping"):
        _res(mod, scope_user="a@b.c", scope_metadata_key=None).remember("x")
    with pytest.raises(ValueError, match="not a valid table"):
        _res(mod, scope_user="a@b.c", remember_table="t; drop table x").remember("x")
    monkeypatch.delenv("NOTES_URL")
    with pytest.raises(ValueError, match="NOTES_URL"):
        r.remember("x")


def _tool_names(mod, res):
    tools = asyncio.run(mod.build_mcp_server(res).list_tools())
    return {t.name for t in tools}


def test_mcp_offers_remember_only_when_configured(mod, notes):
    assert {"remember", "forget", "search_knowledge"} <= _tool_names(mod, _res(mod, scope_user="ann@acme.com"))
    assert "remember" not in _tool_names(mod, _res(mod, remember_sql_url_env_var=None))
    assert "remember" not in _tool_names(mod, _res(mod, scope_metadata_key=None))


def test_component_wires_remember(mod):
    c = mod.KnowledgeSearchServerComponent(collection_name="kb", provider="lancedb", mcp_server_resource_key="kb_mcp",
                                           scope_metadata_key="owner", scope_user_template="{tag.chat/user}",
                                           remember_sql_url_env_var="NOTES_URL", remember_table="ctx.notes")
    defs = c.build_defs(None)
    srv = defs.resources["kb_mcp"]
    assert srv.env["KNOWLEDGE_SEARCH_REMEMBER_SQL_URL_ENV_VAR"] == "NOTES_URL"
    assert srv.env["KNOWLEDGE_SEARCH_REMEMBER_TABLE"] == "ctx.notes"
    assert "NOTES_URL" in srv.live_env_passthrough
    assert defs.resources[c.resource_key].remember_table == "ctx.notes"
    with pytest.raises(Exception, match="needs scope_metadata_key"):
        mod.KnowledgeSearchServerComponent(collection_name="kb", remember_sql_url_env_var="NOTES_URL")


def test_main_reads_remember_env(mod, notes, monkeypatch):
    seen = {}
    monkeypatch.setattr(mod, "build_mcp_server", lambda r, identity=None: seen.setdefault("r", r) and type("S", (), {"run": lambda self, transport: None})())
    for k, v in {"KNOWLEDGE_SEARCH_COLLECTION_NAME": "kb", "KNOWLEDGE_SEARCH_PROVIDER": "lancedb",
                 "KNOWLEDGE_SEARCH_SCOPE_KEY": "owner", "KNOWLEDGE_SEARCH_SCOPE_USER": "ann@acme.com",
                 "KNOWLEDGE_SEARCH_REMEMBER_SQL_URL_ENV_VAR": "NOTES_URL"}.items():
        monkeypatch.setenv(k, v)
    mod.main([])
    seen["r"].remember("from main")
    assert _rows(notes)[0][:2] == ("ann@acme.com", "from main")
