"""Promotion: share(note_id, audience) files a request on the review site's tables; the sensor applies decided ones
(approved -> the note's owner becomes the audience). Plus group membership (scope_groups_query) in search. Real SQLite."""
import json
import sqlite3

import dagster as dg
import pytest

AUD = ["team:exec|Exec team", "everyone|Everyone"]


@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "notes.db"
    monkeypatch.setenv("NOTES_URL", f"sqlite:///{path.as_posix()}")
    return path


def _res(mod, **kw):
    base = dict(collection_name="kb", provider="faiss", scope_metadata_key="owner", remember_sql_url_env_var="NOTES_URL",
                share_audiences=AUD, share_approvers=["@acme.com"])
    return mod.KnowledgeSearchResource(**{**base, **kw})


def _q(path, sql, args=()):
    with sqlite3.connect(path) as c:
        return c.execute(sql, args).fetchall()


def _decide(path, rid, status, by):  # what the review site does when a reviewer votes
    with sqlite3.connect(path) as c:
        c.execute("UPDATE hitl_requests SET status = ?, decided_by = ?, decided_at = '2026-12-18T00:00:00+00:00' WHERE id = ?", (status, by, rid))


def test_share_files_a_review_request_and_changes_nothing(mod, db):
    ann = _res(mod, scope_user="ann@acme.com")
    nid = ann.remember("Q1 plan: hire two SREs")["note_id"]
    out = ann.share(nid, "Team:Exec")
    assert out["status"] == "pending" and out["request_id"] == f"note_share:{nid}:team:exec"
    req = dict(zip(["source", "title", "context", "approvers", "fingerprint", "status"],
                   _q(db, "SELECT source, title, context, approvers, fingerprint, status FROM hitl_requests")[0]))
    assert req["source"] == "note_share" and req["title"] == "Share a note with Exec team"
    assert req["context"] == "Q1 plan: hire two SREs" and json.loads(req["approvers"]) == ["@acme.com"]
    assert json.loads(req["fingerprint"]) == {"owner": "ann@acme.com", "audience": "team:exec"} and req["status"] == "pending"
    assert _q(db, "SELECT owner FROM personal_notes") == [("ann@acme.com",)]          # still private
    assert _q(db, "SELECT actor, action FROM hitl_events") == [("ann@acme.com", "requested")]
    assert ann.share(nid, "team:exec")["note"] == "already waiting for review"         # no duplicate


def test_only_your_own_notes_and_listed_audiences(mod, db):
    nid = _res(mod, scope_user="ann@acme.com").remember("mine")["note_id"]
    with pytest.raises(ValueError, match="only share your own"):
        _res(mod, scope_user="bob@acme.com").share(nid, "everyone")
    with pytest.raises(ValueError, match="not one of"):
        _res(mod, scope_user="ann@acme.com").share(nid, "team:sales")
    with pytest.raises(ValueError, match="don't know who is asking"):
        _res(mod).share(nid, "everyone")
    with pytest.raises(ValueError, match="not configured"):
        _res(mod, scope_user="ann@acme.com", share_audiences=[]).share(nid, "everyone")


def test_approved_moves_the_owner_rejected_and_self_approved_do_not(mod, db):
    ann = _res(mod, scope_user="ann@acme.com")
    a, b, c = (ann.remember(t)["note_id"] for t in ("approve me", "reject me", "self-approve me"))
    ra, rb, rc = (ann.share(n, "everyone")["request_id"] for n in (a, b, c))
    _decide(db, ra, "approved", "lead@acme.com")
    _decide(db, rb, "rejected", "lead@acme.com")
    _decide(db, rc, "approved", "Ann@Acme.com")
    done = ann.apply_shares()
    assert len(done) == 3
    owners = dict(_q(db, "SELECT note, owner FROM personal_notes"))
    assert owners == {"approve me": "everyone", "reject me": "ann@acme.com", "self-approve me": "ann@acme.com"}
    status = dict(_q(db, "SELECT id, status FROM hitl_requests"))
    assert (status[ra], status[rb], status[rc]) == ("approved", "rejected", "rejected")
    assert _q(db, "SELECT count(*) FROM hitl_requests WHERE applied_at IS NULL") == [(0,)]
    assert ann.apply_shares() == []                                                     # applied once


def test_deleted_note_is_stale_and_reshare_reopens(mod, db):
    ann = _res(mod, scope_user="ann@acme.com")
    nid = ann.remember("gone soon")["note_id"]
    rid = ann.share(nid, "everyone")["request_id"]
    ann.forget(nid)
    _decide(db, rid, "approved", "lead@acme.com")
    ann.apply_shares()
    assert dict(_q(db, "SELECT id, status FROM hitl_requests"))[rid] == "stale"
    nid2 = ann.remember("ask twice")["note_id"]
    rid2 = ann.share(nid2, "everyone")["request_id"]
    _decide(db, rid2, "rejected", "lead@acme.com")
    ann.apply_shares()
    assert ann.share(nid2, "everyone")["status"] == "pending"
    assert _q(db, "SELECT status, applied_at FROM hitl_requests WHERE id = ?", (rid2,)) == [("pending", None)]


def test_groups_widen_search_and_fail_closed(mod, db, monkeypatch):
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE team_members (email TEXT, team TEXT)")
        c.executemany("INSERT INTO team_members VALUES (?, ?)", [("Ann@Acme.com", "exec"), ("bob@acme.com", "sales")])
    q = "SELECT 'team:' || team FROM team_members WHERE lower(email) = :user"
    r = _res(mod, scope_groups_query=q)
    assert r.scope_groups("ann@acme.com") == ["team:exec"] and r.scope_groups("bob@acme.com") == ["team:sales"]
    assert r.scope_groups(None) == [] and r.scope_groups("{tag.x}") == []
    assert _res(mod, scope_groups_query="SELECT nope FROM missing_table").scope_groups("ann@acme.com") == []
    rows = [("exec-1", "team:exec"), ("sales-1", "team:sales"), ("ann-1", "ann@acme.com"), ("open-1", None)]
    monkeypatch.setattr(mod, "_embed_query", lambda *a, **k: [1.0, 0.0])
    monkeypatch.setattr(mod, "_query_vector_store", lambda e, **kw: [
        {"id": i, "metadata": {"chunk_id": i, "owner": o, "chunk_text": i}, "document": None, "score": 0.1} for i, o in rows])
    got = lambda who: sorted(ch["chunk_id"] for ch in _res(mod, scope_groups_query=q, scope_user=who).search("q", top_k=10)["chunks"])
    assert got("ann@acme.com") == ["ann-1", "exec-1", "open-1"]
    assert got("bob@acme.com") == ["open-1", "sales-1"]
    assert got(None) == ["open-1"]


def test_component_wires_share_and_its_sensor(mod, db):
    c = mod.KnowledgeSearchServerComponent(collection_name="kb", provider="faiss", mcp_server_resource_key="kb_mcp",
                                           scope_metadata_key="owner", remember_sql_url_env_var="NOTES_URL",
                                           share_audiences=AUD, share_approvers=["@acme.com"],
                                           scope_groups_query="SELECT 'team:' || team FROM team_members WHERE lower(email) = :user")
    defs = c.build_defs(None)
    env = defs.resources["kb_mcp"].env
    assert json.loads(env["KNOWLEDGE_SEARCH_SHARE_AUDIENCES_JSON"]) == AUD and json.loads(env["KNOWLEDGE_SEARCH_SHARE_APPROVERS_JSON"]) == ["@acme.com"]
    assert env["KNOWLEDGE_SEARCH_SHARE_REQUESTS_TABLE"] == "hitl_requests" and "team_members" in env["KNOWLEDGE_SEARCH_SCOPE_GROUPS_QUERY"]
    sensor = defs.sensors[0]
    assert sensor.name == f"{c.resource_key}_note_shares"
    ann = _res(mod, scope_user="ann@acme.com")
    rid = ann.share(ann.remember("ship it")["note_id"], "everyone")["request_id"]
    _decide(db, rid, "approved", "lead@acme.com")
    result = sensor(dg.build_sensor_context())
    assert "owner is now everyone" in str(getattr(result, "skip_message", result))
    assert _q(db, "SELECT owner FROM personal_notes") == [("everyone",)]


def test_component_validation(mod):
    with pytest.raises(ValueError, match="needs remember_sql_url_env_var"):
        mod.KnowledgeSearchServerComponent(collection_name="kb", scope_metadata_key="owner", share_audiences=AUD)
    with pytest.raises(ValueError, match="needs scope_metadata_key"):
        mod.KnowledgeSearchServerComponent(collection_name="kb", scope_groups_query="SELECT 1")
    with pytest.raises(ValueError, match="not valid"):
        mod.KnowledgeSearchServerComponent(collection_name="kb", scope_metadata_key="owner", remember_sql_url_env_var="X",
                                           share_audiences=AUD, share_requests_table="bad;table")


def test_mcp_offers_share_only_when_configured(mod):
    pytest.importorskip("mcp")
    import asyncio
    names = lambda r: {t.name for t in asyncio.run(mod.build_mcp_server(r).list_tools())}
    assert "share" in names(_res(mod))
    assert "share" not in names(_res(mod, share_audiences=[]))
