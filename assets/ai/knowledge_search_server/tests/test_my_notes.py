"""my_notes / my_shares: a person lists only their own notes and share requests. Real SQLite."""
import sqlite3

import pytest

AUD = ["everyone|Everyone"]


@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "notes.db"
    monkeypatch.setenv("NOTES_URL", f"sqlite:///{path.as_posix()}")
    return path


def _res(mod, **kw):
    base = dict(collection_name="kb", provider="faiss", scope_metadata_key="owner", remember_sql_url_env_var="NOTES_URL",
                share_audiences=AUD, share_approvers=["@acme.com"])
    return mod.KnowledgeSearchResource(**{**base, **kw})


def test_my_notes_lists_only_the_callers_notes_newest_first(mod, db):
    ann, bob = _res(mod, scope_user="ann@acme.com"), _res(mod, scope_user="bob@acme.com")
    first = ann.remember("first")["note_id"]
    bob.remember("bob's secret")
    with sqlite3.connect(db) as c:
        c.execute("UPDATE personal_notes SET created_at = '2026-01-01T00:00:00+00:00' WHERE id = ?", (first,))
    ann.remember("second")
    out = ann.my_notes()
    assert out["owner"] == "ann@acme.com"
    assert [n["note"] for n in out["notes"]] == ["second", "first"]
    assert {n["note"] for n in bob.my_notes()["notes"]} == {"bob's secret"}
    assert len(ann.my_notes(limit=1)["notes"]) == 1


def test_my_notes_needs_an_identity(mod, db):
    with pytest.raises(ValueError, match="don't know who is asking"):
        _res(mod).my_notes()


def test_a_forgotten_note_leaves_the_list(mod, db):
    ann = _res(mod, scope_user="ann@acme.com")
    nid = ann.remember("gone soon")["note_id"]
    ann.forget(nid)
    assert ann.my_notes()["notes"] == []


def test_my_shares_lists_only_the_callers_requests_with_their_status(mod, db):
    ann, bob = _res(mod, scope_user="ann@acme.com"), _res(mod, scope_user="bob@acme.com")
    a = ann.remember("ann note")["note_id"]
    b = bob.remember("bob note")["note_id"]
    rid = ann.share(a, "everyone")["request_id"]
    bob.share(b, "everyone")
    out = ann.my_shares()
    assert [(s["request_id"], s["status"], s["audience"], s["note_id"]) for s in out["shares"]] == [(rid, "pending", "everyone", a)]
    with sqlite3.connect(db) as c:
        c.execute("UPDATE hitl_requests SET status = 'approved', decided_by = 'lead@acme.com' WHERE id = ?", (rid,))
    assert ann.my_shares()["shares"][0]["status"] == "approved"
    assert ann.my_shares()["shares"][0]["decided_by"] == "lead@acme.com"


def test_my_shares_is_off_without_audiences(mod, db):
    with pytest.raises(ValueError, match="not configured"):
        _res(mod, scope_user="ann@acme.com", share_audiences=[]).my_shares()
