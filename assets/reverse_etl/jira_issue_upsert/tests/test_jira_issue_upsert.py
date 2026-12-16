"""Regression tests for JiraIssueUpsertComponent, focused on the optional
assignee support (`assignee_column` / `assignee_lookup`). All Jira traffic goes
through `FakeJiraResource` (conftest.py) -- no network."""
import pandas as pd
import pytest
import dagster as dg

from .conftest import FakeJiraResource, load_component_module, make_upstream_asset


@pytest.fixture()
def mod():
    return load_component_module()


ALICE = {"accountId": "acc-alice", "displayName": "Alice Smith", "emailAddress": "alice@example.com", "active": True}
ALICE2 = {"accountId": "acc-alice2", "displayName": "Alice Smithers", "emailAddress": "alice.s@example.com", "active": True}
BOB_A = {"accountId": "acc-bob-a", "displayName": "Bob Jones", "emailAddress": "bob.a@example.com", "active": True}
BOB_B = {"accountId": "acc-bob-b", "displayName": "Bob Jones", "emailAddress": "bob.b@example.com", "active": True}
GONE = {"accountId": "acc-gone", "displayName": "Gone User", "emailAddress": "gone@example.com", "active": False}


def _component(mod, **kw):
    attrs = dict(
        asset_name="jira_mirror", upstream_asset_key="upstream_rows", project_key="SCRATCH",
        key_column="id", summary_column="title",
    )
    attrs.update(kw)
    return mod.JiraIssueUpsertComponent(**attrs)


def _run(component, df, jira):
    asset_def = list(component.build_defs(context=None).assets)[0]
    result = dg.materialize([asset_def, make_upstream_asset("upstream_rows", df)], resources={"jira": jira})
    assert result.success
    raw = result.asset_materializations_for_node("jira_mirror")[0].metadata
    return {k: (v.value if hasattr(v, "value") else v) for k, v in raw.items()}


def test_default_never_sets_assignee_or_searches(mod):
    jira = FakeJiraResource(users=[ALICE])
    df = pd.DataFrame([{"id": 1, "title": "a", "owner": "alice@example.com"}])
    md = _run(_component(mod), df, jira)
    assert jira.create_calls[0]["assignee_account_id"] is None
    assert jira.http_gets == []
    assert "rows_assigned" not in md and "assignee_unresolved" not in md
    assert md["rows_created"] == 1


def test_account_id_mode_uses_value_directly(mod):
    jira = FakeJiraResource(existing_issues=[{"key": "SCRATCH-1", "fields": {"labels": ["dagsterkey-2"]}}])
    df = pd.DataFrame([
        {"id": 1, "title": "new", "owner": "acc-123"},
        {"id": 2, "title": "existing", "owner": "acc-456"},
        {"id": 3, "title": "blank", "owner": None},
    ])
    md = _run(_component(mod, assignee_column="owner"), df, jira)
    assert [c["assignee_account_id"] for c in jira.create_calls] == ["acc-123", None]
    assert jira.update_calls == [{"key": "SCRATCH-1", "summary": "existing", "assignee_account_id": "acc-456"}]
    assert jira.http_gets == []
    assert md["rows_assigned"] == 2
    assert md["assignee_unresolved"] == []


def test_search_mode_exact_unique_match_by_email_and_display_name(mod):
    jira = FakeJiraResource(users=[ALICE, ALICE2])
    df = pd.DataFrame([
        {"id": 1, "title": "by email", "owner": "ALICE@example.com"},
        {"id": 2, "title": "by name", "owner": "alice smith"},  # substring of 'Alice Smithers' too -- exact wins
    ])
    md = _run(_component(mod, assignee_column="owner", assignee_lookup="search"), df, jira)
    assert [c["assignee_account_id"] for c in jira.create_calls] == ["acc-alice", "acc-alice"]
    assert all(path == "/rest/api/3/user/search" for path, _ in jira.http_gets)
    assert {p["query"] for _, p in jira.http_gets} == {"ALICE@example.com", "alice smith"}
    assert md["rows_assigned"] == 2
    assert md["assignee_unresolved"] == []


def test_search_mode_ambiguous_no_match_and_inactive_left_unassigned(mod):
    jira = FakeJiraResource(users=[BOB_A, BOB_B, GONE, ALICE])
    df = pd.DataFrame([
        {"id": 1, "title": "ambiguous", "owner": "Bob Jones"},
        {"id": 2, "title": "partial only", "owner": "Ali"},
        {"id": 3, "title": "nobody", "owner": "zed@example.com"},
        {"id": 4, "title": "inactive", "owner": "gone@example.com"},
    ])
    md = _run(_component(mod, assignee_column="owner", assignee_lookup="search"), df, jira)
    assert [c["assignee_account_id"] for c in jira.create_calls] == [None, None, None, None]
    assert md["rows_created"] == 4
    assert md["rows_assigned"] == 0
    reasons = {r["key"]: r for r in md["assignee_unresolved"]}
    assert set(reasons) == {"1", "2", "3", "4"}
    assert reasons["1"]["reason"].startswith("ambiguous")
    assert reasons["1"]["assignee"] == "Bob Jones"
    assert reasons["2"]["reason"].startswith("no user exactly matches")
    assert reasons["3"]["reason"].startswith("no user exactly matches")
    assert reasons["4"]["reason"].startswith("only inactive")


def test_search_mode_update_without_match_leaves_existing_assignee_alone(mod):
    jira = FakeJiraResource(
        existing_issues=[{"key": "SCRATCH-9", "fields": {"labels": ["dagsterkey-1"]}}], users=[],
    )
    df = pd.DataFrame([{"id": 1, "title": "t", "owner": "unknown person"}])
    md = _run(_component(mod, assignee_column="owner", assignee_lookup="search"), df, jira)
    assert jira.update_calls[0]["assignee_account_id"] is None  # not passed -> field untouched
    assert md["assignee_unresolved"][0]["key"] == "1"


def test_search_lookups_are_cached_per_run(mod):
    jira = FakeJiraResource(users=[ALICE])
    df = pd.DataFrame([
        {"id": i, "title": f"t{i}", "owner": owner}
        for i, owner in enumerate(["alice@example.com", "Alice@Example.com", "alice@example.com", "nobody"])
    ])
    md = _run(_component(mod, assignee_column="owner", assignee_lookup="search"), df, jira)
    assert len(jira.http_gets) == 2  # one per distinct (case-insensitive) value
    assert md["rows_assigned"] == 3

    # A new run starts with a fresh cache.
    jira.http_gets.clear()
    _run(_component(mod, assignee_column="owner", assignee_lookup="search"), df, jira)
    assert len(jira.http_gets) == 2


def test_search_http_failure_is_recorded_not_raised(mod):
    jira = FakeJiraResource(search_error=RuntimeError("HTTP 503"))
    df = pd.DataFrame([{"id": 1, "title": "t", "owner": "alice@example.com"}])
    md = _run(_component(mod, assignee_column="owner", assignee_lookup="search"), df, jira)
    assert jira.create_calls[0]["assignee_account_id"] is None
    assert "user search failed" in md["assignee_unresolved"][0]["reason"]
    assert "HTTP 503" in md["assignee_unresolved"][0]["reason"]


def test_missing_assignee_column_fails(mod):
    jira = FakeJiraResource()
    df = pd.DataFrame([{"id": 1, "title": "t"}])
    asset_def = list(_component(mod, assignee_column="owner").build_defs(context=None).assets)[0]
    result = dg.materialize(
        [asset_def, make_upstream_asset("upstream_rows", df)], resources={"jira": jira}, raise_on_error=False,
    )
    assert not result.success


def test_invalid_assignee_lookup_rejected(mod):
    with pytest.raises(Exception, match="assignee_lookup"):
        _component(mod, assignee_column="owner", assignee_lookup="email")


def test_resolver_unit_exact_match_only(mod):
    jira = FakeJiraResource(users=[ALICE, ALICE2])
    assert mod._resolve_assignee_by_search(jira, "alice.s@example.com") == ("acc-alice2", None)
    acc, reason = mod._resolve_assignee_by_search(jira, "alice")
    assert acc is None and "no user exactly matches" in reason


# --- output DataFrame (issue keys per row) and due dates ---------------------

def _run_out(component, df, jira):
    asset_def = list(component.build_defs(context=None).assets)[0]
    result = dg.materialize([asset_def, make_upstream_asset("upstream_rows", df)], resources={"jira": jira})
    assert result.success
    raw = result.asset_materializations_for_node("jira_mirror")[0].metadata
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in raw.items()}
    return result.output_for_node("jira_mirror"), md


def test_output_has_issue_key_id_url_and_action_per_row(mod):
    jira = FakeJiraResource(existing_issues=[{"id": "9001", "key": "SCRATCH-1", "fields": {"labels": ["dagsterkey-2"]}}])
    df = pd.DataFrame([
        {"id": "1", "title": "new"},
        {"id": "2", "title": "existing"},
        {"id": float("nan"), "title": "no key"},
    ])
    out, md = _run_out(_component(mod), df, jira)
    assert list(out.columns) == ["row_index", "dagster_key", "issue_key", "issue_id", "issue_url", "action", "detail"]
    assert out["action"].tolist() == ["created", "updated", "skipped"]
    assert out["issue_key"].tolist()[:2] == ["SCRATCH-101", "SCRATCH-1"]
    assert out["issue_id"].tolist()[:2] == ["10101", "9001"]
    assert out["issue_url"].tolist()[:2] == [
        "https://acme.atlassian.net/browse/SCRATCH-101", "https://acme.atlassian.net/browse/SCRATCH-1",
    ]
    assert out["dagster_key"].tolist()[:2] == ["1", "2"]
    assert out["row_index"].tolist() == [0, 1, 2]
    assert "null id" in out["detail"][2]
    # metadata keys unchanged, plus rows_skipped
    assert (md["rows_created"], md["rows_updated"], md["rows_upserted"], md["rows_skipped"]) == (1, 1, 2, 1)


def test_output_rows_beyond_batch_size_are_skipped(mod):
    jira = FakeJiraResource()
    df = pd.DataFrame([{"id": i, "title": f"t{i}"} for i in range(3)])
    out, md = _run_out(_component(mod, batch_size=2), df, jira)
    assert out["action"].tolist() == ["created", "created", "skipped"]
    assert "batch_size=2" in out["detail"][2]
    assert md["rows_created"] == 2


def test_output_without_base_url_leaves_url_empty(mod):
    jira = FakeJiraResource(base_url=None)
    out, _ = _run_out(_component(mod), pd.DataFrame([{"id": "a", "title": "t"}]), jira)
    assert out["issue_key"][0] == "SCRATCH-101" and out["issue_url"][0] is None


def test_empty_upstream_returns_empty_frame(mod):
    jira = FakeJiraResource()
    out, md = _run_out(_component(mod), pd.DataFrame(columns=["id", "title"]), jira)
    assert len(out) == 0 and "issue_key" in out.columns
    assert md["rows_upserted"] == 0


def test_due_date_column_sets_duedate(mod):
    jira = FakeJiraResource(existing_issues=[{"id": "5", "key": "SCRATCH-5", "fields": {"labels": ["dagsterkey-b"]}}])
    df = pd.DataFrame([
        {"id": "a", "title": "new", "due": "2026-12-31"},
        {"id": "b", "title": "existing", "due": pd.Timestamp("2027-01-15 13:45")},
        {"id": "c", "title": "blank", "due": None},
        {"id": "d", "title": "junk", "due": "not a date"},
    ])
    out, md = _run_out(_component(mod, due_date_column="due"), df, jira)
    assert [c["extra_fields"] for c in jira.create_calls] == [{"duedate": "2026-12-31"}, None, None]
    assert jira.update_calls[0]["extra_fields"] == {"duedate": "2027-01-15"}
    assert [r["key"] for r in md["due_date_invalid"]] == ["d"]
    assert out["action"].tolist() == ["created", "updated", "created", "created"]


def test_default_config_sends_no_due_date(mod):
    jira = FakeJiraResource()
    md = _run(_component(mod), pd.DataFrame([{"id": 1, "title": "t", "due": "2026-01-01"}]), jira)
    assert jira.create_calls[0]["extra_fields"] is None
    assert "due_date_invalid" not in md
