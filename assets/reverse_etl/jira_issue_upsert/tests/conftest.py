"""Shared test helpers for JiraIssueUpsertComponent.

Loads component.py directly via importlib so tests don't require the parent
package to be pip-installed. `FakeJiraResource` stands in for `JiraResource`
(the real Jira Cloud REST API): it exposes the same methods the component calls
(`iter_search_issues`, `create_issue`, `update_issue`, `transition_issue`, and the
`_get` HTTP helper used for `/rest/api/3/user/search`), records every call, and
never touches the network.
"""
import importlib.util
import pathlib
from types import ModuleType

import dagster as dg


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("jira_issue_upsert_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def make_upstream_asset(name: str, df):
    @dg.asset(name=name)
    def _upstream():
        return df
    return _upstream


class FakeJiraResource:
    """In-memory Jira. `users` backs the mocked `GET /rest/api/3/user/search`
    endpoint (substring match on displayName/emailAddress, like Jira's fuzzy
    search -- so the component's own exact-match filtering is what's tested)."""

    def __init__(self, existing_issues=None, users=None, search_error=None, base_url="https://acme.atlassian.net"):
        self.base_url = base_url
        self.issues = [dict(i) for i in (existing_issues or [])]
        self.users = list(users or [])
        self.search_error = search_error
        self.http_gets = []  # (path, params)
        self.create_calls = []
        self.update_calls = []
        self.transition_calls = []
        self._next = 100

    # --- mocked HTTP layer (same signature as JiraResource._get) ---
    def _get(self, path, **params):
        self.http_gets.append((path, dict(params)))
        if path == "/rest/api/3/user/search":
            if self.search_error:
                raise self.search_error
            q = params.get("query", "").lower()
            return [
                u for u in self.users
                if q in str(u.get("displayName", "")).lower() or q in str(u.get("emailAddress", "")).lower()
            ]
        raise AssertionError(f"unexpected GET {path}")

    def iter_search_issues(self, jql, fields=None):
        yield from (dict(i) for i in self.issues)

    def create_issue(self, project_key, summary, description="", issue_type="Task", labels=None,
                     assignee_account_id=None, priority=None, extra_fields=None):
        self.create_calls.append({
            "project_key": project_key, "summary": summary, "labels": labels,
            "assignee_account_id": assignee_account_id, "priority": priority, "extra_fields": extra_fields,
        })
        self._next += 1
        issue = {"id": str(10000 + self._next), "key": f"{project_key}-{self._next}", "fields": {"labels": labels}}
        self.issues.append(issue)
        return issue

    def update_issue(self, key, summary=None, description=None, labels=None,
                     assignee_account_id=None, priority=None, extra_fields=None):
        call = {"key": key, "summary": summary, "assignee_account_id": assignee_account_id}
        if extra_fields is not None:
            call["extra_fields"] = extra_fields
        self.update_calls.append(call)

    def transition_issue(self, key, transition_name, comment=""):
        self.transition_calls.append((key, transition_name))
