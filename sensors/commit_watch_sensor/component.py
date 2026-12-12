"""CommitWatchSensorComponent.

Watches a GitHub branch/ref's HEAD commit SHA directly via GitHub's "get a single commit" endpoint
(`GET /repos/{repo}/commits/{ref}`) -- confirmed live (2026-12) that this is still the real, documented
endpoint and still returns a top-level `sha` -- one cheap API call per tick, cursor = raw SHA string.

This is a fundamentally different (and much less laggy) mechanism than `sensors/github_event_sensor` /
`sensors/gitlab_event_sensor`, which poll the Events API feed: that feed can lag behind a push by minutes,
while this sensor sees the branch head move as soon as GitHub updates it. Ported from a hand-rolled
`@dg.sensor` that did exactly this (one `requests.get`, `context.update_cursor(sha)`,
`asset_selection=AssetSelection.assets(...)`, tags naming the repo/sha) for a single hardcoded repo --
generalized here into a reusable, config-driven component.

New beyond that hand-rolled reference: `path_filter`, an optional glob (or comma-separated globs) that
skips a HEAD move when none of the changed files match. Confirmed live against the real GitHub API before
building this: the single-commit endpoint's own `files` list only covers that ONE commit vs its first
parent -- if more than one commit lands between two sensor ticks (easy to hit once `minimum_interval_seconds`
is 60+), filtering on just the latest commit's files would silently miss files touched by earlier commits in
the gap. So `path_filter` instead calls the Compare API, `GET /repos/{repo}/compare/{old_sha}...{new_sha}`,
using the *previous* cursor SHA as the base -- confirmed live that its `files` list is the full,
de-duplicated diff across every commit in between, which is what the filter actually needs. On the very
first tick there's no prior cursor to compare from, so the filter is skipped and that first observed SHA
just fires normally (matching every other cursor-based sensor in this repo, which can't filter a "since
never" window either). If the Compare API call itself fails for any reason, the filter fails OPEN (treats
it as a match) rather than silently suppressing a run a broken filter shouldn't be able to swallow.

`default_status` defaults to STOPPED, matching this component's closest siblings, `github_event_sensor` and
`gitlab_event_sensor` (both default STOPPED) -- not the generic "running" default used by other polling
sensors in this repo, because an external GitHub repo/token/ref needs to be deliberately configured before
this should start firing runs.
"""
import fnmatch
import os
from typing import List, Optional

import dagster as dg
from dagster import (
    AssetKey,
    AssetSelection,
    DefaultSensorStatus,
    RunRequest,
    SensorDefinition,
    SensorEvaluationContext,
    SkipReason,
)
from pydantic import Field


class CommitWatchSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a run when a GitHub branch/ref's HEAD commit SHA moves (not the laggier Events feed)."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: List[str] = Field(description="Slash-separated asset keys to materialize when the HEAD SHA moves.")
    github_repo: str = Field(description="GitHub repo in 'owner/name' form.")
    github_ref: str = Field(default="main", description="Branch, tag, or commit SHA to watch.")
    github_token_env_var: Optional[str] = Field(default="GITHUB_TOKEN", description="Env var with a GitHub PAT (or unset for public repos with rate-limited unauthed access).", json_schema_extra={"ui:widget": "env_var"})
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")
    path_filter: Optional[str] = Field(
        default=None,
        description=(
            "Optional glob, or comma-separated globs (e.g. 'docs/**,*.md'), matched against the changed file "
            "paths between the previous and new HEAD SHA (via GitHub's Compare API). When set, a HEAD move "
            "whose changed files all miss every pattern is skipped (the cursor still advances past it). "
            "Unset (the default) means every HEAD move fires, same as the original hand-rolled reference."
        ),
    )
    wait_for_check: Optional[str] = Field(
        default=None,
        description=(
            "Optional name of a GitHub check run (e.g. your deploy job's name, 'Dagster Serverless Deploy') that must "
            "succeed on the new HEAD before the sensor fires. Use it when the commit that moves HEAD is also what "
            "redeploys this code: without it the sensor can fire while the previous build is still running, and the "
            "run uses the old code. While the check is missing or in progress the sensor waits (the cursor stays put); "
            "if it fails, that commit is skipped. Reads the Checks API, or the Actions API when the token can't read checks "
            "(fine-grained tokens can't get Checks; give them Actions: read)."
        ),
    )
    api_base_url: str = Field(default="https://api.github.com", description="API base URL. Change for GitHub Enterprise Server.")
    request_timeout_seconds: int = Field(default=30, description="HTTP timeout for each GitHub API call.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Commit Watch Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        targets = [AssetKey.from_user_string(k) for k in self.asset_keys]

        def _headers():
            headers = {"Accept": "application/vnd.github+json"}
            tok = os.environ.get(_self.github_token_env_var, "") if _self.github_token_env_var else ""
            if tok:
                headers["Authorization"] = f"Bearer {tok}"
            return headers

        def _patterns():
            if not _self.path_filter:
                return []
            return [p.strip() for p in _self.path_filter.split(",") if p.strip()]

        def _changed_files_match(requests_mod, old_sha: str, new_sha: str) -> bool:
            """True if path_filter should let this HEAD move through. No patterns configured, or any
            error reaching the Compare API, both count as a match (fail open -- a broken filter must
            never be the reason a real rebuild never fires)."""
            patterns = _patterns()
            if not patterns:
                return True
            url = f"{_self.api_base_url}/repos/{_self.github_repo}/compare/{old_sha}...{new_sha}"
            try:
                resp = requests_mod.get(url, headers=_headers(), timeout=_self.request_timeout_seconds)
                resp.raise_for_status()
                files = resp.json().get("files", []) or []
            except Exception:
                return True
            paths = [f.get("filename", "") for f in files if f.get("filename")]
            if not paths:
                return True
            return any(fnmatch.fnmatch(path, pattern) for path in paths for pattern in patterns)

        def _state_of(items) -> str:
            if not items:
                return "pending"
            run = max(items, key=lambda r: r.get("started_at") or "")
            if run.get("status") != "completed":
                return "pending"
            return "success" if run.get("conclusion") in ("success", "neutral", "skipped") else "failed"

        def _named(item) -> bool:
            name = item.get("name") or ""
            return name == _self.wait_for_check or name.startswith(_self.wait_for_check + " (")  # matrix jobs: "Deploy (x)"

        def _actions_job_state(requests_mod, sha: str) -> str:
            """The same answer from the GitHub Actions API (a job of that name in a workflow run for sha). A fine-grained
            personal access token can't be given the Checks permission, but it can get Actions: read."""
            base = f"{_self.api_base_url}/repos/{_self.github_repo}/actions/runs"
            resp = requests_mod.get(base, headers=_headers(), params={"head_sha": sha, "per_page": 20},
                                    timeout=_self.request_timeout_seconds)
            resp.raise_for_status()
            jobs = []
            for run in resp.json().get("workflow_runs") or []:
                jr = requests_mod.get(f"{base}/{run['id']}/jobs", headers=_headers(), params={"filter": "latest"},
                                      timeout=_self.request_timeout_seconds)
                jr.raise_for_status()
                jobs += [j for j in (jr.json().get("jobs") or []) if _named(j)]
            return _state_of(jobs)

        def _check_state(requests_mod, sha: str) -> str:
            """'success', 'failed' or 'pending' for the wait_for_check check run on sha (the latest one wins). Reads the
            Checks API, and the Actions API when the token may not read checks (403/404)."""
            url = f"{_self.api_base_url}/repos/{_self.github_repo}/commits/{sha}/check-runs"
            resp = requests_mod.get(url, headers=_headers(), params={"check_name": _self.wait_for_check, "filter": "latest"},
                                    timeout=_self.request_timeout_seconds)
            if getattr(resp, "status_code", 200) in (403, 404):
                return _actions_job_state(requests_mod, sha)
            resp.raise_for_status()
            return _state_of([r for r in (resp.json().get("check_runs") or []) if _named(r)])

        def sensor_fn(context: SensorEvaluationContext, **_resources):
            try:
                import requests
            except ImportError:
                return SkipReason("requests not installed")
            url = f"{_self.api_base_url}/repos/{_self.github_repo}/commits/{_self.github_ref}"
            try:
                resp = requests.get(url, headers=_headers(), timeout=_self.request_timeout_seconds)
                resp.raise_for_status()
            except Exception as e:
                return SkipReason(f"GitHub error: {e}")
            sha = resp.json()["sha"]
            old_sha = context.cursor
            if sha == old_sha:
                return SkipReason(f"{_self.github_ref} is still at {sha[:7]}")
            if old_sha and not _changed_files_match(requests, old_sha, sha):
                context.update_cursor(sha)
                return SkipReason(f"{_self.github_ref} moved to {sha[:7]} but no changed file matched path_filter")
            if _self.wait_for_check:
                try:
                    state = _check_state(requests, sha)
                except Exception as e:
                    return SkipReason(f"waiting for check '{_self.wait_for_check}' on {sha[:7]}: GitHub error: {e}")
                if state == "pending":
                    return SkipReason(f"{_self.github_ref} moved to {sha[:7]}; waiting for check '{_self.wait_for_check}' to succeed")
                if state == "failed":
                    context.update_cursor(sha)
                    return SkipReason(f"check '{_self.wait_for_check}' failed on {sha[:7]}; not firing for this commit")
            context.update_cursor(sha)
            return RunRequest(
                run_key=sha,
                asset_selection=targets,
                tags={"github_repo": _self.github_repo, "github_ref": _self.github_ref, "github_sha": sha},
            )

        sensor_def = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else DefaultSensorStatus.STOPPED,
            asset_selection=AssetSelection.assets(*targets),
        )
        return dg.Definitions(sensors=[sensor_def])
