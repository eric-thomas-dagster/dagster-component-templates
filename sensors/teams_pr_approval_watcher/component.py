"""TeamsPrApprovalWatcherComponent.

The Teams analog of `slack_pr_approval_watcher`: watches the Teams channel messages
`sensors/github_pull_request_agent_sensor` (platform='teams') posts, and when an allowlisted
person reacts, records a GitHub review through a SECOND identity (GitHub blocks a PR's own author
approving it), refuses to approve while checks are failing, and -- only for branches under
`branch_prefix`, and only once the reviewer has approved and checks pass -- optionally merges.

No shared state file: pending messages are discovered by scanning the Teams channel for
`_dagster_pr_review`-tagged Adaptive Card attachments (the same correlation mechanism
`github_pull_request_agent_sensor` posts with, and `teams_approval_gate`'s own `message_metadata`
correlation mode uses), and already-resolved messages / already-shown errors are tracked in this
sensor's own Dagster-native cursor, not a document two sensors could race on rewriting.

Unlike the Slack version, no reaction is pre-seeded on the posted message and no bot identity is
excluded from vote-counting: a delegated Teams token has no bot-only identity the way Slack's
`auth.test` gives one, so (same choice `teams_approval_gate` already makes) only an explicit
`approver_allowlist` on the posted card keeps a random reaction from counting as a vote.
"""
import json
import os
import time
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


# BEGIN github PR scope (inlined per component; keep copies identical -- see tests/test_github_pr_scope_drift.py)
# Repo-scoped GitHub pull-request operations: read, propose a targeted-edit fix, assess risk deterministically,
# review (COMMENT always, APPROVE only when low risk and under a second identity), and merge when ready. Every
# function takes its config explicitly (repo/token/api_base_url/...) rather than reading a global settings object,
# so it's a pure, independently testable unit -- copied verbatim into assets/ai/github_pr_tools,
# sensors/slack_pr_approval_watcher, and sensors/github_pull_request_agent_sensor (whichever of these functions
# each file actually needs).
class GithubPrScopeError(Exception):
    pass


def _gh_safe_path(path: str) -> str:
    path = path.strip().lstrip("/")
    if ".." in path.split("/") or path.startswith(".git/"):
        raise GithubPrScopeError(f"Invalid path: {path!r}")
    return path


def _gh_call(method: str, repo: str, path: str, *, token: str, api_base_url: str, **kwargs) -> Any:
    import requests
    resp = requests.request(
        method,
        f"{api_base_url}/repos/{repo}{path}",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
        timeout=30,
        **kwargs,
    )
    if resp.status_code >= 400:
        raise GithubPrScopeError(f"GitHub {method} {path} failed ({resp.status_code}): {resp.text[:300]}")
    return resp.json() if resp.content else {}


def _gh_checks(repo: str, sha: str, *, token: str, api_base_url: str) -> Dict[str, Any]:
    runs = _gh_call("GET", repo, f"/commits/{sha}/check-runs", token=token, api_base_url=api_base_url)["check_runs"]
    statuses = {r["name"]: (r["conclusion"] or r["status"]) for r in runs}
    if not statuses:
        return {"state": "none", "runs": {}}
    if any(v in ("failure", "cancelled", "timed_out") for v in statuses.values()):
        state = "failing"
    elif all(v == "success" for v in statuses.values()):
        state = "passing"
    else:
        state = "pending"
    return {"state": state, "runs": statuses}


_GH_CLOUD_URL_RE = r"https://[A-Za-z0-9.-]*dagster\.cloud/[^\s)>\]\"']+"


def _gh_find_branch_deployment_url(texts: List[str]) -> Optional[str]:
    """The Dagster+ branch deployment link in texts the Dagster Cloud GitHub Action posts, if any. A link that
    names a deployment is preferred over a generic one (docs, the org home page)."""
    import re
    found = []
    for text in texts:
        for match in re.findall(_GH_CLOUD_URL_RE, text or ""):
            url = match.rstrip(".,;")
            if "/docs" in url or "/settings" in url:
                continue
            found.append(url)
    for url in found:
        if re.search(r"/[^/]+--[^/]+|branch|/prod/|/deployment", url):
            return url
    return found[0] if found else None


def _gh_branch_deployment_url(repo: str, number: int, head_sha: str, *, token: str, api_base_url: str) -> Optional[str]:
    """Look in the PR's comments, check runs and commit statuses for the branch deployment link the Dagster Cloud
    GitHub Action posts -- so an agent (or a person reading its review comment) can jump straight to the branch
    deployment a PR is running against, without a separate 'post the link' step: it's just part of what
    get_pull_request returns."""
    texts: List[str] = []
    for c in _gh_call("GET", repo, f"/issues/{int(number)}/comments", token=token, api_base_url=api_base_url, params={"per_page": 100}):
        texts.append(c.get("body") or "")
    for run in _gh_call("GET", repo, f"/commits/{head_sha}/check-runs", token=token, api_base_url=api_base_url)["check_runs"]:
        out = run.get("output") or {}
        texts += [run.get("details_url") or "", out.get("summary") or "", out.get("text") or ""]
    for st in _gh_call("GET", repo, f"/commits/{head_sha}/statuses", token=token, api_base_url=api_base_url):
        texts += [st.get("target_url") or "", st.get("description") or ""]
    return _gh_find_branch_deployment_url(texts)


def _gh_path_matches(path: str, pattern: str) -> bool:
    """A path-like pattern (ends with '/', one or more segments, e.g. 'src/' or
    'assets/ai/github_pr_tools/') matches if those segments appear anywhere as a CONTIGUOUS run
    of directory segments in the path, not just at the root -- a monorepo's projects commonly
    live in a subfolder (e.g. 'hooli-basics/src/orders.py'), where the original
    root-anchored-only path.startswith(pattern) matched nothing. A filename-like pattern (no
    trailing '/') matches the file's own basename (so 'Dockerfile'/'README' match at any depth
    too) as well as a root-level prefix (keeps 'requirements' matching 'requirements.txt' at the
    repo root, 'pyproject.toml' matching itself)."""
    segments = path.split("/")
    if pattern.endswith("/"):
        pat_segments = pattern.rstrip("/").split("/")
        dir_segments = segments[:-1]
        n = len(pat_segments)
        return any(dir_segments[i:i + n] == pat_segments for i in range(len(dir_segments) - n + 1))
    basename = segments[-1]
    return basename.startswith(pattern) or path.startswith(pattern)


def _gh_path_matches_any(path: str, patterns) -> bool:
    return any(_gh_path_matches(path, p) for p in patterns)


def _gh_get_pull_request(repo: str, number: int, *, token: str, api_base_url: str, required_branch_prefix: Optional[str] = None, exclude_paths=()) -> Dict[str, Any]:
    pr = _gh_call("GET", repo, f"/pulls/{int(number)}", token=token, api_base_url=api_base_url)
    if required_branch_prefix and not pr["head"]["ref"].startswith(required_branch_prefix):
        raise GithubPrScopeError(f"PR #{number} is on {pr['head']['ref']!r}, not a {required_branch_prefix!r} branch; refusing.")
    files = _gh_call("GET", repo, f"/pulls/{int(number)}/files", token=token, api_base_url=api_base_url, params={"per_page": 100})
    return {
        "number": pr["number"],
        "url": pr["html_url"],
        "title": pr["title"],
        "body": pr["body"],
        "author": pr["user"]["login"],
        "state": pr["state"],
        "merged": bool(pr.get("merged")),
        "head_sha": pr["head"]["sha"],
        "head_ref": pr["head"]["ref"],
        "base_ref": (pr.get("base") or {}).get("ref"),
        "files": [
            {
                "path": f["filename"], "status": f["status"], "additions": f["additions"],
                "deletions": f["deletions"], "patch": (f.get("patch") or "")[:6000],
            }
            for f in files
            if not _gh_path_matches_any(f["filename"], exclude_paths)
        ],
        "checks": _gh_checks(repo, pr["head"]["sha"], token=token, api_base_url=api_base_url),
        "branch_deployment_url": _gh_branch_deployment_url(repo, number, pr["head"]["sha"], token=token, api_base_url=api_base_url),
    }


def _gh_assess_risk(pr: Dict[str, Any], *, protected_paths, low_risk_paths, low_risk_max_files: int, low_risk_max_lines: int) -> Dict[str, Any]:
    """Deterministic risk level for a PR; a model may describe it but cannot change it."""
    reasons: List[str] = []
    files = pr["files"]
    changed = sum(f["additions"] + f["deletions"] for f in files)
    if len(files) > low_risk_max_files:
        reasons.append(f"changes {len(files)} files (limit {low_risk_max_files})")
    if changed > low_risk_max_lines:
        reasons.append(f"changes {changed} lines (limit {low_risk_max_lines})")
    for f in files:
        if _gh_path_matches_any(f["path"], protected_paths):
            reasons.append(f"touches protected path {f['path']}")
        elif not _gh_path_matches_any(f["path"], low_risk_paths):
            reasons.append(f"touches {f['path']}, outside the configured low-risk paths")
    if pr["checks"]["state"] != "passing":
        reasons.append(f"checks are {pr['checks']['state']}")
    if "Kind: improvement" in (pr.get("body") or ""):
        reasons.append("it is an improvement proposal, which changes behavior, so a person decides")
    return {"level": "low" if not reasons else "needs_human", "reasons": reasons, "changed_lines": changed}


def _gh_read_file(repo: str, path: str, ref: str, *, token: str, api_base_url: str) -> str:
    import base64
    item = _gh_call("GET", repo, f"/contents/{_gh_safe_path(path)}", token=token, api_base_url=api_base_url, params={"ref": ref})
    return base64.b64decode(item["content"]).decode("utf-8")


def _gh_propose_fix(
    repo: str, branch: str, title: str, body: str, files: List[Dict[str, Any]], *,
    base_branch: str, branch_prefix: str, protected_paths, max_files_per_fix: int,
    token: str, api_base_url: str, note: str = "", kind: str = "fix", practice_mode: bool = False,
    exclude_paths=(),
) -> Dict[str, Any]:
    import base64
    distinct_paths = {_gh_safe_path(f["path"]) for f in files} if files else set()
    if not files or len(distinct_paths) > max_files_per_fix:
        # Distinct PATHS, not the raw edit-entry count -- two {old, new} edits to the SAME file is one
        # file against this limit, matching what the error message itself says ("files").
        raise GithubPrScopeError(f"A fix changes between 1 and {max_files_per_fix} files.")
    for f in files:
        p = _gh_safe_path(f["path"])
        if _gh_path_matches_any(p, protected_paths):
            raise GithubPrScopeError(f"{p} is protected; agents may not change it.")
        if _gh_path_matches_any(p, exclude_paths):
            raise GithubPrScopeError(f"{p} is excluded (exclude_paths); agents may not change it.")
    wanted = distinct_paths
    for open_pr in _gh_call("GET", repo, "/pulls", token=token, api_base_url=api_base_url, params={"state": "open", "per_page": 50}):
        touched = {
            f["filename"]
            for f in _gh_call("GET", repo, f"/pulls/{open_pr['number']}/files", token=token, api_base_url=api_base_url, params={"per_page": 100})
        }
        if wanted & touched:
            raise GithubPrScopeError(
                f"PR #{open_pr['number']} ({open_pr['title']}) already changes {min(wanted & touched)}; "
                "do not open another for the same file."
            )
    if practice_mode:
        # Every validation above (file count, protected paths, duplicate-PR-file check) still runs --
        # practice mode only withholds the real branch/commit/PR creation, not the checks that would
        # have refused it anyway.
        return {"practice_mode": True, "would_open": "pull_request", "title": title, "files": sorted(wanted)}
    if branch.startswith(branch_prefix):
        # Idempotent prefixing: a model that re-uses an already-prefixed branch name it saw elsewhere
        # (e.g. list_open_pull_requests' own head_ref, "agent/fix-1") as THIS call's `branch` argument
        # must not come out doubled ("agent/agent-fix-1") -- strip branch_prefix before slugifying, not
        # after, since '/' in branch_prefix never survives slugifying into something re-matchable.
        branch = branch[len(branch_prefix):]
    slug = "".join(c if c.isalnum() or c in "-_" else "-" for c in branch)[:60].strip("-") or "fix"
    name = branch_prefix + slug
    base_sha = _gh_call("GET", repo, f"/git/ref/heads/{base_branch}", token=token, api_base_url=api_base_url)["object"]["sha"]
    _gh_call("POST", repo, "/git/refs", token=token, api_base_url=api_base_url, json={"ref": f"refs/heads/{name}", "sha": base_sha})
    try:
        # path -> {"content", "sha"} as last written to the NEW branch `name` IN THIS CALL. Read from
        # base_branch only the FIRST time a path is touched -- a second edit to the SAME path later in
        # this same call reads/writes against what THIS call already PUT to `name`, not a re-read of
        # (by-then-stale) base_branch, so it neither 409s nor silently drops the first edit's change.
        file_state: Dict[str, Dict[str, Optional[str]]] = {}
        for f in files:
            p = _gh_safe_path(f["path"])
            if p not in file_state:
                try:
                    existing = _gh_call("GET", repo, f"/contents/{p}", token=token, api_base_url=api_base_url, params={"ref": base_branch})
                    file_state[p] = {"content": base64.b64decode(existing["content"]).decode("utf-8"), "sha": existing["sha"]}
                except GithubPrScopeError:
                    file_state[p] = {"content": None, "sha": None}
            state = file_state[p]
            if "content" in f:
                content = f["content"]
            else:
                old, new = f.get("old"), f.get("new")
                if not old or new is None:
                    raise GithubPrScopeError(f"{p}: give either content, or old and new text.")
                current = state["content"]
                if current is None:
                    raise GithubPrScopeError(f"{p}: no such file on {base_branch}; give content for a new file.")
                if current.count(old) != 1:
                    raise GithubPrScopeError(f"{p}: the old text must appear exactly once (found {current.count(old)}).")
                content = current.replace(old, new)
            payload: Dict[str, Any] = {"message": title, "content": base64.b64encode(content.encode()).decode(), "branch": name}
            if state["sha"]:
                payload["sha"] = state["sha"]
            put_result = _gh_call("PUT", repo, f"/contents/{p}", token=token, api_base_url=api_base_url, json=payload)
            file_state[p] = {"content": content, "sha": (put_result.get("content") or {}).get("sha") or state["sha"]}
        footer = f"\n\n---\nOpened by an engineering agent. Kind: {kind}. {note}".rstrip()
        pr = _gh_call(
            "POST", repo, "/pulls", token=token, api_base_url=api_base_url,
            json={"title": title, "body": body + footer, "head": name, "base": base_branch},
        )
    except Exception:
        # A failed PUT or a failed PR creation leaves an orphan branch with no PR ever pointing at it --
        # delete it before re-raising, so the caller still sees the ORIGINAL failure, not a cleanup error.
        try:
            _gh_call("DELETE", repo, f"/git/refs/heads/{name}", token=token, api_base_url=api_base_url)
        except GithubPrScopeError:
            pass
        raise
    return {"number": pr["number"], "url": pr["html_url"], "branch": name}


def _gh_review_pull_request(
    repo: str, number: int, decision: str, body: str, *,
    token: str, reviewer_token: Optional[str], api_base_url: str,
    protected_paths, low_risk_paths, low_risk_max_files: int, low_risk_max_lines: int,
    required_branch_prefix: Optional[str] = None, exclude_paths=(),
) -> Dict[str, Any]:
    """COMMENT is always allowed. APPROVE only passes the deterministic risk rules, and is posted under the
    reviewer (second) identity -- GitHub blocks an author approving their own PR."""
    pr = _gh_get_pull_request(repo, number, token=token, api_base_url=api_base_url, required_branch_prefix=required_branch_prefix, exclude_paths=exclude_paths)
    risk = _gh_assess_risk(pr, protected_paths=protected_paths, low_risk_paths=low_risk_paths, low_risk_max_files=low_risk_max_files, low_risk_max_lines=low_risk_max_lines)
    decision = decision.upper()
    if decision not in ("COMMENT", "APPROVE"):
        raise GithubPrScopeError("decision must be COMMENT or APPROVE.")
    if decision == "APPROVE" and risk["level"] != "low":
        raise GithubPrScopeError("Not approved; a person must approve this one: " + "; ".join(risk["reasons"]))
    if decision == "APPROVE" and not reviewer_token:
        raise GithubPrScopeError("APPROVE requires a second GitHub identity (reviewer_token_env_var) -- GitHub blocks approving your own PR.")
    use_token = reviewer_token if decision == "APPROVE" else token
    _gh_call(
        "POST", repo, f"/pulls/{int(number)}/reviews", token=use_token, api_base_url=api_base_url,
        json={"event": decision, "body": body, "commit_id": pr["head_sha"]},
    )
    return {"number": number, "decision": decision, "risk": risk}


def _gh_approvals(repo: str, number: int, *, token: str, api_base_url: str) -> List[str]:
    reviews = _gh_call("GET", repo, f"/pulls/{int(number)}/reviews", token=token, api_base_url=api_base_url, params={"per_page": 100})
    latest: Dict[str, str] = {}
    for r in reviews:
        latest[r["user"]["login"]] = r["state"]
    return [u for u, state in latest.items() if state == "APPROVED"]


def _gh_human_decision(repo: str, number: int, approve: bool, by: str, *, token: str, reviewer_token: Optional[str], api_base_url: str) -> Dict[str, Any]:
    """Record a person's decision (e.g. made via a Slack reaction). Approval is refused while CI is failing, and
    always posted under the reviewer (second) identity."""
    pr = _gh_get_pull_request(repo, number, token=token, api_base_url=api_base_url)
    if pr["state"] != "open":
        raise GithubPrScopeError(f"PR #{number} is {pr['state']}.")
    if approve and pr["checks"]["state"] == "failing":
        raise GithubPrScopeError("CI is failing, so this was not approved.")
    if not reviewer_token:
        raise GithubPrScopeError("Recording a human decision requires a second GitHub identity (reviewer_token_env_var) -- GitHub blocks approving your own PR.")
    event = "APPROVE" if approve else "REQUEST_CHANGES"
    review_body = f"{'Approved' if approve else 'Changes requested'} by {by} in Slack."
    _gh_call(
        "POST", repo, f"/pulls/{int(number)}/reviews", token=reviewer_token, api_base_url=api_base_url,
        json={"event": event, "body": review_body, "commit_id": pr["head_sha"]},
    )
    return {"number": number, "decision": event}


def _gh_merge_if_ready(repo: str, number: int, *, branch_prefix: str, reviewer_login: Optional[str], token: str, api_base_url: str) -> Dict[str, Any]:
    """Squash-merge an agent PR that the second (reviewer) identity approved and whose checks pass. Only ever
    merges branches under `branch_prefix` -- never a human's own branch."""
    pr = _gh_get_pull_request(repo, number, token=token, api_base_url=api_base_url)
    if pr["state"] != "open":
        raise GithubPrScopeError(f"PR #{number} is {pr['state']}.")
    if not pr["head_ref"].startswith(branch_prefix):
        raise GithubPrScopeError("Only agent branches are merged automatically.")
    if not reviewer_login or reviewer_login not in _gh_approvals(repo, number, token=token, api_base_url=api_base_url):
        raise GithubPrScopeError("Not approved by the reviewer yet.")
    if pr["checks"]["state"] != "passing":
        raise GithubPrScopeError(f"Checks are {pr['checks']['state']}.")
    _gh_call("PUT", repo, f"/pulls/{int(number)}/merge", token=token, api_base_url=api_base_url, json={"merge_method": "squash", "sha": pr["head_sha"]})
    try:
        _gh_call("DELETE", repo, f"/git/refs/heads/{pr['head_ref']}", token=token, api_base_url=api_base_url)
    except GithubPrScopeError:
        pass
    return {"number": number, "merged": True}


def _gh_open_pull_requests(repo: str, *, token: str, api_base_url: str, branch_prefix: Optional[str] = None) -> List[Dict[str, Any]]:
    prs = _gh_call("GET", repo, "/pulls", token=token, api_base_url=api_base_url, params={"state": "open", "per_page": 50})
    return [
        {"number": p["number"], "head_sha": p["head"]["sha"], "head_ref": p["head"]["ref"], "title": p["title"], "url": p["html_url"], "author": p["user"]["login"], "body": p.get("body") or ""}
        for p in prs
        if not branch_prefix or p["head"]["ref"].startswith(branch_prefix)
    ]


def _gh_refresh_open_agent_prs(repo: str, *, branch_prefix: str, token: str, api_base_url: str) -> List[int]:
    """Bring every open agent-branch PR up to date with base_branch (GitHub's update-branch API, a merge-base-branch-
    into-head-branch operation) after a merge, so CI runs against the just-merged code instead of a stale base --
    never touches a human's own branch (branch_prefix-only)."""
    updated: List[int] = []
    for pr in _gh_call("GET", repo, "/pulls", token=token, api_base_url=api_base_url, params={"state": "open", "per_page": 50}):
        if not pr["head"]["ref"].startswith(branch_prefix):
            continue
        try:
            _gh_call(
                "PUT", repo, f"/pulls/{pr['number']}/update-branch", token=token, api_base_url=api_base_url,
                json={"expected_head_sha": pr["head"]["sha"]},
            )
            updated.append(pr["number"])
        except GithubPrScopeError:
            pass
    return updated
# END github PR scope


# BEGIN teams functions (inlined per component; keep copies identical, see tests/test_teams_functions.py)
class TeamsError(RuntimeError):
    """Microsoft refused a Teams call. `status` is the HTTP status and `code` its own word for why, such as "Forbidden"."""

    def __init__(self, doing: str, status: int, code: str = "", detail: str = ""):
        self.status, self.code = status, code
        super().__init__(f"Teams could not {doing}: {code or 'HTTP'} ({status})" + (f": {detail}" if detail else ""))


class TeamsRateLimited(TeamsError):
    """Teams asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, doing: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(doing, 429, "TooManyRequests", f"retry after {retry_after:g}s")


def _teams_sign_in(tenant_id: str, client_id: str, client_secret: str, refresh_token: str) -> dict:
    """Trade the refresh token for an access token. Microsoft lets an account post to a channel, but not an app by itself,
    so somebody signs in once as that account and this keeps it signed in. The answer can hold a new refresh_token."""
    import requests

    r = requests.post(
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
        data={"client_id": client_id, "client_secret": client_secret, "grant_type": "refresh_token", "refresh_token": refresh_token,
              "scope": "https://graph.microsoft.com/.default offline_access"},
        timeout=30,
    )
    if r.status_code >= 300:
        try:
            body = r.json()
        except ValueError:
            body = {}
        raise TeamsError("sign in", r.status_code, body.get("error") or "", (body.get("error_description") or "").split("\r\n")[0])
    return r.json()


class TeamsFunctions:
    """What a pipeline does with Microsoft Teams, the same everywhere: the Teams connection offers these, and each Teams step
    uses them.

    They raise TeamsError when Microsoft says no. When it asks for a pause of up to `longest_wait` seconds they wait and try
    once more; for a longer one they raise TeamsRateLimited. A message is HTML: `to_html` turns plain text into it."""

    longest_wait = 30

    def get_token(self) -> str:
        raise NotImplementedError

    def call(self, method: str, path: str, doing: str = "do that", headers: dict = None, **arguments) -> dict:
        """Any Microsoft Graph request: call("get", "/teams/<id>/channels"). `arguments` go to requests (json, params, data)."""
        import time

        import requests

        graph = "https://graph.microsoft.com/"
        url = path if path.startswith(graph) else f"{graph}v1.0/{path.lstrip('/')}"
        for attempt in (1, 2):
            r = getattr(requests, method)(url, headers={"Authorization": f"Bearer {self.get_token()}", **(headers or {})}, timeout=60, **arguments)
            if r.status_code < 300:
                return {} if r.status_code == 204 else r.json()
            if r.status_code != 429:
                try:
                    error = r.json().get("error") or {}
                except ValueError:
                    error = {}
                raise TeamsError(doing, r.status_code, error.get("code") or "", error.get("message") or "")
            try:
                pause = float(r.headers.get("Retry-After") or 1)
            except ValueError:
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise TeamsRateLimited(doing, pause)
            time.sleep(pause)

    def _pages(self, path: str, doing: str, page_size: int, max_pages: int):
        params = {"$top": min(max(page_size, 1), 50)}  # 50 is Microsoft's limit
        for _ in range(max(max_pages, 1)):
            body = self.call("get", path, doing, params=params)
            yield from body.get("value") or []
            path, params = body.get("@odata.nextLink"), None
            if not path:
                return

    @staticmethod
    def _messages(team_id: str, channel_id: str, *more: str) -> str:
        return "/".join((f"/teams/{team_id}/channels/{channel_id}/messages", *more))

    @staticmethod
    def to_html(text: str) -> str:
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\n", "<br>")

    def post_to_channel(self, team_id: str, channel_id: str, html: str, attachments: list = None) -> dict:
        """Start a conversation. The answer has its `id`, which `reply` and the rest take, and its `webUrl`."""
        message = {"body": {"contentType": "html", "content": html}, **({"attachments": attachments} if attachments else {})}
        return self.call("post", self._messages(team_id, channel_id), "post to the channel", json=message)

    def reply(self, team_id: str, channel_id: str, message_id: str, html: str, attachments: list = None) -> dict:
        message = {"body": {"contentType": "html", "content": html}, **({"attachments": attachments} if attachments else {})}
        return self.call("post", self._messages(team_id, channel_id, message_id, "replies"), "reply", json=message)

    def update_reply(self, team_id: str, channel_id: str, message_id: str, reply_id: str, html: str) -> None:
        """Change a reply. Needs the ChannelMessage.ReadWrite permission, where posting needs only ChannelMessage.Send."""
        self.call("patch", self._messages(team_id, channel_id, message_id, "replies", reply_id), "change the reply",
                  json={"body": {"contentType": "html", "content": html}})

    def iter_channel(self, team_id: str, channel_id: str, hours: float = None, page_size: int = 50, max_pages: int = 10):
        """The channel's messages, newest first, without their replies. `hours` stops at the first one older than that."""
        import re
        from datetime import datetime, timedelta, timezone

        since = datetime.now(timezone.utc) - timedelta(hours=hours) if hours is not None else None
        for message in self._pages(self._messages(team_id, channel_id), "read the channel", page_size, max_pages):
            created = message.get("createdDateTime")
            if since and created:
                # Microsoft writes 7 digits after the seconds. Python before 3.11 reads exactly 3 or 6.
                created = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], created.replace("Z", "+00:00"), count=1)
                if datetime.fromisoformat(created) < since:
                    return
            yield message

    def read_channel(self, team_id: str, channel_id: str, page_size: int = 50, max_pages: int = 10) -> list:
        return list(self.iter_channel(team_id, channel_id, None, page_size, max_pages))

    def read_message(self, team_id: str, channel_id: str, message_id: str) -> dict:
        return self.call("get", self._messages(team_id, channel_id, message_id), "read the message")

    def read_replies(self, team_id: str, channel_id: str, message_id: str, page_size: int = 50, max_pages: int = 10) -> list:
        return list(self._pages(self._messages(team_id, channel_id, message_id, "replies"), "read the replies", page_size, max_pages))

    def _react(self, action: str, doing: str, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str) -> None:
        message = (parent_id, "replies", message_id) if parent_id else (message_id,)
        self.call("post", self._messages(team_id, channel_id, *message, action), doing, json={"reactionType": reaction})

    def add_reaction(self, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str = None) -> None:
        """`reaction` is an emoji, or like, heart, laugh, surprised, sad or angry. `parent_id` is for a reply: the message it's under."""
        self._react("setReaction", "add the reaction", team_id, channel_id, message_id, reaction, parent_id)

    def remove_reaction(self, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str = None) -> None:
        self._react("unsetReaction", "remove the reaction", team_id, channel_id, message_id, reaction, parent_id)

    @staticmethod
    def reactions(message: dict) -> dict:
        """{reaction: [ids of who gave it]} of a message or reply that was read."""
        given = {}
        for r in message.get("reactions") or []:
            who = ((r.get("user") or {}).get("user") or {}).get("id")
            if who:
                given.setdefault(r.get("reactionType") or "", []).append(who)
        return given

    def user_email(self, user_id: str):
        """None when it can't be looked up. Needs the User.Read.All permission."""
        try:
            user = self.call("get", f"/users/{user_id}", "look up a person", params={"$select": "mail,userPrincipalName"})
        except Exception:  # noqa: BLE001 -- a message is worth handling without knowing its sender's address
            return None
        return user.get("mail") or user.get("userPrincipalName")

    def files_folder(self, team_id: str, channel_id: str) -> dict:
        """Where the channel's Files tab keeps its files, for `upload_file`."""
        return self.call("get", f"/teams/{team_id}/channels/{channel_id}/filesFolder", "find the channel's files")

    def upload_file(self, folder: dict, path: str, name: str = None, media_type: str = None) -> dict:
        """Put a file of up to 250 MB in a channel's `files_folder`. The answer has its `webUrl`, to link to in a message.
        Needs the Files.ReadWrite permission."""
        import os
        from urllib.parse import quote

        with open(path, "rb") as f:
            data = f.read()
        where = f"/drives/{folder['parentReference']['driveId']}/items/{folder['id']}:/{quote(name or os.path.basename(path))}:/content"
        return self.call("put", where, "upload the file", headers={"Content-Type": media_type or "application/octet-stream"}, data=data)
# END teams functions


# BEGIN kept sign-in (inlined per component; keep copies identical, see tests/test_kept_sign_in.py)
import threading as _threading

_SIGN_INS: dict = {}  # what was renewed in this process, for when there is nowhere else to keep it
_SIGN_IN_LOCK = _threading.RLock()
_SIGN_IN_PAUSE = 2.0  # seconds between looks at the storage; has to be longer than a write to it takes


def _stay_signed_in(ask, first_token, state_key=None, how=None, log=None, force=False):
    """Get an access token with the newest refresh token there is, for services that replace it at each renewal.

    `ask(refresh_token)` calls the service and returns its answer. `first_token`, from the environment variable, is the
    starting point. With a `state_key` the newest one is kept in Dagster's defs state storage, and
    an access token with more than half its life left is shared instead of renewed. `how` says how to renew without a
    secret in it, for mcp_token_refresher. `force` renews even when the access token is still good.

    One run at a time renews: it leaves a note in the storage first, and the others wait for its result. The storage has no
    real lock, so a run that is refused looks once more for a newer token before it gives up."""
    import hashlib
    import json
    import tempfile
    import time
    import uuid
    from pathlib import Path

    from dagster import DagsterInstance, get_dagster_logger

    log = log or get_dagster_logger()
    given = hashlib.sha256(first_token.encode("utf-8")).hexdigest()[:16] if first_token else None
    key, claim_key, me, began = state_key or given, f"{state_key}--renewing", uuid.uuid4().hex, time.time()
    storage = instance = None  # the storage needs its instance to stay alive
    if state_key:
        try:
            from dagster._core.storage.defs_state.base import DefsStateStorage
            storage = DefsStateStorage.get()
            if storage is None:  # another thread than the run's own
                instance = DagsterInstance.get()
                storage = instance.defs_state_storage
        except Exception:  # noqa: BLE001 -- an older Dagster, or no instance here
            storage = None
        if storage is None:
            log.warning(
                f"state_key={state_key!r}: this Dagster instance has no defs_state_storage, so a replaced refresh token is kept only "
                "until this process ends and the next run may have to sign in again. Dagster+ has one, and so does a local "
                "instance with DAGSTER_HOME set; runs on several machines need defs_state_storage in dagster.yaml."
            )

    def load(name):
        if storage is None:
            return _SIGN_INS.get(name) or {}
        version = storage.get_latest_version(name)
        if version is None:
            return {}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            storage.download_state_to_path(name, version, path)
            return json.loads(path.read_text(encoding="utf-8"))

    def save(name, value):
        if storage is None:
            _SIGN_INS[name] = value
            return
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            path.write_text(json.dumps(value), encoding="utf-8")
            storage.upload_state_from_path(name, uuid.uuid4().hex, path)

    def shared(kept):
        """The kept access token, when it is good for a while yet and comes from this sign-in."""
        left = kept.get("expires_at", 0) - time.time()
        if not state_key or (given and kept.get("started_from") != given) or not kept.get("access_token"):
            return None
        if force and kept.get("renewed_at", 0) < began:
            return None
        if left <= max(300, kept.get("lifetime", 0) / 2):
            return None
        return {"access_token": kept["access_token"], "refresh_token": kept["refresh_token"], "expires_in": int(left)}

    with _SIGN_IN_LOCK:
        kept = load(key)
        if shared(kept):
            return shared(kept)
        claimed = False
        try:
            # Also proves that the storage can be written to, before a token that works only once is used up.
            while storage is not None and time.time() < began + 60:
                claim = load(claim_key)
                if claim.get("by") == me:
                    claimed = True
                    break
                if claim.get("until", 0) <= time.time():
                    save(claim_key, {"by": me, "until": time.time() + 60})
                time.sleep(_SIGN_IN_PAUSE)
            kept = load(key)
            if shared(kept):
                return shared(kept)

            tokens = [kept.get("refresh_token"), first_token]
            if given and kept.get("started_from") not in (None, given):
                tokens.reverse()  # somebody signed in again and changed the variable
            tokens = [t for t in dict.fromkeys(tokens) if t]
            answer = refused = None
            while tokens and answer is None:
                token = tokens.pop(0)
                try:
                    answer = ask(token)
                    break
                except Exception as e:  # noqa: BLE001 -- sorted out below
                    status = getattr(e, "status", None) or getattr(getattr(e, "response", None), "status_code", None)
                    if not state_key or status not in (400, 401):
                        raise
                    refused = e
                for _ in range(5 if storage is not None else 0):  # did another run get there first?
                    newer = load(key)
                    if newer.get("refresh_token") != kept.get("refresh_token"):
                        if shared(newer):
                            return shared(newer)
                        kept = newer
                        tokens.insert(0, newer["refresh_token"])
                        break
                    time.sleep(_SIGN_IN_PAUSE)
            if answer is None:
                detail = getattr(getattr(refused, "response", None), "text", "") or str(refused or "there is no refresh token")
                raise RuntimeError(
                    f"The sign-in kept under state_key={state_key!r} no longer works ({detail[:200]}). Sign in to the service "
                    "again and put the new refresh token in this connection's environment variable: it is then used by itself."
                ) from refused

            lifetime = float(answer.get("expires_in") or 0)
            new = {
                "refresh_token": answer.get("refresh_token") or token,
                "access_token": answer.get("access_token"),
                "expires_at": time.time() + lifetime,
                "lifetime": lifetime,
                "renewed_at": time.time(),
                "started_from": given or kept.get("started_from"),
                "how": how or kept.get("how"),
            }
            for attempt in range(4):  # writers of other keys can undo this one, so look whether it is there
                try:
                    save(key, new)
                    if storage is not None:
                        time.sleep(_SIGN_IN_PAUSE / 4)
                    if load(key).get("renewed_at", 0) >= new["renewed_at"]:
                        break
                except Exception as e:  # noqa: BLE001 -- the access token still works, so this run can go on
                    log.warning(f"Keeping the new refresh token under state_key={state_key!r} failed, attempt {attempt + 1}: {e}")
                    time.sleep(_SIGN_IN_PAUSE)
            else:
                log.error(f"The new refresh token for state_key={state_key!r} could not be kept. The next run may need a new sign-in.")
            return answer
        finally:
            if claimed:
                try:
                    save(claim_key, {"by": None, "until": 0})
                except Exception:  # noqa: BLE001 -- it runs out by itself
                    pass
# END kept sign-in


# BEGIN teams login (inlined per component; keep copies identical, see tests/test_teams_functions.py)
def _oauth_state_path(state) -> str:
    return state.path(".teams_oauth_state.json")


def _get_teams_bearer(state, tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str,
                      state_key=None) -> str:
    """Sign in with what these variables hold. Microsoft can hand out a new refresh token on any sign-in: Dagster's storage keeps it
    under `state_key`, or else `state`, the step's own folder when it has one. If the kept one stops working, the variable's is tried."""
    import os
    from datetime import datetime, timezone

    names = (tenant_id_env, client_id_env, client_secret_env, refresh_token_env)
    tenant_id, client_id, client_secret, given = (os.environ.get(n) for n in names)
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise RuntimeError(
            f"Teams auth env vars not all set: {', '.join(missing)} missing. Register an app at https://portal.azure.com (Entra ID, "
            "App registrations) and sign in once as the account that posts: the README of teams_run_request_sensor, 'Auth', has the steps."
        )
    tokens = [given]
    if state is not None:
        try:
            kept = state.read_json(_oauth_state_path(state)).get("refresh_token") if state.exists(_oauth_state_path(state)) else None
        except Exception:  # noqa: BLE001 -- an unreadable file is as good as none
            kept = None
        if kept and kept != given:
            tokens.insert(0, kept)
    if state_key:
        def ask(newest):
            try:
                return _teams_sign_in(tenant_id, client_id, client_secret, newest)
            except TeamsError:
                if newest != given or len(tokens) == 1:
                    raise
                return _teams_sign_in(tenant_id, client_id, client_secret, tokens[0])  # the folder's, from before there was a state_key

        return _stay_signed_in(ask, given, state_key, how={
            "token_endpoint": f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token", "auth": "form",
            "client_id": client_id, "client_secret_env_var": client_secret_env, "needs_secret": True,
            "extra": {"scope": "https://graph.microsoft.com/.default offline_access"},
        })["access_token"]
    for token in tokens:
        try:
            answer = _teams_sign_in(tenant_id, client_id, client_secret, token)
            break
        except TeamsError:
            if token == given:
                raise
    new = answer.get("refresh_token")
    if state is not None and new and new != token:
        state.write_json(_oauth_state_path(state), {"refresh_token": new, "rotated_at": datetime.now(timezone.utc).isoformat()})
    return answer["access_token"]


def _teams(tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str, state=None,
           longest_wait: float = 30, state_key=None) -> TeamsFunctions:
    """The connection's functions, signed in with what these variables hold. A sensor has a minute per tick, so it waits less."""
    bearer = _get_teams_bearer(state, tenant_id_env, client_id_env, client_secret_env, refresh_token_env, state_key)
    teams = TeamsFunctions()
    teams.longest_wait, teams.get_token = longest_wait, lambda: bearer
    return teams
# END teams login

# BEGIN teams PR review metadata (inlined per component; keep copies identical -- see
# tests/test_teams_pr_review_metadata_drift.py)
# Posting + discovering PR-review Teams messages, with no shared file between the posting sensor
# (github_pull_request_agent_sensor) and the watching sensor (teams_pr_approval_watcher) -- the
# correlation (which PR a message is reviewing, and who's allowed to vote) rides inside an Adaptive
# Card attachment's content, since a plain Teams chatMessage has no hidden-metadata field the way
# Slack's chat.postMessage metadata param does (confirmed against Graph's own chatMessage resource
# reference, whose property list is closed) -- same mechanism teams_approval_gate's own
# message_metadata correlation mode uses. No reaction seeding on post (unlike the Slack version):
# a delegated Teams token has no bot-only identity to exclude from vote-counting the way Slack's
# bot_user_id does, so this mirrors teams_approval_gate's own choice not to pre-react either --
# reviewers pick their own reaction from Teams' native picker.
_TEAMS_PR_REVIEW_METADATA_KEY = "_dagster_pr_review"


def _post_teams_pr_review_message(teams, team_id: str, channel_id: str, text: str, event_payload: Dict[str, Any]) -> Dict[str, Any]:
    card = {
        "type": "AdaptiveCard",
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "version": "1.4",
        "body": [{"type": "TextBlock", "text": "Dagster PR review metadata", "isVisible": False}],
        _TEAMS_PR_REVIEW_METADATA_KEY: event_payload,
    }
    posted = teams.post_to_channel(team_id, channel_id, teams.to_html(text), attachments=[
        {"id": "1", "contentType": "application/vnd.microsoft.card.adaptive", "content": json.dumps(card)},
    ])
    return {"message_id": posted["id"], "team_id": team_id, "channel_id": channel_id}


def _extract_teams_pr_review_metadata(message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    for att in message.get("attachments") or []:
        if att.get("contentType") != "application/vnd.microsoft.card.adaptive":
            continue
        try:
            card = json.loads(att.get("content") or "{}")
        except Exception:  # noqa: BLE001
            continue
        if _TEAMS_PR_REVIEW_METADATA_KEY in card:
            return card[_TEAMS_PR_REVIEW_METADATA_KEY]
    return None


def _iter_teams_pr_review_messages(teams, team_id: str, channel_id: str, lookback_hours: float):
    """Yields {message_id, payload} for every message of the last `lookback_hours` that carries one, newest first."""
    for message in teams.iter_channel(team_id, channel_id, hours=lookback_hours):
        payload = _extract_teams_pr_review_metadata(message)
        if payload is not None:
            yield {"message_id": message["id"], "payload": payload}


def _fetch_teams_pr_review_votes(teams, team_id: str, channel_id: str, message_id: str, approve_reaction: str, reject_reaction: str, allowlist: Optional[List[str]]) -> Dict[str, List[str]]:
    given = teams.reactions(teams.read_message(team_id, channel_id, message_id))
    return {vote: sorted({who for who in given.get(reaction, []) if not allowlist or who in allowlist})
            for vote, reaction in (("approve", approve_reaction), ("reject", reject_reaction))}
# END teams PR review metadata


# BEGIN post-merge verification (inlined per component; this sensor's own addition, not shared
# with another component -- no drift test needed). Platform-agnostic Dagster+ GraphQL calls, byte-
# identical in spirit to slack_pr_approval_watcher's own copy.
def _dagster_plus_gql(deployment_url: str, token: str, query: str, variables: Dict[str, Any]) -> Dict[str, Any]:
    import requests
    resp = requests.post(
        deployment_url.rstrip("/") + "/graphql",
        json={"query": query, "variables": variables},
        headers={"Dagster-Cloud-Api-Token": token},
        timeout=60,
    )
    resp.raise_for_status()
    payload = resp.json()
    if payload.get("errors"):
        raise RuntimeError(f"Dagster+ GraphQL errors: {json.dumps(payload['errors'])[:500]}")
    return payload["data"]


def _start_verification(deployment_url: str, token: str, failed_run_id: str, post_merge_command: Optional[str]) -> Dict[str, Any]:
    import subprocess as _subprocess
    if post_merge_command:
        import shlex as _shlex
        cmd = _shlex.split(post_merge_command) if isinstance(post_merge_command, str) else post_merge_command
        done = _subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
        if done.returncode:
            return {"ok": False, "message": f"the deploy step failed, so I did not verify: {done.stderr.strip()[:200]}"}
    data = _dagster_plus_gql(
        deployment_url, token,
        "mutation($p:ReexecutionParams!){ launchRunReexecution(reexecutionParams:$p){ __typename "
        "... on LaunchRunSuccess { run { runId } } ... on PythonError { message } } }",
        {"p": {"parentRunId": failed_run_id, "strategy": "ALL_STEPS"}},
    )["launchRunReexecution"]
    if data["__typename"] != "LaunchRunSuccess":
        return {"ok": False, "message": f"I could not re-run {failed_run_id[:8]}: {data.get('message', data['__typename'])[:200]}"}
    return {"ok": True, "run_id": data["run"]["runId"]}


def _check_verification(deployment_url: str, token: str, entry: Dict[str, Any], timeout_minutes: int) -> Optional[Dict[str, Any]]:
    import time as _time_verify
    run_id = entry["run_id"]
    status = _dagster_plus_gql(
        deployment_url, token, "query($id:ID!){ runOrError(runId:$id){ ... on Run { status } } }", {"id": run_id},
    )["runOrError"].get("status")
    if status == "SUCCESS":
        return {"result": "fixed", "text": f"Verified: the re-run of {entry['failed_run'][:8]} succeeded, so the fix works."}
    if status in ("FAILURE", "CANCELED"):
        return {"result": "still_failing", "text": f"Still failing after the fix: re-run of {entry['failed_run'][:8]} {status.lower()}. A person needs to look."}
    if _time_verify.time() - entry["started"] > timeout_minutes * 60:
        return {"result": "timed_out", "text": f"I could not confirm the fix: the re-run of {entry['failed_run'][:8]} did not finish in {timeout_minutes} minutes."}
    return None


import re as _re_verify  # noqa: E402
_FAILED_RUN_IN_BODY = _re_verify.compile(
    r"(?:Fixes failed run|Run ID)[^0-9a-f]*([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})",
    _re_verify.IGNORECASE,
)
# END post-merge verification


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class TeamsPrApprovalWatcherComponent(dg.Component, dg.Model, dg.Resolvable):
    """Watches `sensors/github_pull_request_agent_sensor` (platform='teams')'s posted PR-review messages for a
    reaction; when an allowlisted person reacts, records a GitHub review through a second identity, refuses to
    approve while checks fail, and (only for `branch_prefix` branches, only once approved and checks pass)
    optionally merges."""

    sensor_name: str = Field(default="teams_pr_approval_watcher", description="Unique sensor name.")
    repo: str = Field(description="GitHub repository to act on, 'owner/repo'. Must match the repo sensors/github_pull_request_agent_sensor watches.")
    token_env_var: str = Field(default="GITHUB_TOKEN", description="Env var holding the primary GitHub token (reads, checks CI).", json_schema_extra={"ui:widget": "env_var"})
    reviewer_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a SECOND GitHub token (a distinct bot/user identity with write access) -- required to actually record an approval. GitHub blocks a PR's own author approving it.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    reviewer_login: Optional[str] = Field(default=None, description="The reviewer (second) identity's GitHub username -- checked before merging, to confirm THAT identity (not just anyone) approved.")
    api_base_url: str = Field(default="https://api.github.com", description="API base URL. Change for GitHub Enterprise Server.")
    branch_prefix: str = Field(default="agent/", description="Only branches with this prefix are ever merged automatically.")

    teams_team_id: str = Field(description="The SAME Teams team id sensors/github_pull_request_agent_sensor (platform='teams') posts to.")
    teams_channel_id: str = Field(description="The SAME Teams channel id sensors/github_pull_request_agent_sensor (platform='teams') posts to.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(default="TEAMS_REFRESH_TOKEN", description="Env var holding the OAuth refresh token.", json_schema_extra={"ui:widget": "env_var"})
    teams_state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    history_lookback_hours: float = Field(default=168.0, description="How far back (hours) to scan the channel for still-open PR-review messages.")
    post_branch_deployment_link: bool = Field(
        default=True,
        description=(
            "Post 'A branch deployment of this change is ready to test: <link>' once in a PR's Teams thread, "
            "when the PR has a Dagster+ branch deployment link and is NOT low risk (per protected_paths / low_risk_paths / "
            "low_risk_max_files / low_risk_max_lines below), so a person approving in Teams can try the change first."
        ),
    )
    protected_paths: List[str] = Field(
        default_factory=lambda: [".github/", "pyproject.toml", "requirements", "Dockerfile", "setup."],
        description="Risk assessment for post_branch_deployment_link: a PR touching one of these paths is not low risk. Same matching convention and defaults as github_pr_tools' protected_paths.",
    )
    low_risk_paths: List[str] = Field(
        default_factory=lambda: ["src/", "tests/", "docs/", "README"],
        description="Risk assessment for post_branch_deployment_link: a PR changing only these paths (within the size limits, checks passing) is low risk and gets no link. Same convention and defaults as github_pr_tools' low_risk_paths.",
    )
    low_risk_max_files: int = Field(default=2, description="Risk assessment for post_branch_deployment_link: max changed files for a low-risk PR.")
    low_risk_max_lines: int = Field(default=30, description="Risk assessment for post_branch_deployment_link: max changed lines (additions + deletions) for a low-risk PR.")
    auto_merge: bool = Field(default=False, description="When True, squash-merge automatically once the reviewer identity has approved and checks pass (still gated by branch_prefix).")
    refresh_other_agent_prs_after_merge: bool = Field(
        default=True,
        description=(
            "After auto_merge successfully merges a PR, bring every OTHER open branch_prefix PR up to date "
            "with the new base_branch (GitHub's update-branch API) so their CI runs against the just-merged "
            "code instead of a stale base, the same reconciliation github_pr_tools' refresh_open_agent_prs "
            "tool does manually. Best-effort -- a PR that can't be updated (e.g. a real merge conflict) is "
            "skipped, never raised. Ignored when auto_merge is false."
        ),
    )
    skip_in_branch_deployments: bool = Field(
        default=True,
        description=(
            "Skip every tick while running inside a Dagster+ branch deployment "
            "(DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor "
            "alongside the full deployment's -- without this, a branch deployment double-posts Teams replies "
            "and double-records GitHub reviews/merges for the same vote."
        ),
    )

    verify_after_merge: bool = Field(
        default=False,
        description=(
            "After auto_merge merges a PR, look for 'Fixes failed run <uuid>' or 'Run ID: <uuid>' in the "
            "PR body (the same convention failed_run_agent_sensor's launched fixer asset should put there) "
            "and re-execute that failed run (Dagster's launchRunReexecution, ALL_STEPS strategy) against the "
            "just-merged code, then post pass/fail/timeout in the PR's Teams thread once it resolves -- "
            "'the fix worked' is then something this sensor confirms, not something it assumes. Requires "
            "dagster_url and dagster_cloud_api_token_env_var. Ignored when auto_merge is false, since there's "
            "nothing to verify until a merge actually happens."
        ),
    )
    post_merge_command: Optional[str] = Field(
        default=None,
        description=(
            "Only used when verify_after_merge is true. An optional shell command run once, right before "
            "launching the verification re-run -- e.g. a deploy/redeploy step so the re-run actually executes "
            "against the just-merged code instead of whatever was already running. A non-zero exit skips "
            "verification and reports the failure in the thread instead."
        ),
    )
    dagster_url: Optional[str] = Field(
        default=None,
        description="Base Dagster(+) URL (e.g. 'https://org.dagster.cloud/prod'). Required when verify_after_merge is true -- both for the GraphQL endpoint (<dagster_url>/graphql) and for building run links in Teams messages.",
    )
    dagster_cloud_api_token_env_var: str = Field(
        default="DAGSTER_CLOUD_API_TOKEN",
        description="Only used when verify_after_merge is true. Env var holding a Dagster+ API token with permission to launch runs in this deployment.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    verify_timeout_minutes: int = Field(
        default=30,
        description="Only used when verify_after_merge is true. Give up waiting for the verification re-run after this many minutes and report a timeout instead of a pass/fail.",
    )

    minimum_interval_seconds: int = Field(default=30, description="Sensor cadence -- how often to poll Teams + GitHub.")
    default_status: str = Field(default="RUNNING", description="'RUNNING' or 'STOPPED'.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Teams Pr Approval Watcher", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"})
        repo = self.repo
        token_env_var = self.token_env_var
        reviewer_token_env_var = self.reviewer_token_env_var
        reviewer_login = self.reviewer_login
        api_base_url = self.api_base_url
        branch_prefix = self.branch_prefix
        team_id = self.teams_team_id
        channel_id = self.teams_channel_id
        tenant_env, client_env, secret_env, refresh_env = (
            self.teams_tenant_id_env_var, self.teams_client_id_env_var,
            self.teams_client_secret_env_var, self.teams_refresh_token_env_var,
        )
        teams_state_key = self.teams_state_key
        history_lookback_hours = self.history_lookback_hours
        auto_merge = self.auto_merge
        refresh_other_agent_prs_after_merge = self.refresh_other_agent_prs_after_merge
        skip_in_branch_deployments = self.skip_in_branch_deployments
        verify_after_merge = self.verify_after_merge
        post_merge_command = self.post_merge_command
        dagster_url = self.dagster_url
        dagster_cloud_api_token_env_var = self.dagster_cloud_api_token_env_var
        verify_timeout_minutes = self.verify_timeout_minutes
        post_branch_deployment_link = self.post_branch_deployment_link
        risk_config = dict(
            protected_paths=list(self.protected_paths), low_risk_paths=list(self.low_risk_paths),
            low_risk_max_files=self.low_risk_max_files, low_risk_max_lines=self.low_risk_max_lines,
        )

        def sensor_fn(context: dg.SensorEvaluationContext, **_resources):
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")
            token = os.environ.get(token_env_var, "")
            reviewer_token = os.environ.get(reviewer_token_env_var) if reviewer_token_env_var else None
            if not token:
                return dg.SkipReason(f"{token_env_var} not set")

            try:
                teams = _teams(tenant_env, client_env, secret_env, refresh_env, longest_wait=2, state_key=teams_state_key)
            except Exception as e:  # noqa: BLE001
                return dg.SkipReason(f"Teams auth failed: {e}")

            try:
                cur = json.loads(context.cursor) if context.cursor else {}
            except Exception:  # noqa: BLE001
                cur = {}
            resolved_ids = set(cur.get("resolved_ids") or [])
            last_error = dict(cur.get("last_error") or {})
            verifying = dict(cur.get("verifying") or {})
            branch_links = list(cur.get("branch_links") or [])

            actions: List[str] = []

            def say(message_id: str, text: str) -> bool:
                try:
                    teams.reply(team_id, channel_id, message_id, teams.to_html(text))
                    return True
                except Exception:  # noqa: BLE001
                    return False

            # Poll every in-flight post-merge verification FIRST, regardless of whether this tick
            # finds any new pending PR-review messages.
            verification_resolved: List[str] = []
            if verifying:
                for mid in list(verifying.keys()):
                    try:
                        outcome = _check_verification(dagster_url, os.environ.get(dagster_cloud_api_token_env_var, ""), verifying[mid], verify_timeout_minutes)
                    except Exception as e:  # noqa: BLE001
                        outcome = None
                        if last_error.get(mid) != str(e):
                            last_error[mid] = str(e)
                            say(mid, f"Could not check the verification re-run: {e}")
                    if outcome is not None:
                        say(mid, outcome["text"])
                        actions.append(f"verification {outcome['result']}")
                        del verifying[mid]
                        verification_resolved.append(mid)

            try:
                pending = [item for item in _iter_teams_pr_review_messages(teams, team_id, channel_id, history_lookback_hours) if item["message_id"] not in resolved_ids]
            except Exception as e:  # noqa: BLE001
                pending = []
                actions.append(f"Teams channel scan failed: {e}")

            if not pending:
                resolved_ids = resolved_ids | set(verification_resolved)
                new_cursor = json.dumps({
                    "resolved_ids": sorted(resolved_ids)[-500:],
                    "last_error": {k: v for k, v in last_error.items() if k not in resolved_ids},
                    "verifying": verifying,
                    "branch_links": branch_links[-500:],
                })
                return dg.SensorResult(
                    skip_reason="; ".join(actions) if actions else "no open PR-review messages in the scanned window",
                    cursor=new_cursor,
                )

            newly_resolved: List[str] = []

            for item in pending:
                mid, payload = item["message_id"], item["payload"]
                number = payload.get("pr_number")
                if number is None:
                    continue
                try:
                    pr = _gh_get_pull_request(repo, number, token=token, api_base_url=api_base_url)
                except GithubPrScopeError as e:
                    actions.append(f"PR #{number}: GitHub error: {e}")
                    continue

                if pr["state"] != "open":
                    newly_resolved.append(mid)
                    actions.append(f"PR #{number}: {'merged' if pr.get('merged') else 'closed'}")
                    continue

                if post_branch_deployment_link and pr.get("branch_deployment_url") and mid not in branch_links:
                    if _gh_assess_risk(pr, **risk_config)["level"] != "low":
                        if say(mid, f"A branch deployment of this change is ready to test: {pr['branch_deployment_url']}"):
                            branch_links.append(mid)
                            actions.append(f"PR #{number}: posted the branch deployment link")

                approved_by_reviewer = bool(reviewer_login) and reviewer_login in _gh_approvals(repo, number, token=token, api_base_url=api_base_url)

                if not approved_by_reviewer:
                    try:
                        votes = _fetch_teams_pr_review_votes(
                            teams, team_id, channel_id, mid,
                            payload.get("approve_emoji", "like"), payload.get("reject_emoji", "angry"),
                            payload.get("approver_allowlist"),
                        )
                    except Exception as e:  # noqa: BLE001
                        actions.append(f"PR #{number}: Teams fetch failed: {e}")
                        continue
                    decided = None
                    if votes["approve"]:
                        decided = (True, votes["approve"][0])
                    elif votes["reject"]:
                        decided = (False, votes["reject"][0])
                    if decided is not None:
                        approve, who = decided
                        try:
                            _gh_human_decision(repo, number, approve, who, token=token, reviewer_token=reviewer_token, api_base_url=api_base_url)
                        except GithubPrScopeError as e:
                            if last_error.get(mid) != str(e):
                                last_error[mid] = str(e)
                                say(mid, str(e))
                            continue
                        approved_by_reviewer = approve
                        actions.append(f"PR #{number}: {'approved' if approve else 'changes requested'} for {who}")
                        say(mid, f"Approved on GitHub for {who}." if approve else f"Changes requested on GitHub for {who}.")
                        if not approve:
                            newly_resolved.append(mid)
                            continue

                if approved_by_reviewer and auto_merge:
                    try:
                        _gh_merge_if_ready(repo, number, branch_prefix=branch_prefix, reviewer_login=reviewer_login, token=token, api_base_url=api_base_url)
                    except GithubPrScopeError as e:
                        if "pending" not in str(e) and last_error.get(mid) != str(e):
                            last_error[mid] = str(e)
                            say(mid, f"Not merged: {e}")
                    else:
                        actions.append(f"PR #{number}: merged")
                        say(mid, f"Merged #{number} into {pr.get('base_ref') or 'the base branch'}.")
                        if refresh_other_agent_prs_after_merge:
                            try:
                                _gh_refresh_open_agent_prs(repo, branch_prefix=branch_prefix, token=token, api_base_url=api_base_url)
                            except GithubPrScopeError:
                                pass
                        started_verification = False
                        if verify_after_merge:
                            found = _FAILED_RUN_IN_BODY.search(pr.get("body") or "")
                            if not found:
                                say(mid, "Merged, but the pull request does not name the failed run, so I could not verify it.")
                            elif not dagster_url:
                                say(mid, "Merged, but dagster_url is not set, so I could not verify it.")
                            else:
                                failed_run_id = found.group(1)
                                try:
                                    result = _start_verification(dagster_url, os.environ.get(dagster_cloud_api_token_env_var, ""), failed_run_id, post_merge_command)
                                except Exception as e:  # noqa: BLE001
                                    result = {"ok": False, "message": str(e)}
                                if result["ok"]:
                                    verifying[mid] = {"failed_run": failed_run_id, "run_id": result["run_id"], "started": time.time()}
                                    say(mid, f"Re-running the failed run {failed_run_id[:8]} to check the fix.")
                                    started_verification = True
                                else:
                                    say(mid, f"Merged, but {result['message']}")
                        if not started_verification:
                            newly_resolved.append(mid)

            resolved_ids = resolved_ids | set(newly_resolved) | set(verification_resolved)
            new_cursor = json.dumps({
                "resolved_ids": sorted(resolved_ids)[-500:],
                "last_error": {k: v for k, v in last_error.items() if k not in resolved_ids},
                "verifying": verifying,
                "branch_links": branch_links[-500:],
            })
            if not actions:
                return dg.SensorResult(skip_reason=f"scanned {len(pending)} open PR-review message(s); no changes", cursor=new_cursor)
            return dg.SensorResult(skip_reason="; ".join(actions), cursor=new_cursor)

        sensor_def = dg.SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED,
        )
        return dg.Definitions(sensors=[sensor_def])
