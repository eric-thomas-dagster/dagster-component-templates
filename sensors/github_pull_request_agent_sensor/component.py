"""GithubPullRequestAgentSensorComponent.

On each new pull request or new head commit, launches an agent asset selection with the PR number on the run's
tags, and announces it in Slack with approve/reject reactions seeded -- the thread stays open for replies
(`slack_reply` answers in it) and for a vote (`sensors/slack_pr_approval_watcher` reads the reaction and records a
GitHub review).

A plain `@dg.sensor` (not `@dg.run_failure_sensor`, which only accepts `request_job`, not an asset selection) --
this one fires `RunRequest(asset_selection=...)` directly, the same way `linear_issue_sensor`/`github_event_sensor`
already do in this repo.

No shared state file with `slack_pr_approval_watcher`: this component's own Dagster-native sensor cursor holds the
dedup-by-head-sha map (one entry per open PR number), and the Slack correlation ("which message is PR #42's review
thread") rides inside the posted message's own hidden metadata (`chat.postMessage`'s `metadata` param, same
mechanism `slack_approval_gate`'s `message_metadata` correlation mode uses) -- not a document two sensors could race
on rewriting.
"""
import json
import os
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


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


# BEGIN slack functions (inlined per component; keep copies identical, see tests/test_slack_functions.py)
class SlackError(RuntimeError):
    """Slack refused a call. `error` is Slack's own word for why, such as "channel_not_found"."""

    def __init__(self, method: str, error: str, detail: str = ""):
        self.method, self.error = method, error
        super().__init__(f"Slack {method} failed: {error}{detail}")


class SlackRateLimited(SlackError):
    """Slack asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, method: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(method, "ratelimited", f" (retry after {retry_after:g}s)")


class SlackFunctions:
    """What a pipeline does with Slack, the same everywhere: the Slack connection offers these, and each Slack step uses them.

    They raise SlackError when Slack says no. When Slack asks for a pause of up to `longest_wait` seconds they wait and
    try once more; for a longer one they raise SlackRateLimited. Anything else Slack's API takes can be given by name."""

    longest_wait = 30
    # Slack posts to a channel by its name, but for these it only takes the id.
    _by_id = frozenset({"conversations_history", "conversations_replies", "reactions_add", "reactions_get", "reactions_remove", "chat_update", "files_upload_v2"})
    _known_channels = {}

    def get_client(self):
        raise NotImplementedError

    def call(self, method: str, **arguments) -> dict:
        """Any method of slack_sdk's WebClient, by name."""
        import time

        arguments = {k: v for k, v in arguments.items() if v is not None}
        if method in self._by_id and arguments.get("channel"):
            arguments["channel"] = self.channel_id(arguments["channel"])
        for k in ("oldest", "latest"):
            if len(str(arguments.get(k, "")).partition(".")[2]) > 6:   # Slack finds nothing, and doesn't say why
                arguments[k] = f"{float(arguments[k]):.6f}"
        client = self.get_client()
        for attempt in (1, 2):
            headers, answer = {}, {}
            try:
                response = getattr(client, method)(**arguments)
                data = getattr(response, "data", None)
                answer = data if isinstance(data, dict) else (response or {})
                if answer.get("ok", True) and not answer.get("error"):
                    return answer
                headers = getattr(response, "headers", None) or {}
                error = answer.get("error") or "no reason given"
            except Exception as e:  # noqa: BLE001 -- slack_sdk raises for any answer that isn't ok; the answer is on the exception
                refused = getattr(e, "response", None)
                if refused is None:
                    raise
                data = getattr(refused, "data", None)
                answer = data if isinstance(data, dict) else refused if isinstance(refused, dict) else {}
                headers = getattr(refused, "headers", None) or {}
                error = "ratelimited" if getattr(refused, "status_code", None) == 429 else answer.get("error") or str(e)
            if error != "ratelimited":
                needed = answer.get("needed")
                raise SlackError(method, error, f" (the app needs the {needed} scope)" if needed else "")
            try:
                pause = float(headers.get("Retry-After") or (answer.get("response_metadata") or {}).get("retry_after") or 1)
            except (TypeError, ValueError):
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise SlackRateLimited(method, pause)
            time.sleep(pause)

    def channel_id(self, channel: str) -> str:
        """The id of a channel given by its name. An id is returned as it is. Only channels the app is in are looked at: it can't read others."""
        import re

        name = str(channel).strip().lstrip("#")
        if re.fullmatch(r"[CDGUW][A-Z0-9]*", name):
            return name
        known = (getattr(self.get_client(), "token", None), name.lower())
        if known not in self._known_channels:
            unread, cursor = "", None
            types = "public_channel,private_channel"
            while True:
                try:
                    answer = self.call("users_conversations", types=types, exclude_archived=True, limit=200, cursor=cursor)
                except SlackError as e:
                    if e.error != "missing_scope":
                        raise
                    if types == "public_channel":
                        raise SlackError("users_conversations", "missing_scope", f": to find {channel} by its name, the app needs the channels:read scope (groups:read for a private channel). Or give the channel's id.") from e
                    types, cursor, unread = "public_channel", None, " For a private channel, the app also needs the groups:read scope."
                    continue
                for c in answer.get("channels") or []:
                    if c.get("name"):
                        self._known_channels[(known[0], c["name"].lower())] = c["id"]
                cursor = (answer.get("response_metadata") or {}).get("next_cursor")
                if known in self._known_channels or not cursor:
                    break
            if known not in self._known_channels:
                raise SlackError("users_conversations", "channel_not_found", f": the app isn't in a channel called {channel}. Invite it there, or give the channel's id.{unread}")
        return self._known_channels[known]

    def same_channel(self, one: str, other: str) -> bool:
        """Whether both are the same channel, each by its name or its id."""
        try:
            return bool(one and other) and (one == other or self.channel_id(one) == self.channel_id(other))
        except SlackError:
            return False

    def post_message(self, channel: str, text: str = None, **more) -> dict:
        """Returns Slack's answer: `ts` identifies the message and `channel` is the channel's id."""
        return self.call("chat_postMessage", channel=channel, text=text, **more)

    def reply(self, channel: str, thread_ts: str, text: str = None, **more) -> dict:
        """Post in a message's thread."""
        return self.post_message(channel, text, thread_ts=thread_ts, **more)

    def update_message(self, channel: str, ts: str, text: str = None, **more) -> dict:
        return self.call("chat_update", channel=channel, ts=ts, text=text, **more)

    def iter_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = None, **more):
        """A channel's own messages (no thread replies), newest first, asking Slack for the next page only when it is needed.
        `oldest` leaves out that message and any before it. `limit` is per page."""
        page, cursor = 0, None
        while max_pages is None or page < max(max_pages, 1):
            answer = self.call("conversations_history", channel=channel, oldest=oldest, limit=min(max(limit, 1), 200), cursor=cursor, **more)
            yield from answer.get("messages") or []
            page, cursor = page + 1, (answer.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return

    def read_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = 10, **more) -> list:
        """The same as iter_channel, as a list of at most `max_pages` pages."""
        return list(self.iter_channel(channel, oldest, limit, max_pages, **more))

    def read_thread(self, channel: str, thread_ts: str, oldest: str = None, limit: int = 200, **more) -> list:
        """One page of a thread, oldest first. Slack always includes the message the thread started from."""
        return self.call("conversations_replies", channel=channel, ts=thread_ts, oldest=oldest, limit=min(max(limit, 1), 200), **more).get("messages") or []

    def read_message(self, channel: str, ts: str, thread_ts: str = None):
        """One message, or None when it is gone. A reply also needs the `thread_ts` it is in."""
        if thread_ts and thread_ts != ts:
            found = self.read_thread(channel, thread_ts, oldest=ts, limit=2, latest=ts, inclusive=True)
        else:
            found = self.read_channel(channel, oldest=ts, limit=1, max_pages=1, latest=ts, inclusive=True)
        return next((m for m in found if m.get("ts") == ts), None)

    def add_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot already reacted with it."""
        try:
            self.call("reactions_add", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "already_reacted":
                raise

    def remove_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot hadn't reacted with it."""
        try:
            self.call("reactions_remove", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "no_reaction":
                raise

    def reactions(self, channel: str, ts: str) -> dict:
        """{emoji: [user id, ...]} on one message."""
        message = self.call("reactions_get", channel=channel, timestamp=ts, full=True).get("message") or {}
        return {r["name"]: r.get("users") or [] for r in message.get("reactions") or []}

    def user(self, user_id: str) -> dict:
        return self.call("users_info", user=user_id).get("user") or {}

    def user_email(self, user_id: str):
        """None when it can't be had, for instance without the users:read.email scope."""
        try:
            return (self.user(user_id).get("profile") or {}).get("email")
        except Exception:  # noqa: BLE001
            return None

    def user_name(self, user_id: str) -> str:
        """The name people see in Slack, or the id when it can't be had."""
        try:
            profile = self.user(user_id).get("profile") or {}
            return profile.get("display_name") or profile.get("real_name") or user_id
        except Exception:  # noqa: BLE001
            return user_id

    def find_user(self, email: str):
        """The id of the person with this email address, or None."""
        try:
            return (self.call("users_lookupByEmail", email=email).get("user") or {}).get("id")
        except SlackError as e:
            if e.error != "users_not_found":
                raise
            return None

    def bot_user_id(self):
        """This bot's own user id, or None when it can't be had."""
        try:
            return self.call("auth_test").get("user_id")
        except Exception:  # noqa: BLE001
            return None

    def upload_file(self, channel: str, path: str, name: str = None, thread_ts: str = None, comment: str = None, **more) -> dict:
        """`channel` has to be the channel's id: Slack doesn't take a name here."""
        return self.call("files_upload_v2", channel=channel, file=path, filename=name, thread_ts=thread_ts, initial_comment=comment, **more)
# END slack functions


# BEGIN slack login (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _get_slack_client(bot_token_env_var: str):
    import os

    try:
        from slack_sdk import WebClient
    except ImportError as e:
        raise ImportError("Slack steps need slack_sdk: pip install 'slack_sdk>=3.0'") from e
    token = os.environ.get(bot_token_env_var)
    if not token:
        raise RuntimeError(
            f"Slack bot token env var {bot_token_env_var!r} not set. Create an app at https://api.slack.com/apps with the scopes "
            "this component's README lists, install it to your workspace, invite it to the channel, and put its `xoxb-...` token there."
        )
    return WebClient(token=token)


def _slack(bot_token_env_var: str, longest_wait: float = 30) -> SlackFunctions:
    """The connection's functions, signed in with the token in this variable. A sensor has a minute per tick, so it waits less."""
    signed_in = _get_slack_client(bot_token_env_var)
    slack = SlackFunctions()
    slack.longest_wait, slack.get_client = longest_wait, lambda: signed_in
    return slack
# END slack login


# BEGIN slack PR review metadata (inlined per component; keep copies identical -- see tests/test_slack_pr_review_metadata_drift.py)
# Posting + discovering PR-review Slack messages, with no shared file between the posting sensor
# (github_pull_request_agent_sensor) and the watching sensor (slack_pr_approval_watcher) -- the correlation (which
# PR a message is reviewing, and who's allowed to vote) rides inside the message's own hidden metadata
# (chat.postMessage's own `metadata` param -- invisible in the UI, read back via
# conversations.history(include_all_metadata=true)), same mechanism slack_approval_gate's own message_metadata
# correlation mode uses.
_PR_REVIEW_EVENT_TYPE = "dagster_pr_review_v1"


def _post_pr_review_message(slack, channel: str, text: str, approve_emoji: str, reject_emoji: str, ping_users: List[str], event_payload: Dict[str, Any]) -> Dict[str, Any]:
    pings = " ".join(f"<@{u}>" for u in ping_users) + " " if ping_users else ""
    posted = slack.post_message(channel, f"{pings}{text}", metadata={"event_type": _PR_REVIEW_EVENT_TYPE, "event_payload": event_payload})
    message_ts, channel_id = posted["ts"], posted["channel"]
    for emoji in (approve_emoji, reject_emoji):
        try:
            slack.add_reaction(channel_id, message_ts, emoji)
        except Exception:  # noqa: BLE001 -- the emoji may not exist in the workspace; people can still add it themselves
            pass
    return {"message_ts": message_ts, "channel_id": channel_id}


def _iter_pr_review_messages(slack, channel: str, lookback_hours: float):
    """Yields {message_ts, payload} for every dagster_pr_review_v1-tagged message in `channel` within the last
    `lookback_hours`."""
    import time as _time

    for m in slack.iter_channel(channel, oldest=str(_time.time() - lookback_hours * 3600), include_all_metadata=True):
        meta = m.get("metadata") or {}
        if meta.get("event_type") == _PR_REVIEW_EVENT_TYPE:
            yield {"message_ts": m["ts"], "payload": meta.get("event_payload") or {}}
# END slack PR review metadata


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


def _pull_request_text(repo: str, pr: Dict[str, Any]) -> str:
    """The pull request in words, for the agent."""
    return (
        f"Pull request: {repo}#{pr['number']}\nTitle: {pr['title']}\nLink: {pr['url']}\nAuthor: {pr['author']}\n"
        f"Branch: {pr['head_ref']}\n\n{pr['body'].strip() or '(no description)'}"
    )


# BEGIN run tag text (inlined per component; keep copies identical, see tests/test_message_triggers.py)
def _tag_text(text, max_chars):
    """Text for a run tag: cut to `max_chars`, with a note saying so."""
    text = text.replace("\x00", "")  # Postgres can't store it
    if len(text) <= max_chars:
        return text
    note = f"\n[cut: {len(text)} characters in all]"
    return text[: max_chars - len(note)] + note
# END run tag text


class GithubPullRequestAgentSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """On each new pull request or new head commit, launches `asset_keys` with the PR number on the run's tags,
    and announces it in Slack with approve/reject reactions seeded. Pair with
    `sensors/slack_pr_approval_watcher` to turn a reaction into a recorded GitHub review (and optionally a merge)."""

    sensor_name: str = Field(default="github_pull_request_agent_sensor", description="Unique sensor name.")
    asset_keys: List[str] = Field(description="Agent asset(s) to launch for each new/updated pull request (e.g. a PR-reviewer asset + its Slack-reply asset).")
    repo: str = Field(description="GitHub repository to watch, 'owner/repo'.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a GitHub connection in this project (a github_resource component). It fills in whichever of these are left empty: token_env_var, api_base_url.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    token_env_var: str = Field(default="GITHUB_TOKEN", description="Env var holding a GitHub token with read access to pull requests.", json_schema_extra={"ui:widget": "env_var"})
    api_base_url: str = Field(default="https://api.github.com", description="API base URL. Change for GitHub Enterprise Server.")
    branch_prefix: str = Field(
        default="agent/",
        description=(
            "Only pull requests whose head branch starts with this prefix are ever announced in Slack or "
            "launched as a review run -- never a human's PR or a bot's (e.g. dependabot's). Matches the "
            "branch_prefix assets/ai/github_pr_tools' propose_fix uses by default, so a paired reviewer agent "
            "only ever reviews its own fixer's PRs. Set to '' to watch every open PR (not recommended -- a "
            "review run can comment on or approve a PR)."
        ),
    )
    announcements_per_tick: int = Field(
        default=5,
        description=(
            "Max new/updated PRs announced (Slack post + RunRequest) in one sensor tick. A Dagster+ sensor tick "
            "times out at 60 seconds; a backlog of many PRs (e.g. the first tick after turning this sensor on) "
            "posts one Slack message each and can blow through that. Unannounced PRs stay in the backlog (the "
            "cursor isn't advanced for them) and are picked up on a later tick."
        ),
    )
    skip_in_branch_deployments: bool = Field(
        default=True,
        description=(
            "Skip every tick while running inside a Dagster+ branch deployment "
            "(DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor "
            "alongside the full deployment's -- without this, a branch deployment double-announces PRs in "
            "Slack and double-launches review runs."
        ),
    )

    event_payload_tag: str = Field(
        default="agentic/input",
        description="Run tag that holds the pull request (repo, number, title, link, author, branch, description) as text. The default is the one agentic_pipeline reads as {input}.",
    )
    max_payload_tag_chars: int = Field(
        default=4000,
        description="Longest event_payload_tag value. Longer text is cut, with a note saying so. Minimum 256.",
        ge=256,
    )

    platform: Literal["slack", "teams"] = Field(
        default="slack",
        description=(
            "Chat platform to announce new/updated pull requests on. 'teams' posts via Microsoft "
            "Graph (an Adaptive Card attachment carries the PR-review correlation metadata instead "
            "of Slack's hidden message metadata) and pairs with sensors/teams_pr_approval_watcher "
            "instead of sensors/slack_pr_approval_watcher."
        ),
    )
    slack_channel: Optional[str] = Field(default=None, description="platform='slack'. Channel to announce new/updated pull requests in (either `C123ABC456` id or `#channel-name`). Leave unset to start the run without announcing it (no Slack token needed).")
    slack_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(default="SLACK_BOT_TOKEN", description="platform='slack'. Env var holding the bot's `xoxb-...` token. Needs `chat:write` + `reactions:read` + `reactions:write` + `channels:history`/`groups:history`.", json_schema_extra={"ui:widget": "env_var"})
    approve_emoji: str = Field(default="white_check_mark", description="platform='slack'. Emoji name (no colons) a reaction-based approval uses.")
    reject_emoji: str = Field(default="x", description="platform='slack'. Emoji name (no colons) a reaction-based rejection uses.")
    approver_allowlist: Optional[List[str]] = Field(
        default=None,
        description="platform='slack'. Slack user IDs (`U123...`) allowed to vote on the posted thread (enforced by sensors/slack_pr_approval_watcher, which reads this from the message's own metadata). Leave unset to allow anyone in the channel to vote.",
    )
    teams_team_id: Optional[str] = Field(default=None, description="platform='teams'. Teams team id (Teams client -> team -> ... -> Get link). Leave both Teams ids unset to start the run without announcing it.")
    teams_channel_id: Optional[str] = Field(default=None, description="platform='teams'. Teams channel id inside the team (e.g. '19:xxx@thread.tacv2').")
    teams_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="platform='teams'. Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="platform='teams'. Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="platform='teams'. Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(default="TEAMS_REFRESH_TOKEN", description="platform='teams'. Env var holding the OAuth refresh token.", json_schema_extra={"ui:widget": "env_var"})
    teams_state_key: Optional[str] = Field(default=None, description="platform='teams': optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    teams_approve_reaction: str = Field(default="like", description="platform='teams'. Reaction type for a reaction-based approval. One of: like, heart, laugh, surprised, sad, angry (Graph's full reaction set).")
    teams_reject_reaction: str = Field(default="angry", description="platform='teams'. Reaction type for a reaction-based rejection.")
    teams_approver_allowlist: Optional[List[str]] = Field(
        default=None,
        description="platform='teams'. Azure AD object IDs (GUIDs) allowed to vote on the posted card (enforced by sensors/teams_pr_approval_watcher). Leave unset to allow anyone in the channel to vote.",
    )
    message_template: Optional[str] = Field(
        default=None,
        description="Optional custom message template. Placeholders: {number}, {title}, {url}, {author}, {approve_emoji}, {reject_emoji}. Default: ':mag: Pull request <{url}|#{number} {title}> by {author}. Reviewing now. React :{approve_emoji}: to approve or :{reject_emoji}: to request changes.' (platform='teams' posts the same text, HTML-escaped; Slack-style link/emoji markup is not converted.)",
    )
    ping_users_on_post: Optional[List[str]] = Field(default=None, description="platform='slack' only. Optional Slack user IDs to @-mention in the initial post.")

    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("asset_keys", "approver_allowlist", "ping_users_on_post", "teams_approver_allowlist"), csv=(), tags=())

    @model_validator(mode="after")
    def _validate_platform_fields(self):
        if self.platform == "teams":
            if bool(self.teams_team_id) != bool(self.teams_channel_id):
                raise ValueError("GithubPullRequestAgentSensorComponent: platform='teams' needs both teams_team_id and teams_channel_id, or neither (no announcement).")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Github Pull Request Agent Sensor", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"token_env_var": "token_env_var", "api_base_url": "api_base_url"})
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"}, key="teams_resource_key")
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"}, key="slack_resource_key")
        targets = [dg.AssetKey.from_user_string(k) for k in self.asset_keys]
        repo = self.repo
        token_env_var = self.token_env_var
        api_base_url = self.api_base_url
        branch_prefix = self.branch_prefix or None
        announcements_per_tick = max(1, int(self.announcements_per_tick))
        skip_in_branch_deployments = self.skip_in_branch_deployments
        platform = self.platform
        slack_channel = self.slack_channel
        slack_bot_token_env_var = self.slack_bot_token_env_var
        approve_emoji = self.approve_emoji
        reject_emoji = self.reject_emoji
        approver_allowlist = list(self.approver_allowlist) if self.approver_allowlist else None
        ping_users = list(self.ping_users_on_post or [])
        teams_team_id = self.teams_team_id
        teams_channel_id = self.teams_channel_id
        teams_tenant_id_env_var = self.teams_tenant_id_env_var
        teams_client_id_env_var = self.teams_client_id_env_var
        teams_client_secret_env_var = self.teams_client_secret_env_var
        teams_refresh_token_env_var = self.teams_refresh_token_env_var
        teams_state_key = self.teams_state_key
        teams_approve_reaction = self.teams_approve_reaction
        teams_reject_reaction = self.teams_reject_reaction
        teams_approver_allowlist = list(self.teams_approver_allowlist) if self.teams_approver_allowlist else None
        event_payload_tag = self.event_payload_tag
        max_payload_tag_chars = self.max_payload_tag_chars
        announce = bool(teams_channel_id if platform == "teams" else slack_channel)
        message_template = self.message_template or (
            ":mag: Pull request <{url}|#{number} {title}> by {author}. Reviewing now. "
            "React :{approve_emoji}: to approve or :{reject_emoji}: to request changes."
        )

        def sensor_fn(context: dg.SensorEvaluationContext, **_resources):
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")
            token = os.environ.get(token_env_var, "")
            if not token:
                return dg.SkipReason(f"{token_env_var} not set")
            try:
                prs = _gh_open_pull_requests(repo, token=token, api_base_url=api_base_url, branch_prefix=branch_prefix)
            except GithubPrScopeError as e:
                return dg.SkipReason(f"GitHub error: {e}")

            try:
                seen = json.loads(context.cursor) if context.cursor else {}
            except Exception:  # noqa: BLE001
                seen = {}

            new_or_updated = [pr for pr in prs if seen.get(str(pr["number"])) != pr["head_sha"]]
            if not new_or_updated:
                # Prune entries for PRs that are no longer open, so the cursor doesn't grow forever.
                open_numbers = {str(pr["number"]) for pr in prs}
                pruned = {k: v for k, v in seen.items() if k in open_numbers}
                return dg.SensorResult(skip_reason="no new or updated pull requests", cursor=json.dumps(pruned))

            # A Dagster+ sensor tick times out at 60s -- a large backlog (e.g. the first tick after turning this
            # sensor on) posts one Slack message per PR and can blow through that. Cap this tick's work; whatever's
            # left over isn't in `seen` yet, so it's picked up again next tick.
            deferred_count = max(0, len(new_or_updated) - announcements_per_tick)
            new_or_updated = new_or_updated[:announcements_per_tick]
            if deferred_count:
                context.log.info(f"{deferred_count} more pull request(s) deferred to a later tick (announcements_per_tick={announcements_per_tick})")

            slack = _slack(slack_bot_token_env_var, longest_wait=2) if announce and platform == "slack" else None
            teams = None
            if announce and platform == "teams":
                try:
                    teams = _teams(
                        teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, longest_wait=2,
                        state_key=teams_state_key,
                    )
                except Exception as e:  # noqa: BLE001
                    return dg.SkipReason(f"Teams auth failed: {e}")

            run_requests: List[dg.RunRequest] = []
            problems: List[str] = []
            for pr in new_or_updated:
                input_tags = {event_payload_tag: _tag_text(_pull_request_text(repo, pr), max_payload_tag_chars)} if event_payload_tag else {}
                if not announce:
                    seen[str(pr["number"])] = pr["head_sha"]
                    run_requests.append(dg.RunRequest(
                        run_key=f"pr-{pr['number']}-{pr['head_sha'][:7]}",
                        asset_selection=targets,
                        tags={"eng/pr_number": str(pr["number"]), **input_tags},
                    ))
                    continue
                body = message_template.format(
                    number=pr["number"], title=pr["title"], url=pr["url"], author=pr["author"],
                    approve_emoji=approve_emoji, reject_emoji=reject_emoji,
                )
                if platform == "teams":
                    event_payload = {"pr_number": pr["number"], "head_sha": pr["head_sha"], "approve_emoji": teams_approve_reaction, "reject_emoji": teams_reject_reaction}
                    if teams_approver_allowlist:
                        event_payload["approver_allowlist"] = teams_approver_allowlist
                    try:
                        posted = _post_teams_pr_review_message(teams, teams_team_id, teams_channel_id, body, event_payload)
                    except Exception as e:  # noqa: BLE001
                        problems.append(f"PR #{pr['number']}: Teams post failed: {e}")
                        continue
                    seen[str(pr["number"])] = pr["head_sha"]
                    run_requests.append(dg.RunRequest(
                        run_key=f"pr-{pr['number']}-{pr['head_sha'][:7]}",
                        asset_selection=targets,
                        tags={"eng/pr_number": str(pr["number"]), "teams/team_id": teams_team_id, "teams/channel_id": teams_channel_id, "teams/thread_id": posted["message_id"], **input_tags},
                    ))
                    continue
                event_payload: Dict[str, Any] = {"pr_number": pr["number"], "head_sha": pr["head_sha"], "approve_emoji": approve_emoji, "reject_emoji": reject_emoji}
                if approver_allowlist:
                    event_payload["approver_allowlist"] = approver_allowlist
                try:
                    posted = _post_pr_review_message(slack, slack_channel, body, approve_emoji, reject_emoji, ping_users, event_payload)
                except Exception as e:  # noqa: BLE001
                    problems.append(f"PR #{pr['number']}: Slack post failed: {e}")
                    continue
                seen[str(pr["number"])] = pr["head_sha"]
                run_requests.append(dg.RunRequest(
                    run_key=f"pr-{pr['number']}-{pr['head_sha'][:7]}",
                    asset_selection=targets,
                    tags={"eng/pr_number": str(pr["number"]), "slack/channel": posted["channel_id"], "slack/thread_ts": posted["message_ts"], **input_tags},
                ))

            new_cursor = json.dumps(seen)
            if not run_requests:
                return dg.SensorResult(skip_reason="; ".join(problems) or "no runs launched", cursor=new_cursor)
            return dg.SensorResult(run_requests=run_requests, cursor=new_cursor)

        sensor_def = dg.SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED,
            asset_selection=dg.AssetSelection.assets(*targets),
        )
        return dg.Definitions(sensors=[sensor_def])
