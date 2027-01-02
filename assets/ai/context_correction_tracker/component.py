"""ContextCorrectionTrackerComponent -- tracks chat corrections ("Trent isn't an AE, take him
out") and surfaces one as a PROMOTION CANDIDATE -- a reviewed GitHub PR against the context repo
-- only once it's corroborated across multiple distinct threads or people. It never writes
anything as permanent truth from one person's unverified say-so.

Design rationale (this is the point of the whole component, not an afterthought):

- A correction stated once in a conversation should be trusted WITHIN that thread immediately --
  that's just normal conversation memory, and needs nothing from this component. The calling chat
  agent already carries what was said earlier in the same conversation.
- A correction becoming PERMANENT, ORG-WIDE truth is a different, much riskier claim: it must
  survive review. This repo's own `github_pr_tools` already gates permanent context changes
  behind a reviewed PR (confirmed in a real production deployment, not a hypothetical). This
  component does not bypass that gate; it feeds it, but only once a correction has independent
  corroboration -- seen in more than one thread, or said by more than one person -- not before.
- Corroboration is a SIGNAL, not a guarantee: it make a PR worth a human's attention, it does not
  make the claim true. The PR this component opens is reviewed and merged (or rejected) by a
  person, exactly like every other PR `github_pr_tools` produces. Nothing here ever merges a PR,
  and nothing here ever writes directly to the context repo's default branch.

Same dual-mode shape as `github_pr_tools`/`agentic_pipeline_authoring_tools`:
  1. An importable toolset (`ContextCorrectionTracker`, plus the component that registers it as a
     Dagster resource) under `resource_key`.
  2. A self-contained stdio MCP server exposing `record_correction` only: `python -m
     <dotted.path.to.this.module>` (the promotion/clustering logic below needs a live
     `github_pr_tools` RESOURCE to call `propose_fix` on, which a standalone subprocess has no
     Dagster resource system to resolve -- same documented constraint `context_sql_tool_server`'s
     own `sql_resource_key` already has for the identical reason. The standalone server can record
     corrections; promoting them only happens through the sensor, inside a real Dagster run.)

Tools:
  record_correction(topic, incorrect_understanding, correct_understanding, thread_id, user_id,
                     search_keywords=None, group="uncategorized")
    Appends one entry to the ledger (one JSON file per correction, fsspec root -- same shape as
    `checkpoint`'s own ledger, chosen over a single append-only JSONL file because promotion needs
    to go back and UPDATE an existing entry's status later, which a single growing file doesn't
    support cleanly). Returns {recorded: true, correction_id}. This tool does NOT gate or delay
    anything -- the calling agent should already be applying the correction within its own
    thread's context the moment the user says it; this call is purely additional bookkeeping for
    corroboration-tracking.

Promotion (a scheduled sensor, `default_status=STOPPED`, same convention as every sensor in this
repo that touches an external system / spends money on an LLM call):
  1. Reads every ledger entry not yet marked `promoted` or `dismissed`.
  2. Clusters entries by embedding similarity of `topic + " " + correct_understanding` (the same
     `_embed_texts`/`_cosine` helpers `knowledge_graph_builder`'s `resolve` op already uses,
     duplicated here per this repo's standalone-component convention -- NOT added to
     `tests/test_knowledge_graph_helpers_drift.py`, since that test is scoped to the
     knowledge-graph component family specifically, not a repo-wide registry of every place these
     two helpers appear), above `corroboration_similarity_threshold` (default 0.85 -- tighter than
     `resolve`'s own entity-merge threshold, since a false-positive cluster here directly causes an
     unreviewed-feeling PR to open).
  3. A cluster qualifies for promotion once it has at least `min_distinct_threads` DISTINCT
     thread_ids, OR at least `min_distinct_users` DISTINCT user_ids (both default 2, OR-combined
     by default). Either signal alone is real, independent corroboration; requiring BOTH would
     make promotion rare enough to defeat the point of automating the surfacing at all.
  4. For each NEWLY-qualifying cluster (one never promoted before -- tracked by marking every
     entry in a promoted cluster `promoted` with the resulting PR's branch/number, so a later tick
     never reproposes it), calls the configured `github_pr_tools_resource_key` resource's
     `GithubPrTools.call("propose_fix", {branch, title, body, files: [{path, content}]})` -- the
     documented "one safe entry point" on that resource (allow-list, audit, risk rules, size cap,
     error shaping), never its raw `t_propose_fix` method directly -- to open a PR adding one new
     file at `context/{group}/{YYYYMMDD}_{slug}.yaml` in the Compass-inspired schema:
       topic: ...
       incorrect_understanding: ...
       correct_understanding: ...
       search_keywords: ...
     using the cluster's MOST RECENT entry's values (simplest deterministic choice; a future
     enhancement could merge/vote across the cluster instead -- not built now). The PR body names
     how many distinct threads/users corroborated it and lists the corroborating thread_ids (not
     full message content -- this component never fetches or stores a transcript, only what
     `record_correction` was called with).

Honest, explicit non-goals (read before assuming this does more than it does):
  - No retraction or decay. A cluster that qualified once stays qualified forever -- if a
    corroborated correction turns out to be wrong, a human catches that at PR review time (the
    same place every other context change is caught), not here.
  - No identity verification. `thread_id`/`user_id` are trusted exactly as the calling chat
    integration passes them in. This component cannot tell a real distinct person from two
    accounts controlled by the same person, or a replayed thread_id from a genuinely new one.
  - Clustering is similarity-based, not exact. Two genuinely different claims that happen to embed
    close together could incorrectly corroborate each other and open a PR together -- a human
    reviewing that PR is the actual safety net, not the clustering threshold.
"""
import hashlib
import json
import os
import re
import sys
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import AssetExecutionContext, AssetKey, Definitions, MetadataValue, asset
from pydantic import Field, model_validator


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


# BEGIN embed-helpers (duplicated from knowledge_graph_builder's resolve op, this repo's standalone-component convention)
def _embed_texts(texts: List[str], provider: str, model: Optional[str], api_key_env_var: Optional[str]) -> List[List[float]]:
    if provider == "sentence_transformers":
        from sentence_transformers import SentenceTransformer
        return SentenceTransformer(model or "all-MiniLM-L6-v2").encode(texts, normalize_embeddings=True, show_progress_bar=False).tolist()
    if provider == "openai":
        import openai
        client = openai.OpenAI(api_key=os.environ.get(api_key_env_var or "OPENAI_API_KEY"))
        resp = client.embeddings.create(model=model or "text-embedding-3-small", input=texts)
        return [d.embedding for d in resp.data]
    if provider == "cohere":
        import cohere
        client = cohere.Client(api_key=os.environ.get(api_key_env_var or "COHERE_API_KEY"))
        resp = client.embed(texts=texts, model=model or "embed-english-v3.0", input_type="clustering")
        return list(resp.embeddings)
    if provider == "litellm":
        import litellm
        api_key = os.environ.get(api_key_env_var) if api_key_env_var else None
        resp = litellm.embedding(model=model or "text-embedding-3-small", input=texts, api_key=api_key)
        return [d["embedding"] for d in resp.data]
    if provider == "voyage":
        import json as _json
        import urllib.request as _urlreq
        _out: List[List[float]] = []
        for _i in range(0, len(texts), 128):
            _req = _urlreq.Request("https://api.voyageai.com/v1/embeddings", data=_json.dumps({"input": texts[_i:_i + 128], "model": model or "voyage-4"}).encode("utf-8"),
                                   headers={"Content-Type": "application/json", "Authorization": "Bearer " + os.environ.get(api_key_env_var or "VOYAGE_API_KEY", "")})
            with _urlreq.urlopen(_req, timeout=120) as _resp:
                _out.extend(d["embedding"] for d in sorted(_json.loads(_resp.read())["data"], key=lambda d: d["index"]))
        return _out
    raise ValueError(f"unsupported embed_provider {provider!r}. Valid: sentence_transformers, openai, cohere, litellm, voyage.")
# END embed-helpers


# BEGIN cosine-helper (duplicated from knowledge_graph_builder's resolve op, this repo's standalone-component convention)
def _cosine(a: List[float], b: List[float]) -> float:
    import math
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)) or 1.0, math.sqrt(sum(y * y for y in b)) or 1.0
    return dot / (na * nb)
# END cosine-helper


class ContextCorrectionTrackerError(Exception):
    """A guardrail/user-facing failure -- distinct from an unexpected crash."""


def _slugify(text: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return slug[:60] or "correction"


# ── fsspec-backed correction ledger: one JSON file per correction ───────────────────────────────
class _CorrectionLedger:
    """One JSON file per correction at `{root}/{correction_id}.json`, over any fsspec URL -- same
    shape as checkpoint's own ledger, chosen (over a single append-only JSONL file) because
    promotion needs to go back and mark an existing entry `promoted`/`dismissed` later."""

    def __init__(self, ledger: str, ledger_options: Optional[Dict[str, Any]] = None):
        import fsspec
        self.fs, self.root = fsspec.core.url_to_fs(ledger, **(ledger_options or {}))
        self.root = self.root.rstrip("/") or "/"

    def _path(self, correction_id: str) -> str:
        return f"{self.root}/{correction_id}.json"

    def _ensure_root(self) -> None:
        try:
            self.fs.makedirs(self.root, exist_ok=True)
        except Exception:  # noqa: BLE001 -- some fsspec filesystems (memory://) don't need/support this
            pass

    def list_ids(self) -> List[str]:
        self._ensure_root()
        if not self.fs.exists(self.root):
            return []
        import posixpath
        return sorted(posixpath.splitext(posixpath.basename(p))[0] for p in self.fs.glob(f"{self.root}/*.json"))

    def get(self, correction_id: str) -> Dict[str, Any]:
        with self.fs.open(self._path(correction_id), "r", encoding="utf-8") as f:
            return json.loads(f.read())

    def put(self, correction_id: str, entry: Dict[str, Any]) -> None:
        self._ensure_root()
        with self.fs.open(self._path(correction_id), "w", encoding="utf-8") as f:
            f.write(json.dumps(entry, default=str))

    def append(self, entry: Dict[str, Any]) -> str:
        correction_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}-{uuid.uuid4().hex[:8]}"
        entry = dict(entry)
        entry["correction_id"] = correction_id
        entry.setdefault("created_at", datetime.now(timezone.utc).isoformat())
        entry.setdefault("status", "pending")
        self.put(correction_id, entry)
        return correction_id

    def pending(self) -> List[Dict[str, Any]]:
        out = []
        for cid in self.list_ids():
            try:
                entry = self.get(cid)
            except Exception:  # noqa: BLE001 -- a malformed/partially-written entry never blocks the rest
                continue
            if entry.get("status", "pending") == "pending":
                out.append(entry)
        return out


# ── corroboration clustering + promotion qualification ──────────────────────────────────────────
def _cluster_corrections(
    entries: List[Dict[str, Any]], *, similarity_threshold: float,
    embed_provider: str, embed_model: Optional[str], embed_api_key_env_var: Optional[str],
) -> List[List[Dict[str, Any]]]:
    """Greedy single-pass clustering: each entry joins the first existing cluster whose
    representative (its first member) it's similar enough to, else starts a new cluster. O(n) embed
    calls, O(n * clusters) comparisons -- fine at the scale a correction-review queue actually
    needs (this is a human-reviewed queue, not a high-volume index)."""
    if not entries:
        return []
    texts = [f"{e.get('topic', '')} {e.get('correct_understanding', '')}".strip() for e in entries]
    vectors = _embed_texts(texts, embed_provider, embed_model, embed_api_key_env_var)
    clusters: List[List[int]] = []
    cluster_reps: List[int] = []  # index into entries/vectors of each cluster's representative
    for i in range(len(entries)):
        joined = False
        for c_idx, rep_i in enumerate(cluster_reps):
            if _cosine(vectors[i], vectors[rep_i]) >= similarity_threshold:
                clusters[c_idx].append(i)
                joined = True
                break
        if not joined:
            clusters.append([i])
            cluster_reps.append(i)
    return [[entries[i] for i in idxs] for idxs in clusters]


def _qualifies_for_promotion(cluster: List[Dict[str, Any]], min_distinct_threads: int, min_distinct_users: int) -> bool:
    distinct_threads = {e.get("thread_id") for e in cluster if e.get("thread_id")}
    distinct_users = {e.get("user_id") for e in cluster if e.get("user_id")}
    return len(distinct_threads) >= min_distinct_threads or len(distinct_users) >= min_distinct_users


def _context_file_yaml(entry: Dict[str, Any]) -> str:
    """Compass-inspired context-file schema: topic/incorrect_understanding/correct_understanding/
    search_keywords, exactly 4 fields, one clarification per file. Hand-formatted (not a yaml.dump
    call) so field order is stable and matches the documented example exactly -- a round-tripped
    yaml.dump can reorder keys or quote things differently run to run."""
    def _s(v: Any) -> str:
        v = "" if v is None else str(v)
        if any(c in v for c in (":", "#", "\n")) or v.strip() != v or v == "":
            return json.dumps(v)
        return v
    return (
        f"topic: {_s(entry.get('topic'))}\n"
        f"incorrect_understanding: {_s(entry.get('incorrect_understanding'))}\n"
        f"correct_understanding: {_s(entry.get('correct_understanding'))}\n"
        f"search_keywords: {_s(entry.get('search_keywords'))}\n"
    )


class ContextCorrectionTracker:
    """Importable toolset. `record_correction` is the only MCP-exposed tool; promotion runs only
    from the sensor (needs a live github_pr_tools resource, see module docstring)."""

    def __init__(self, ledger: str, ledger_options: Optional[Dict[str, Any]] = None):
        self._ledger = _CorrectionLedger(ledger, ledger_options)

    def record_correction(
        self, topic: str, incorrect_understanding: str, correct_understanding: str,
        thread_id: str, user_id: str, search_keywords: Optional[str] = None, group: str = "uncategorized",
    ) -> Dict[str, Any]:
        if not topic or not correct_understanding or not thread_id or not user_id:
            return {"error": "record_correction: topic, correct_understanding, thread_id, and user_id are all required and must be non-empty."}
        correction_id = self._ledger.append({
            "topic": topic, "incorrect_understanding": incorrect_understanding or "N/A",
            "correct_understanding": correct_understanding, "thread_id": thread_id, "user_id": user_id,
            "search_keywords": search_keywords or "", "group": group or "uncategorized",
        })
        return {"recorded": True, "correction_id": correction_id}


def promote_corroborated_corrections(
    ledger: str, ledger_options: Optional[Dict[str, Any]], *,
    corroboration_similarity_threshold: float, min_distinct_threads: int, min_distinct_users: int,
    embed_provider: str, embed_model: Optional[str], embed_api_key_env_var: Optional[str],
    context_path: str, base_branch: str, branch_prefix: str,
    propose_fix,  # Callable[[branch, title, body, files], dict] -- call this exactly like
                  # GithubPrTools.call("propose_fix", {...}) already shapes it (allow-list, audit,
                  # risk rules, size cap, error shaping all enforced there, not duplicated here)
    log=None,
) -> Dict[str, Any]:
    """The promotion half of the sensor, factored out of build_defs so it's directly unit-testable
    against a fake `propose_fix` callable instead of a real Dagster sensor tick."""
    store = _CorrectionLedger(ledger, ledger_options)
    pending = store.pending()
    clusters = _cluster_corrections(
        pending, similarity_threshold=corroboration_similarity_threshold,
        embed_provider=embed_provider, embed_model=embed_model, embed_api_key_env_var=embed_api_key_env_var,
    )
    promoted_count = 0
    for cluster in clusters:
        if not _qualifies_for_promotion(cluster, min_distinct_threads, min_distinct_users):
            continue
        newest = max(cluster, key=lambda e: e.get("created_at", ""))
        thread_ids = sorted({e.get("thread_id") for e in cluster if e.get("thread_id")})
        user_ids = sorted({e.get("user_id") for e in cluster if e.get("user_id")})
        group = newest.get("group") or "uncategorized"
        date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
        slug = _slugify(newest.get("topic") or "correction")
        path = f"{context_path}/{group}/{date_str}_{slug}.yaml"
        branch = f"{branch_prefix}{slug}-{hashlib.sha256(path.encode()).hexdigest()[:8]}"
        title = f"Context correction: {newest.get('topic')}"
        body = (
            f"Corroborated by {len(thread_ids)} distinct thread(s) and {len(user_ids)} distinct user(s).\n\n"
            f"Threads: {', '.join(thread_ids)}\n\n"
            f"This PR was opened automatically because the same correction was independently repeated; "
            f"it is NOT auto-merged. Review the claim before merging."
        )
        result = propose_fix({"branch": branch, "title": title, "body": body, "files": [{"path": path, "content": _context_file_yaml(newest)}]})
        if log is not None:
            log.info(f"context_correction_tracker: promoted cluster ({len(cluster)} entries) -> {path} ({result})")
        for entry in cluster:
            entry["status"] = "promoted"
            entry["promoted_pr"] = result
            store.put(entry["correction_id"], entry)
        promoted_count += 1
    return {"clusters_seen": len(clusters), "promoted": promoted_count}


# ── MCP server scaffold (dual mode) ──────────────────────────────────────────────────────────────
class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined per this repo's convention."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


def _this_module_name() -> str:
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "context_correction_tracker's stdio MCP server must be run as "
        "`python -m <dotted.path.to.this.module>`, not `python component.py` directly."
    )


def _sdk_tool_error_cls():
    """The MCP SDK's own ToolError class -- see knowledge_graph_search_server's/
    knowledge_graph_capture_server's identical helper for why this matters (only an exception the
    SDK recognizes as its own keeps its message)."""
    try:  # mcp 2.x
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError
    return _SdkToolError


def _safe(fn, *args, **kwargs) -> dict:
    """Adapts ContextCorrectionTracker's never-raises, {"error": ...}-on-failure contract (kept for
    direct resource callers) into a real MCP ToolError, same pattern as every other MCP-serving
    component in this repo."""
    try:
        result = fn(*args, **kwargs)
    except Exception as e:  # noqa: BLE001 -- surface as a real MCP tool error, the agent loop must see the failure
        raise _sdk_tool_error_cls()(f"{type(e).__name__}: {e}") from e
    if isinstance(result, dict) and "error" in result:
        raise _sdk_tool_error_cls()(result["error"])
    return result


def build_mcp_server(tracker: ContextCorrectionTracker, server_name: str = "context-correction-tracker"):
    try:
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import FastMCP as _Server

    mcp = _Server(server_name)

    @mcp.tool()
    def record_correction(
        topic: str, incorrect_understanding: str, correct_understanding: str,
        thread_id: str, user_id: str, search_keywords: Optional[str] = None, group: str = "uncategorized",
    ) -> dict:
        """Record a chat correction for corroboration-tracking. Does NOT gate or delay anything --
        apply the correction within the current thread's own context immediately; this call is
        additional bookkeeping so a correction repeated across multiple threads or people can later
        be surfaced as a reviewed-PR candidate against the context repo. Returns
        {recorded: true, correction_id}. A failure (a missing required field) raises a tool error."""
        return _safe(tracker.record_correction, topic, incorrect_understanding, correct_understanding, thread_id, user_id, search_keywords, group)

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: CONTEXT_CORRECTION_TRACKER_LEDGER (required, fsspec URL), CONTEXT_CORRECTION_TRACKER_LEDGER_OPTIONS
    (optional JSON). Exposes record_correction only -- promotion requires a live github_pr_tools
    resource, which a standalone subprocess has no Dagster resource system to resolve (see module
    docstring)."""
    ledger = os.environ.get("CONTEXT_CORRECTION_TRACKER_LEDGER")
    if not ledger:
        raise RuntimeError("CONTEXT_CORRECTION_TRACKER_LEDGER must be set for the standalone MCP server.")
    ledger_options_json = os.environ.get("CONTEXT_CORRECTION_TRACKER_LEDGER_OPTIONS")
    ledger_options = json.loads(ledger_options_json) if ledger_options_json else None
    tracker = ContextCorrectionTracker(ledger=ledger, ledger_options=ledger_options)
    build_mcp_server(tracker).run()


class ContextCorrectionTrackerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers a `ContextCorrectionTracker` (default key `context_correction_tracker`), an
    inspection asset, and a sensor that promotes corroborated corrections to a reviewed PR via a
    configured `github_pr_tools_resource_key` resource. See module docstring for the full design
    rationale and non-goals."""

    resource_key: str = Field(default="context_correction_tracker", description="Dagster resource key the ContextCorrectionTracker is registered under.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource exposing record_correction "
            "only (promotion needs a live github_pr_tools resource a standalone subprocess can't "
            "resolve -- see module docstring)."
        ),
    )
    ledger: str = Field(description="fsspec URL for the correction ledger root (e.g. 's3://bucket/prefix', or a local path). One JSON file per correction.")
    ledger_options: Optional[Dict[str, Any]] = Field(default=None, description="Extra fsspec storage_options.")
    github_pr_tools_resource_key: str = Field(description="Resource key of an already-configured GithubPrToolsComponent resource. The sensor calls its propose_fix(branch, title, body, files) to open (never merge) a context-correction PR.")
    context_path: str = Field(default="context", description="Base path in the context repo new correction files are written under (same convention as context_sql_tool_server's own context_path).")
    base_branch: str = Field(default="main", description="Documentation only -- the actual base branch is whatever the github_pr_tools_resource_key resource is itself configured with.")
    branch_prefix: str = Field(default="correction/", description="Prefix for the PR branch name this component creates.")
    corroboration_similarity_threshold: float = Field(default=0.85, description="Cosine-similarity floor (over topic + correct_understanding embeddings) for two corrections to count as the same claim. Tighter than resolve's own entity-merge threshold -- a false-positive cluster here directly opens an unreviewed-feeling PR.")
    min_distinct_threads: int = Field(default=2, description="A cluster qualifies for promotion once it has at least this many DISTINCT thread_ids, OR at least min_distinct_users distinct user_ids (OR-combined -- either signal alone is real corroboration).")
    min_distinct_users: int = Field(default=2, description="See min_distinct_threads.")
    embed_provider: Literal["sentence_transformers", "openai", "cohere", "litellm", "voyage"] = Field(default="sentence_transformers", description="Embedding provider for corroboration clustering.")
    embed_model: Optional[str] = Field(default=None, description="Embedding model name.")
    embed_api_key_env_var: Optional[str] = Field(default=None, description="Env var holding the embedding provider's API key.", json_schema_extra={"ui:widget": "env_var"})
    sensor_name: str = Field(default="context_correction_promotion_sensor", description="Name of the promotion sensor.")
    minimum_interval_seconds: int = Field(default=900, description="Sensor tick interval.")
    default_status: Literal["RUNNING", "STOPPED"] = Field(default="STOPPED", description="Promotion opens real PRs -- stopped by default, same convention as every sensor in this repo that touches an external system.")
    inspection_asset_name: str = Field(default="context_correction_tracker_tools", description="Asset key for the inspection asset reporting this server's configured settings.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra asset tags, applied to the inspection asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners",), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Context Correction Tracker", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        tracker = ContextCorrectionTracker(ledger=self.ledger, ledger_options=self.ledger_options)
        resources: Dict[str, Any] = {self.resource_key: tracker}

        if self.mcp_server_resource_key:
            mcp_env = {"CONTEXT_CORRECTION_TRACKER_LEDGER": self.ledger}
            if self.ledger_options:
                mcp_env["CONTEXT_CORRECTION_TRACKER_LEDGER_OPTIONS"] = json.dumps(self.ledger_options)
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio",
                command=[sys.executable, "-m", _this_module_name()], env=mcp_env,
            )

        tags = dict(self.asset_tags or {})
        tags.setdefault("dagster-community/context-correction-tracker", self.resource_key)

        ledger_, ledger_options_ = self.ledger, self.ledger_options

        @asset(
            key=AssetKey.from_user_string(self.inspection_asset_name),
            group_name=self.group_name,
            description=self.description or "Reports the context-correction-tracker's configured settings.",
            owners=self.owners or [],
            tags=tags,
        )
        def _inspection_asset(context: AssetExecutionContext):
            pending = len(_CorrectionLedger(ledger_, ledger_options_).pending())
            context.add_output_metadata({
                "ledger": MetadataValue.text(ledger_),
                "pending_corrections": MetadataValue.int(pending),
                "tool_names": MetadataValue.json(["record_correction"]),
                "tool_descriptions": MetadataValue.json({
                    "record_correction": "Logs a chat correction for corroboration-tracking. Does not gate or delay anything within the current thread.",
                }),
            })

        github_pr_tools_resource_key = self.github_pr_tools_resource_key
        ledger, ledger_options = self.ledger, self.ledger_options
        corroboration_similarity_threshold = self.corroboration_similarity_threshold
        min_distinct_threads, min_distinct_users = self.min_distinct_threads, self.min_distinct_users
        embed_provider, embed_model, embed_api_key_env_var = self.embed_provider, self.embed_model, self.embed_api_key_env_var
        context_path, branch_prefix = self.context_path, self.branch_prefix

        @dg.sensor(
            name=self.sensor_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING if self.default_status == "RUNNING" else dg.DefaultSensorStatus.STOPPED,
            required_resource_keys={github_pr_tools_resource_key},
        )
        def _promotion_sensor(context: dg.SensorEvaluationContext):
            pr_tools = getattr(context.resources, github_pr_tools_resource_key)
            result = promote_corroborated_corrections(
                ledger, ledger_options,
                corroboration_similarity_threshold=corroboration_similarity_threshold,
                min_distinct_threads=min_distinct_threads, min_distinct_users=min_distinct_users,
                embed_provider=embed_provider, embed_model=embed_model, embed_api_key_env_var=embed_api_key_env_var,
                context_path=context_path, base_branch="main", branch_prefix=branch_prefix,
                propose_fix=lambda args: pr_tools.call("propose_fix", args), log=context.log,
            )
            context.log.info(f"context_correction_tracker promotion sensor: {result}")
            return dg.SkipReason(f"clusters_seen={result['clusters_seen']} promoted={result['promoted']}")

        return Definitions(assets=[_inspection_asset], sensors=[_promotion_sensor], resources=resources)


if __name__ == "__main__":
    main()
