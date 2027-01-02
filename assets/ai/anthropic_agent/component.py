"""Anthropic Agent Component.

Single-shot LLM agent with MCP tool support, using the Anthropic SDK directly
(no LiteLLM dependency). For multi-vendor support, see LiteLLMAgentComponent.

Anthropic's tool-calling shape differs from OpenAI's:
  - Tools: {name, description, input_schema} (no nested `function` wrapper)
  - Response: a list of content blocks, some `text`, some `tool_use`
  - Tool results: posted as `role: user` messages with `tool_result` content
    blocks (NOT a separate `role: tool`)

Output: a dict with the same shape as the other *_agent components for
consistency: {final_answer, iterations, tool_calls_made, tool_call_details,
transcript, stopped_reason, model, mcp_servers}.
"""
from typing import Any, Dict, List, Optional
import dagster as dg
from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    Failure,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import ConfigDict, Field, model_validator


class MCPServerSpec(dg.Model, dg.Resolvable):
    """One MCP server connection — stdio (subprocess), http (streamable), or sse.

    Declared inline (set `name` + the transport-specific fields), or shared via
    `server_resource_key` (an MCPServerResource component's resource_key) instead --
    exactly one of the two is required per entry.
    """

    name: Optional[str] = Field(
        default=None,
        description="Short name used to prefix tool names. Required when declaring the server inline; leave unset when using `server_resource_key`. Exactly one of `name` (inline spec) or `server_resource_key` is required.",
    )
    type: str = Field(
        default="stdio",
        description="Transport: 'stdio' (subprocess), 'http' (streamable-HTTP), or 'sse' (legacy).",
    )
    command: Optional[List[str]] = Field(default=None, description="stdio: [executable, ...args].")
    url: Optional[str] = Field(default=None, description="http / sse: full URL.")
    env: Optional[Dict[str, str]] = Field(default=None, description="stdio: extra env vars.")
    headers: Optional[Dict[str, str]] = Field(default=None, description="http / sse: literal HTTP headers.")
    headers_env: Optional[Dict[str, str]] = Field(
        default=None, description="http / sse: header_name → env_var_name, value read from env at materialization."
    )
    server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Resource key of an MCPServerResource component to use instead of declaring "
            "this server inline -- lets several agent components (and mcp_tool_call / "
            "mcp_tool_picker) share one registered server. Exactly one of `name` (inline "
            "spec) or `server_resource_key` is required."
        ),
    )
    instructions: Optional[str] = Field(
        default=None,
        description=(
            "Free-text usage guidance for this server (e.g. 'link each ticket as "
            "https://.../issues?issueNumber=<number>', 'show names, not IDs', 'this server is "
            "read-only') -- appended to the system prompt under a heading with the server's "
            "name, so every agent that uses this server (inline or via server_resource_key) "
            "gets the same guidance with no copy-paste. Combined with whatever `instructions` "
            "the MCP server itself returns in its own initialize response, if it sets one."
        ),
    )

    @model_validator(mode="after")
    def _exactly_one_server_source(self):
        if bool(self.name) == bool(self.server_resource_key):
            raise ValueError(
                "MCPServerSpec requires exactly one of `name` (+ transport fields, declared "
                "inline) or `server_resource_key` (an MCPServerResource component's resource_key)."
            )
        return self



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


# BEGIN agent outcome ledger (inlined per component; keep copies identical -- see tests/test_agent_outcome_ledger_drift.py)
# A tool server (github_pr_tools/linear_ticket_tools) WRITES one JSON-lines entry per consequential
# action it takes, keyed by the Dagster run_id an agent component threads through MCP's out-of-band
# request _meta (see each agent component's own `meta={"dagster_run_id": ...}` call in session.call_tool).
# An agent's own companion outcome asset READS that run's entries and collapses them into four buckets:
# filed (a real write happened), would_file (practice mode -- would have, but didn't), refused (a
# guardrail declined it -- e.g. a duplicate, a protected path), decisions_for_you (flagged for a human,
# e.g. an APPROVE a risk rule refuses). Matched by run_id, not a wall-clock time window -- a window
# mixes concurrent runs together.
import json as _oal_json
import os as _oal_os
import threading as _oal_threading
from datetime import datetime as _oal_datetime, timezone as _oal_timezone

_OUTCOME_LEDGER_LOCK = _oal_threading.Lock()


def _outcome_ledger_file(ledger_path: str, run_id: str) -> str:
    return _oal_os.path.join(_oal_os.path.expanduser(ledger_path), f"{run_id}.jsonl")


def write_outcome_ledger_entry(ledger_path: Optional[str], run_id: Optional[str], entry: Dict[str, Any]) -> None:
    """No-op unless both ledger_path and run_id are set -- zero behavior change for a tool server that
    hasn't configured a ledger_path, and zero entries for a call made with no run_id behind it (e.g. a
    human using `claude mcp add` directly, outside any Dagster run)."""
    if not ledger_path or not run_id:
        return
    path = _outcome_ledger_file(ledger_path, run_id)
    record = dict(entry)
    record.setdefault("ts", _oal_datetime.now(_oal_timezone.utc).isoformat(timespec="seconds"))
    record.setdefault("run_id", run_id)
    with _OUTCOME_LEDGER_LOCK:
        _oal_os.makedirs(_oal_os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(_oal_json.dumps(record, default=str) + "\n")


def read_outcome_ledger_entries(ledger_path: Optional[str], run_id: Optional[str]) -> List[Dict[str, Any]]:
    if not ledger_path or not run_id:
        return []
    path = _outcome_ledger_file(ledger_path, run_id)
    if not _oal_os.path.isfile(path):
        return []
    entries: List[Dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entries.append(_oal_json.loads(line))
            except ValueError:
                continue
    return entries


def _answer_decisions(answer: Any, marker: str) -> List[str]:
    """The lines under a trailing "<marker>:" heading in an agent's final answer (the LAST occurrence, any case),
    as plain strings. "none" / an empty section yields []. Capped at 10."""
    import re
    if not marker or not isinstance(answer, str):
        return []
    idx = answer.lower().rfind(marker.lower())
    if idx < 0:
        return []
    items = []
    for line in re.sub(r"^[\s:*_#]+", "", answer[idx + len(marker):]).splitlines():
        item = re.sub(r"^\s*(?:[-*\u2022]+|\d+[.)])\s*", "", line).strip()
        if re.search(r"\w", item) and item.strip(" .*_").lower() != "none":
            items.append(item)
    return items[:10]


def _answer_summary(answer: Any, marker: str, limit: int = 700) -> str:
    """The agent's final answer up to (not including) its "<marker>" section, trimmed to `limit` characters."""
    text = answer if isinstance(answer, str) else ""
    idx = text.lower().rfind(marker.lower()) if marker else -1
    if idx >= 0:
        text = text[:idx].rstrip("#*_:\t\n ")
    text = text.strip()
    return text[:limit] + ("\u2026" if len(text) > limit else "")


def summarize_outcome_ledger(entries: List[Dict[str, Any]], answer: Any = "",
                             decisions_marker: str = "decisions for you") -> Dict[str, Any]:
    """Collapse one run's ledger entries (+ the agent's final answer) into {status, filed, would_file, refused,
    decisions_for_you, summary}. status: needs_human (a decision_needed ledger entry) > filed (anything filed) >
    practice (only would_file entries: practice mode drafted, nothing was filed) > refused > nothing_new (no entries).
    decisions_for_you = decision_needed ledger entries (objects) then lines under the answer's `decisions_marker`
    section (strings); the answer's own decisions never change `status`."""
    filed, would_file, refused, decisions_for_you = [], [], [], []
    for e in entries:
        bucket = e.get("bucket")
        detail = {k: v for k, v in e.items() if k not in ("bucket", "run_id")}
        if bucket == "filed":
            filed.append(detail)
        elif bucket == "would_file":
            would_file.append(detail)
        elif bucket == "refused":
            refused.append(detail)
        elif bucket == "decision_needed":
            decisions_for_you.append(detail)
    if decisions_for_you:
        status = "needs_human"
    elif filed:
        status = "filed"
    elif would_file:
        status = "practice"
    elif refused:
        status = "refused"
    else:
        status = "nothing_new"
    return {
        "status": status, "filed": filed, "would_file": would_file,
        "refused": refused, "decisions_for_you": decisions_for_you + _answer_decisions(answer, decisions_marker),
        "summary": _answer_summary(answer, decisions_marker),
    }
# END agent outcome ledger


def _drafts_markdown(filed: List[Dict[str, Any]], would_file: List[Dict[str, Any]]) -> str:
    """The full text of what was filed, or what would have been filed in practice mode, as one
    markdown blob readable in the Dagster UI without digging through the run's own tool-call
    logs -- a readable outcome, not just counts."""
    parts = []
    for row in would_file:
        parts.append(f"## {row.get('title', '(untitled)')}\n\n_Practice mode, not filed ({row.get('component', '')})._\n\n{row.get('body', '')}")
    for row in filed:
        link = f" {row['url']}" if row.get("url") else ""
        parts.append(f"## {row.get('title', row.get('kind', 'filed'))}\n\n_Filed ({row.get('kind', '')}).{link}_\n\n{row.get('body', '')}")
    return "\n\n---\n\n".join(parts) or "Nothing was filed or drafted."


# BEGIN report-manifest (inlined per component; keep copies identical across report_tools_server / anthropic_agent /
# slack_reply / teams_reply / slack_chat_tools -- see tests/test_report_manifest_drift.py)
import json as _rm_json  # noqa: E402,F401
import os as _rm_os  # noqa: E402,F401
import shutil as _rm_shutil  # noqa: E402,F401
import threading as _rm_threading  # noqa: E402,F401
import time as _rm_time  # noqa: E402,F401

_REPORT_MANIFEST_LOCK = _rm_threading.Lock()


def _report_run_dir(files_dir: str, run_id: Optional[str]) -> str:
    return _rm_os.path.join(_rm_os.path.expanduser(files_dir), run_id or "_unscoped")


def _report_manifest_path(files_dir: str, run_id: Optional[str]) -> str:
    return _rm_os.path.join(_report_run_dir(files_dir, run_id), "manifest.json")


def read_run_manifest(files_dir: str, run_id: Optional[str]) -> List[Dict[str, Any]]:
    """Every file {file_id, name, media_type, path, size_bytes, tool, created_at} report_tools_server has
    written for this run so far. Trusted, run-scoped lookup -- same reasoning as receipts_db_path's own
    receipt_ids_for_run: a caller only ever reads its OWN run's files by the run id Dagster itself put on the
    run (never an argument an agent could spoof)."""
    path = _report_manifest_path(files_dir, run_id)
    if not _rm_os.path.isfile(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = _rm_json.load(f)
        return data if isinstance(data, list) else []
    except (OSError, ValueError):
        return []


def append_to_report_manifest(files_dir: str, run_id: Optional[str], entry: Dict[str, Any]) -> None:
    run_dir = _report_run_dir(files_dir, run_id)
    with _REPORT_MANIFEST_LOCK:
        _rm_os.makedirs(run_dir, exist_ok=True)
        existing = read_run_manifest(files_dir, run_id)
        existing.append(entry)
        manifest_path = _report_manifest_path(files_dir, run_id)
        tmp_path = manifest_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            _rm_json.dump(existing, f)
        _rm_os.replace(tmp_path, manifest_path)


def lookup_report_file(files_dir: str, run_id: Optional[str], file_id: str) -> Optional[Dict[str, Any]]:
    for entry in read_run_manifest(files_dir, run_id):
        if entry.get("file_id") == file_id:
            return entry
    return None


def sweep_old_report_runs(files_dir: str, retention_hours: float) -> int:
    """Delete run folders under files_dir whose manifest.json is older than retention_hours. Best-effort: a run
    folder with no manifest.json yet, or one that loses a race with a concurrent writer, is skipped rather than
    raised -- this runs opportunistically on every tool call, not as a scheduled job."""
    base = _rm_os.path.expanduser(files_dir)
    if not _rm_os.path.isdir(base):
        return 0
    cutoff = _rm_time.time() - max(0.0, retention_hours) * 3600
    removed = 0
    for name in list(_rm_os.listdir(base)):
        run_dir = _rm_os.path.join(base, name)
        manifest = _rm_os.path.join(run_dir, "manifest.json")
        if not _rm_os.path.isdir(run_dir) or not _rm_os.path.isfile(manifest):
            continue
        try:
            if _rm_os.path.getmtime(manifest) < cutoff:
                _rm_shutil.rmtree(run_dir, ignore_errors=True)
                removed += 1
        except OSError:
            continue
    return removed
# END report-manifest


from typing import Literal  # noqa: E402,F401


class HostedSkillSpec(dg.Model, dg.Resolvable):
    """One entry in `hosted_skills` -- a skill Claude runs with code execution in Anthropic's
    hosted sandbox, as opposed to `skill_keys`' plain load_skill/read_skill_file (text only,
    no code execution). Either a literal `type` + `skill_id` (e.g. one of Anthropic's own
    built-in skills: 'pdf', 'docx', 'xlsx', 'pptx'), or `skill_resource_key` pointing at a
    SkillResourceComponent with `publish_as_custom_skill: true` (resolved to a 'custom'
    skill_id at run time) -- exactly one of the two is required."""

    type: Optional[Literal["anthropic", "custom"]] = Field(default=None, description="'anthropic' for a built-in skill (pdf/docx/xlsx/pptx), 'custom' for one uploaded via the Skills API. Required together with skill_id; leave both unset when using skill_resource_key instead.")
    skill_id: Optional[str] = Field(default=None, description="The skill id -- a built-in name ('pdf', 'docx', 'xlsx', 'pptx') when type='anthropic', or an uploaded skill_id ('skill_...') when type='custom'. Required together with type.")
    skill_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Resource key of a SkillResourceComponent with publish_as_custom_skill: true -- "
            "resolved to that skill's anthropic_skill_id at run time, as type='custom'. "
            "Alternative to type+skill_id; exactly one of the two is required."
        ),
    )
    version: str = Field(default="latest", description="Skill version -- a date string (Anthropic skills) or version id (custom skills), or 'latest' (default) for the most recent.")

    @model_validator(mode="after")
    def _exactly_one_skill_source(self):
        literal_set = bool(self.type) or bool(self.skill_id)
        if bool(literal_set) == bool(self.skill_resource_key):
            raise ValueError("HostedSkillSpec requires exactly one of (type + skill_id) or skill_resource_key.")
        if literal_set and not (self.type and self.skill_id):
            raise ValueError("HostedSkillSpec: type and skill_id must both be set together.")
        return self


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


class AnthropicAgentComponent(Component, Model, Resolvable):
    """Single-shot agent using the Anthropic SDK directly + MCP tools.

    Example:
        ```yaml
        type: dagster_community_components.AnthropicAgentComponent
        attributes:
          asset_name: dagster_plus_claude_agent
          prompt: "Summarize the last 5 runs in this Dagster+ deployment."
          model: claude-haiku-4-5-20251001
          api_key_env_var: ANTHROPIC_API_KEY
          max_iterations: 8
          mcp_servers:
            - name: dgp
              type: http
              url: https://mcp.agent.dagster.cloud/mcp/
              headers:
                Dagster-Cloud-Organization: my-org
              headers_env:
                Authorization: DAGSTER_PLUS_BEARER
        ```
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output Dagster asset name.")
    prompt: str = Field(description="User prompt sent to the model on the first turn.")
    system_prompt: Optional[str] = Field(default=None, description="System prompt (Anthropic top-level param).")
    context_notes: Optional[str] = Field(
        default=None,
        description=(
            "Free text appended to the system prompt under its own heading, naming what's "
            "deliberate in the repo/environment this agent reviews -- a demo's artificial "
            "flakiness, a test fixture that's supposed to fail, a known limitation that isn't a "
            "bug. Without this, an advisor agent has filed 'fix' findings against exactly the "
            "things a repo was built to demonstrate. Not a substitute for reading the repo's own "
            "README/CONTRIBUTING first (put that instruction in the prompt or system_prompt "
            "instead) -- this is for the handful of things worth saying explicitly even after "
            "that, or when no such doc exists."
        ),
    )
    model_id: str = Field(
        alias="model",
        default="claude-haiku-4-5-20251001",
        description="Anthropic model id (e.g. claude-opus-4-7, claude-sonnet-4-6, claude-haiku-4-5-20251001).",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Anthropic connection in this project (a anthropic_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(default="ANTHROPIC_API_KEY", description="Env var with the Anthropic API key.", json_schema_extra={"ui:widget": "env_var"})
    base_url_env_var: Optional[str] = Field(default=None, description="Optional env var with a custom base_url.", json_schema_extra={"ui:widget": "env_var"})
    temperature: float = Field(default=0.0, description="Sampling temperature. Ignored on current Claude models (Fable, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) and by Anthropic SDK 2.x, which reject sampling parameters.")
    max_tokens: int = Field(default=2048, description="Max tokens per model call.")
    thinking_budget: Optional[int] = Field(
        default=None,
        description=(
            "Max reasoning-trace tokens for Claude thinking mode "
            "(claude-opus-4.1+, claude-sonnet-4+). When set, Anthropic returns "
            "a `thinking` block alongside the visible answer showing the "
            "model's reasoning trace. Cost implication: thinking tokens are "
            "billed as output tokens. Leave None (default) for standard "
            "non-thinking behavior."
        ),
    )
    prompt_caching: bool = Field(
        default=False,
        description=(
            "Anthropic prompt caching. When true, wraps the system prompt "
            "with `cache_control: {type: ephemeral}`. First call warms "
            "the cache (~25% surcharge on that call); subsequent calls "
            "within ~5 min read from cache (~90% cheaper on the cached "
            "prefix). Big win for long system prompts + MCP tool schemas "
            "that repeat across pipeline runs OR across loop iterations."
        ),
    )
    max_iterations: int = Field(default=10, ge=1, le=100, description="Max tool-call rounds.")
    mcp_servers: List[MCPServerSpec] = Field(default_factory=list, description="MCP servers to expose as tools.")
    allowed_tools: Optional[List[str]] = Field(
        default=None,
        description=(
            "Optional allowlist of namespaced tool names (e.g. 'dagster_plus__list_runs'), "
            "'*' wildcards supported (fnmatch), applied across every mcp_servers entry. "
            "Default: all discovered tools. A server can expose many tools the agent "
            "shouldn't be able to call (e.g. a hosted Dagster+ MCP server's "
            "terminate_run/rerun_run/delete_alert_policy alongside read-only ones) -- this "
            "is the lever to restrict an agent to a safe subset, e.g. "
            "['dagster_plus__list_*', 'dagster_plus__get_*']."
        ),
    )
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(
        default=None,
        description=(
            "Tool name(s)/fnmatch patterns the model MUST call at least once before it's allowed "
            "to finish -- a model that writes findings and then answers 'to be filed' without "
            "actually calling the filing tool is a real, repeatedly observed failure mode that "
            "prompt wording alone doesn't reliably prevent. Each entry is either a single "
            "pattern (that exact tool is required) or a list of patterns (an 'any of' group -- "
            "satisfied by calling any one of them). When the model tries to stop without having "
            "called every required entry, it gets ONE reminder message (consuming one of "
            "max_iterations' own rounds, not extra budget) and a chance to call them before "
            "finishing; whether a call itself succeeded or errored doesn't matter here, only "
            "whether it was attempted. See on_required_tool_calls_missing for what happens if "
            "it still hasn't after that."
        ),
    )
    on_required_tool_calls_missing: Literal["fail", "warn"] = Field(
        default="fail",
        description=(
            "What happens when required_tool_calls is set and still unsatisfied after the one "
            "reminder. 'fail' (default) raises, so the run fails and the reason is in the run's "
            "own failure message -- turns 'did it act' into a guarantee instead of a hope. "
            "'warn' never raises; the result (and the materialization's own metadata) instead "
            "carries required_tools_missing, the list of entries that were never satisfied "
            "(empty list when everything required was called)."
        ),
    )
    skill_keys: Optional[List[str]] = Field(
        default=None,
        description="SkillResource resource_keys (from SkillResourceComponent) to make available to this agent. Each listed skill's name/description go into the agent's context up front; the full SKILL.md only loads if the agent actually calls load_skill.",
    )
    hosted_skills: Optional[List[HostedSkillSpec]] = Field(
        default=None,
        description=(
            "Skills Claude runs with CODE EXECUTION in Anthropic's hosted sandbox -- a "
            "DIFFERENT, separate mechanism from skill_keys (which only ever returns text, "
            "never runs anything). Enables the code_execution tool and the request's "
            "container.skills automatically. Up to 20 entries (Anthropic's own limit) -- "
            "more raises a clear error at build_defs time. Each entry is a built-in skill "
            "('anthropic' type, e.g. skill_id: pdf/docx/xlsx/pptx) or a custom one uploaded "
            "via a SkillResourceComponent(publish_as_custom_skill=true), referenced by "
            "skill_resource_key. Files Claude's code execution generates come back in this "
            "asset's own output (`files`) and materialization metadata, and -- when "
            "hosted_skills_files_dir is also set -- are written there too, in the SAME "
            "manifest.json shape report_tools_server uses, so slack_reply's/teams_reply's "
            "own report_files_dir delivers them with no changes needed there. Claude models "
            "only; the code and any file contents go to Anthropic; billed by execution time "
            "after a free monthly allowance (Anthropic's own pricing, not this repo's); the "
            "sandbox has no internet access."
        ),
    )
    code_execution_tool_version: str = Field(
        default="code_execution_20250825",
        description=(
            "Tool `type` string for the code execution tool hosted_skills enables -- "
            "'code_execution_20250825' (the broadly-supported default) or a later version "
            "(e.g. 'code_execution_20260120'/'code_execution_20260521') for programmatic "
            "tool calling or REPL state persistence. No anthropic-beta header is needed for "
            "any of these -- confirmed against Anthropic's own current docs, not the older, "
            "now-unnecessary beta header some earlier guidance mentioned."
        ),
    )
    hosted_skills_files_dir: Optional[str] = Field(
        default=None,
        description=(
            "Local directory root -- hosted_skills only. When set, every file Claude's code "
            "execution generates is ALSO written here (one subfolder per dagster/run_id, a "
            "manifest.json per run) in the exact same shape report_tools_server uses -- so "
            "slack_reply/teams_reply's own report_files_dir (and slack_chat_tools' "
            "upload_files) deliver these files with zero changes needed there. Point it at "
            "the SAME directory if you want generated files from both report_tools_server "
            "and hosted_skills delivered through one report_files_dir."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog. Defaults to ['llm', 'agent', 'anthropic'].",
    )
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")
    outcome_ledger_path: Optional[str] = Field(
        default=None,
        description=(
            "Directory a ledger-aware tool server (github_pr_tools/linear_ticket_tools, its own "
            "ledger_path field pointed at this SAME directory) writes this run's consequential "
            "actions into, keyed by run_id -- read by the companion outcome asset (see "
            "emit_outcome_asset). Unset: the outcome asset still emits (when enabled), just with "
            "empty filed/would_file/refused/decisions_for_you."
        ),
    )
    decisions_marker: str = Field(
        default="decisions for you",
        description=(
            "Heading (case-insensitive) that starts the agent's 'decisions for a person' section at the end of its "
            "final answer. The lines under it fill the outcome asset's decisions_for_you (\"none\" gives nothing), "
            "and the answer text before it becomes the outcome's `summary` metadata (700 chars). Empty disables both."
        ),
    )
    emit_outcome_asset: bool = Field(
        default=False,
        description=(
            "Build a companion '{asset_name}_outcome' asset (same partitions_def as this asset) that "
            "collapses this run's outcome-ledger entries (see outcome_ledger_path) plus this asset's "
            "own final_answer into {status, filed, would_file, refused, decisions_for_you, text} -- "
            "matched by run_id, not a wall-clock time window (which mixes concurrent runs together). "
            "Shaped to feed agent_fixture_check directly."
        ),
    )

    partition_type: Optional[str] = Field(default=None, description="'daily' | 'weekly' | 'monthly' | 'hourly' | 'static' | 'multi' | 'dynamic'.")

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(default=None, description="ISO date for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static/multi.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition.")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec.")

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="FreshnessPolicy max lag in minutes.")
    freshness_cron: Optional[str] = Field(default=None, description="FreshnessPolicy deadline cron schedule.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on failure.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries.")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps', 'skill_keys'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Anthropic Agent', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, load_context, {"api_key_env_var": "api_key_env_var"})
        try:
            import anthropic  # noqa: F401
        except ImportError:
            import warnings
            warnings.warn(
                f"anthropic_agent '{self.asset_name}': the anthropic SDK is not installed (pip "
                "install 'anthropic>=0.40.0') -- dg check/defs-load succeeds, but every "
                "materialization will fail at run time with this exact error. Install it now "
                "instead of waiting for the first real run to find out.",
                stacklevel=2,
            )
        asset_name = self.asset_name
        prompt = self.prompt
        system_prompt = self.system_prompt
        context_notes = self.context_notes
        model = self.model_id
        api_key_env_var = self.api_key_env_var
        base_url_env_var = self.base_url_env_var
        temperature = self.temperature
        max_tokens = self.max_tokens
        thinking_budget = self.thinking_budget
        prompt_caching = self.prompt_caching
        max_iterations = self.max_iterations
        mcp_servers = self.mcp_servers
        allowed_tools = self.allowed_tools
        required_tool_calls = self.required_tool_calls
        on_required_tool_calls_missing = self.on_required_tool_calls_missing
        skill_keys = self.skill_keys or []
        hosted_skills = self.hosted_skills or []
        if len(hosted_skills) > 20:
            raise ValueError(f"AnthropicAgentComponent {asset_name!r}: hosted_skills has {len(hosted_skills)} entries, over Anthropic's own 20-skills-per-request limit.")
        code_execution_tool_version = self.code_execution_tool_version
        hosted_skills_files_dir = self.hosted_skills_files_dir
        group_name = self.group_name
        description = self.description
        owners = self.owners or []
        outcome_ledger_path = self.outcome_ledger_path
        emit_outcome_asset = self.emit_outcome_asset
        decisions_marker = self.decisions_marker

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        _inferred_kinds = list(self.kinds or ["llm", "agent", "anthropic"])
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""
        if skill_keys:
            # Dagster's own strict tag-value validation only allows alpha-numeric/'_'/'-'/'.'
            # (<=63 chars) -- a literal comma-joined value would crash build_defs with
            # DagsterInvalidDefinitionError the moment 2+ skill_keys are configured, so
            # commas are swapped for '-' here (',' isn't in the allowed set).
            import re
            _skill_tag_value = re.sub(r"[^A-Za-z0-9_.\-]", "-", ",".join(skill_keys))[:63]
            _all_tags.setdefault("dagster-community/skill", _skill_tag_value)

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from datetime import timedelta
            from dagster import FreshnessPolicy
            _lag = timedelta(minutes=int(self.freshness_max_lag_minutes))
            _freshness_policy = (
                FreshnessPolicy.cron(deadline_cron=self.freshness_cron, lower_bound_delta=_lag)
                if self.freshness_cron
                else FreshnessPolicy.time_window(fail_window=_lag)
            )

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        # Union of every mcp_servers[].server_resource_key in use -- resolved once at
        # build_defs time (the YAML is static even though which path each entry takes
        # is only read at materialization time).
        _mcp_resource_keys = {s.server_resource_key for s in mcp_servers if s.server_resource_key}
        # Parallel, independent mechanism for skills (resources/skill_resource) -- a
        # SkillResource's describe()/load()/read_file() are only resolved via
        # getattr(context.resources, key) at run time, same as server_resource_key above.
        _skill_resource_keys = set(skill_keys)
        # Same mechanism, a third time, for hosted_skills[].skill_resource_key entries --
        # resolved to a describe()['anthropic_skill_id'] at run time, same as skill_keys above.
        _hosted_skill_resource_keys = {s.skill_resource_key for s in hosted_skills if s.skill_resource_key}
        _required_resource_keys = _mcp_resource_keys | _skill_resource_keys | _hosted_skill_resource_keys

        @asset(
            key=AssetKey.from_user_string(asset_name),
            partitions_def=partitions_def,
            group_name=group_name,
            description=description,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            retry_policy=_retry_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=_required_resource_keys or None,
        )
        def _agent_asset(context: AssetExecutionContext) -> Dict[str, Any]:
            import asyncio

            # Resolve every configured skill at the very start of execution, before any
            # model call or system-prompt construction -- the earliest point this
            # component's own code can check that a skill_keys entry is real: Dagster only
            # binds cross-component resources at run time, not at this component's own
            # build_defs/parse time. Mirrors server_resource_key's own
            # getattr(context.resources, key) convention above.
            skill_resources: Dict[str, Any] = {}  # skill display name -> SkillResource
            for _key in skill_keys:
                try:
                    _res = getattr(context.resources, _key)
                except Exception as e:
                    raise ValueError(
                        f"skill_keys references {_key!r} but no resource is registered "
                        f"under that key: {e}"
                    ) from e
                if not (hasattr(_res, "describe") and hasattr(_res, "load")):
                    raise ValueError(
                        f"skill_keys references {_key!r}, but the resource registered "
                        f"under that key is not a SkillResource (missing describe()/load())."
                    )
                _info = _res.describe()
                skill_resources[_info["name"]] = _res

            # Resolved once per run: each entry's shared MCPServerResource config, or
            # its own inline spec -- either way the same dict shape _run_agent expects.
            resolved_mcp_servers = [
                getattr(context.resources, s.server_resource_key).model_dump()
                if s.server_resource_key
                else s.model_dump()
                for s in mcp_servers
            ]

            # hosted_skills: a literal type+skill_id, or a skill_resource_key resolved to its
            # anthropic_skill_id at run time (SkillResourceComponent(publish_as_custom_skill))
            # -- same getattr(context.resources, key) convention as skill_keys above.
            resolved_hosted_skills: List[Dict[str, str]] = []
            for _spec in hosted_skills:
                if _spec.skill_resource_key:
                    try:
                        _hres = getattr(context.resources, _spec.skill_resource_key)
                    except Exception as e:
                        raise ValueError(
                            f"hosted_skills references skill_resource_key {_spec.skill_resource_key!r} "
                            f"but no resource is registered under that key: {e}"
                        ) from e
                    _hinfo = _hres.describe() if hasattr(_hres, "describe") else {}
                    _hid = _hinfo.get("anthropic_skill_id")
                    if not _hid:
                        raise ValueError(
                            f"hosted_skills references skill_resource_key {_spec.skill_resource_key!r}, "
                            "but that resource has no anthropic_skill_id -- set "
                            "publish_as_custom_skill: true on its SkillResourceComponent."
                        )
                    resolved_hosted_skills.append({"type": "custom", "skill_id": _hid, "version": _spec.version})
                else:
                    resolved_hosted_skills.append({"type": _spec.type, "skill_id": _spec.skill_id, "version": _spec.version})

            substitutions = {"run_id": context.run_id, "tags": dict(context.run.tags or {})}
            if context.has_partition_key:
                pk = context.partition_key
                if hasattr(pk, "keys_by_dimension"):
                    substitutions["partition_key"] = str(pk)
                    substitutions["partition_keys"] = dict(pk.keys_by_dimension)
                else:
                    substitutions["partition_key"] = str(pk)
                    substitutions["partition_keys"] = {}
            resolved_prompt = _substitute(prompt, substitutions)
            resolved_system = _substitute(system_prompt, substitutions) if system_prompt else None
            if context_notes:
                _notes_block = f"## What's deliberate here (not a problem)\n{context_notes}"
                resolved_system = (resolved_system + "\n\n" + _notes_block) if resolved_system else _notes_block
            # `{tag.<key>}` in a stdio server's own `env` -- e.g. env: {REQUESTER: "{tag.slack/user}"}
            # -- is how a per-run identifier reaches a spawned MCP tool subprocess's environment
            # WITHOUT the model ever supplying it as a tool argument (see slack_agent_request_sensor
            # / dagster_workflow_tools' launch_job for why that distinction matters).
            for _srv in resolved_mcp_servers:
                if isinstance(_srv.get("env"), dict):
                    _srv["env"] = {k: (_substitute(v, substitutions) if isinstance(v, str) else v) for k, v in _srv["env"].items()}

            try:
                result = asyncio.run(
                    _run_agent(
                        log=context.log,
                        prompt=resolved_prompt,
                        system_prompt=resolved_system,
                        model=model,
                        api_key_env_var=api_key_env_var,
                        base_url_env_var=base_url_env_var,
                        temperature=temperature,
                        max_tokens=max_tokens,
                        max_iterations=max_iterations,
                        mcp_servers=resolved_mcp_servers,
                        thinking_budget=thinking_budget,
                        prompt_caching=prompt_caching,
                        skill_resources=skill_resources,
                        allowed_tools=allowed_tools,
                        required_tool_calls=required_tool_calls,
                        hosted_skills=resolved_hosted_skills,
                        code_execution_tool_version=code_execution_tool_version,
                        hosted_skills_files_dir=hosted_skills_files_dir,
                        run_id=context.run.run_id,
                    )
                )
            except BaseException as e:
                leaf = _unwrap_exception_group(e)
                if leaf is e:
                    raise
                info = _provider_error_metadata(leaf)
                headline = info["error_class"]
                if info["provider"] or info["status_code"] is not None:
                    headline += f" ({info['provider'] or 'unknown provider'}, status {info['status_code']})"
                raise Failure(
                    description=f"Agent run failed: {headline}: {info['error_message']}",
                    metadata={k: MetadataValue.text(str(v)) for k, v in info.items() if v is not None},
                ) from leaf
            if result.get("required_tools_missing") and on_required_tool_calls_missing == "fail":
                raise RuntimeError(
                    "required_tool_calls not satisfied: " + _required_tools_reminder_text(result["required_tools_missing"])
                )

            md = {
                "final_answer": MetadataValue.md(result["final_answer"] or "_(empty)_"),
                "iterations": MetadataValue.int(result["iterations"]),
                "tool_calls_made": MetadataValue.int(result["tool_calls_made"]),
                "model": MetadataValue.text(model),
                "stopped_reason": MetadataValue.text(result["stopped_reason"]),
            }
            if result["tool_call_details"]:
                md["tool_calls"] = MetadataValue.json(result["tool_call_details"])
            if result.get("combined_server_instructions"):
                md["mcp_server_instructions"] = MetadataValue.md(result["combined_server_instructions"])
            if "required_tools_missing" in result:
                md["required_tools_missing"] = MetadataValue.json(result["required_tools_missing"])
            if skill_keys:
                md["skills_available"] = MetadataValue.json(
                    [res.describe() for res in skill_resources.values()]
                )
                md["skills_loaded"] = MetadataValue.json(sorted(result["loaded_skill_names"]))
                md["skill_load_count"] = MetadataValue.int(result["skill_load_count"])
            if hosted_skills:
                md["hosted_skills_used"] = MetadataValue.json(resolved_hosted_skills)
                md["hosted_skill_files"] = MetadataValue.json([
                    {"name": f["name"], "media_type": f["media_type"], "size_bytes": len(f["bytes"]) if "bytes" in f else f.get("size_bytes")}
                    for f in result.get("files", [])
                ])
            context.add_output_metadata(md)
            return result

        assets_list: List[Any] = [_agent_asset]
        if emit_outcome_asset:
            @asset(
                key=AssetKey.from_user_string(f"{asset_name}_outcome"),
                partitions_def=partitions_def,
                group_name=group_name,
                freshness_policy=_freshness_policy,
                retry_policy=_retry_policy,
                ins={"agent_result": dg.AssetIn(AssetKey.from_user_string(asset_name))},
                description=(
                    f"Structured outcome for {asset_name} -- status, filed, would_file, refused, "
                    "decisions_for_you -- from its outcome ledger, matched by this run's own run_id."
                ),
            )
            def _agent_outcome_asset(context: AssetExecutionContext, agent_result: Dict[str, Any]) -> Dict[str, Any]:
                entries = read_outcome_ledger_entries(outcome_ledger_path, context.run.run_id)
                outcome = summarize_outcome_ledger(entries, agent_result.get("final_answer", ""), decisions_marker)
                outcome["text"] = agent_result.get("final_answer", "")
                if "required_tools_missing" in agent_result:
                    outcome["required_tools_missing"] = agent_result["required_tools_missing"]
                md = {
                    "status": MetadataValue.text(outcome["status"]),
                    "filed_count": MetadataValue.int(len(outcome["filed"])),
                    "would_file_count": MetadataValue.int(len(outcome["would_file"])),
                    "refused_count": MetadataValue.int(len(outcome["refused"])),
                    "decisions_for_you_count": MetadataValue.int(len(outcome["decisions_for_you"])),
                    "summary": MetadataValue.md(outcome["summary"]),
                    "drafts": MetadataValue.md(_drafts_markdown(outcome["filed"], outcome["would_file"])),
                }
                if "required_tools_missing" in outcome:
                    md["required_tools_missing"] = MetadataValue.json(outcome["required_tools_missing"])
                context.add_output_metadata(md)
                return outcome

            assets_list.append(_agent_outcome_asset)

        return Definitions(assets=assets_list)


def _substitute(s: str, substitutions: Dict[str, Any]) -> str:
    """Substitute `{partition_key}` / `{partition_keys.<dim>}` / `{run_id}` / `{tag.<key>}` in a
    string. `{tag.<key>}` reads a Dagster run tag -- any key, including slash-namespaced ones
    like `slack/thread_ts` -- so a chat-triggered run can hand its own identifiers (channel,
    thread, requester) into a prompt or an MCP server's `env` without ever putting message text
    in a tag. A tag that isn't set leaves the placeholder untouched (same graceful-fallback
    shape as agentic_pipeline's `{input}`/run_input_tag), rather than silently substituting an
    empty string."""
    if "{" not in s:
        return s
    out = s
    out = out.replace("{run_id}", str(substitutions.get("run_id", "")))
    out = out.replace("{partition_key}", str(substitutions.get("partition_key", "")))
    for dim, val in (substitutions.get("partition_keys") or {}).items():
        out = out.replace("{partition_keys." + dim + "}", str(val))
    tags = substitutions.get("tags") or {}
    if tags and "{tag." in out:
        import re
        out = re.sub(r"\{tag\.([^{}]+)\}", lambda m: str(tags[m.group(1)]) if m.group(1) in tags else m.group(0), out)
    return out


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a partitions_def from the canonical fields. Strict combinations only."""
    from dagster import (
        DailyPartitionsDefinition,
        WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition,
        StaticPartitionsDefinition,
        MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start'")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _axis(partition_dimensions[0])
        return MultiPartitionsDefinition({d["name"]: _axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _vals = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _vals = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _vals:
            raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_vals)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _vals or not partition_start:
            raise ValueError("partition_type='multi' requires partition_values and partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_vals),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _resolve_headers(cfg: Dict[str, Any], server_name: str) -> Dict[str, str]:
    import os

    headers: Dict[str, str] = {}
    import os as _hdr_os
    import re as _hdr_re
    for k, v in (cfg.get("headers") or {}).items():
        # "${ENV_VAR}" in a literal header is read from the env, e.g. Authorization: "Bearer ${MY_TOKEN}"
        # when the env var holds only the token.
        def _env_ref(m, _k=k):
            val = _hdr_os.environ.get(m.group(1))
            if val is None:
                raise ValueError(f"MCP server {server_name!r} header {_k!r} references env var {m.group(1)!r}, but it isn't set.")
            return val
        headers[k] = _hdr_re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", _env_ref, str(v))
    for header_name, env_var in (cfg.get("headers_env") or {}).items():
        val = os.environ.get(env_var)
        if val is None:
            raise ValueError(
                f"MCP server '{server_name}' references env var {env_var!r} for header "
                f"{header_name!r}, but it isn't set."
            )
        headers[header_name] = val
    return headers


def _tool_name_allowed(name: str, allowed: Optional[List[str]]) -> bool:
    """`allowed` is a list of names/fnmatch patterns ('*' wildcards) matched against the
    namespaced tool name ('{server}__{tool}'). No allowlist = everything allowed."""
    if not allowed:
        return True
    import fnmatch
    return any(fnmatch.fnmatch(name, pattern) for pattern in allowed)


def _missing_required_tool_groups(called_names: List[str], required_tool_calls: List[Any]) -> List[Any]:
    """required_tool_calls: each entry is a single pattern (required) or a list of patterns (an
    'any of' group). Returns the entries never satisfied by any name in called_names -- whether a
    matched call itself errored doesn't matter, only whether it was attempted."""
    missing = []
    for entry in required_tool_calls:
        patterns = entry if isinstance(entry, list) else [entry]
        if not any(_tool_name_allowed(name, patterns) for name in called_names):
            missing.append(entry)
    return missing


def _required_tools_reminder_text(missing: List[Any]) -> str:
    parts = [("one of: " + ", ".join(g)) if isinstance(g, list) else g for g in missing]
    return (
        "Before finishing, you still need to call: " + "; ".join(parts) + ". "
        "Call the required tool(s) now, then give your final answer."
    )


def _unwrap_exception_group(exc: BaseException) -> BaseException:
    """Walk down nested ExceptionGroup/BaseExceptionGroup wrappers to the real leaf error.

    A provider error raised from inside `_run_agent`'s `async with AsyncExitStack() as stack:`
    block -- which owns the MCP stdio client -- gets wrapped in a BaseExceptionGroup by
    anyio's TaskGroup during the client's teardown, burying the real error one or more
    levels deep behind an opaque "unhandled errors in a TaskGroup" message. Duck-typed on
    `.exceptions` (both the 3.11+ builtin and the 3.10 `exceptiongroup` backport expose it)
    so this needs no import of either. Cancellation noise from sibling tasks being torn
    down is skipped in favor of the real error."""
    seen = exc
    while True:
        subs = getattr(seen, "exceptions", None)
        if not subs:
            return seen
        real = [s for s in subs if "Cancelled" not in type(s).__name__]
        if not real:
            return seen
        seen = real[0]


def _provider_error_metadata(exc: BaseException) -> Dict[str, Any]:
    """Best-effort provider/status/message extraction, duck-typed across provider SDK
    exception shapes (litellm/openai: `.llm_provider`/`.status_code`/`.message`; anthropic/
    google-genai: `.status_code`/`.code`) so this needs no import of any of them."""
    provider = getattr(exc, "llm_provider", None) or getattr(exc, "provider", None)
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(exc, "code", None)
    message = getattr(exc, "message", None) or str(exc) or type(exc).__name__
    return {
        "error_class": type(exc).__name__,
        "provider": str(provider) if provider else None,
        "status_code": status,
        "error_message": str(message),
    }


async def _connect_mcp(stack, log, mcp_servers, allowed_tools=None):
    """Bring up every MCP server. Returns (tool_index, anthropic_tools, servers_used,
    server_instructions) -- the last is name -> combined saved-config `instructions` + the
    server's own initialize() `instructions` (when either is set)."""
    tool_index: Dict[str, Any] = {}
    anthropic_tools: List[Dict[str, Any]] = []
    servers_used: List[str] = []
    server_instructions: Dict[str, str] = {}

    for cfg in mcp_servers:
        transport = cfg.get("type", "stdio")
        name = cfg["name"]
        if transport == "stdio":
            import os
            from mcp import ClientSession, StdioServerParameters
            from mcp.client.stdio import stdio_client

            cmd = cfg.get("command") or []
            if not cmd:
                raise ValueError(f"MCP server '{name}' is stdio but command is empty.")
            # Inherit the deployment's own environment (tokens, DAGSTER_* / ENG_* settings) -- the
            # stdio client's own default env is a short allowlist (PATH/HOME/...), not the parent
            # process's environment, so a config-only `env:` would otherwise silently start every
            # tool server with none of the deployment's real variables set.
            params = StdioServerParameters(command=cmd[0], args=list(cmd[1:]), env={**os.environ, **(cfg.get("env") or {})})
            log.info(f"[mcp:{name}] starting stdio server: {' '.join(cmd)}")
            read, write = await stack.enter_async_context(stdio_client(params))
            session = await stack.enter_async_context(ClientSession(read, write))
            init_result = await session.initialize()
        elif transport in ("http", "streamable_http", "streamable-http"):
            from mcp import ClientSession

            url = cfg.get("url")
            if not url:
                raise ValueError(f"MCP server '{name}' is http but url is empty.")
            headers = _resolve_headers(cfg, name)
            log.info(
                f"[mcp:{name}] connecting via streamable-http: {url}"
                + (f" (headers: {sorted(headers.keys())})" if headers else "")
            )
            read, write = await _open_mcp_streamable_http(stack, url, headers)
            session = await stack.enter_async_context(ClientSession(read, write))
            init_result = await session.initialize()
        elif transport == "sse":
            from mcp import ClientSession
            from mcp.client.sse import sse_client

            url = cfg.get("url")
            if not url:
                raise ValueError(f"MCP server '{name}' is sse but url is empty.")
            headers = _resolve_headers(cfg, name)
            log.info(
                f"[mcp:{name}] connecting to sse: {url}"
                + (f" (headers: {sorted(headers.keys())})" if headers else "")
            )
            read, write = await stack.enter_async_context(sse_client(url, headers=headers or None))
            session = await stack.enter_async_context(ClientSession(read, write))
            init_result = await session.initialize()
        else:
            raise ValueError(f"MCP server '{name}' has unknown transport: {transport!r}")

        _saved_instructions = cfg.get("instructions")
        _server_instructions = getattr(init_result, "instructions", None)
        if _saved_instructions or _server_instructions:
            _block = ""
            if _saved_instructions:
                _block += _saved_instructions
            if _server_instructions:
                _block += ("\n\n" if _block else "") + f"(server-provided): {_server_instructions}"
            server_instructions[name] = _block

        tools_response = await session.list_tools()
        for tool in tools_response.tools:
            prefixed = f"{name}__{tool.name}"
            if not _tool_name_allowed(prefixed, allowed_tools):
                continue
            tool_index[prefixed] = (session, tool, tool.name)
            anthropic_tools.append(
                {
                    "name": prefixed,
                    "description": tool.description or "",
                    "input_schema": _mcp_field(tool, "inputSchema", None) or {"type": "object", "properties": {}},
                }
            )
        servers_used.append(name)
        log.info(f"[mcp:{name}] discovered {len(tools_response.tools)} tools")

    return tool_index, anthropic_tools, servers_used, server_instructions


def _skill_tool_definitions() -> List[Dict[str, Any]]:
    """Anthropic-native tool definitions (same {name, description, input_schema} shape as the
    MCP tools above) for the skill_keys mechanism -- merged into the same tools list / dispatch
    loop as MCP tools so the model can interleave calls to either on any turn."""
    return [
        {
            "name": "load_skill",
            "description": (
                "Load the full instructions (SKILL.md) for one of the available skills, by its "
                "display name as shown in the skills listing. Call this once you've decided to "
                "use a skill, before using it -- the full instructions aren't in your context "
                "until you load them."
            ),
            "input_schema": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "description": "The skill's display name, exactly as shown in the skills listing (not the Dagster resource_key).",
                    },
                },
                "required": ["name"],
            },
        },
        {
            "name": "read_skill_file",
            "description": (
                "Read one file bundled alongside a skill's SKILL.md (e.g. a reference, script, "
                "or template), by its path relative to the skill's own folder."
            ),
            "input_schema": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "description": "The skill's display name, exactly as shown in the skills listing (not the Dagster resource_key).",
                    },
                    "relative_path": {
                        "type": "string",
                        "description": "Path to the bundled file, relative to the skill's folder (as listed in that skill's load() result).",
                    },
                },
                "required": ["name", "relative_path"],
            },
        },
    ]



_CURRENT_CLAUDE = __import__("re").compile(r"claude-(fable|mythos|opus-5|sonnet-5|haiku-5|opus-4-[78])")


def _drop_unsupported_sampling(create_fn, kwargs: dict) -> dict:
    """Remove temperature/top_p/top_k where they would fail: Anthropic SDK 2.x (API version 2026-10-21) no longer
    accepts them, and current Claude models (Fable, Mythos, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) reject
    them with a 400. Older models on an older SDK still get them."""
    import inspect
    try:
        accepted = inspect.signature(create_fn).parameters
    except (TypeError, ValueError):
        accepted = {}
    current = bool(_CURRENT_CLAUDE.search(str(kwargs.get("model", ""))))
    for k in ("temperature", "top_p", "top_k"):
        if k in kwargs and (kwargs[k] is None or current or (accepted and k not in accepted)):
            kwargs.pop(k)
    return kwargs

async def _run_agent(
    log,
    prompt: str,
    system_prompt: Optional[str],
    model: str,
    api_key_env_var: str,
    base_url_env_var: Optional[str],
    temperature: float,
    max_tokens: int,
    max_iterations: int,
    mcp_servers: List[Dict[str, Any]],
    thinking_budget: Optional[int] = None,
    prompt_caching: bool = False,
    skill_resources: Optional[Dict[str, Any]] = None,
    allowed_tools: Optional[List[str]] = None,
    required_tool_calls: Optional[List[Any]] = None,
    hosted_skills: Optional[List[Dict[str, str]]] = None,
    code_execution_tool_version: str = "code_execution_20250825",
    hosted_skills_files_dir: Optional[str] = None,
    run_id: Optional[str] = None,
) -> Dict[str, Any]:
    import os
    from contextlib import AsyncExitStack
    from datetime import datetime, timezone

    try:
        from anthropic import AsyncAnthropic
    except ImportError:
        raise ImportError("pip install 'anthropic>=0.40.0'")

    api_key = os.environ.get(api_key_env_var)
    if not api_key:
        raise RuntimeError(f"Anthropic API key env var {api_key_env_var!r} is not set.")
    client_kwargs: Dict[str, Any] = {"api_key": api_key}
    if base_url_env_var:
        bu = os.environ.get(base_url_env_var)
        if bu:
            client_kwargs["base_url"] = bu
    client = AsyncAnthropic(**client_kwargs)

    skill_resources = skill_resources or {}  # skill display name -> SkillResource
    # A skill that needs code execution (bundled scripts, or SKILL.md text that tells the
    # model to run one) can't actually be used through load_skill/read_skill_file -- this
    # loop has no code execution at all (that's hosted_skills, a separate, hosted-sandbox
    # mechanism). Dropped here, at the very top, so every later use of skill_resources
    # below (the listing AND the load_skill/read_skill_file dispatch) only ever sees
    # usable skills -- never lists one the model would fail to use, and never loads one by
    # name even if the model somehow guessed it anyway.
    _unusable = [name for name, res in skill_resources.items() if not res.describe().get("runnable_here", True)]
    for _name in _unusable:
        _d = skill_resources[_name].describe()
        log.warning(
            f"skill {_name!r} needs code execution ({_d.get('code_execution_files')}) -- omitted "
            "from skill_keys (this agent's load_skill/read_skill_file loop has no code execution); "
            "use hosted_skills for a skill like this."
        )
    skill_resources = {k: v for k, v in skill_resources.items() if k not in _unusable}

    async with AsyncExitStack() as stack:
        tool_index, anthropic_tools, servers_used, server_instructions = await _connect_mcp(
            stack, log, mcp_servers, allowed_tools
        )

        # Per-server usage guidance (saved `instructions` + whatever the server itself
        # returned in its own initialize() response) -- one heading per server, combined in
        # mcp_servers order so every agent using the same server gets the same text with no
        # copy-paste; combined text is also surfaced in run metadata (see below).
        combined_server_instructions = ""
        if server_instructions:
            _blocks = [f"## {name}\n{server_instructions[name]}" for name in servers_used if name in server_instructions]
            combined_server_instructions = "\n\n".join(_blocks)
            system_prompt = (system_prompt + "\n\n" + combined_server_instructions) if system_prompt else combined_server_instructions

        loaded_skill_names: set = set()
        skill_load_count = 0
        if skill_resources:
            # Merged into the SAME tool list the MCP tools above go through.
            anthropic_tools = anthropic_tools + _skill_tool_definitions()
            # Only name + description go into the prompt up front (progressive disclosure);
            # the full SKILL.md body only loads via the load_skill tool call below.
            skills_listing = "\n".join(
                f"- {res.describe()['name']}: {res.describe()['description']}"
                for res in skill_resources.values()
            )
            skills_block = (
                "\n\nAvailable skills (call load_skill with the skill's name to load its "
                "full instructions before using it):\n" + skills_listing
            )
            system_prompt = (system_prompt or "") + skills_block

        hosted_skills = hosted_skills or []
        if hosted_skills:
            # No anthropic-beta header needed for any current code_execution_tool_version --
            # confirmed against Anthropic's own current docs. {"name": "code_execution"} is
            # the ONLY allowed name; the `type` string alone selects the tool version.
            anthropic_tools = anthropic_tools + [{"type": code_execution_tool_version, "name": "code_execution"}]

        messages: List[Dict[str, Any]] = [{"role": "user", "content": prompt}]

        tool_call_details: List[Dict[str, Any]] = []
        iterations = 0
        stopped_reason = "max_iterations"
        required_tools_reminder_sent = False
        last_text_answer = ""
        container_id: Optional[str] = None
        generated_file_ids: List[str] = []

        for i in range(max_iterations):
            iterations = i + 1
            kwargs: Dict[str, Any] = {
                "model": model,
                "messages": messages,
                "max_tokens": max_tokens,
                "temperature": temperature,
            }
            if system_prompt:
                # Anthropic prompt caching lives on the system field. When on,
                # convert the string form to a content-block list with a
                # cache_control marker. The Anthropic SDK translates it to the
                # `anthropic-beta: prompt-caching-2024-07-31` request header
                # transparently.
                if prompt_caching:
                    kwargs["system"] = [
                        {"type": "text", "text": system_prompt,
                         "cache_control": {"type": "ephemeral"}}
                    ]
                else:
                    kwargs["system"] = system_prompt
            if anthropic_tools:
                kwargs["tools"] = anthropic_tools
            # Claude thinking mode: enabled per-request. thinking tokens are
            # billed as output tokens and appear as a `thinking` block in the
            # response alongside the visible `text` block.
            if thinking_budget is not None:
                # Current models (Fable, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) reject budget_tokens with a 400;
                # they think adaptively, so ask for that instead.
                kwargs["thinking"] = (
                    {"type": "adaptive"} if _CURRENT_CLAUDE.search(str(model))
                    else {"type": "enabled", "budget_tokens": int(thinking_budget)}
                )
            if hosted_skills:
                container_param: Dict[str, Any] = {"skills": hosted_skills}
                if container_id:
                    container_param["id"] = container_id
                kwargs["container"] = container_param

            response = await client.messages.create(**_drop_unsupported_sampling(client.messages.create, kwargs))
            response_container = getattr(response, "container", None)
            if response_container is not None:
                container_id = getattr(response_container, "id", None) or container_id
            # Append the assistant's full content list back into messages.
            assistant_content = []
            tool_uses = []
            text_parts = []
            for block in response.content:
                btype = getattr(block, "type", None)
                if btype == "text":
                    text_parts.append(block.text)
                    assistant_content.append({"type": "text", "text": block.text})
                elif btype == "tool_use":
                    tool_uses.append(block)
                    assistant_content.append(
                        {
                            "type": "tool_use",
                            "id": block.id,
                            "name": block.name,
                            "input": block.input,
                        }
                    )
                else:
                    # Server-run blocks this loop never dispatches itself (thinking,
                    # server_tool_use, bash_code_execution_tool_result,
                    # text_editor_code_execution_tool_result, redacted_thinking, ...) --
                    # echoed back verbatim (via the SDK's own serialization) so the API
                    # sees exactly what it returned on a later turn. Previously only
                    # "text"/"tool_use" were preserved here, silently dropping e.g.
                    # thinking blocks from history -- a real pre-existing gap, not just a
                    # hosted_skills concern.
                    try:
                        assistant_content.append(block.model_dump())
                    except Exception:  # noqa: BLE001 -- never let an unknown block type crash the loop
                        pass
                    if btype == "bash_code_execution_tool_result":
                        _result = getattr(block, "content", None)
                        if getattr(_result, "type", None) == "bash_code_execution_result":
                            for _output in (getattr(_result, "content", None) or []):
                                _fid = getattr(_output, "file_id", None)
                                if _fid and _fid not in generated_file_ids:
                                    generated_file_ids.append(_fid)

            if text_parts:
                last_text_answer = "\n".join(text_parts)

            messages.append({"role": "assistant", "content": assistant_content})

            stop_reason = getattr(response, "stop_reason", None)
            if stop_reason == "pause_turn":
                # The API paused a long-running turn (code execution ran long) -- NOT a
                # final answer and NOT a tool-dispatch round. Resending the conversation
                # as-is (the assistant content above, already appended) with the same
                # container id lets Claude continue exactly where it left off.
                continue
            if stop_reason != "tool_use" or not tool_uses:
                if required_tool_calls and not required_tools_reminder_sent:
                    _missing = _missing_required_tool_groups([d["tool"] for d in tool_call_details], required_tool_calls)
                    if _missing:
                        required_tools_reminder_sent = True
                        messages.append({"role": "user", "content": _required_tools_reminder_text(_missing)})
                        continue
                stopped_reason = "final_answer"
                break

            # Dispatch every tool_use block in this turn and reply with one
            # `user` message that bundles all the `tool_result` blocks.
            tool_results_content = []
            for tu in tool_uses:
                fn_name = tu.name
                fn_args = tu.input or {}

                if fn_name in ("load_skill", "read_skill_file"):
                    skill_name = fn_args.get("name")
                    skill_res = skill_resources.get(skill_name)
                    if skill_res is None:
                        err = f"skill {skill_name!r} is not among the configured skills"
                        log.warning(err)
                        tool_results_content.append(
                            {
                                "type": "tool_result",
                                "tool_use_id": tu.id,
                                "content": f"Error: {err}",
                                "is_error": True,
                            }
                        )
                        tool_call_details.append(
                            {"iteration": iterations, "tool": fn_name, "args": fn_args, "error": err}
                        )
                        continue

                    if fn_name == "load_skill":
                        loaded = skill_res.load()
                        loaded_skill_names.add(skill_name)
                        skill_load_count += 1
                        tool_output = loaded["content"]
                        is_error = False
                    else:  # read_skill_file -- does not count toward skill_load_count
                        relative_path = fn_args.get("relative_path", "")
                        try:
                            tool_output = skill_res.read_file(relative_path)
                            is_error = False
                        except (ValueError, FileNotFoundError) as e:
                            tool_output = str(e)
                            is_error = True

                    tool_results_content.append(
                        {
                            "type": "tool_result",
                            "tool_use_id": tu.id,
                            "content": tool_output,
                            "is_error": is_error,
                        }
                    )
                    tool_call_details.append(
                        {
                            "iteration": iterations,
                            "tool": fn_name,
                            "args": fn_args,
                            "result_preview": tool_output[:500],
                            "is_error": is_error,
                        }
                    )
                    continue

                if fn_name not in tool_index:
                    err = f"tool {fn_name!r} not registered with any MCP server"
                    log.warning(err)
                    tool_results_content.append(
                        {
                            "type": "tool_result",
                            "tool_use_id": tu.id,
                            "content": f"Error: {err}",
                            "is_error": True,
                        }
                    )
                    tool_call_details.append(
                        {"iteration": iterations, "tool": fn_name, "args": fn_args, "error": err}
                    )
                    continue

                session, _tool_obj, original_name = tool_index[fn_name]
                log.info(f"[iter {iterations}] calling {fn_name} args={fn_args!r}")
                try:
                    # meta (MCP's own out-of-band request metadata, NOT a tool argument -- a tool
                    # server reads it via Context.request_context.meta, confirmed against the
                    # installed mcp package) carries this run's id, so a ledger-aware tool server
                    # can record which Dagster run a write action belongs to -- matched exactly,
                    # not inferred from a wall-clock window that mixes concurrent runs.
                    call_result = await session.call_tool(
                        original_name, fn_args, meta={"dagster_run_id": run_id} if run_id else None,
                    )
                    parts, is_error = _mcp_result_parts(call_result)
                    tool_output = "\n".join(parts) if parts else "(empty)"
                except Exception as e:  # noqa: BLE001
                    tool_output = f"Tool execution error: {e}"
                    is_error = True
                    log.warning(f"tool {fn_name} raised: {e}")

                tool_results_content.append(
                    {
                        "type": "tool_result",
                        "tool_use_id": tu.id,
                        "content": tool_output,
                        "is_error": is_error,
                    }
                )
                tool_call_details.append(
                    {
                        "iteration": iterations,
                        "tool": fn_name,
                        "args": fn_args,
                        "result_preview": tool_output[:500],
                        "is_error": is_error,
                    }
                )

            messages.append({"role": "user", "content": tool_results_content})

        downloaded_files: List[Dict[str, Any]] = []
        if generated_file_ids:
            # client.files lives at the top level on the installed SDK (verified against
            # anthropic==1.11.0); fall back to client.beta.files for an SDK version where
            # it hasn't graduated out of beta yet.
            files_ns = client.files if hasattr(client, "files") else client.beta.files
            for _fid in generated_file_ids:
                try:
                    _meta = await files_ns.retrieve_metadata(_fid)
                    _resp = await files_ns.download(_fid)
                    _data = await _resp.read()
                except Exception as e:  # noqa: BLE001 -- one bad download must never fail the whole run
                    log.warning(f"hosted_skills: could not download generated file {_fid}: {e}")
                    continue
                _name = getattr(_meta, "filename", None) or _fid
                _media_type = getattr(_meta, "mime_type", None) or "application/octet-stream"
                _entry: Dict[str, Any] = {"file_id": _fid, "name": _name, "media_type": _media_type}
                if hosted_skills_files_dir:
                    try:
                        _run_dir = _report_run_dir(hosted_skills_files_dir, run_id)
                        os.makedirs(_run_dir, exist_ok=True)
                        _path = os.path.join(_run_dir, f"{_fid}_{_name}")
                        with open(_path, "wb") as f:
                            f.write(_data)
                        _entry["path"] = _path
                        append_to_report_manifest(hosted_skills_files_dir, run_id, {
                            "file_id": _fid, "name": _name, "media_type": _media_type, "path": _path,
                            "size_bytes": len(_data), "tool": "hosted_skills",
                            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                        })
                    except Exception as e:  # noqa: BLE001 -- a manifest write failure must never lose the file itself
                        log.warning(f"hosted_skills: could not write {_fid!r} to hosted_skills_files_dir: {e}")
                        _entry["bytes"] = _data
                else:
                    _entry["bytes"] = _data
                downloaded_files.append(_entry)

        # Reported here as data; _run_agent never raises for this on its own. The caller (the
        # asset body in build_defs, well outside this `async with` block) decides whether
        # on_required_tool_calls_missing="fail" raises -- raising from inside this function's own
        # `async with` block gets wrapped in an anyio/mcp BaseExceptionGroup by the stdio client's
        # own TaskGroup teardown, which a plain `except RuntimeError` / `pytest.raises` upstream
        # wouldn't match.
        _result = {
            "final_answer": last_text_answer,
            "iterations": iterations,
            "tool_calls_made": len(tool_call_details),
            "tool_call_details": tool_call_details,
            "transcript": messages,
            "stopped_reason": stopped_reason,
            "model": model,
            "mcp_servers": servers_used,
            "combined_server_instructions": combined_server_instructions or None,
            "loaded_skill_names": sorted(loaded_skill_names),
            "skill_load_count": skill_load_count,
            "files": downloaded_files,
        }
        if required_tool_calls:
            _result["required_tools_missing"] = _missing_required_tool_groups([d["tool"] for d in tool_call_details], required_tool_calls)
        return _result


# --- mcp-compat-helpers:begin (identical in every MCP-using component; kept in sync by tests/test_mcp_compat_helpers_drift.py) ---
def _mcp_field(obj, key, default=None):
    """Read `key` (camelCase) from an MCP SDK object or dict. mcp 2.x renamed model attributes to snake_case
    (`inputSchema`->`input_schema`, `isError`->`is_error`, `structuredContent`->`structured_content`) and the models
    have no dict-style `.get`; fastmcp-client variants may return plain dicts."""
    if isinstance(obj, dict):
        return obj.get(key, default)
    import re
    snake = re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()
    for k in (key, snake):  # mcp 1.x models expose camelCase (inputSchema/isError); mcp 2.x snake_case (input_schema/is_error)
        val = getattr(obj, k, None)
        if val is not None:
            return val
    return default


async def _open_mcp_streamable_http(stack, url, headers):
    """Enter a streamable-HTTP MCP client on `stack`; returns (read, write). Works on mcp 1.x and 2.x.

    mcp 2.x removed `streamablehttp_client(url, headers=...)` (headers now ride on an `httpx2.AsyncClient` passed as
    `http_client=`) and yields a 2-tuple instead of 1.x's (read, write, get_session_id). mcp >=1.24 also has
    `streamable_http_client(url, http_client=...)`; older 1.x only has the deprecated `streamablehttp_client`."""
    try:
        from mcp.client.streamable_http import streamable_http_client
    except ImportError:  # older mcp 1.x
        from mcp.client.streamable_http import streamablehttp_client
        streams = await stack.enter_async_context(streamablehttp_client(url, headers=headers or None))
        return streams[0], streams[1]
    http_client = None
    if headers:
        from mcp.shared._httpx_utils import create_mcp_http_client  # httpx on 1.x, httpx2 on 2.x
        http_client = await stack.enter_async_context(create_mcp_http_client(headers=dict(headers)))
    streams = await stack.enter_async_context(streamable_http_client(url, http_client=http_client))
    return streams[0], streams[1]


def _mcp_result_parts(call_result):
    """CallToolResult -> (list of text parts, is_error). Falls back to structured content when a tool returned only that
    (mcp 2.x / fastmcp); reads `isError`/`is_error` on either major."""
    parts = []
    for c in _mcp_field(call_result, "content", None) or []:
        text = getattr(c, "text", None)
        parts.append(text if text is not None else str(c))
    if not parts:
        structured = _mcp_field(call_result, "structuredContent", None)
        if structured is not None:
            import json
            parts.append(json.dumps(structured, default=str))
    return parts, bool(_mcp_field(call_result, "isError", False))
# --- mcp-compat-helpers:end ---
