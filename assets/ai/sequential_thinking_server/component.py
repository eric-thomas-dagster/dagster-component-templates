"""SequentialThinkingServerComponent -- a step-by-step "think" tool for agents, the same contract as the reference
Sequential Thinking MCP server (modelcontextprotocol/servers, src/sequentialthinking).

The model calls `sequentialthinking` once per thought: what it's thinking now, which thought this is, how many it
expects, and whether another is needed. It can revise an earlier thought (isRevision + revisesThought), branch off
one (branchFromThought + branchId), or raise its estimate (needsMoreThoughts). The tool keeps the history and echoes
the position back, which makes the model plan, check and correct before it acts. That helps most on multi-step
tasks: choosing tools in a long tool_use_loop, debugging, planning a migration, weighing a decision.

Same dual-mode shape as tavily_tool_server / github_pr_tools:
  1. An importable toolset (`SequentialThinkingTools`) registered as a Dagster resource under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>` (or `python component.py`).
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server resource, so agentic_pipeline's tool_use_loop
and the anthropic/openai/litellm/gemini agent components use it via `server_resource_key`.

implementation: python (default) runs the tool in-process here -- no Node.js, a `max_thoughts` cap so a model
can't loop forever, and an optional JSONL trail of every thought (`thoughts_dir`) you can keep with the run.
implementation: official registers the reference server instead (`npx -y @modelcontextprotocol/server-sequential-thinking`).
"""
import json
import os
import re
import sys
import tempfile
import time
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field

OFFICIAL_PACKAGE = "@modelcontextprotocol/server-sequential-thinking"
TOOL_NAME = "sequentialthinking"
TOOL_DESCRIPTION = (
    "Think through a problem one step at a time before acting. Call once per thought. Each call records `thought` "
    "(your current reasoning step), `thoughtNumber` (1, 2, 3, ...), `totalThoughts` (your current estimate; raise or "
    "lower it as you learn) and `nextThoughtNeeded` (false only when you have a satisfactory answer). To correct an "
    "earlier step set isRevision=true and revisesThought=<n>. To explore an alternative, set branchFromThought=<n> "
    "and a branchId. Set needsMoreThoughts=true if you reach the end and realise you need more. Use it to break "
    "down the task, form a hypothesis, check it against what you know, and only then call other tools or answer."
)


class SequentialThinkingTools:
    """`call(tool, args)` never raises: bad input comes back as {"error": ...} so an agent loop doesn't crash."""

    def __init__(self, max_thoughts: int = 50, max_thought_chars: int = 4000, thoughts_dir: Optional[str] = None,
                 session_name: Optional[str] = None, log_thoughts: bool = False):
        self.max_thoughts = max_thoughts
        self.max_thought_chars = max_thought_chars
        self.thoughts_dir = thoughts_dir
        self.session_name = session_name or time.strftime("thinking_%Y%m%d_%H%M%S")
        self.log_thoughts = log_thoughts
        self.history: List[Dict[str, Any]] = []
        self.branches: Dict[str, List[Dict[str, Any]]] = {}
        self._load()

    def _path(self) -> Optional[str]:
        return os.path.join(self.thoughts_dir, f"{self.session_name}.jsonl") if self.thoughts_dir else None

    def _load(self) -> None:
        """Resume a session from its JSONL trail: agentic_pipeline starts a stdio server fresh for every tool call, so
        the history of one run lives in <thoughts_dir>/<run id>.jsonl, not in memory."""
        path = self._path()
        if not path or not os.path.exists(path):
            return
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                self.history.append(entry)
                if entry.get("branchId") and entry.get("branchFromThought") is not None:
                    self.branches.setdefault(entry["branchId"], []).append(entry)

    def tool_names(self) -> List[str]:
        return [TOOL_NAME]

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        if tool != TOOL_NAME:
            return {"error": f"unknown tool {tool!r}; available: {TOOL_NAME}"}
        try:
            return self.think(**(args or {}))
        except TypeError as e:
            return {"error": f"bad arguments: {e}"}
        except ValueError as e:
            return {"error": str(e)}

    def think(self, thought: str, nextThoughtNeeded: bool, thoughtNumber: int, totalThoughts: int,  # noqa: N803 -- the MCP contract's names
              isRevision: Optional[bool] = None, revisesThought: Optional[int] = None,
              branchFromThought: Optional[int] = None, branchId: Optional[str] = None,
              needsMoreThoughts: Optional[bool] = None) -> Dict[str, Any]:
        if not isinstance(thought, str) or not thought.strip():
            raise ValueError("thought must be a non-empty string")
        for name, v in (("thoughtNumber", thoughtNumber), ("totalThoughts", totalThoughts)):
            if not isinstance(v, int) or isinstance(v, bool) or v < 1:
                raise ValueError(f"{name} must be an integer >= 1")
        if isRevision and not (isinstance(revisesThought, int) and 1 <= revisesThought <= max(len(self.history), 1)):
            raise ValueError("isRevision needs revisesThought: the number of an earlier thought")
        if branchFromThought is not None and not branchId:
            raise ValueError("branchFromThought needs a branchId")
        if len(self.history) >= self.max_thoughts:
            raise ValueError(f"thought limit reached ({self.max_thoughts}). Stop thinking and act on what you have, "
                             "or give your answer.")
        totalThoughts = max(totalThoughts, thoughtNumber)  # noqa: N806
        entry = {"thought": thought[: self.max_thought_chars], "thoughtNumber": thoughtNumber, "totalThoughts": totalThoughts,
                 "nextThoughtNeeded": bool(nextThoughtNeeded), "isRevision": bool(isRevision) or None,
                 "revisesThought": revisesThought, "branchFromThought": branchFromThought, "branchId": branchId,
                 "needsMoreThoughts": needsMoreThoughts, "at": time.time()}
        entry = {k: v for k, v in entry.items() if v is not None}
        self.history.append(entry)
        if branchFromThought is not None:
            self.branches.setdefault(branchId, []).append(entry)
        self._record(entry)
        remaining = self.max_thoughts - len(self.history)
        out = {"thoughtNumber": thoughtNumber, "totalThoughts": totalThoughts, "nextThoughtNeeded": bool(nextThoughtNeeded),
               "branches": sorted(self.branches), "thoughtHistoryLength": len(self.history)}
        if remaining <= 3:
            out["note"] = f"{remaining} thought(s) left before the limit; start converging on an answer."
        return out

    def _record(self, entry: Dict[str, Any]) -> None:
        if self.log_thoughts:
            label = "revision" if entry.get("isRevision") else ("branch " + entry["branchId"] if entry.get("branchId") else "thought")
            print(f"[{label} {entry['thoughtNumber']}/{entry['totalThoughts']}] {entry['thought']}", file=sys.stderr)
        if self.thoughts_dir:
            os.makedirs(self.thoughts_dir, exist_ok=True)
            with open(self._path(), "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def _this_module_name() -> str:
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError("sequential_thinking_server's mcp_server_resource_key path must be run as `python -m <module>`; see README.md.")


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined, same shape as tavily_tool_server's copy."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    instructions: Optional[str] = None


DEFAULT_INSTRUCTIONS = (
    "Before multi-step work, call sequentialthinking to plan: one call per thought, revise earlier thoughts when you "
    "learn something new, and set nextThoughtNeeded=false once the plan is solid. Then act."
)


class SequentialThinkingServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers a sequentialthinking tool (step-by-step reasoning with revisions and branches) as a resource and,
    optionally, a stdio MCP server that agentic_pipeline and the agent components use via server_resource_key."""

    resource_key: str = Field(default="sequential_thinking", description="Resource key the toolset is registered under.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None, description="If set, ALSO registers a stdio MCP-server resource under this key for agents (server_resource_key).")
    implementation: Literal["python", "official"] = Field(
        default="python", description="python: this component's in-process server (no Node, max_thoughts cap, optional JSONL trail). "
        "official: the reference server via npx @modelcontextprotocol/server-sequential-thinking.")
    max_thoughts: int = Field(default=50, description="python: most thoughts per server process (one agent step run); then the tool tells the model to stop and act.")
    max_thought_chars: int = Field(default=4000, description="python: each stored thought is clipped to this length.")
    thoughts_dir: Optional[str] = Field(default=None, description="python: append every thought to <thoughts_dir>/<session>.jsonl, to keep the reasoning trail.")
    log_thoughts: bool = Field(default=False, description="Print each thought to the server's stderr (official: unset DISABLE_THOUGHT_LOGGING).")
    package_version: str = Field(default="latest", description="official: npm version of the reference server.")
    instructions: Optional[str] = Field(
        default=DEFAULT_INSTRUCTIONS, description="Usage guidance appended to the system prompt of every agent that references the MCP server.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Sequential Thinking Server", editable=True)

    def _settings(self) -> Dict[str, Any]:
        return {"max_thoughts": self.max_thoughts, "max_thought_chars": self.max_thought_chars,
                "thoughts_dir": self.thoughts_dir, "log_thoughts": self.log_thoughts}

    def mcp_command(self) -> List[str]:
        if self.implementation == "official":
            import shutil
            npx = shutil.which("npx") or ("npx.cmd" if sys.platform == "win32" else "npx")
            return [npx, "-y", f"{OFFICIAL_PACKAGE}@{self.package_version}"]
        return [sys.executable, "-m", _this_module_name()]

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        settings = self._settings()
        resources: Dict[str, Any] = {self.resource_key: dg.ResourceDefinition(
            resource_fn=lambda _ctx: SequentialThinkingTools(**settings),
            description="sequentialthinking tool: step-by-step reasoning with revisions and branches.")}
        if self.mcp_server_resource_key:
            env = ({"SEQUENTIAL_THINKING_SETTINGS": json.dumps(settings)} if self.implementation == "python"
                   else ({} if self.log_thoughts else {"DISABLE_THOUGHT_LOGGING": "true"}))
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio", command=self.mcp_command(), env=env or None,
                instructions=self.instructions)
        return dg.Definitions(resources=resources)


# ── stdio MCP server entrypoint:  python -m <this module>  (or  python component.py) ────────────────────────────────
DEFAULT_STATE_DIR = os.path.join(tempfile.gettempdir(), "dagster_sequential_thinking")


def _run_id_from(ctx) -> Optional[str]:
    """The Dagster run id agentic_pipeline sends in MCP's request _meta (never a tool argument)."""
    meta = getattr(getattr(ctx, "request_context", None), "meta", None)
    run_id = meta.get("dagster_run_id") if isinstance(meta, dict) else getattr(meta, "dagster_run_id", None)
    return re.sub(r"[^A-Za-z0-9_.-]", "_", str(run_id)) if run_id else None


def build_mcp_server(tools: SequentialThinkingTools, settings: Optional[Dict[str, Any]] = None):
    """MCP server (official `mcp` package) exposing `sequentialthinking`. Works on mcp 1.x and 2.x.

    When the caller sends a dagster_run_id in _meta, each run gets its own history, persisted to
    <thoughts_dir or DEFAULT_STATE_DIR>/<run id>.jsonl so it survives a fresh server process per call."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer
        from mcp.server.mcpserver import Context as _Context, MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import Context as _Context, FastMCP as _Server
    settings = dict(settings or {})
    per_run: Dict[str, SequentialThinkingTools] = {}

    def _tools_for(ctx) -> SequentialThinkingTools:
        run_id = _run_id_from(ctx)
        if not run_id:
            return tools
        if run_id not in per_run:
            per_run[run_id] = SequentialThinkingTools(**{**settings, "thoughts_dir": settings.get("thoughts_dir") or DEFAULT_STATE_DIR,
                                                         "session_name": run_id})
        return per_run[run_id]
    try:  # must be the SDK's own ToolError so the message reaches the model (see github_pr_tools)
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError

    mcp = _Server("sequential-thinking")

    @mcp.tool(name=TOOL_NAME, description=TOOL_DESCRIPTION)
    def sequentialthinking(thought: str, nextThoughtNeeded: bool, thoughtNumber: int, totalThoughts: int,  # noqa: N803
                           isRevision: bool = None, revisesThought: int = None, branchFromThought: int = None,
                           branchId: str = None, needsMoreThoughts: bool = None, ctx: _Context = None) -> dict:
        result = _tools_for(ctx).call(TOOL_NAME, {k: v for k, v in dict(
            thought=thought, nextThoughtNeeded=nextThoughtNeeded, thoughtNumber=thoughtNumber, totalThoughts=totalThoughts,
            isRevision=isRevision, revisesThought=revisesThought, branchFromThought=branchFromThought, branchId=branchId,
            needsMoreThoughts=needsMoreThoughts).items() if v is not None})
        if "error" in result:
            raise _SdkToolError(result["error"])
        return result

    return mcp


def main() -> None:
    """Env: SEQUENTIAL_THINKING_SETTINGS (JSON of the component's settings; optional)."""
    settings = json.loads(os.environ.get("SEQUENTIAL_THINKING_SETTINGS") or "{}")
    build_mcp_server(SequentialThinkingTools(**settings), settings).run(transport="stdio")


if __name__ == "__main__":
    main()
