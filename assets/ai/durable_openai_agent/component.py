"""Durable OpenAI Agent Component.

Runs a real `openai-agents` SDK agent (`agents.Agent` / `agents.Runner` — the actual
Agents SDK, NOT the raw `openai` client `openai_agent`/`litellm_agent` use) wrapped in a
retry-safe replay journal, so a Dagster `retry_policy` retry after a mid-run crash does
not re-bill LLM calls (or re-fire hosted tool side effects) that already completed.

This ports the mechanism OpenAI's own docs describe for running the Agents SDK durably on
Airflow (`apache-airflow-providers-common-ai`'s `run_durably_sync`): a replay journal keyed
by a fingerprint of each LLM call. On a retry, any call whose fingerprint is already
journaled is served from the journal instead of hitting the API again; only the first
genuinely new call (and everything after it) actually runs. That mechanism is generic, not
Airflow-specific — here it's built on the SDK's own public `agents.models.interface.Model`
extension point (wrap `get_response`) plus Dagster's own `retry_policy`, with the journal
stored as a plain JSON file.

Scope (v1, deliberate, not an oversight):
  - Hosted tools (web_search, code_interpreter, file_search) are fully covered by the
    model-response journal above with zero extra code — their execution happens
    server-side and the result arrives embedded in the same `ModelResponse` the journal
    already caches.
  - Local function tools (`tools`, dotted `module:function` paths) get their OWN journal
    layer (fingerprinted by tool name + args), since their side effects run locally, not
    inside the model response.
  - MCP servers and guardrails are NOT supported here. MCP tool dispatch in this SDK runs
    through separate local orchestration that isn't captured by either journal above — it
    would need its own layer to be durable, which is scoped out to keep this component
    correct and bounded rather than silently non-durable for that case. Need MCP tools?
    Use `openai_agent` (hand-rolled loop, full MCP support, no replay journal) instead.
  - `journal_dir` must be a path visible to EVERY attempt of a retried step — the same
    local disk (fine for an in-process/single-worker executor) or a shared/mounted path
    for a distributed step launcher that spins a fresh pod per retry. This component does
    not implement cloud-bucket journal storage; that's a real gap for distributed
    executors without a shared filesystem, documented here rather than silently assumed
    away.

Use `durable_openai_agent` instead of `openai_agent` when: the agent's tool calls are
hosted tools only (or local function tools you list in `tools`), you're on `retry_policy`
and want retries to not re-bill completed turns, and you don't need MCP servers. Use
`openai_agent` when you need MCP tool servers, skills, or the outcome-ledger/hosted-
code-execution-files machinery — none of that is replicated here.
"""
import functools
import hashlib
import importlib
import json
import os
from typing import Any, Dict, List, Literal, Optional, Union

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


def _resolve(callable_path: str, field_name: str):
    """Resolve a `module.path:function_name` reference to the actual callable. Same
    convention as langgraph_agent/dynamic_fanout_asset/warm_scheduled_job's `_resolve` —
    colon-separated, not dotted, so a dotted module path is unambiguous from the function
    name."""
    if ":" not in callable_path:
        raise ValueError(
            f"durable_openai_agent: {field_name}={callable_path!r} must be "
            f"'module.path:function_name' (colon-separated), e.g. "
            f"'myproject.tools:search_db'."
        )
    module_path, fn_name = callable_path.split(":", 1)
    try:
        mod = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(f"durable_openai_agent: {field_name}: cannot import module {module_path!r}: {e}") from e
    try:
        return getattr(mod, fn_name)
    except AttributeError as e:
        raise AttributeError(f"durable_openai_agent: {field_name}: module {module_path!r} has no attribute {fn_name!r}") from e


class _Journal:
    """Plain-JSON-file replay journal at `<journal_dir>/<run_id>/<asset_name>.json`.

    Holds both LLM-call entries (keyed `model:<fingerprint>`) and local function-tool call
    entries (keyed `tool:<name>:<fingerprint>`) in one file — same lifecycle either way:
    read once at construction, appended to in memory + rewritten on every miss, deleted on
    a fully successful run."""

    def __init__(self, journal_dir: str, run_id: str, asset_name: str, logger=None):
        self._path = os.path.join(os.path.expanduser(journal_dir), run_id, f"{asset_name}.json")
        self._logger = logger or (lambda msg: None)
        self.model_calls = 0
        self.model_replays = 0
        self.tool_calls = 0
        self.tool_replays = 0
        if os.path.isfile(self._path):
            try:
                with open(self._path, "r", encoding="utf-8") as f:
                    self._entries: Dict[str, str] = json.load(f)
            except (OSError, ValueError):
                self._entries = {}
        else:
            self._entries = {}

    def get(self, key: str) -> Optional[str]:
        return self._entries.get(key)

    def put(self, key: str, value_json: str) -> None:
        self._entries[key] = value_json
        os.makedirs(os.path.dirname(self._path), exist_ok=True)
        tmp_path = self._path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(self._entries, f)
        os.replace(tmp_path, self._path)

    def clear(self) -> None:
        try:
            if os.path.isfile(self._path):
                os.remove(self._path)
        except OSError:
            pass


def _fingerprint(*parts: Any) -> str:
    payload = json.dumps(parts, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _build_journaled_model(inner, journal: "_Journal"):
    """Wrap a real `agents.models.interface.Model` so `get_response` replays a cached
    `ModelResponse` for a fingerprint already in the journal instead of calling the
    provider again. `stream_response` is a plain passthrough (not journaled) — this
    component only ever calls `Runner.run_sync`, which doesn't stream."""
    from agents import ModelResponse
    from pydantic import TypeAdapter

    _adapter = TypeAdapter(ModelResponse)

    class _JournaledModel:
        def __init__(self):
            self._inner = inner

        async def get_response(self, system_instructions, input, model_settings, tools,
                                output_schema, handoffs, tracing, *, previous_response_id,
                                conversation_id, prompt):
            tool_fp_parts = [(t.name, getattr(t, "params_json_schema", None)) for t in (tools or [])]
            key = "model:" + _fingerprint(
                system_instructions, input,
                model_settings.__dict__ if hasattr(model_settings, "__dict__") else str(model_settings),
                tool_fp_parts, repr(output_schema), [h.name for h in (handoffs or [])],
                previous_response_id, conversation_id, prompt,
            )
            journal.model_calls += 1
            cached = journal.get(key)
            if cached is not None:
                journal.model_replays += 1
                journal._logger(f"durable_openai_agent: replaying journaled LLM turn ({key[:16]}...)")
                return _adapter.validate_json(cached)
            response = await self._inner.get_response(
                system_instructions, input, model_settings, tools, output_schema, handoffs,
                tracing, previous_response_id=previous_response_id,
                conversation_id=conversation_id, prompt=prompt,
            )
            journal.put(key, _adapter.dump_json(response).decode("utf-8"))
            return response

        def stream_response(self, *args, **kwargs):
            return self._inner.stream_response(*args, **kwargs)

    return _JournaledModel()


def _wrap_tool_callable(func, tool_name: str, journal: "_Journal"):
    """Wrap a plain Python callable so repeated calls with the same args replay a cached
    JSON-serializable result instead of re-invoking it — the local-function-tool analog of
    `_build_journaled_model`, for tool side effects that happen outside the model
    response. `functools.wraps` preserves the real signature so `agents.function_tool`'s
    own introspection (parameter schema, docstring) still sees the original function, not
    this wrapper's `*args, **kwargs`."""

    @functools.wraps(func)
    def _wrapped(*args, **kwargs):
        key = "tool:" + tool_name + ":" + _fingerprint(args, kwargs)
        journal.tool_calls += 1
        cached = journal.get(key)
        if cached is not None:
            journal.tool_replays += 1
            journal._logger(f"durable_openai_agent: replaying journaled tool call {tool_name!r}")
            return json.loads(cached)
        result = func(*args, **kwargs)
        journal.put(key, json.dumps(result, default=str))
        return result

    return _wrapped


class DurableOpenAIAgentComponent(Component, Model, Resolvable):
    """Single-shot `openai-agents` SDK agent with a retry-safe replay journal.

    Example:
        ```yaml
        type: dagster_community_components.DurableOpenAIAgentComponent
        attributes:
          asset_name: support_triage_agent
          prompt: "Triage the latest support ticket and recommend a next action."
          instructions: "You are a support triage assistant. Be concise."
          model: gpt-4o-mini
          api_key_env_var: OPENAI_API_KEY
          enable_web_search: true
          retry_policy_max_retries: 3
          retry_policy_delay_seconds: 30
        ```
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output Dagster asset name.")
    prompt: str = Field(description="User prompt sent to the agent.")
    instructions: Optional[str] = Field(default=None, description="Agent instructions (system prompt).")
    model_id: str = Field(alias="model", default="gpt-4o-mini", description="OpenAI model id (e.g. gpt-4o, gpt-4o-mini).")
    api_key_env_var: str = Field(default="OPENAI_API_KEY", description="Env var holding the OpenAI API key.")
    max_turns: int = Field(default=10, ge=1, le=100, description="Max agent-loop turns before `agents.MaxTurnsExceeded` is raised.")

    journal_dir: str = Field(
        default="/tmp/dagster_durable_openai_agent_journal",
        description=(
            "Directory the replay journal is written under (one subfolder per run_id). Must be "
            "visible to EVERY attempt of a retried step — the same local disk (fine for an "
            "in-process/single-worker executor) or a shared/mounted path for a distributed step "
            "launcher that spins a fresh pod per retry. Cleared automatically after a fully "
            "successful run."
        ),
    )
    tools: Optional[List[str]] = Field(
        default=None,
        description=(
            "Local function tools, as 'module.path:function_name' references (colon-separated). "
            "Each resolved callable is wrapped with `agents.function_tool` AND its own replay "
            "journal entry (fingerprinted by name + args), so a retry doesn't re-fire an "
            "already-succeeded tool call's side effects."
        ),
    )
    enable_web_search: bool = Field(default=False, description="Enable OpenAI's hosted web_search tool.")
    enable_code_interpreter: bool = Field(default=False, description="Enable OpenAI's hosted code_interpreter tool (auto-provisioned container).")
    enable_file_search: bool = Field(default=False, description="Enable OpenAI's hosted file_search tool. Requires file_search_vector_store_ids.")
    file_search_vector_store_ids: Optional[List[str]] = Field(default=None, description="Vector store ids to search. Required when enable_file_search is true.")

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['llm', 'agent', 'openai'].")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    automation_condition: Optional[Any] = Field(
        default=None,
        description=(
            "AutomationCondition for this asset. In YAML, write as a Jinja template against the "
            "dg namespace, e.g. '{{ dg.AutomationCondition.eager() }}' — Dagster's component "
            "loader resolves it to the actual AutomationCondition object."
        ),
    )

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on failure. Defines a RetryPolicy — this is what the replay journal protects.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default — same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('tools', 'owners', 'kinds', 'deps'), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_file_search(self):
        if self.enable_file_search and not self.file_search_vector_store_ids:
            raise ValueError(
                "durable_openai_agent: enable_file_search=true requires file_search_vector_store_ids."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Durable OpenAI Agent', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        try:
            import agents  # noqa: F401
        except ImportError:
            import warnings
            warnings.warn(
                f"durable_openai_agent '{self.asset_name}': the openai-agents SDK is not "
                "installed (pip install 'openai-agents>=0.26.0') -- dg check/defs-load "
                "succeeds, but every materialization will fail at run time with this exact "
                "error. Install it now instead of waiting for the first real run to find out.",
                stacklevel=2,
            )

        asset_name = self.asset_name
        prompt = self.prompt
        instructions = self.instructions
        model_name = self.model_id
        api_key_env_var = self.api_key_env_var
        max_turns = self.max_turns
        journal_dir = self.journal_dir
        tool_paths = self.tools or []
        enable_web_search = self.enable_web_search
        enable_code_interpreter = self.enable_code_interpreter
        enable_file_search = self.enable_file_search
        file_search_vector_store_ids = self.file_search_vector_store_ids
        group_name = self.group_name
        description = self.description
        owners = self.owners or []
        deps_keys = [AssetKey.from_user_string(k) for k in (self.deps or [])]

        _inferred_kinds = list(self.kinds or ["llm", "agent", "openai"])
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Backoff has no FIXED member -- passing
            # "fixed" straight to Backoff[...] raises KeyError (confirmed, fixed elsewhere
            # in this repo, e.g. shell_command_asset).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            group_name=group_name,
            description=description,
            owners=owners,
            tags=_all_tags,
            retry_policy=_retry_policy,
            deps=deps_keys,
            automation_condition=self.automation_condition,
        )
        def _durable_agent_asset(asset_context: AssetExecutionContext) -> Dict[str, Any]:
            try:
                result = _run_durable_agent(
                    log=asset_context.log,
                    run_id=asset_context.run_id,
                    asset_name=asset_name,
                    prompt=prompt,
                    instructions=instructions,
                    model_name=model_name,
                    api_key_env_var=api_key_env_var,
                    max_turns=max_turns,
                    journal_dir=journal_dir,
                    tool_paths=tool_paths,
                    enable_web_search=enable_web_search,
                    enable_code_interpreter=enable_code_interpreter,
                    enable_file_search=enable_file_search,
                    file_search_vector_store_ids=file_search_vector_store_ids,
                )
            except Exception as e:  # noqa: BLE001
                raise Failure(
                    description=f"durable_openai_agent '{asset_name}' failed: {type(e).__name__}: {e}",
                    metadata={"error_class": MetadataValue.text(type(e).__name__)},
                ) from e

            asset_context.add_output_metadata({
                "final_output": MetadataValue.md(str(result["final_output"]) or "_(empty)_"),
                "turns_run": MetadataValue.int(result["turns_run"]),
                "model": MetadataValue.text(model_name),
                "input_tokens": MetadataValue.int(result["input_tokens"]),
                "output_tokens": MetadataValue.int(result["output_tokens"]),
                "total_tokens": MetadataValue.int(result["total_tokens"]),
                "journal_model_replays": MetadataValue.int(result["journal_model_replays"]),
                "journal_tool_replays": MetadataValue.int(result["journal_tool_replays"]),
            })
            return result

        return Definitions(assets=[_durable_agent_asset])


def _run_durable_agent(
    log,
    run_id: str,
    asset_name: str,
    prompt: str,
    instructions: Optional[str],
    model_name: str,
    api_key_env_var: str,
    max_turns: int,
    journal_dir: str,
    tool_paths: List[str],
    enable_web_search: bool,
    enable_code_interpreter: bool,
    enable_file_search: bool,
    file_search_vector_store_ids: Optional[List[str]],
) -> Dict[str, Any]:
    import agents
    from openai import AsyncOpenAI

    api_key = os.environ.get(api_key_env_var)
    if not api_key:
        raise RuntimeError(f"durable_openai_agent: env var {api_key_env_var!r} is not set.")

    journal = _Journal(journal_dir, run_id, asset_name, logger=log.info if log else None)

    client = AsyncOpenAI(api_key=api_key)
    inner_model = agents.OpenAIResponsesModel(model=model_name, openai_client=client)
    journaled_model = _build_journaled_model(inner_model, journal)

    built_tools = []
    for path in tool_paths:
        func = _resolve(path, "tools")
        name = getattr(func, "__name__", path)
        wrapped = _wrap_tool_callable(func, name, journal)
        built_tools.append(agents.function_tool(wrapped, name_override=name))
    if enable_web_search:
        built_tools.append(agents.WebSearchTool())
    if enable_code_interpreter:
        built_tools.append(agents.CodeInterpreterTool(tool_config={"type": "code_interpreter", "container": {"type": "auto"}}))
    if enable_file_search:
        built_tools.append(agents.FileSearchTool(vector_store_ids=file_search_vector_store_ids))

    agent = agents.Agent(
        name=asset_name,
        instructions=instructions,
        model=journaled_model,
        tools=built_tools,
    )

    # Runner.run_sync manages its own event loop internally and explicitly refuses to run
    # inside an already-running one -- it must be called directly here, NOT wrapped in
    # asyncio.run() (this compute function runs synchronously, with no event loop of its
    # own, so that's exactly what run_sync expects).
    result = agents.Runner.run_sync(
        agent, prompt, max_turns=max_turns,
        run_config=agents.RunConfig(workflow_name=asset_name, tracing_disabled=True),
    )

    input_tokens = sum(r.usage.input_tokens for r in result.raw_responses)
    output_tokens = sum(r.usage.output_tokens for r in result.raw_responses)
    total_tokens = sum(r.usage.total_tokens for r in result.raw_responses)

    # Only clear the journal once the whole run succeeded -- a later unrelated run must
    # never read stale cached turns, but a retry of THIS run still needs it.
    journal.clear()

    return {
        "final_output": result.final_output,
        "turns_run": len(result.raw_responses),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "total_tokens": total_tokens,
        "journal_model_replays": journal.model_replays,
        "journal_tool_replays": journal.tool_replays,
    }
