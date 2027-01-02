"""Vercel AI Gateway Agent Component.

Single-shot LLM agent using Vercel's AI Gateway — an OpenAI-compatible
proxy that routes to any supported provider (OpenAI, Anthropic, Google,
xAI, Groq, etc.) with a single Vercel API token, unified billing,
automatic fallback, and Vercel-side observability.

Endpoint: https://ai-gateway.vercel.sh/v1/chat/completions
Model strings use ``<provider>/<model>`` format:
  - openai/gpt-4o, openai/gpt-5.4-mini
  - anthropic/claude-sonnet-4-6, anthropic/claude-haiku-4-5
  - google/gemini-4-carbon, google/gemini-3.8-flash
  - xai/grok-4, xai/grok-3-mini
  - groq/llama-3.3-70b, groq/mixtral-8x7b
  - (see https://vercel.com/ai-gateway/models for current list)

Because the endpoint is OpenAI-compatible, we reuse the openai Python SDK
with a custom base_url. This component is the "prefer the Vercel gateway"
version of ``openai_agent`` — same shape, different base URL, cheaper
if you have Vercel AI credits, one bill.

Supports MCP tool calls with the same shape as ``openai_agent`` /
``anthropic_agent`` (via the openai SDK's tool-calling API).

Auth: Vercel API token via env var (default ``VERCEL_API_TOKEN``). The
gateway automatically routes to the correct upstream provider and bills
against your Vercel account.

Docs: https://vercel.com/docs/ai-gateway
"""
from typing import Any, Dict, List, Literal, Optional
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
    """MCP server spec (mirrors openai_agent / anthropic_agent shape).

    Declared inline (set `name` + the transport-specific fields), or shared via
    `server_resource_key` (an MCPServerResource component's resource_key) instead --
    exactly one of the two is required per entry.
    """

    name: Optional[str] = Field(
        default=None,
        description="Short name used to prefix tool names. Required when declaring the server inline; leave unset when using `server_resource_key`. Exactly one of `name` (inline spec) or `server_resource_key` is required.",
    )
    type: str = Field(default="stdio", description="Transport: 'stdio', 'http', or 'sse'.")
    command: Optional[List[str]] = Field(default=None, description="stdio: [executable, ...args].")
    url: Optional[str] = Field(default=None, description="http / sse: full URL.")
    env: Optional[Dict[str, str]] = Field(default=None, description="stdio: extra env vars.")
    headers: Optional[Dict[str, str]] = Field(default=None, description="http / sse: literal HTTP headers.")
    headers_env: Optional[Dict[str, str]] = Field(
        default=None,
        description="http / sse: header_name → env_var_name (value read from env at runtime).",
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


class VercelAIGatewayAgentComponent(Component, Model, Resolvable):
    """Single-shot LLM agent via Vercel AI Gateway.

    OpenAI-compatible: swap ``model`` strings to route to any provider Vercel
    supports without changing your API key or endpoint. Supports MCP tool calls.

    Example:
        ```yaml
        type: dagster_community_components.VercelAIGatewayAgentComponent
        attributes:
          asset_name: research_agent
          prompt: "Summarize the latest Dagster+ release notes."
          model: anthropic/claude-sonnet-4-6
          api_key_env_var: VERCEL_API_TOKEN
          max_iterations: 6
          mcp_servers:
            - name: dgp
              type: http
              url: https://mcp.agent.dagster.cloud/mcp/
              headers_env:
                Authorization: DAGSTER_PLUS_BEARER
        ```

    Fallback example — route to Claude, fall back to OpenAI on failure:
        ```yaml
        attributes:
          model: anthropic/claude-sonnet-4-6
          fallback_models:
            - openai/gpt-4o
            - google/gemini-3.8-flash
        ```
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output Dagster asset name.")
    prompt: str = Field(description="User prompt sent on the first turn.")
    system_prompt: Optional[str] = Field(default=None, description="System prompt.")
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
        default="openai/gpt-5.4-mini",
        description=(
            "Vercel AI Gateway model string, format '<provider>/<model>'. "
            "Examples: openai/gpt-5.4-mini, anthropic/claude-sonnet-4-6, "
            "google/gemini-3.8-flash, xai/grok-4, groq/llama-3.3-70b."
        ),
    )
    fallback_models: Optional[List[str]] = Field(
        default=None,
        description=(
            "Optional fallback model strings. On invocation error (rate limit, "
            "provider outage), retry with each in order."
        ),
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Vercel AI Gateway login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var, api_base_url.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(
        default="VERCEL_API_TOKEN",
        description="Env var with the Vercel API token (create at https://vercel.com/account/tokens).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_base_url: str = Field(
        default="https://ai-gateway.vercel.sh/v1",
        description="Vercel AI Gateway base URL (rarely overridden).",
    )
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=2048, description="Max tokens per model call.")
    reasoning_effort: Optional[str] = Field(
        default=None,
        description=(
            "Reasoning-model effort level: 'low' | 'medium' | 'high'. "
            "Forwarded to OpenAI o-series (openai/o1, openai/o3) and "
            "Gemini 2.5 and later (google/gemini-*) via the Vercel gateway. "
            "Filtered client-side by provider prefix; ignored for other providers."
        ),
    )
    thinking_budget: Optional[int] = Field(
        default=None,
        description=(
            "Max reasoning-trace tokens. Forwarded as `thinking_budget` "
            "for Gemini 2.5+ models or `thinking: {type: enabled, "
            "budget_tokens: N}` for Anthropic models routed through the "
            "gateway. Ignored for other providers."
        ),
    )
    prompt_caching: bool = Field(
        default=False,
        description=(
            "Anthropic prompt caching. When true AND the model prefix is "
            "'anthropic/', wraps the system prompt with `cache_control: "
            "{type: ephemeral}` so subsequent calls within ~5 min hit the "
            "cache. Ignored for non-Anthropic models. Vercel forwards the "
            "block through to Anthropic."
        ),
    )
    max_iterations: int = Field(default=10, ge=1, le=100, description="Max tool-call rounds.")
    mcp_servers: List[MCPServerSpec] = Field(
        default_factory=list,
        description="MCP servers to expose as tools.",
    )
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

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Defaults to ['llm', 'agent', 'vercel', 'ai-gateway'].",
    )
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps', 'skill_keys'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Vercel AI Gateway Agent', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, load_context, {"api_key_env_var": "secret_env_var", "api_base_url": "base_url"}, service="Vercel AI Gateway")
        try:
            import openai  # noqa: F401
        except ImportError:
            import warnings
            warnings.warn(
                f"vercel_ai_gateway_agent '{self.asset_name}': the openai SDK is not installed "
                "(pip install 'openai>=1.0.0' -- the Vercel AI Gateway is OpenAI-compatible) -- "
                "dg check/defs-load succeeds, but every materialization will fail at run time "
                "with this exact error. Install it now instead of waiting for the first real run "
                "to find out.",
                stacklevel=2,
            )
        _self = self
        _kinds = list(self.kinds or ["llm", "agent", "vercel", "ai-gateway"])
        _all_tags = dict(self.asset_tags or {})
        for k in _kinds:
            _all_tags[f"dagster/kind/{k}"] = ""
        if _self.skill_keys:
            # Dagster's strict tag-value validation only allows alpha-numeric/'_'/'-'/'.'
            # (<=63 chars) -- a straight comma-joined multi-entry value would raise
            # DagsterInvalidDefinitionError at build_defs time, so disallowed characters
            # (including commas) are swapped for '-' here (',' isn't in the allowed set).
            import re as _re_tag
            _skill_tag_value = _re_tag.sub(r"[^A-Za-z0-9_.\-]", "-", ",".join(_self.skill_keys))[:63]
            _all_tags.setdefault("dagster-community/skill", _skill_tag_value)

        # Union of every mcp_servers[].server_resource_key in use -- resolved once at
        # build_defs time (the YAML is static even though which path each entry takes
        # is only read at materialization time).
        _mcp_resource_keys = {s.server_resource_key for s in _self.mcp_servers if s.server_resource_key}
        _skill_resource_keys = set(_self.skill_keys or [])
        _required_resource_keys = _mcp_resource_keys | _skill_resource_keys

        @asset(
            key=AssetKey.from_user_string(_self.asset_name),
            group_name=_self.group_name,
            description=_self.description or (
                f"Vercel AI Gateway agent — routes through gateway to {_self.model_id!r}. "
                f"Falls back to {_self.fallback_models}" if _self.fallback_models else
                f"Vercel AI Gateway agent → {_self.model_id!r}"
            ),
            owners=_self.owners or [],
            tags=_all_tags,
            deps=[AssetKey.from_user_string(k) for k in (_self.deps or [])],
            required_resource_keys=_required_resource_keys or None,
        )
        def _agent_asset(context: AssetExecutionContext) -> Dict[str, Any]:
            import asyncio

            # Resolved once per run: each entry's shared MCPServerResource config, or
            # its own inline spec -- either way the same dict shape _run_agent expects.
            resolved_mcp_servers = [
                getattr(context.resources, s.server_resource_key).model_dump()
                if s.server_resource_key
                else s.model_dump()
                for s in _self.mcp_servers
            ]

            # Resolve each configured skill_keys entry to its registered SkillResource,
            # keyed by the skill's resolved NAME (what the model sees + what it passes
            # to load_skill/read_skill_file) -- not the Dagster resource_key. This is the
            # earliest point this component's own code can check that the key resolves to
            # a real skill resource: Dagster only binds cross-component resources at run
            # time, not at this component's own build_defs/parse time.
            skill_resources: Dict[str, Any] = {}
            for key in (_self.skill_keys or []):
                try:
                    res = getattr(context.resources, key)
                except Exception as e:  # noqa: BLE001
                    raise ValueError(
                        f"skill_keys references {key!r} but no resource is registered under that key: {e}"
                    ) from e
                if not (hasattr(res, "describe") and hasattr(res, "load")):
                    raise ValueError(
                        f"skill_keys references {key!r}, but the resource registered under "
                        f"that key is not a SkillResource (missing describe()/load())."
                    )
                info = res.describe()
                skill_resources[info["name"]] = res

            # A skill that needs code execution (bundled scripts, or SKILL.md text that
            # tells the model to run one) can't actually be used through load_skill/
            # read_skill_file -- this loop has no code execution at all. Filtered into a
            # SEPARATE dict (not `skill_resources` itself) so skills_available metadata
            # below still shows every CONFIGURED skill; only the model-facing listing and
            # _run_agent's own dispatch use the filtered one below.
            _unusable_skills = [name for name, res in skill_resources.items() if not res.describe().get("runnable_here", True)]
            for _name in _unusable_skills:
                _d = skill_resources[_name].describe()
                context.log.warning(
                    f"skill {_name!r} needs code execution ({_d.get('code_execution_files')}) -- omitted "
                    "from skill_keys (this agent's load_skill/read_skill_file loop has no code execution)."
                )
            usable_skill_resources = {k: v for k, v in skill_resources.items() if k not in _unusable_skills}

            substitutions = {"run_id": context.run_id}
            if context.has_partition_key:
                pk = context.partition_key
                if hasattr(pk, "keys_by_dimension"):
                    substitutions["partition_key"] = str(pk)
                    substitutions["partition_keys"] = dict(pk.keys_by_dimension)
                else:
                    substitutions["partition_key"] = str(pk)
                    substitutions["partition_keys"] = {}
            resolved_prompt = _substitute(_self.prompt, substitutions)
            resolved_system = _substitute(_self.system_prompt, substitutions) if _self.system_prompt else None
            if _self.context_notes:
                _notes_block = f"## What's deliberate here (not a problem)\n{_self.context_notes}"
                resolved_system = (resolved_system + "\n\n" + _notes_block) if resolved_system else _notes_block

            # Skills go into context up front as just name + description (cheap); the
            # full SKILL.md body only loads if the model actually calls load_skill.
            if usable_skill_resources:
                _skill_lines = "\n".join(
                    f"- {name}: {res.describe()['description']}" for name, res in usable_skill_resources.items()
                )
                _skill_listing = (
                    "\n\nAvailable skills (call load_skill with the skill's name to load "
                    f"its full instructions before using it):\n{_skill_lines}"
                )
                resolved_system = (resolved_system or "") + _skill_listing

            models_to_try = [_self.model_id] + list(_self.fallback_models or [])
            last_error: Optional[Exception] = None
            for m in models_to_try:
                try:
                    result = asyncio.run(
                        _run_agent(
                            log=context.log,
                            prompt=resolved_prompt,
                            system_prompt=resolved_system,
                            model=m,
                            api_key_env_var=_self.api_key_env_var,
                            api_base_url=_self.api_base_url,
                            temperature=_self.temperature,
                            max_tokens=_self.max_tokens,
                            max_iterations=_self.max_iterations,
                            mcp_servers=resolved_mcp_servers,
                            reasoning_effort=_self.reasoning_effort,
                            thinking_budget=_self.thinking_budget,
                            prompt_caching=_self.prompt_caching,
                            skill_resources=usable_skill_resources,
                            allowed_tools=_self.allowed_tools,
                            required_tool_calls=_self.required_tool_calls,
                        )
                    )
                    result["model_used"] = m
                    result["fallback_chain"] = models_to_try
                    break
                except Exception as e:  # noqa: BLE001
                    # Unwrap here too -- a provider error raised inside _run_agent's MCP
                    # stdio-client context comes back wrapped in a BaseExceptionGroup by
                    # anyio's TaskGroup teardown, which would otherwise hide the actual
                    # reason this model failed (and break the insufficient_funds string
                    # match below, since it checks str(last_error)).
                    last_error = _unwrap_exception_group(e)
                    context.log.warning(
                        f"[vercel_ai_gateway] model {m!r} failed: {last_error}. "
                        f"Trying next in fallback chain."
                    )
            else:
                # Surface the specific "no credits" case with an actionable link.
                err_str = str(last_error or "")
                if "insufficient_funds" in err_str or "positive credit balance" in err_str:
                    raise RuntimeError(
                        "Vercel AI Gateway rejected every model call: credit balance is 0. "
                        "Top up at https://vercel.com/dashboard → AI Gateway → Billing, then retry."
                    ) from last_error
                info = _provider_error_metadata(last_error) if last_error is not None else {}
                raise Failure(
                    description=f"Every model in fallback chain {models_to_try} failed. Last error: {err_str}",
                    metadata={k: MetadataValue.text(str(v)) for k, v in info.items() if v is not None},
                ) from last_error

            # Checked OUTSIDE the fallback try/except above -- that except is model/provider
            # failures only; a required_tool_calls policy violation must propagate, not trigger a
            # fallback retry with a different model.
            if result.get("required_tools_missing") and _self.on_required_tool_calls_missing == "fail":
                raise RuntimeError(
                    "required_tool_calls not satisfied: " + _required_tools_reminder_text(result["required_tools_missing"])
                )

            md = {
                "final_answer": MetadataValue.md(result["final_answer"] or "_(empty)_"),
                "iterations": MetadataValue.int(result["iterations"]),
                "tool_calls_made": MetadataValue.int(result["tool_calls_made"]),
                "model_requested": MetadataValue.text(_self.model_id),
                "model_used": MetadataValue.text(result["model_used"]),
                "gateway": MetadataValue.text("vercel-ai-gateway"),
                "stopped_reason": MetadataValue.text(result["stopped_reason"]),
            }
            if result["tool_call_details"]:
                md["tool_calls"] = MetadataValue.json(result["tool_call_details"])
            if "required_tools_missing" in result:
                md["required_tools_missing"] = MetadataValue.json(result["required_tools_missing"])
            if len(models_to_try) > 1:
                md["fallback_chain"] = MetadataValue.json(models_to_try)
            if _self.skill_keys:
                md["skills_available"] = MetadataValue.json(
                    [res.describe() for res in skill_resources.values()]
                )
                md["skills_loaded"] = MetadataValue.json(sorted(result.get("loaded_skill_names") or []))
                md["skill_load_count"] = MetadataValue.int(result.get("skill_load_count") or 0)
            context.add_output_metadata(md)
            return result

        return Definitions(assets=[_agent_asset])


def _substitute(s: str, substitutions: Dict[str, Any]) -> str:
    if not s or "{" not in s:
        return s
    out = s
    out = out.replace("{run_id}", str(substitutions.get("run_id", "")))
    out = out.replace("{partition_key}", str(substitutions.get("partition_key", "")))
    for dim, val in (substitutions.get("partition_keys") or {}).items():
        out = out.replace("{partition_keys." + dim + "}", str(val))
    return out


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
    """Bring up every MCP server. Returns (tool_index, openai_tools, servers_used)."""
    import os

    tool_index: Dict[str, Any] = {}
    openai_tools: List[Dict[str, Any]] = []
    servers_used: List[str] = []

    for cfg in mcp_servers:
        transport = cfg.get("type", "stdio")
        name = cfg["name"]

        headers: Dict[str, str] = {}
        import os as _hdr_os
        import re as _hdr_re
        for k, v in (cfg.get("headers") or {}).items():
            # "${ENV_VAR}" in a literal header is read from the env, e.g. Authorization: "Bearer ${MY_TOKEN}"
            # when the env var holds only the token.
            def _env_ref(m, _k=k):
                val = _hdr_os.environ.get(m.group(1))
                if val is None:
                    raise ValueError(f"MCP server {name!r} header {_k!r} references env var {m.group(1)!r}, but it isn't set.")
                return val
            headers[k] = _hdr_re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", _env_ref, str(v))
        for header_name, env_var in (cfg.get("headers_env") or {}).items():
            val = os.environ.get(env_var)
            if val is None:
                raise ValueError(
                    f"MCP server '{name}' references env var {env_var!r} for header "
                    f"{header_name!r}, but it isn't set."
                )
            headers[header_name] = val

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
            await session.initialize()
        elif transport in ("http", "streamable_http", "streamable-http"):
            from mcp import ClientSession
            url = cfg.get("url")
            if not url:
                raise ValueError(f"MCP server '{name}' is http but url is empty.")
            log.info(f"[mcp:{name}] connecting via streamable-http: {url}")
            read, write = await _open_mcp_streamable_http(stack, url, headers)
            session = await stack.enter_async_context(ClientSession(read, write))
            await session.initialize()
        elif transport == "sse":
            from mcp import ClientSession
            from mcp.client.sse import sse_client
            url = cfg.get("url")
            if not url:
                raise ValueError(f"MCP server '{name}' is sse but url is empty.")
            log.info(f"[mcp:{name}] connecting to sse: {url}")
            read, write = await stack.enter_async_context(sse_client(url, headers=headers or None))
            session = await stack.enter_async_context(ClientSession(read, write))
            await session.initialize()
        else:
            raise ValueError(f"MCP server '{name}' has unknown transport: {transport!r}")

        tools_response = await session.list_tools()
        for tool in tools_response.tools:
            prefixed = f"{name}__{tool.name}"
            if not _tool_name_allowed(prefixed, allowed_tools):
                continue
            tool_index[prefixed] = (session, tool, tool.name)
            openai_tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": prefixed,
                        "description": tool.description or "",
                        "parameters": _mcp_field(tool, "inputSchema", None) or {"type": "object", "properties": {}},
                    },
                }
            )
        servers_used.append(name)
        log.info(f"[mcp:{name}] discovered {len(tools_response.tools)} tools")

    return tool_index, openai_tools, servers_used


async def _run_agent(
    log,
    prompt: str,
    system_prompt: Optional[str],
    model: str,
    api_key_env_var: str,
    api_base_url: str,
    temperature: float,
    max_tokens: int,
    max_iterations: int,
    mcp_servers: List[Dict[str, Any]],
    reasoning_effort: Optional[str] = None,
    thinking_budget: Optional[int] = None,
    prompt_caching: bool = False,
    skill_resources: Optional[Dict[str, Any]] = None,
    allowed_tools: Optional[List[str]] = None,
    required_tool_calls: Optional[List[Any]] = None,
) -> Dict[str, Any]:
    import os
    import json
    from contextlib import AsyncExitStack

    try:
        from openai import AsyncOpenAI
    except ImportError:
        raise ImportError("pip install 'openai>=1.0.0' — the Vercel AI Gateway is OpenAI-compatible")

    api_key = os.environ.get(api_key_env_var)
    if not api_key:
        raise RuntimeError(f"Vercel API token env var {api_key_env_var!r} is not set.")
    if api_key.startswith("vcp_"):
        # Common footgun: vcp_ is the Vercel *account* token (Deployments API);
        # AI Gateway needs a vck_ credit-backed key.
        raise RuntimeError(
            f"Token in {api_key_env_var!r} looks like a Vercel API token (vcp_...) — "
            f"this is the Deployments API token, not the AI Gateway. Create an AI "
            f"Gateway key (vck_...) at your Vercel dashboard → AI Gateway → API Keys, "
            f"then point api_key_env_var at that env var."
        )

    # Vercel AI Gateway rejects max_tokens < 16 with a 400. Clamp silently
    # instead of failing — the caller usually doesn't care about the exact
    # minimum, they just want the small model output.
    _MIN_TOKENS = 16
    if max_tokens < _MIN_TOKENS:
        log.warning(
            f"[vercel_ai_gateway] max_tokens={max_tokens} is below the gateway's "
            f"minimum ({_MIN_TOKENS}); clamping."
        )
        max_tokens = _MIN_TOKENS

    client = AsyncOpenAI(api_key=api_key, base_url=api_base_url)

    # Vercel routes on `<provider>/<model>` prefix — key off that for
    # provider-specific params (reasoning_effort / thinking_budget /
    # prompt_caching). If a caller sets a Vercel model with no `/`,
    # treat it as OpenAI.
    _ml = model.lower()
    _is_openai_ish = _ml.startswith("openai/") or "/" not in _ml
    _is_gemini = _ml.startswith("google/")
    _is_anthropic = _ml.startswith("anthropic/")

    async with AsyncExitStack() as stack:
        tool_index, openai_tools, servers_used = await _connect_mcp(stack, log, mcp_servers, allowed_tools)

        loaded_skill_names: set = set()
        skill_load_count = 0
        if skill_resources:
            openai_tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": "load_skill",
                        "description": "Load the full SKILL.md instructions for a skill, by its name, before using it. Only call this once you've decided a skill is actually relevant.",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "name": {
                                    "type": "string",
                                    "description": "The skill's name, exactly as shown in the available-skills listing.",
                                }
                            },
                            "required": ["name"],
                        },
                    },
                }
            )
            openai_tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": "read_skill_file",
                        "description": "Read one bundled file from a skill's folder, by path relative to that folder (see the `files` list returned by load_skill).",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "name": {
                                    "type": "string",
                                    "description": "The skill's name, exactly as shown in the available-skills listing.",
                                },
                                "relative_path": {
                                    "type": "string",
                                    "description": "Path to the file, relative to the skill's folder.",
                                },
                            },
                            "required": ["name", "relative_path"],
                        },
                    },
                }
            )

        messages: List[Dict[str, Any]] = []
        if system_prompt:
            if prompt_caching and _is_anthropic:
                messages.append({
                    "role": "system",
                    "content": [
                        {"type": "text", "text": system_prompt,
                         "cache_control": {"type": "ephemeral"}}
                    ],
                })
            else:
                messages.append({"role": "system", "content": system_prompt})
        messages.append({"role": "user", "content": prompt})

        tool_call_details: List[Dict[str, Any]] = []
        iterations = 0
        stopped_reason = "max_iterations"
        required_tools_reminder_sent = False
        last_text_answer = ""

        for i in range(max_iterations):
            iterations = i + 1
            kwargs: Dict[str, Any] = {
                "model": model,
                "messages": messages,
                "temperature": temperature,
                "max_tokens": max_tokens,
            }
            if reasoning_effort is not None and (_is_openai_ish or _is_gemini):
                kwargs["reasoning_effort"] = reasoning_effort
            if thinking_budget is not None:
                if _is_gemini:
                    kwargs["thinking_budget"] = int(thinking_budget)
                elif _is_anthropic:
                    kwargs["thinking"] = {
                        "type": "enabled",
                        "budget_tokens": int(thinking_budget),
                    }
            if openai_tools:
                kwargs["tools"] = openai_tools

            response = await client.chat.completions.create(**kwargs)
            msg = response.choices[0].message
            assistant_msg: Dict[str, Any] = {"role": "assistant"}
            if msg.content:
                assistant_msg["content"] = msg.content
                last_text_answer = msg.content
            if getattr(msg, "tool_calls", None):
                assistant_msg["tool_calls"] = [
                    {
                        "id": tc.id,
                        "type": "function",
                        "function": {"name": tc.function.name, "arguments": tc.function.arguments},
                    }
                    for tc in msg.tool_calls
                ]
            messages.append(assistant_msg)

            finish_reason = response.choices[0].finish_reason
            if finish_reason != "tool_calls" or not getattr(msg, "tool_calls", None):
                if required_tool_calls and not required_tools_reminder_sent:
                    _missing = _missing_required_tool_groups([d["tool"] for d in tool_call_details], required_tool_calls)
                    if _missing:
                        required_tools_reminder_sent = True
                        messages.append({"role": "user", "content": _required_tools_reminder_text(_missing)})
                        continue
                stopped_reason = "final_answer"
                break

            # Dispatch each tool call.
            for tc in msg.tool_calls:
                fn_name = tc.function.name
                try:
                    fn_args = json.loads(tc.function.arguments) if tc.function.arguments else {}
                except json.JSONDecodeError:
                    fn_args = {}

                if fn_name == "load_skill":
                    skill_name = fn_args.get("name")
                    skill_res = (skill_resources or {}).get(skill_name)
                    if skill_res is None:
                        err = f"load_skill: no skill named {skill_name!r} is available"
                        log.warning(err)
                        tool_output, is_error = f"Error: {err}", True
                    else:
                        loaded = skill_res.load()
                        tool_output, is_error = loaded["content"], False
                        loaded_skill_names.add(skill_name)
                        skill_load_count += 1
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "content": tool_output,
                    })
                    tool_call_details.append({
                        "iteration": iterations, "tool": fn_name, "args": fn_args,
                        "result_preview": tool_output[:500], "is_error": is_error,
                    })
                    continue

                if fn_name == "read_skill_file":
                    skill_name = fn_args.get("name")
                    relative_path = fn_args.get("relative_path")
                    skill_res = (skill_resources or {}).get(skill_name)
                    if skill_res is None:
                        err = f"read_skill_file: no skill named {skill_name!r} is available"
                        log.warning(err)
                        tool_output, is_error = f"Error: {err}", True
                    else:
                        try:
                            tool_output, is_error = skill_res.read_file(relative_path), False
                        except (ValueError, FileNotFoundError) as e:
                            tool_output, is_error = f"Error: {e}", True
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "content": tool_output,
                    })
                    tool_call_details.append({
                        "iteration": iterations, "tool": fn_name, "args": fn_args,
                        "result_preview": tool_output[:500], "is_error": is_error,
                    })
                    continue

                if fn_name not in tool_index:
                    err = f"tool {fn_name!r} not registered with any MCP server"
                    log.warning(err)
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "content": f"Error: {err}",
                    })
                    tool_call_details.append(
                        {"iteration": iterations, "tool": fn_name, "args": fn_args, "error": err}
                    )
                    continue

                session, _tool_obj, original_name = tool_index[fn_name]
                log.info(f"[iter {iterations}] calling {fn_name} args={fn_args!r}")
                try:
                    call_result = await session.call_tool(original_name, fn_args)
                    parts, is_error = _mcp_result_parts(call_result)
                    tool_output = "\n".join(parts) if parts else "(empty)"
                except Exception as e:  # noqa: BLE001
                    tool_output = f"Tool execution error: {e}"
                    is_error = True
                    log.warning(f"tool {fn_name} raised: {e}")

                messages.append({
                    "role": "tool",
                    "tool_call_id": tc.id,
                    "content": tool_output,
                })
                tool_call_details.append({
                    "iteration": iterations,
                    "tool": fn_name,
                    "args": fn_args,
                    "result_preview": tool_output[:500],
                    "is_error": is_error,
                })

        # Reported here as data; _run_agent never raises for this on its own. The caller (the
        # asset body in build_defs, well outside this `async with` block AND outside the
        # fallback-model try/except) decides whether on_required_tool_calls_missing="fail" raises.
        _result = {
            "final_answer": last_text_answer,
            "iterations": iterations,
            "tool_calls_made": len(tool_call_details),
            "tool_call_details": tool_call_details,
            "transcript": messages,
            "stopped_reason": stopped_reason,
            "model": model,
            "mcp_servers": servers_used,
            "loaded_skill_names": sorted(loaded_skill_names),
            "skill_load_count": skill_load_count,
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
