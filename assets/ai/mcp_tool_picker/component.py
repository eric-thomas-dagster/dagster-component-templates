"""MCP Tool Picker — planner LLM picks MCP tools + args to invoke.

Same overall shape as `SupervisorAgentComponent`, but the tools are real
MCP tool calls (stdio / http / sse) instead of LLM personas. The planner
LLM reads a task, decides which MCP tools to invoke with what args, each
call becomes a Dagster asset, and a synthesizer LLM writes the final
grounded answer.

Bounded action space is still enforced: the tool list is declared in YAML
at pipeline-write time (name + description + which MCP server). The
planner emits args as a JSON object per pick — those get passed straight
to the MCP tool. If the planner picks a tool NOT in the declared list,
the call is dropped with a warning.

Assets emitted (`2 + N` per YAML block):
  1. <plan_asset_name>            — the planner's picks (tool + args + reason)
  2. <tool.name>_result (×N)      — one asset per declared MCP tool
  3. <synthesis_asset_name>       — grounded final answer

Uses the same MCP client machinery as `MCPToolCallComponent` — stdio,
http, sse transports all supported via a per-tool `MCPServerSpec`.
"""
import asyncio
import json
from contextlib import AsyncExitStack
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field, model_validator


# BEGIN openai params (inlined per component; keep copies identical, see tests/test_openai_params.py)
_OPENAI_REFUSES: dict = {}  # model -> what it turned down, so that it is only asked once


def _openai_create(create, **kwargs):
    """Ask an OpenAI model, with only what that model takes.

    Newer models want `max_completion_tokens` for `max_tokens`, and some of them take no temperature or top_p. A company's own
    deployment can have any name, so this goes by the model's answer and not by its name."""
    refused = _OPENAI_REFUSES.setdefault(str(kwargs.get("model")), set())
    kwargs = {k: v for k, v in kwargs.items() if v is not None}
    while True:
        if "max_tokens" in refused and "max_tokens" in kwargs:
            kwargs["max_completion_tokens"] = kwargs.pop("max_tokens")
        for name in ("temperature", "top_p"):
            if name in refused:
                kwargs.pop(name, None)
        try:
            return create(**kwargs)
        except Exception as e:
            said = str(e)
            about_a_setting = getattr(e, "status_code", None) == 400 and any(w in said.lower() for w in ("unsupported", "not support", "omit"))
            new = {k for k in ("max_tokens", "temperature", "top_p") if about_a_setting and k in kwargs and f"'{k}'" in said}
            if not new:
                raise
            refused |= new
# END openai params


class MCPPickerServerSpec(dg.Model, dg.Resolvable):
    name: str = Field(description="Short label for logs.")
    type: str = Field(default="stdio", description="Transport: 'stdio' | 'http' | 'sse'.")
    command: Optional[List[str]] = Field(default=None, description="stdio: [executable, ...args].")
    url: Optional[str] = Field(default=None, description="http/sse: MCP endpoint URL.")
    env: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "stdio: extra env vars — LITERAL values only, no `${VAR}` interpolation "
            "(the dict is passed straight to `StdioServerParameters`). If you need "
            "to pass a secret without inlining it in YAML, leave `env` unset — the "
            "stdio subprocess inherits the parent Dagster process's env, so any "
            "vars already exported (e.g. `GITHUB_PERSONAL_ACCESS_TOKEN`) are visible."
        ),
    )
    headers: Optional[Dict[str, str]] = Field(default=None, description="http/sse: literal HTTP headers.")
    headers_env: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "http/sse: map of header_name → env_var_name (value read from env at "
            "call time). Use this for deferred secrets — the secret name lives in "
            "YAML, the secret value never does."
        ),
    )


class MCPToolPickerToolSpec(dg.Model, dg.Resolvable):
    """One MCP tool the picker can invoke.

    The `name` is what the planner emits. The `description` is what the
    planner sees when deciding. The `server` + `mcp_tool_name` say WHICH
    MCP call to make when the planner picks this tool.
    """

    name: str = Field(description="Tool name — the planner picks by this.")
    description: str = Field(
        description=(
            "One-line description shown to the planner. Be concrete: "
            "'read file contents given a path' not 'file ops'."
        ),
    )
    server: Optional[MCPPickerServerSpec] = Field(
        default=None,
        description="MCP server the tool lives on, declared inline. Exactly one of `server`/`server_resource_key` is required.",
    )
    server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Resource key of an MCPServerResource component to use instead of an inline "
            "`server:` spec -- lets several tools (and other MCP-aware components) share one "
            "registered server. Exactly one of `server`/`server_resource_key` is required."
        ),
    )
    mcp_tool_name: str = Field(
        description="Name of the tool as the MCP server exposes it (e.g. 'read_file').",
    )
    args_schema_hint: Optional[str] = Field(
        default=None,
        description=(
            "Optional hint about the argument schema, shown to the planner "
            "so it knows what args to emit. Example: '{path: string}'."
        ),
    )
    parse_as: str = Field(
        default="auto",
        description="'json' / 'text' / 'auto' (try JSON, fall back to text).",
    )

    @model_validator(mode="after")
    def _exactly_one_server_source(self):
        if bool(self.server) == bool(self.server_resource_key):
            raise ValueError(
                f"MCPToolPickerToolSpec {self.name!r} requires exactly one of `server` (inline "
                "spec) or `server_resource_key` (an MCPServerResource component's resource_key)."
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


# BEGIN model login (inlined per component; keep copies identical, see tests/test_model_connections.py)
def _model_login(context, resource_key, api_key_env_var=None, api_base_env_var=None, sdk=False, required=False) -> dict:
    """How to sign in to the model: its api_key and api_base, as far as they are known.

    They come from the connection chosen in resource_key, or else from the environment variables. sdk=True names them the
    way the clients of OpenAI and Anthropic do (base_url); without it they are what LiteLLM takes."""
    import os

    if resource_key:
        connection = getattr(context.resources, resource_key)
        login = connection.login() if hasattr(connection, "login") else {
            "api_key": connection.api_key, "api_base": getattr(connection, "base_url", None)}
    else:
        login = {"api_key": os.environ.get(api_key_env_var or ""), "api_base": os.environ.get(api_base_env_var or "")}
        if required and not login["api_key"]:
            raise ValueError(f"Environment variable {api_key_env_var!r} is not set. Set it, or choose a connection.")
    if sdk:
        login = {"api_key": login.get("api_key"), "base_url": login.get("api_base")}
    return {name: value for name, value in login.items() if value}
# END model login


class MCPToolPickerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Planner LLM picks MCP tools to invoke; each pick becomes an asset; synthesizer writes the answer.

    Example (filesystem MCP server):

        ```yaml
        type: dagster_community_components.MCPToolPickerComponent
        attributes:
          plan_asset_name: mcp_plan
          synthesis_asset_name: mcp_final_answer
          task: "Find the largest .py file under /tmp/demo and show its first 20 lines."
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
          tools:
            - name: list_dir
              description: "List files and sizes in a directory."
              args_schema_hint: '{path: string}'
              server:
                name: fs
                type: stdio
                command: ["npx", "-y", "@modelcontextprotocol/server-filesystem", "/tmp/demo"]
              mcp_tool_name: list_directory_with_sizes
            - name: read_head
              description: "Read a file's contents (first N lines)."
              args_schema_hint: '{path: string, head: int}'
              server:
                name: fs
                type: stdio
                command: ["npx", "-y", "@modelcontextprotocol/server-filesystem", "/tmp/demo"]
              mcp_tool_name: read_text_file
        ```
    """

    plan_asset_name: str = Field(description="Planner asset name.")
    synthesis_asset_name: str = Field(description="Synthesizer asset name.")
    task: str = Field(description="The task the planner is planning against.")
    tools: List[MCPToolPickerToolSpec] = Field(description="Bounded list of MCP tools.")
    model: str = Field(default="gpt-5.4-mini", description="OpenAI-compatible model name.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: str = Field(default="OPENAI_API_KEY", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    temperature: float = Field(default=0.2)
    planner_max_tokens: int = Field(default=500)
    synthesis_max_tokens: int = Field(default=800)
    max_picks: int = Field(
        default=5,
        ge=1,
        description=(
            "Upper bound on MCP tool calls the planner may pick in one shot. "
            "The prompt tells the LLM 'pick minimum 1, maximum N'."
        ),
    )
    synthesis_system_message: Optional[str] = Field(
        default=None,
        description="Optional override for the synthesizer's system prompt.",
    )
    group_name: Optional[str] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Asset tags.")

    # Standard fields — partitions / freshness / retries.
    partition_type: Optional[str] = Field(
        default=None,
        description="'daily' | 'weekly' | 'monthly' | 'hourly' | 'static' | 'dynamic'",
    )
    partition_start: Optional[str] = Field(default=None, description="ISO date for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitions.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="FreshnessPolicy max lag minutes.")
    freshness_cron: Optional[str] = Field(default=None, description="FreshnessPolicy cron schedule.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="RetryPolicy max retries.")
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
        return coerce_field_shapes(data, lists=('kinds', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='MCP Tool Picker', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        model_connection = self.resource_key
        _self = self
        _kinds = set(self.kinds or [])
        _kinds.update({"ai", "agent", "mcp"})
        assets: list = []

        # Build partitions / freshness / retry policies from the standard fields.
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _vals = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _vals:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_vals)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)
        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from datetime import timedelta
            from dagster import FreshnessPolicy
            if self.freshness_cron:
                freshness_policy = FreshnessPolicy.cron(
                    deadline_cron=self.freshness_cron,
                    lower_bound_delta=timedelta(minutes=self.freshness_max_lag_minutes),
                )
            else:
                freshness_policy = FreshnessPolicy.time_window(
                    fail_window=timedelta(minutes=self.freshness_max_lag_minutes),
                )
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )
        std_kwargs: Dict[str, Any] = {}
        if partitions_def is not None: std_kwargs["partitions_def"] = partitions_def
        if freshness_policy is not None: std_kwargs["freshness_policy"] = freshness_policy
        if retry_policy is not None: std_kwargs["retry_policy"] = retry_policy
        if self.owners: std_kwargs["owners"] = list(self.owners)
        if self.tags: std_kwargs["tags"] = dict(self.tags)

        # ── Planner asset ──────────────────────────────────────────────
        @dg.asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=dg.AssetKey.from_user_string(_self.plan_asset_name),
            group_name=_self.group_name,
            kinds=_kinds | {"planner"},
            description=(
                f"MCP planner: pick from {len(_self.tools)} MCP tools for task: "
                f"{_self.task[:80]}"
            ),
            **std_kwargs,
        )
        def _plan_asset(context: dg.AssetExecutionContext):
            import os
            import pandas as pd

            try:
                from openai import OpenAI
            except ImportError as e:
                raise ImportError("mcp_tool_picker requires openai>=1.0.0") from e

            # Template substitution for {partition_key} / {run_id}.
            _task = _self.task
            if isinstance(_task, str) and "{" in _task:
                _rid = getattr(context, "run_id", "") or ""
                _task = _task.replace("{run_id}", str(_rid))
                _has_pk = False
                try: _has_pk = context.has_partition_key
                except Exception: pass
                if _has_pk:
                    try: _pk = context.partition_key
                    except Exception: _pk = ""
                    if hasattr(_pk, "keys_by_dimension"):
                        _task = _task.replace("{partition_key}", str(_pk))
                        for dim, val in _pk.keys_by_dimension.items():
                            _task = _task.replace("{partition_keys." + dim + "}", str(val))
                    else:
                        _task = _task.replace("{partition_key}", str(_pk or ""))
                else:
                    _task = _task.replace("{partition_key}", "")

            client_kwargs: Dict[str, Any] = _model_login(
                context, model_connection, _self.api_key_env_var, _self.api_base_env_var, sdk=True, required=True)
            client = OpenAI(**client_kwargs)

            tool_list_str = "\n".join(
                f"  - {t.name}: {t.description}"
                + (f" args: {t.args_schema_hint}" if t.args_schema_hint else "")
                for t in _self.tools
            )
            valid_names = ", ".join(f'"{t.name}"' for t in _self.tools)

            planner_prompt = (
                f"You are an MCP-tool supervisor. Given a task, pick MCP tool "
                f"calls to make (minimum 1, maximum {_self.max_picks}). For each pick you must "
                "supply the concrete args dict the tool needs.\n\n"
                f"Available tools:\n{tool_list_str}\n\n"
                f"Task: {_task}\n\n"
                "Output ONLY a JSON array (no markdown fences). Each element:\n"
                "  {\"tool\": \"<one of: " + valid_names + ">\","
                " \"args\": {<args object>},"
                " \"reason\": \"<why you picked this call>\"}\n"
                "The args object gets passed straight to the MCP tool — pick real values."
            )

            context.log.info(f"[mcp_picker] planning against {len(_self.tools)} MCP tools")
            resp = _openai_create(client.chat.completions.create,
                model=_self.model,
                temperature=_self.temperature,
                max_tokens=_self.planner_max_tokens,
                messages=[
                    {"role": "system", "content": "You are a helpful supervisor that picks MCP tool calls."},
                    {"role": "user", "content": planner_prompt},
                ],
            )
            raw = (resp.choices[0].message.content or "").strip()
            if raw.startswith("```"):
                raw = raw.strip("`").split("\n", 1)[-1]
                if raw.endswith("```"):
                    raw = raw.rsplit("```", 1)[0]
            try:
                picks = json.loads(raw)
                if not isinstance(picks, list):
                    picks = [picks]
            except json.JSONDecodeError as e:
                context.log.warning(f"[mcp_picker] plan JSON parse failed: {e}; raw={raw[:200]}")
                picks = []

            valid_tool_names = {t.name for t in _self.tools}
            filtered = []
            for p in picks:
                if not isinstance(p, dict):
                    continue
                tool = p.get("tool")
                if tool not in valid_tool_names:
                    context.log.warning(f"[mcp_picker] dropping invalid tool {tool!r}")
                    continue
                filtered.append({
                    "tool": tool,
                    "args": json.dumps(p.get("args", {}) or {}),
                    "reason": p.get("reason", ""),
                })

            df = pd.DataFrame(filtered) if filtered else pd.DataFrame(columns=["tool", "args", "reason"])
            picked = sorted(set(df["tool"].tolist())) if not df.empty else []
            context.log.info(f"[mcp_picker] planner picked {len(df)} call(s) across tools: {picked}")

            context.add_output_metadata({
                "task": dg.MetadataValue.text(_task),
                "n_picks": dg.MetadataValue.int(len(df)),
                "tools_picked": dg.MetadataValue.text(", ".join(picked) or "(none)"),
                "plan": dg.MetadataValue.md(
                    df.to_markdown(index=False) if not df.empty else "_no picks_"
                ),
            })
            return df

        assets.append(_plan_asset)

        # ── Per-tool assets — each conditional on planner picking it ────
        tool_result_keys: List[str] = []

        def _make_tool_asset(tool_spec: MCPToolPickerToolSpec):
            _asset_name = f"{tool_spec.name}_result"

            @dg.asset(
                key=dg.AssetKey.from_user_string(_asset_name),
                group_name=_self.group_name,
                kinds=_kinds | {"tool"},
                description=f"MCP tool {tool_spec.name}: {tool_spec.description}",
                ins={"plan": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.plan_asset_name))},
                required_resource_keys={tool_spec.server_resource_key} if tool_spec.server_resource_key else None,
                **std_kwargs,
            )
            def _tool_asset(context: dg.AssetExecutionContext, plan):
                import pandas as pd

                if tool_spec.server_resource_key:
                    effective_server_cfg = getattr(context.resources, tool_spec.server_resource_key).model_dump()
                else:
                    effective_server_cfg = tool_spec.server.model_dump()

                plan_df = plan if isinstance(plan, pd.DataFrame) else pd.DataFrame(plan)
                my_rows = plan_df[plan_df["tool"] == tool_spec.name] if not plan_df.empty else plan_df

                if my_rows.empty:
                    context.log.info(f"[mcp:{tool_spec.name}] not picked — skipping")
                    context.add_output_metadata({
                        "invoked": dg.MetadataValue.bool(False),
                        "note": dg.MetadataValue.text("planner did not pick this tool"),
                    })
                    return pd.DataFrame(columns=["tool", "args", "result", "is_error"])

                outputs = []
                for _, row in my_rows.iterrows():
                    try:
                        args = json.loads(row["args"]) if isinstance(row["args"], str) else (row["args"] or {})
                    except Exception:
                        args = {}
                    if not isinstance(args, dict):
                        args = {}
                    context.log.info(
                        f"[mcp:{tool_spec.name}] calling {tool_spec.mcp_tool_name}({args!r})"
                    )
                    try:
                        result = asyncio.run(_call_mcp_tool(
                            log=context.log,
                            server_cfg=effective_server_cfg,
                            tool_name=tool_spec.mcp_tool_name,
                            tool_args=args,
                            parse_as=tool_spec.parse_as,
                        ))
                        outputs.append({
                            "tool": tool_spec.name,
                            "args": json.dumps(args),
                            "result": (
                                json.dumps(result["value"])
                                if result["kind"] == "json"
                                else result["raw"]
                            ),
                            "is_error": result["is_error"],
                        })
                    except Exception as e:  # noqa: BLE001
                        context.log.warning(f"[mcp:{tool_spec.name}] call failed: {e}")
                        outputs.append({
                            "tool": tool_spec.name,
                            "args": json.dumps(args),
                            "result": f"ERROR: {e}",
                            "is_error": True,
                        })

                out_df = pd.DataFrame(outputs)
                context.add_output_metadata({
                    "invoked": dg.MetadataValue.bool(True),
                    "n_calls": dg.MetadataValue.int(len(out_df)),
                    "preview": dg.MetadataValue.md(
                        out_df.to_markdown(index=False)[:4000]
                    ),
                })
                return out_df

            return _tool_asset, _asset_name

        for tool_spec in _self.tools:
            _tool_asset, _asset_name = _make_tool_asset(tool_spec)
            tool_result_keys.append(_asset_name)
            assets.append(_tool_asset)

        # ── Synthesizer ────────────────────────────────────────────────
        _syn_default = _self.synthesis_system_message or (
            "You are a research synthesizer. Given the original task and the "
            "outputs from the MCP tool calls the supervisor invoked, write a "
            "concise, grounded answer. Cite each MCP tool by name in "
            "parentheses. If a tool errored, note that."
        )

        _syn_ins = {
            "plan": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.plan_asset_name)),
        }
        for _k in tool_result_keys:
            _syn_ins[_k] = dg.AssetIn(key=dg.AssetKey.from_user_string(_k))

        @dg.asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=dg.AssetKey.from_user_string(_self.synthesis_asset_name),
            group_name=_self.group_name,
            kinds=_kinds | {"synthesizer"},
            description="Grounded final answer.",
            ins=_syn_ins,
            **std_kwargs,
        )
        def _synthesis_asset(context: dg.AssetExecutionContext, **kwargs):
            import os
            import pandas as pd

            try:
                from openai import OpenAI
            except ImportError as e:
                raise ImportError("mcp_tool_picker requires openai>=1.0.0") from e

            # Template substitution for {partition_key} / {run_id}.
            _task = _self.task
            if isinstance(_task, str) and "{" in _task:
                _rid = getattr(context, "run_id", "") or ""
                _task = _task.replace("{run_id}", str(_rid))
                _has_pk = False
                try: _has_pk = context.has_partition_key
                except Exception: pass
                if _has_pk:
                    try: _pk = context.partition_key
                    except Exception: _pk = ""
                    if hasattr(_pk, "keys_by_dimension"):
                        _task = _task.replace("{partition_key}", str(_pk))
                        for dim, val in _pk.keys_by_dimension.items():
                            _task = _task.replace("{partition_keys." + dim + "}", str(val))
                    else:
                        _task = _task.replace("{partition_key}", str(_pk or ""))
                else:
                    _task = _task.replace("{partition_key}", "")

            tool_sections: List[str] = []
            for _k in tool_result_keys:
                out = kwargs.get(_k)
                out_df = out if isinstance(out, pd.DataFrame) else pd.DataFrame(out)
                if not out_df.empty:
                    for _, r in out_df.iterrows():
                        tool_sections.append(
                            f"### tool: {r['tool']}\n"
                            f"args: {r['args']}\n"
                            f"is_error: {r.get('is_error', False)}\n"
                            f"result: {str(r['result'])[:2000]}\n"
                        )

            if not tool_sections:
                answer = "(no MCP tools invoked — the planner did not pick any tools)"
            else:
                client_kwargs: Dict[str, Any] = _model_login(
                    context, model_connection, _self.api_key_env_var, _self.api_base_env_var, sdk=True, required=True)
                client = OpenAI(**client_kwargs)

                user_msg = (
                    f"Task:\n{_task}\n\n"
                    f"MCP tool outputs:\n\n" + "\n".join(tool_sections)
                )
                resp = _openai_create(client.chat.completions.create,
                    model=_self.model,
                    temperature=_self.temperature,
                    max_tokens=_self.synthesis_max_tokens,
                    messages=[
                        {"role": "system", "content": _syn_default},
                        {"role": "user", "content": user_msg},
                    ],
                )
                answer = resp.choices[0].message.content or ""

            df = pd.DataFrame([{
                "task": _task,
                "n_tool_calls": len(tool_sections),
                "answer": answer,
            }])
            context.add_output_metadata({
                "task": dg.MetadataValue.text(_task),
                "n_tool_calls": dg.MetadataValue.int(len(tool_sections)),
                "answer": dg.MetadataValue.md(answer),
            })
            return df

        assets.append(_synthesis_asset)

        return dg.Definitions(assets=assets)


async def _call_mcp_tool(
    *,
    log,
    server_cfg: Dict[str, Any],
    tool_name: str,
    tool_args: Dict[str, Any],
    parse_as: str,
) -> Dict[str, Any]:
    """Async MCP tool call — supports stdio / http / sse transports.

    Mirrors the helper in `mcp_tool_call/component.py`; kept local to
    avoid cross-package imports.
    """
    name = server_cfg.get("name") or "server"
    transport = server_cfg.get("type", "stdio")

    async with AsyncExitStack() as stack:
        if transport == "stdio":
            from mcp import ClientSession, StdioServerParameters
            from mcp.client.stdio import stdio_client

            cmd = server_cfg.get("command") or []
            if not cmd:
                raise ValueError(f"MCP server {name!r} is stdio but command is empty.")
            if isinstance(cmd, str):
                raise ValueError(
                    f"MCP server {name!r} `command:` must be a LIST of "
                    f"strings, got a bare string: {cmd!r}."
                )
            # Forward parent env — mcp library defaults to a tight
            # whitelist (HOME/PATH/SHELL/TERM/USER etc.) and strips
            # everything else. YAML `env:` overrides inherited values.
            import os as _os
            _base_env = dict(_os.environ)
            _base_env.update(server_cfg.get("env") or {})
            params = StdioServerParameters(
                command=cmd[0], args=list(cmd[1:]), env=_base_env
            )
            log.info(f"[mcp:{name}] starting stdio server: {' '.join(cmd)}")
            read, write = await stack.enter_async_context(stdio_client(params))
            session = await stack.enter_async_context(ClientSession(read, write))
            await session.initialize()
        elif transport in ("http", "streamable_http", "streamable-http"):
            from mcp import ClientSession

            url = server_cfg.get("url")
            if not url:
                raise ValueError(f"MCP server {name!r} is http but url is empty.")
            headers = _resolve_mcp_headers(server_cfg, name)
            read, write = await _open_mcp_streamable_http(stack, url, headers)
            session = await stack.enter_async_context(ClientSession(read, write))
            await session.initialize()
        elif transport == "sse":
            from mcp import ClientSession
            from mcp.client.sse import sse_client

            url = server_cfg.get("url")
            if not url:
                raise ValueError(f"MCP server {name!r} is sse but url is empty.")
            headers = _resolve_mcp_headers(server_cfg, name)
            read, write = await stack.enter_async_context(
                sse_client(url, headers=headers or None)
            )
            session = await stack.enter_async_context(ClientSession(read, write))
            await session.initialize()
        else:
            raise ValueError(f"MCP server {name!r} has unknown transport: {transport!r}")

        call_result = await session.call_tool(tool_name, tool_args)
        parts, is_error = _mcp_result_parts(call_result)
        raw = "\n".join(parts) if parts else ""

    if parse_as == "text":
        return {"value": raw, "raw": raw, "raw_size": len(raw), "is_error": is_error, "kind": "text"}
    if parse_as in ("json", "auto"):
        try:
            value = json.loads(raw)
            return {"value": value, "raw": raw, "raw_size": len(raw), "is_error": is_error, "kind": "json"}
        except (json.JSONDecodeError, ValueError):
            if parse_as == "json":
                raise
            return {"value": raw, "raw": raw, "raw_size": len(raw), "is_error": is_error, "kind": "text"}
    return {"value": raw, "raw": raw, "raw_size": len(raw), "is_error": is_error, "kind": "text"}


def _resolve_mcp_headers(cfg: Dict[str, Any], server_name: str) -> Dict[str, str]:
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
                f"MCP server {server_name!r} references env var {env_var!r} for header "
                f"{header_name!r}, but it isn't set."
            )
        headers[header_name] = val
    return headers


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
