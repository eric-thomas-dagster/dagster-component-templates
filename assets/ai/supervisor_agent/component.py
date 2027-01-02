"""Supervisor Agent — planner picks which tools to invoke from a bounded set.

The "agent of agents" pattern. A planner LLM reads a task and picks which
specialist tools to invoke. Each tool is a downstream Dagster asset with its
own LLM persona. A final synthesizer reads all tool outputs and writes the
answer.

Why this shape:
  - **Bounded**: the tool set is declared in YAML at pipeline-write time.
    The planner picks BY NAME. It cannot invent tools.
  - **Auditable**: every pick has a reason. Every tool's output is a Dagster
    asset — full lineage in `dg dev`.
  - **Composable**: gate the plan on an asset check, route it through review,
    publish to Slack for approval, replay with the same inputs, etc.

This component emits multiple assets from one YAML block:
  1. <plan_asset_name>          — the planner's picks + reasons
  2. <tool.name>_result (×N)     — one asset per tool in the bounded set
  3. <synthesis_asset_name>     — final synthesized answer

The tools that were NOT picked by the planner still materialize — as empty
DataFrames — so the shape of the DAG stays static. That trades true dynamic
fan-out (via `DynamicOutput` or dynamic partitions) for a demoable,
visually-consistent asset graph. When N would be large or truly unbounded,
use dynamic partitions instead (see walkthrough).
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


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


class SupervisorAgentToolSpec(dg.Resolvable, dg.Model):
    """One tool the supervisor can pick.

    The `name` is what the planner emits. The `description` is what the
    planner sees when deciding. The `system_message` is what the tool's
    LLM sees when it runs (the tool's persona).
    """

    name: str = Field(description="Tool name — the planner picks by this name.")
    description: str = Field(
        description=(
            "One-line description of the tool. Shown to the planner LLM. "
            "Be specific so the planner picks well: 'search recent web' "
            "not 'search'."
        ),
    )
    system_message: str = Field(
        description=(
            "System prompt for the tool's LLM. This is the tool's persona: "
            "e.g., 'You are a web search agent. Return 3 relevant factual "
            "snippets with sources.' The tool receives the planner's "
            "`tool_input` field as the user message."
        ),
    )
    model: Optional[str] = Field(
        default=None,
        description=(
            "Optional per-tool model override. When None (default), the "
            "component-level `model` is used for this tool. Set this to use "
            "a search-capable model (e.g., 'perplexity/sonar-pro' via Vercel "
            "AI Gateway) for tools that need real web / retrieval, while "
            "keeping cheap models for arithmetic-style tools."
        ),
    )
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="Per-tool API key env var override (defaults to component-level).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_base_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Per-tool base URL env var override — e.g., set to `VERCEL_AI_GATEWAY_URL` "
            "for a search-capable route. Defaults to component-level."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )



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


class SupervisorAgentComponent(dg.Component, dg.Model, dg.Resolvable):
    """Supervisor agent that picks tools from a bounded set and executes each.

    Emits `2 + len(tools)` assets from one YAML block: the plan, one asset
    per tool, and the final synthesis.

    Example:

        ```yaml
        type: dagster_community_components.SupervisorAgentComponent
        attributes:
          plan_asset_name: supervisor_plan
          synthesis_asset_name: final_answer
          task: "How does Dagster compare to Airflow for ML pipelines?"
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
          tools:
            - name: web_search
              description: "Search the current web for recent info + citations."
              system_message: |
                You are a web search agent. Return 2-3 relevant factual
                snippets with source names for the given query.
            - name: kb_expert
              description: "Query internal docs / KB for authoritative product answers."
              system_message: |
                You are a docs-QA agent. Answer strictly from the following
                Dagster+Airflow context: (embedded doc summary here). If
                unsure, say so.
            - name: math_expert
              description: "Do arithmetic on numbers cited in the task."
              system_message: |
                You are a calculation agent. Given a math request, return
                just the number and a one-line explanation.
        ```

    The planner is prompted with the task + the tool descriptions. It emits
    a JSON list of `{tool, tool_input, reason}` — one entry per pick. The
    component uses that list to invoke each picked tool's LLM with its
    persona and `tool_input`. The synthesis asset reads all tool outputs +
    the original task and writes the final grounded answer.
    """

    plan_asset_name: str = Field(
        description="Name of the plan asset (the planner's picks).",
    )
    synthesis_asset_name: str = Field(
        description="Name of the final synthesis asset.",
    )
    task: str = Field(
        description="The task / question the supervisor is planning against.",
    )
    tools: List[SupervisorAgentToolSpec] = Field(
        description="Bounded list of tools the planner can pick from.",
    )
    model: str = Field(
        default="gpt-5.4-mini",
        description="OpenAI-compatible model name for the planner + tool LLMs + synthesis.",
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: str = Field(
        default="OPENAI_API_KEY",
        description="Env var containing the OpenAI-compatible API key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_base_env_var: Optional[str] = Field(
        default=None,
        description="Optional env var for a custom base URL — e.g. Vercel AI Gateway.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    temperature: float = Field(default=0.2, description="LLM temperature.")
    planner_max_tokens: int = Field(
        default=400,
        description="Max tokens for the planner's response.",
    )
    tool_max_tokens: int = Field(
        default=400,
        description="Max tokens per tool call.",
    )
    synthesis_max_tokens: int = Field(
        default=600,
        description="Max tokens for the synthesizer's response.",
    )
    max_picks: int = Field(
        default=4,
        ge=1,
        description=(
            "Upper bound on how many tools the planner may pick in one shot. "
            "The prompt tells the LLM 'pick minimum 1, maximum N'. "
            "Increase for larger tool sets."
        ),
    )
    synthesis_system_message: Optional[str] = Field(
        default=None,
        description=(
            "Optional override for the synthesizer's system prompt. "
            "Default: 'You are a research synthesizer. Given the original "
            "task and the outputs from each picked tool, write a concise, "
            "grounded answer that cites which tool provided each fact.'"
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds (auto-includes 'ai', 'agent').",
    )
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
        return ComponentFormConfig(label='Supervisor Agent', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        model_connection = self.resource_key
        _self = self
        _kinds = set(self.kinds or [])
        _kinds.update({"ai", "agent"})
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
                f"Planner picks from {len(_self.tools)} tools for task: "
                f"{_self.task[:80]}"
            ),
            **std_kwargs,
        )
        def _plan_asset(context: dg.AssetExecutionContext):
            import json
            import os
            import pandas as pd

            try:
                from openai import OpenAI
            except ImportError as e:
                raise ImportError("supervisor_agent requires openai>=1.0.0") from e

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

            tool_list = "\n".join(
                f"  - {t.name}: {t.description}" for t in _self.tools
            )
            valid_names = ", ".join(f'"{t.name}"' for t in _self.tools)
            planner_prompt = (
                f"You are a supervisor agent. Given a task, pick a subset "
                f"(minimum 1, maximum {_self.max_picks}) of these tools to invoke. For each, "
                "pass the concrete tool_input the tool needs.\n\n"
                f"Available tools:\n{tool_list}\n\n"
                f"Task: {_task}\n\n"
                "Output ONLY a JSON array (no markdown fences). Each element:\n"
                "  {\"tool\": \"<one of: " + valid_names + ">\","
                " \"tool_input\": \"<what to send the tool>\","
                " \"reason\": \"<why you picked this tool>\"}\n"
            )

            context.log.info(f"[supervisor] planning against {len(_self.tools)} tools")
            resp = _openai_create(client.chat.completions.create,
                model=_self.model,
                temperature=_self.temperature,
                max_tokens=_self.planner_max_tokens,
                messages=[
                    {"role": "system", "content": "You are a helpful supervisor agent that picks tools."},
                    {"role": "user", "content": planner_prompt},
                ],
            )
            raw = resp.choices[0].message.content or ""
            raw = raw.strip()
            if raw.startswith("```"):
                raw = raw.strip("`").split("\n", 1)[-1]
                if raw.endswith("```"):
                    raw = raw.rsplit("```", 1)[0]
            try:
                picks = json.loads(raw)
                if not isinstance(picks, list):
                    picks = [picks]
            except json.JSONDecodeError as e:
                context.log.warning(f"[supervisor] plan JSON parse failed: {e}. raw={raw[:200]}")
                picks = []

            valid_tool_names = {t.name for t in _self.tools}
            filtered = []
            for p in picks:
                if not isinstance(p, dict):
                    continue
                tool = p.get("tool")
                if tool not in valid_tool_names:
                    context.log.warning(f"[supervisor] planner picked invalid tool {tool!r}; dropping")
                    continue
                filtered.append({
                    "tool": tool,
                    "tool_input": p.get("tool_input", ""),
                    "reason": p.get("reason", ""),
                })

            df = pd.DataFrame(filtered) if filtered else pd.DataFrame(columns=["tool", "tool_input", "reason"])
            picked_names = sorted(set(df["tool"].tolist())) if not df.empty else []
            context.log.info(f"[supervisor] planner picked {len(df)} tool call(s): {picked_names}")

            context.add_output_metadata({
                "task": dg.MetadataValue.text(_task),
                "n_picks": dg.MetadataValue.int(len(df)),
                "tools_picked": dg.MetadataValue.text(", ".join(picked_names) or "(none)"),
                "plan": dg.MetadataValue.md(
                    df.to_markdown(index=False) if not df.empty else "_no picks_"
                ),
            })
            return df

        assets.append(_plan_asset)

        # ── Per-tool assets — each conditional on planner picking it ────
        tool_result_keys = []

        def _make_tool_asset(tool_spec: SupervisorAgentToolSpec):
            _asset_name = f"{tool_spec.name}_result"

            @dg.asset(
                required_resource_keys={model_connection} if model_connection else None,
                key=dg.AssetKey.from_user_string(_asset_name),
                group_name=_self.group_name,
                kinds=_kinds | {"tool"},
                description=f"Tool {tool_spec.name}: {tool_spec.description}",
                ins={"plan": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.plan_asset_name))},
                **std_kwargs,
            )
            def _tool_asset(context: dg.AssetExecutionContext, plan):
                import os
                import pandas as pd

                try:
                    from openai import OpenAI
                except ImportError as e:
                    raise ImportError("supervisor_agent requires openai>=1.0.0") from e

                plan_df = plan if isinstance(plan, pd.DataFrame) else pd.DataFrame(plan)
                my_rows = plan_df[plan_df["tool"] == tool_spec.name] if not plan_df.empty else plan_df

                if my_rows.empty:
                    context.log.info(f"[tool:{tool_spec.name}] planner did not pick this tool — skipping")
                    context.add_output_metadata({
                        "invoked": dg.MetadataValue.bool(False),
                        "note": dg.MetadataValue.text("planner did not pick this tool"),
                    })
                    return pd.DataFrame(columns=["tool", "tool_input", "output"])

                # Per-tool overrides fall back to component-level values.
                _tool_api_key_env = tool_spec.api_key_env_var or _self.api_key_env_var
                _tool_api_base_env = tool_spec.api_base_env_var or _self.api_base_env_var
                _tool_model = tool_spec.model or _self.model

                client_kwargs: Dict[str, Any] = _model_login(
                    context, None if tool_spec.api_key_env_var or tool_spec.api_base_env_var else model_connection,
                    _tool_api_key_env, _tool_api_base_env, sdk=True, required=True)
                client = OpenAI(**client_kwargs)

                context.log.info(
                    f"[tool:{tool_spec.name}] using model={_tool_model} "
                    f"(api_base_env={_tool_api_base_env or 'default'})"
                )
                outputs = []
                for _, row in my_rows.iterrows():
                    tool_input = row["tool_input"]
                    context.log.info(f"[tool:{tool_spec.name}] running with input: {str(tool_input)[:80]}")
                    resp = _openai_create(client.chat.completions.create,
                        model=_tool_model,
                        temperature=_self.temperature,
                        max_tokens=_self.tool_max_tokens,
                        messages=[
                            {"role": "system", "content": tool_spec.system_message},
                            {"role": "user", "content": str(tool_input)},
                        ],
                    )
                    outputs.append({
                        "tool": tool_spec.name,
                        "tool_input": tool_input,
                        "output": resp.choices[0].message.content or "",
                    })

                out_df = pd.DataFrame(outputs)
                context.add_output_metadata({
                    "invoked": dg.MetadataValue.bool(True),
                    "n_calls": dg.MetadataValue.int(len(out_df)),
                    "preview": dg.MetadataValue.md(out_df.to_markdown(index=False)),
                })
                return out_df

            return _tool_asset, _asset_name

        for tool_spec in _self.tools:
            _tool_asset, _asset_name = _make_tool_asset(tool_spec)
            tool_result_keys.append(_asset_name)
            assets.append(_tool_asset)

        # ── Synthesis asset — reads plan + all tool outputs ─────────────
        _syn_default = _self.synthesis_system_message or (
            "You are a research synthesizer. Given the original task and "
            "the outputs from each picked tool, write a concise, grounded "
            "answer. Cite which tool provided each fact by name in "
            "parentheses. If a tool's output was empty because the planner "
            "didn't pick it, ignore it."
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
            description="Final synthesized answer grounded in tool outputs.",
            ins=_syn_ins,
            **std_kwargs,
        )
        def _synthesis_asset(context: dg.AssetExecutionContext, **kwargs):
            import os
            import pandas as pd

            try:
                from openai import OpenAI
            except ImportError as e:
                raise ImportError("supervisor_agent requires openai>=1.0.0") from e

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
                            f"input: {r['tool_input']}\n"
                            f"output: {r['output']}\n"
                        )

            if not tool_sections:
                answer = "(no tools invoked — the supervisor did not pick any tools for this task)"
            else:
                client_kwargs: Dict[str, Any] = _model_login(
                    context, model_connection, _self.api_key_env_var, _self.api_base_env_var, sdk=True, required=True)
                client = OpenAI(**client_kwargs)

                user_msg = (
                    f"Original task:\n{_task}\n\n"
                    f"Tool outputs:\n\n" + "\n".join(tool_sections)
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
                "n_tools_invoked": len(tool_sections),
                "answer": answer,
            }])
            context.add_output_metadata({
                "task": dg.MetadataValue.text(_task),
                "n_tools_invoked": dg.MetadataValue.int(len(tool_sections)),
                "answer": dg.MetadataValue.md(answer),
            })
            return df

        assets.append(_synthesis_asset)

        return dg.Definitions(assets=assets)
