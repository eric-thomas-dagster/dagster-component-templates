"""Catalog Agent — planner picks real components from the live registry, iteratively, with schema discovery.

The most sophisticated agentic primitive. At each step, the planner sees the
ACTUAL columns + preview of every prior step's real materialized output — so
it picks the next component from the live 900-component manifest with real
schema knowledge. Works on customer data with schemas unknown at pipeline-
write time (Snowflake tables, uploaded CSVs, anything). Step 1 executes → we
inspect the real DataFrame → step 2's planner sees the real column names →
picks the next component with real knowledge.

Combines two primitives that used to be separate: per-step iteration (like
IterativeSupervisorAgentComponent) with live-registry component picking
(reflection-based, real in-process materialization).

Assets emitted (`max_iterations + 1` per YAML block):
  1. `<step_asset_prefix>_1` … `<step_asset_prefix>_<max_iterations>`
     — each step's output is a dict:
        {plan: {iteration, done, component_id, config, reason, asset_name},
         df: <the DataFrame from the picked component's materialization, or None>}
  2. `<synthesis_asset_name>` — reads all step outputs, writes final answer.

Whichever step declares `done` short-circuits all downstream steps. Static DAG
shape at YAML load; dynamic termination at runtime.

Chaining across steps works because each step's picked component reads its
upstream via `upstream_asset_key` matching a prior step's `asset_name`. When
executing, we construct an ad-hoc source asset seeded from the prior step's
stored DataFrame, then dg.materialize both together.

Limitations (v1):
  • Only source-style + upstream_asset_key chained transforms. Multi-asset
    components run but only the first asset's output is captured.
  • Components requiring runtime resources (Snowflake, S3, Slack, ...) fail
    at materialize; `fail_on_execution_error=false` lets sibling steps continue.
"""
import json
from typing import Any, Dict, List, Optional
from urllib.request import urlopen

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


class CatalogAgentComponent(dg.Component, dg.Model, dg.Resolvable):
    """Catalog agent — per-step planner + real component materialization from the live registry, with schema discovery.

    Example — schema-agnostic pipeline (planner discovers real columns after step 1):

        ```yaml
        type: dagster_community_components.CatalogAgentComponent
        attributes:
          step_asset_prefix: catalog_step
          synthesis_asset_name: catalog_final_answer
          task: |
            Generate 100 synthetic support tickets. Then figure out which
            columns exist and use them to filter to tickets from a
            specific channel — pick any channel that appears in the data.
            Then summarize by that channel-picked column.
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
          include_ids: [synthetic_data_generator, filter, summarize]
          max_iterations: 5
        ```

    The planner picks step 1 (`synthetic_data_generator`), executes it,
    inspects the real columns (`ticket_id, channel, priority, ticket_text, ...`),
    then picks step 2 (`filter`) with knowledge of the real column names.
    """

    step_asset_prefix: str = Field(
        default="catalog_step",
        description="Prefix for the N step assets. Assets are named <prefix>_1, <prefix>_2, ...",
    )
    synthesis_asset_name: str = Field(description="Final synthesis asset name.")
    task: str = Field(description="The task the agent iterates against.")

    manifest_url: Optional[str] = Field(
        default="https://raw.githubusercontent.com/eric-thomas-dagster/dagster-component-templates/main/manifest.json",
        description="URL of manifest.json to fetch at runtime.",
    )
    manifest_path: Optional[str] = Field(
        default=None,
        description="Local filesystem path to manifest.json (takes precedence over manifest_url).",
    )
    include_categories: Optional[List[str]] = Field(default=None)
    include_tags: Optional[List[str]] = Field(default=None)
    include_ids: Optional[List[str]] = Field(default=None)
    max_catalog_entries: int = Field(default=40)

    max_iterations: int = Field(default=5, ge=1, le=15)

    model: str = Field(default="gpt-5.4-mini")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: str = Field(default="OPENAI_API_KEY", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    temperature: float = Field(default=0.1)
    planner_max_tokens: int = Field(default=600)
    synthesis_max_tokens: int = Field(default=800)
    fail_on_execution_error: bool = Field(default=False)
    synthesis_system_message: Optional[str] = Field(default=None)
    codegen_output_dir: Optional[str] = Field(
        default=None,
        description=(
            "If set, after synthesis the component writes one ready-to-commit "
            "defs.yaml per successful pick to this directory. Point at your "
            "project's `src/<pkg>/defs/` folder. The generated YAMLs reproduce "
            "the agent's trajectory as permanent Dagster assets — drop the "
            "catalog_agent config afterwards and materialize directly (zero "
            "LLM cost from that point). Preview of the equivalent YAML is "
            "ALWAYS included in the synthesis asset's metadata regardless."
        ),
    )

    group_name: Optional[str] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)

    # Standard fields — partitions / freshness / retries.
    partition_type: Optional[str] = Field(default=None)
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Union[str, List[str]]] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)
    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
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
        return ComponentFormConfig(label='Catalog Agent', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        model_connection = self.resource_key
        # freshness_max_lag_minutes / freshness_cron -> FreshnessPolicy (applied to the asset(s) below)
        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )
        _self = self
        _kinds = set(self.kinds or [])
        _kinds.update({"ai", "agent", "iterative", "catalog"})

        # Build partitions / freshness / retry policies.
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

        def _client(context):
            import os
            try:
                from openai import OpenAI
            except ImportError as e:
                raise ImportError("catalog_agent requires openai>=1.0.0") from e
            kwargs: Dict[str, Any] = _model_login(
                context, model_connection, _self.api_key_env_var, _self.api_base_env_var, sdk=True, required=True)
            return OpenAI(**kwargs)

        def _resolve_task(ctx) -> str:
            _t = _self.task
            if not isinstance(_t, str) or "{" not in _t:
                return _t
            out = _t
            out = out.replace("{run_id}", str(getattr(ctx, "run_id", "") or ""))
            has_pk = False
            try: has_pk = ctx.has_partition_key
            except Exception: pass
            if has_pk:
                try: pk = ctx.partition_key
                except Exception: pk = ""
                if hasattr(pk, "keys_by_dimension"):
                    out = out.replace("{partition_key}", str(pk))
                    for dim, val in pk.keys_by_dimension.items():
                        out = out.replace("{partition_keys." + dim + "}", str(val))
                else:
                    out = out.replace("{partition_key}", str(pk or ""))
            else:
                out = out.replace("{partition_key}", "")
            return out

        def _load_and_filter_catalog():
            import importlib
            _dcc = importlib.import_module("dagster_community_components")
            if _self.manifest_path:
                with open(_self.manifest_path, "r", encoding="utf-8") as fh:
                    manifest = json.load(fh)
            else:
                if not _self.manifest_url:
                    raise RuntimeError("Set manifest_url or manifest_path.")
                with urlopen(_self.manifest_url, timeout=30) as resp:
                    manifest = json.load(resp)
            comps = manifest.get("components") or manifest.get("templates") or []
            # include_ids, include_categories, and include_tags combine as OR
            # (union) — a component matches if it satisfies ANY of the specified
            # filters. This lets you say "give me all sources + ingestion + sinks
            # AND also this specific synthetic_data_generator (which is in ai)".
            _ids_set = set(_self.include_ids or [])
            _cats_set = set(_self.include_categories or [])
            _tags_set = set(_self.include_tags or [])
            _any_filter = bool(_ids_set or _cats_set or _tags_set)
            filtered = []
            for c in comps:
                if not _any_filter:
                    filtered.append(c)
                    continue
                if c.get("id") in _ids_set:
                    filtered.append(c); continue
                if c.get("category") in _cats_set:
                    filtered.append(c); continue
                if _tags_set and (set(c.get("tags") or []) & _tags_set):
                    filtered.append(c); continue
            resolved = []
            for c in filtered:
                raw_type = c.get("component_type") or c.get("type") or ""
                if raw_type:
                    _cls_name = raw_type.rsplit(".", 1)[-1]
                else:
                    _id = c.get("id") or ""
                    _pascal = "".join(p.capitalize() for p in _id.split("_"))
                    # Most classes end in Component, but a handful don't (e.g. DataframeJoin).
                    # Try Component suffix first; fall back to bare PascalCase.
                    _cls_name = _pascal + "Component" if hasattr(_dcc, _pascal + "Component") else _pascal
                if hasattr(_dcc, _cls_name):
                    resolved.append({**c, "component_type": f"dagster_community_components.{_cls_name}"})
            return resolved[: _self.max_catalog_entries], _dcc

        def _short_type(annotation) -> str:
            s = str(annotation).replace("typing.", "").replace("<class '", "").replace("'>", "")
            if s.startswith("Optional["):
                s = s[len("Optional["):-1]
            return s[:60]

        # Common OPTIONAL infra fields that appear on nearly every component —
        # skip them in the catalog lines we send to the planner. They eat
        # tokens and the planner rarely needs them for a first pick.
        # (NB: asset_name is required on every component and MUST NOT be
        # skipped — the planner has to supply it.)
        _skip_common_fields = {
            "description", "group_name", "owners", "tags",
            "asset_tags", "kinds", "deps",
            "partition_type", "partition_start", "partition_values",
            "partition_date_column", "partition_static_column", "partition_static_dim",
            "dynamic_partition_name", "partition_dimensions",
            "freshness_max_lag_minutes", "freshness_cron",
            "retry_policy_max_retries", "retry_policy_delay_seconds",
            "retry_policy_backoff",
            "include_preview_metadata", "preview_rows", "column_lineage",
        }

        def _catalog_lines(catalog, dcc):
            lines = []
            for c in catalog:
                _cls_name = c["component_type"].rsplit(".", 1)[-1]
                _cls = getattr(dcc, _cls_name, None)
                if _cls is not None and hasattr(_cls, "model_fields"):
                    _req_lines = []
                    _opt_lines = []
                    for _n, _f in _cls.model_fields.items():
                        if _n in _skip_common_fields:
                            continue
                        _ts = _short_type(_f.annotation) if _f.annotation else "any"
                        (_req_lines if _f.is_required() else _opt_lines).append(f"{_n}: {_ts}")
                    # Trim: 4 optional field examples is enough for the planner
                    # to know the shape; it can consult schema.json for more.
                    _parts = []
                    if _req_lines:
                        _parts.append(f"req=[{', '.join(_req_lines)}]")
                    if _opt_lines:
                        _parts.append(f"opt=[{', '.join(_opt_lines[:4])}{', ...' if len(_opt_lines) > 4 else ''}]")
                    _parts.append("+ std asset_name/upstream_asset_key/etc")
                    _fs = " | ".join(_parts)
                else:
                    _fs = "fields=(unknown)"
                # Description trimmed to 150 chars — clear signal about
                # what a component DOES without blowing token budget.
                lines.append(f"  - {c['id']}: {c.get('description', '')[:150]}  ({_fs})")
            return lines

        # ── One planner+executor step. Called from each step_N asset. ─────
        def _plan_and_execute_step(context, iteration: int, prior_step_outputs: List[Any]):
            import importlib
            import pandas as pd

            _task_for_metadata = _resolve_task(context)

            # Short-circuit if any prior step said done.
            for prior in prior_step_outputs:
                if isinstance(prior, dict) and prior.get("plan", {}).get("done"):
                    context.log.info(f"[step {iteration}] short-circuit — prior step done")
                    context.add_output_metadata({
                        "task": dg.MetadataValue.text(_task_for_metadata),
                        "iteration": dg.MetadataValue.int(iteration),
                        "skipped": dg.MetadataValue.bool(True),
                        "reason": dg.MetadataValue.text("prior step declared done"),
                    })
                    return {
                        "plan": {
                            "iteration": iteration, "done": True, "component_id": None,
                            "component_type": None, "config": None, "reason": "short-circuit",
                            "asset_name": None, "output_columns": [], "output_preview": "",
                            "status": "no_op", "error": "",
                        },
                        "df": None,
                    }

            catalog, _dcc = _load_and_filter_catalog()
            if not catalog:
                raise RuntimeError("Catalog filter returned zero components; loosen filters.")

            # Summarize prior work for the planner — including REAL column names + previews.
            prior_summary_parts = []
            prior_dfs: Dict[str, Any] = {}  # asset_name → DataFrame
            for i, prior in enumerate(prior_step_outputs, start=1):
                if not isinstance(prior, dict):
                    continue
                _p = prior.get("plan") or {}
                if not _p.get("component_id"):
                    continue
                _asn = _p.get("asset_name") or ""
                _cols = _p.get("output_columns") or []
                _prev = _p.get("output_preview") or ""
                _status = _p.get("status") or "success"
                _err = _p.get("error") or ""
                if _status == "success":
                    prior_summary_parts.append(
                        f"Step {i}: [SUCCESS]\n"
                        f"  picked: {_p['component_id']}\n"
                        f"  config: {_p.get('config', '')}\n"
                        f"  produced asset: {_asn}\n"
                        f"  columns: {_cols}\n"
                        f"  preview:\n{_prev[:500]}\n"
                    )
                else:
                    prior_summary_parts.append(
                        f"Step {i}: [FAILED — do not repeat this mistake]\n"
                        f"  picked: {_p['component_id']}\n"
                        f"  config: {_p.get('config', '')}\n"
                        f"  error: {_err[:400]}\n"
                        f"  NOTE: this step did NOT produce {_asn!r} — don't reference it.\n"
                    )
                _df = prior.get("df")
                if _df is not None and _asn:
                    prior_dfs[_asn] = _df

            prior_summary = "\n".join(prior_summary_parts) or "(no prior steps — this is step 1)"

            lines = _catalog_lines(catalog, _dcc)
            valid_ids = ", ".join(f'"{c["id"]}"' for c in catalog)
            _task = _task_for_metadata  # reuse the hoisted value from step-start

            planner_prompt = (
                f"You are an iterative pipeline agent. You've done the work below; "
                f"decide the NEXT step, or declare done.\n\n"
                f"Task:\n{_task}\n\n"
                f"Prior steps (with REAL output columns and previews):\n{prior_summary}\n\n"
                f"Available components ({len(catalog)} shown; with their Pydantic field TYPES):\n"
                + "\n".join(lines) + "\n\n"
                f"Output ONLY a JSON object (no markdown fences).\n"
                f"If more work is needed:\n"
                f'  {{"done": false,'
                f' "id": "<one of: {valid_ids}>",'
                f' "config": <object with asset_name (snake_case, unique) + all required fields;'
                f' wire ANY field ending in _asset_key (or _asset_keys for lists) to a PRIOR step\'s asset_name to chain>,'
                f' "reason": "<one sentence — why this step now>"}}\n'
                f"If the task is complete:\n"
                f'  {{"done": true, "reason": "<one sentence — why we\'re done>"}}\n\n'
                f"CRITICAL rules:\n"
                f"  • `asset_name` MUST be a NEW unique snake_case name that doesn't "
                f"    match any prior step's asset_name. NEVER set asset_name equal to "
                f"    any upstream_asset_key / left_asset_key / etc. — that's a self-dep.\n"
                f"  • NEVER reference an asset name that hasn't been produced by a PRIOR "
                f"    step in the Prior steps section above. Every upstream_asset_key / "
                f"    left_asset_key / right_asset_key / etc. MUST point to a specific "
                f"    asset_name listed in Prior steps. If the upstream you need doesn't "
                f"    exist yet, pick THAT component this step instead — don't skip ahead.\n"
                f"  • Use REAL column names from prior steps\' `columns` field.\n"
                f"  • For summarize/filter, group_by must be List[str] and aggregations must be Dict[str, Any] "
                f"like {{'row_count': {{'col': '<real_col>', 'agg': 'count'}}}}.\n"
                f"  • FOLLOW THE TASK LITERALLY. If the task says 'join', you MUST use a "
                f"join component (dataframe_join) — do not shortcut by grouping on a "
                f"key that happens to be in one table. If the task requires columns "
                f"from a specific source (e.g. 'group by first_name, email' when those "
                f"live in customers), you MUST have joined that source first.\n"
                f"  • For MULTI-SOURCE components like dataframe_join, set BOTH `left_asset_key` and "
                f"`right_asset_key` to PRIOR asset_names.\n"
                f"  • Sources (like synthetic_data_generator) that produce independent inputs can be picked "
                f"in EARLY steps back-to-back — each becomes its own asset that later steps reference by name.\n"
                f"\n"
                f"INTERPRETING VAGUE TASKS — insert derivation steps when needed:\n"
                f"  • If the task mentions grouping/filtering by 'month', 'year', 'quarter', "
                f"    'week', 'day-of-week', or similar, and the data only has a date/timestamp "
                f"    column (not the derived one), insert a `formula` step FIRST to derive it "
                f"    (e.g. expressions: {{'month': 'order_date.dt.month'}}) before grouping.\n"
                f"  • If the task mentions grouping by a top-level of a nested field (e.g. "
                f"    'by domain' when the column is email), derive it via `formula` first "
                f"    (e.g. expressions: {{'domain': \"email.str.split('@').str[1]\"}}).\n"
                f"  • If the task mentions filtering by 'last N days' or a date range and the "
                f"    data has a raw timestamp, use `filter` with a pandas-query condition like "
                f"    'order_date >= \"2026-01-01\"'.\n"
                f"  • If the task mentions writing to a file (CSV/parquet/json), the final "
                f"    step should be a sink component (dataframe_to_csv/parquet/json) — don't "
                f"    end on a transform.\n"
                f"  • When in doubt about a derived column, PICK the formula step — insertion "
                f"    is cheap; missing it means the pipeline can't group/filter correctly."
            )

            context.log.info(f"[step {iteration}] planner deciding next action (catalog size={len(catalog)})")

            client = _client(context)
            resp = _openai_create(client.chat.completions.create,
                model=_self.model,
                temperature=_self.temperature,
                max_tokens=_self.planner_max_tokens,
                messages=[
                    {"role": "system", "content": "You are an iterative agent that picks real Dagster components step by step."},
                    {"role": "user", "content": planner_prompt},
                ],
            )
            raw = (resp.choices[0].message.content or "").strip()
            if raw.startswith("```"):
                raw = raw.strip("`").split("\n", 1)[-1]
                if raw.endswith("```"):
                    raw = raw.rsplit("```", 1)[0]
            try:
                plan = json.loads(raw)
            except json.JSONDecodeError as e:
                context.log.warning(f"[step {iteration}] plan JSON parse failed: {e}; raw={raw[:200]}")
                plan = {"done": True, "reason": f"plan parse failed: {e}"}

            done = bool(plan.get("done", False))
            cid = plan.get("id")
            cfg = plan.get("config") or {}
            reason = plan.get("reason", "")

            if done or not cid:
                context.log.info(f"[step {iteration}] planner reports done: {reason}")
                context.add_output_metadata({
                    "task": dg.MetadataValue.text(_task_for_metadata),
                    "iteration": dg.MetadataValue.int(iteration),
                    "done": dg.MetadataValue.bool(True),
                    "reason": dg.MetadataValue.text(reason),
                })
                return {
                    "plan": {
                        "iteration": iteration, "done": True, "component_id": None,
                        "component_type": None, "config": None, "reason": reason,
                        "asset_name": None, "output_columns": [], "output_preview": "",
                        "status": "done_signal", "error": "",
                    },
                    "df": None,
                }

            # Look up the catalog entry for the picked id
            entry = next((c for c in catalog if c["id"] == cid), None)
            if entry is None:
                # Recoverable — let the next step's planner retry with a
                # different pick. `done: False` so we don't short-circuit.
                context.log.warning(f"[step {iteration}] invalid id {cid!r}; letting next step retry")
                return {
                    "plan": {
                        "iteration": iteration, "done": False, "component_id": cid,
                        "component_type": None, "config": json.dumps(cfg), "reason": reason,
                        "asset_name": None, "output_columns": [], "output_preview": "",
                        "status": "invalid_pick", "error": f"unknown id {cid!r}",
                    },
                    "df": None,
                }

            ctype = entry["component_type"]
            asset_name = cfg.get("asset_name") or f"{cid}_step{iteration}"

            # Validate upstream references BEFORE materializing. If the pick
            # references an asset that no prior step produced, it's a planning
            # error — mark the pick failed so the next step's planner sees
            # the mistake and can course-correct. Also catch self-dependency
            # (asset_name == some upstream field's value).
            _dangling: List[str] = []
            _self_dep: List[str] = []
            for _cfg_key, _cfg_val in cfg.items():
                if _cfg_key.endswith("_asset_key") or _cfg_key == "asset_key":
                    if isinstance(_cfg_val, str) and _cfg_val:
                        if _cfg_val == asset_name:
                            _self_dep.append(f"{_cfg_key}={_cfg_val!r} (same as asset_name)")
                        elif _cfg_val not in prior_dfs:
                            _dangling.append(f"{_cfg_key}={_cfg_val!r}")
                elif _cfg_key.endswith("_asset_keys") or _cfg_key == "asset_keys":
                    if isinstance(_cfg_val, list):
                        for _v in _cfg_val:
                            if isinstance(_v, str) and _v:
                                if _v == asset_name:
                                    _self_dep.append(f"{_cfg_key} contains {_v!r} (same as asset_name)")
                                elif _v not in prior_dfs:
                                    _dangling.append(f"{_cfg_key}={_v!r}")
            if _self_dep:
                _err = (
                    f"self-dependency: {', '.join(_self_dep)}. "
                    f"Pick a NEW distinct asset_name (e.g. append '_v2' or a step-specific suffix)."
                )
                context.log.warning(f"[step {iteration}] {_err}")
                context.add_output_metadata({
                    "task": dg.MetadataValue.text(_task_for_metadata),
                    "iteration": dg.MetadataValue.int(iteration),
                    "status": dg.MetadataValue.text("failed"),
                    "error": dg.MetadataValue.text(_err[:400]),
                })
                return {
                    "plan": {
                        "iteration": iteration, "done": False, "component_id": cid,
                        "component_type": ctype, "config": json.dumps(cfg), "reason": reason,
                        "asset_name": asset_name, "output_columns": [], "output_preview": "",
                        "status": "failed", "error": _err,
                    },
                    "df": None,
                }
            if _dangling:
                _err = (
                    f"pick references non-existent upstream(s): {', '.join(_dangling)}. "
                    f"Available prior asset_names: {sorted(prior_dfs.keys()) or '(none)'}"
                )
                context.log.warning(f"[step {iteration}] {_err}")
                context.add_output_metadata({
                    "task": dg.MetadataValue.text(_task_for_metadata),
                    "iteration": dg.MetadataValue.int(iteration),
                    "status": dg.MetadataValue.text("failed"),
                    "error": dg.MetadataValue.text(_err[:400]),
                })
                return {
                    "plan": {
                        "iteration": iteration, "done": False, "component_id": cid,
                        "component_type": ctype, "config": json.dumps(cfg), "reason": reason,
                        "asset_name": asset_name, "output_columns": [], "output_preview": "",
                        "status": "failed", "error": _err,
                    },
                    "df": None,
                }

            context.log.info(f"[step {iteration}] running {cid} → asset {asset_name}, config keys={sorted(cfg.keys())}")

            try:
                _mod_name, _cls_name = ctype.rsplit(".", 1)
                _module = importlib.import_module(_mod_name)
                _cls = getattr(_module, _cls_name)
                _inst = _cls(**cfg)
                _defs = _inst.build_defs(context)
                _assets = list(_defs.assets or [])
                if not _assets:
                    raise RuntimeError(f"component {cid} produced no assets")

                # Wire prior-step DataFrames as source assets for any field
                # in the pick's config that looks like an upstream reference.
                # Supports:
                #   • single-upstream (e.g. `upstream_asset_key: "foo"`)
                #   • multi-source (e.g. dataframe_join's `left_asset_key`
                #     + `right_asset_key`)
                #   • N-way (`additional_asset_keys: ["a", "b", ...]`)
                # We match any config key ending in `_asset_key` (singular) or
                # `_asset_keys` / `asset_keys` (list). Each matching VALUE
                # that names a prior step's asset_name gets wired.
                _extra_assets = []
                _wired: set = set()

                def _make_upstream_source(name, df_value):
                    @dg.asset(required_resource_keys={model_connection} if model_connection else None, retry_policy=retry_policy, freshness_policy=_freshness_policy_obj, key=dg.AssetKey.from_user_string(name))
                    def _upstream_source():
                        return df_value
                    return _upstream_source

                def _try_wire(candidate_name):
                    if isinstance(candidate_name, str) and candidate_name in prior_dfs and candidate_name not in _wired:
                        _extra_assets.append(_make_upstream_source(candidate_name, prior_dfs[candidate_name]))
                        _wired.add(candidate_name)

                for _cfg_key, _cfg_val in cfg.items():
                    if _cfg_key.endswith("_asset_key") or _cfg_key == "asset_key":
                        _try_wire(_cfg_val)
                    elif _cfg_key.endswith("_asset_keys") or _cfg_key == "asset_keys":
                        if isinstance(_cfg_val, list):
                            for _v in _cfg_val:
                                _try_wire(_v)

                if _wired:
                    context.log.info(f"[step {iteration}] wired upstream sources: {sorted(_wired)}")

                _mat_result = dg.materialize(_extra_assets + _assets, raise_on_error=False)
                if not _mat_result.success:
                    # Find the specific step failure message
                    _err = ""
                    for _evt in _mat_result.all_events:
                        _et = getattr(_evt, "event_type_value", "") or ""
                        if "FAILURE" in _et:
                            _err = str(getattr(_evt, "message", "") or _evt)[:400]
                            break
                    raise RuntimeError(_err or "materialize returned success=false")

                # Pull the output value for the primary asset.
                _val = None
                for _a in _assets:
                    for _k in _a.keys:
                        _name = _k.to_user_string()
                        try:
                            _val = _mat_result.output_for_node(_name)
                            break
                        except Exception:
                            try:
                                _val = _mat_result.output_for_node(_name.split("/")[-1])
                                break
                            except Exception:
                                continue
                    if _val is not None:
                        break

                # Extract schema + preview from the real DataFrame.
                if hasattr(_val, "columns"):
                    _cols = list(_val.columns)
                    _preview = _val.head(5).to_markdown(index=False) if hasattr(_val, "to_markdown") else str(_val)[:600]
                elif _val is not None:
                    _cols = []
                    _preview = str(_val)[:600]
                else:
                    _cols = []
                    _preview = "(no value)"

                context.add_output_metadata({
                    "task": dg.MetadataValue.text(_task_for_metadata),
                    "iteration": dg.MetadataValue.int(iteration),
                    "done": dg.MetadataValue.bool(False),
                    "component_id": dg.MetadataValue.text(cid),
                    "asset_name": dg.MetadataValue.text(asset_name),
                    "reason": dg.MetadataValue.text(reason),
                    "output_columns": dg.MetadataValue.text(str(_cols)),
                    "output_preview": dg.MetadataValue.md(_preview),
                })
                return {
                    "plan": {
                        "iteration": iteration, "done": False, "component_id": cid,
                        "component_type": ctype, "config": json.dumps(cfg), "reason": reason,
                        "asset_name": asset_name, "output_columns": _cols, "output_preview": _preview,
                        "status": "success", "error": "",
                    },
                    "df": _val,
                }
            except Exception as e:  # noqa: BLE001
                context.log.warning(f"[step {iteration}] execution failed for {cid}: {e}")
                if _self.fail_on_execution_error:
                    raise
                return {
                    "plan": {
                        "iteration": iteration, "done": False, "component_id": cid,
                        "component_type": ctype, "config": json.dumps(cfg), "reason": reason,
                        "asset_name": asset_name, "output_columns": [], "output_preview": "",
                        "status": "failed", "error": str(e)[:400],
                    },
                    "df": None,
                }

        # ── Emit N pre-declared step assets ────────────────────────────
        assets: list = []
        step_keys: List[str] = []

        def _make_step_asset(iteration: int):
            step_name = f"{_self.step_asset_prefix}_{iteration}"
            prior_names = [f"{_self.step_asset_prefix}_{i}" for i in range(1, iteration)]
            _ins = {n: dg.AssetIn(key=dg.AssetKey.from_user_string(n)) for n in prior_names}

            @dg.asset(
                required_resource_keys={model_connection} if model_connection else None,
                key=dg.AssetKey.from_user_string(step_name),
                group_name=_self.group_name,
                kinds=_kinds | {"step"},
                description=f"Iterative catalog agent step {iteration}/{_self.max_iterations}.",
                ins=_ins if _ins else None,
                **std_kwargs,
            )
            def _step_asset(context: dg.AssetExecutionContext, **kwargs):
                prior = [kwargs.get(n) for n in prior_names]
                return _plan_and_execute_step(context, iteration, prior)

            return _step_asset, step_name

        for i in range(1, _self.max_iterations + 1):
            _a, _n = _make_step_asset(i)
            assets.append(_a)
            step_keys.append(_n)

        # ── Synthesizer ────────────────────────────────────────────────
        _syn_default = _self.synthesis_system_message or (
            "You are a research synthesizer. Given the original task and the "
            "iterative agent's trajectory (each step's picked component, "
            "config, output columns, and preview), write the final answer. "
            "Cite each step by its number + component_id."
        )
        _syn_ins = {n: dg.AssetIn(key=dg.AssetKey.from_user_string(n)) for n in step_keys}

        @dg.asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=dg.AssetKey.from_user_string(_self.synthesis_asset_name),
            group_name=_self.group_name,
            kinds=_kinds | {"synthesizer"},
            description="Final answer synthesized from the iterative trajectory.",
            ins=_syn_ins,
            **std_kwargs,
        )
        def _synthesis_asset(context: dg.AssetExecutionContext, **kwargs):
            import os
            import pandas as pd

            _task = _resolve_task(context)
            steps_desc = []
            successful_picks: List[Dict[str, Any]] = []  # for codegen
            n_ok = 0
            for _n in step_keys:
                _o = kwargs.get(_n)
                if not isinstance(_o, dict):
                    continue
                _p = _o.get("plan") or {}
                if not _p.get("component_id"):
                    continue
                if _p.get("status") == "success":
                    n_ok += 1
                    successful_picks.append(_p)
                steps_desc.append(
                    f"### step {_p['iteration']}\n"
                    f"picked: {_p['component_id']}\n"
                    f"asset: {_p.get('asset_name')}\n"
                    f"reason: {_p.get('reason')}\n"
                    f"status: {_p.get('status')}\n"
                    f"columns: {_p.get('output_columns')}\n"
                    f"preview:\n{_p.get('output_preview', '')[:800]}\n"
                )

            if not steps_desc:
                answer = "(no components executed — the agent declared done immediately)"
            else:
                client = _client(context)
                user_msg = (
                    f"Task:\n{_task}\n\nTrajectory ({n_ok} successful step(s)):\n\n"
                    + "\n".join(steps_desc)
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

            # ── Codegen: turn successful picks into permanent defs.yaml ──
            # The picks contain everything needed to reproduce the pipeline
            # as static Dagster assets. Emit one defs.yaml per pick so users
            # can commit them and drop the agent (zero LLM cost from then on).
            def _generate_defs_yaml(pick: Dict[str, Any]) -> str:
                _cfg = json.loads(pick["config"]) if isinstance(pick.get("config"), str) else (pick.get("config") or {})
                _lines = [
                    f"# generated by CatalogAgentComponent — {pick.get('asset_name')}",
                    f"# original reason: {pick.get('reason', '')[:120]}",
                    f"type: {pick['component_type']}",
                    "attributes:",
                ]

                def _emit(key, val, indent=2):
                    _pad = " " * indent
                    if isinstance(val, dict):
                        _lines.append(f"{_pad}{key}:")
                        for k, v in val.items():
                            _emit(k, v, indent + 2)
                    elif isinstance(val, list):
                        _lines.append(f"{_pad}{key}:")
                        for v in val:
                            if isinstance(v, (dict, list)):
                                _lines.append(f"{_pad}  -")
                                for kk, vv in (v.items() if isinstance(v, dict) else enumerate(v)):
                                    _emit(str(kk), vv, indent + 4)
                            else:
                                _lines.append(f"{_pad}  - {json.dumps(v)}")
                    else:
                        # scalar — use JSON serialization for correct quoting
                        _lines.append(f"{_pad}{key}: {json.dumps(val)}")

                for k, v in _cfg.items():
                    _emit(k, v)
                return "\n".join(_lines) + "\n"

            codegen_docs = []
            for _p in successful_picks:
                _asn = _p.get("asset_name") or f"step_{_p['iteration']}"
                _yaml = _generate_defs_yaml(_p)
                codegen_docs.append((_asn, _yaml))

            if _self.codegen_output_dir and codegen_docs:
                _out_root = _self.codegen_output_dir
                os.makedirs(_out_root, exist_ok=True)
                for _asn, _yaml in codegen_docs:
                    _dir = os.path.join(_out_root, _asn)
                    os.makedirs(_dir, exist_ok=True)
                    with open(os.path.join(_dir, "defs.yaml"), "w", encoding="utf-8") as fh:
                        fh.write(_yaml)
                context.log.info(
                    f"[codegen] wrote {len(codegen_docs)} defs.yaml files to {_out_root}"
                )

            df = pd.DataFrame([{"task": _task, "n_success": n_ok, "answer": answer}])

            _md_parts = []
            for _asn, _yaml in codegen_docs:
                _md_parts.append(f"### `{_asn}/defs.yaml`\n\n```yaml\n{_yaml}```\n")
            _codegen_md = (
                "**Graduation path**: commit these to `src/<pkg>/defs/<asset_name>/defs.yaml` "
                "in your Dagster project. Then remove this catalog_agent config — the "
                "pipeline becomes permanent Dagster assets and you pay zero LLM cost.\n\n"
                + "\n".join(_md_parts)
            ) if codegen_docs else "_(no successful picks to codegen)_"

            context.add_output_metadata({
                "task": dg.MetadataValue.text(_task),
                "n_success": dg.MetadataValue.int(n_ok),
                "answer": dg.MetadataValue.md(answer),
                "codegen": dg.MetadataValue.md(_codegen_md),
                "codegen_written_to": dg.MetadataValue.text(_self.codegen_output_dir or "(not set — see codegen preview above)"),
            })
            return df

        assets.append(_synthesis_asset)
        return dg.Definitions(assets=assets)


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
