"""LlmConfidenceGateComponent.

Attach a confidence/quality threshold to any EXISTING asset (built by any other
component or plain Dagster code elsewhere in the project) and gate it: the
generated check fails when the asset's score falls below `threshold`. This is
this repo's answer to Astronomer's Airflow common-AI-provider package's
`decision_policy` confidence gate -- the one genuine small gap a gap analysis
against that package turned up (every other piece it ships already has an
equivalent or better here: smart_retry, durable_openai_agent, the approval-gate
family, llm_multi_path_router, the batch/NL-to-SQL/document components, etc.).

Same attach-to-an-arbitrary-asset-key shape as `pandas_dataframe_check`/
`freshness_check` (asset_key field, `@asset_check(asset=asset_key, ...)`),
not `rag_grounding_check`'s self-contained-asset shape -- this check never
defines its own asset, it only reads the TARGET asset's own output/metadata.

Four pluggable `scorer.kind` values, in increasing cost:

- `metadata_field` (cheapest): reads an existing numeric value the target
  asset already stamped into its own materialization metadata -- no extra
  LLM call, no need to even load the asset's data via its IO manager.
- `python_callable`: a dotted `module.path:function_name` callable, called as
  `function_name(value) -> float` against the target asset's whole
  materialized output (or `value[text_field]` when that output is a
  DataFrame and `text_field` is set) -- the generic escape hatch for a
  custom scorer, a pluggable Python module in the same spirit as this
  repo's MCP-tool-server components being a pluggable backend.
- `llm_judge`: a fresh judge call (litellm) scoring the target asset's own
  text output on this gate's own minimal single-item rubric -- a thin,
  inlined reimplementation of `assets/ai/llm_judge`'s own prompt/response
  shape (that component scores a whole DataFrame batch into new columns; it
  has no standalone single-item function to import, so the same invocation
  pattern is replicated here directly, per this repo's self-contained-
  component convention), normalized from its 0-10 scale to 0.0-1.0.
- `moderation_scorer`: the same rule-based risk heuristic
  `assets/ai/moderation_scorer` uses (keyword/length heuristics, no LLM
  call), inverted to a 0.0-1.0 *confidence/safety* score (`1.0 -
  risk_score`) so every scorer kind shares the same "higher is better,
  below threshold fails" direction.

An MCP-tool-based scorer (call out to a registered MCP tool server for
scoring) was considered and deliberately left out of this first version --
it would need its own client/session-management code for a benefit narrow
enough that `python_callable` already covers most real cases (a custom
scorer can itself call an MCP tool internally). A natural follow-up if a
concrete need for it shows up.

No synthetic "retry" action: Dagster's own `retry_policy` already retries a
failed STEP, and an `asset_check` has no way to re-invoke its TARGET asset
with different parameters from inside the check itself -- there is nothing
real to build here beyond what `blocking` (stop downstream) and
`severity_on_failure` (ERROR vs WARN, independent of whether it blocks)
already give you. If a below-threshold score should trigger a real re-run,
attach a `retry_policy` to the TARGET asset's own component (most
LLM-producing components in this repo already expose
`retry_policy_max_retries`) -- faking a retry action here would silently do
nothing, so it isn't offered.
"""
import importlib
from typing import Any, Dict, List, Literal, Optional, Union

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


def _require_env(name: str) -> str:
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _extract_text_value(value: Any, text_field: Optional[str]) -> str:
    """Pulls the text a scorer should look at out of the target asset's whole materialized
    output -- a DataFrame column (text_field set), a dict key, or the bare value itself."""
    if hasattr(value, "value") and hasattr(value, "metadata"):
        value = value.value
    if text_field:
        try:
            import pandas as pd

            if isinstance(value, pd.DataFrame):
                if text_field not in value.columns:
                    raise ValueError(f"scorer.text_field={text_field!r} not in target asset's columns: {list(value.columns)}")
                # Score the LATEST row -- the gate checks the asset's most recent materialization,
                # not a full-batch average (that's what llm_judge's own score_column is for upstream).
                return str(value[text_field].iloc[-1])
        except ImportError:
            pass
        if isinstance(value, dict):
            if text_field not in value:
                raise ValueError(f"scorer.text_field={text_field!r} not in target asset's output keys: {list(value.keys())}")
            return str(value[text_field])
        raise ValueError(f"scorer.text_field={text_field!r} set, but the target asset's output is a {type(value).__name__}, not a DataFrame or dict")
    return str(value)


def _score_llm_judge(text: str, scorer_cfg: Dict[str, Any], login: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Thin, single-item reimplementation of assets/ai/llm_judge's own prompt/response shape
    (that component scores a whole DataFrame batch into new columns; there is no standalone
    function to import, so its exact invocation pattern is replicated here, per this repo's
    self-contained-component convention). Score normalized from llm_judge's 0-10 scale to 0.0-1.0."""
    import json

    try:
        import litellm
    except ImportError:
        raise ImportError("scorer.kind='llm_judge' requires litellm: pip install litellm")

    model = scorer_cfg.get("model", "gpt-5.4-mini")
    rubric = scorer_cfg.get("rubric")
    criteria = scorer_cfg.get("criteria") or ["quality", "correctness"]
    api_key_env_var = scorer_cfg.get("api_key_env_var")

    criteria_str = "\n".join(f"- {c}" for c in criteria)
    prompt_parts = [
        "You are an objective evaluator. Score the following response on each criterion and provide an overall score.",
        "",
        f"Criteria to evaluate:\n{criteria_str}",
    ]
    if rubric:
        prompt_parts.extend(["", f"Scoring rubric:\n{rubric}"])
    prompt_parts.extend([
        "",
        f"Response to evaluate:\n{text}",
        "",
        "Respond with a JSON object containing:",
        '  "score": overall numeric score from 0-10 (average across all criteria)',
        '  "reason": one or two sentence explanation of the score',
    ])
    messages = [
        {"role": "system", "content": "You are an expert evaluator. Always respond with valid JSON."},
        {"role": "user", "content": "\n".join(prompt_parts)},
    ]
    kwargs: Dict[str, Any] = {"model": model, "response_format": {"type": "json_object"}}
    if login:  # from a model connection
        kwargs.update(login)
    elif api_key_env_var:
        kwargs["api_key"] = _require_env(api_key_env_var)

    response = litellm.completion(messages=messages, **kwargs)
    content = response.choices[0].message.content or "{}"
    if "<think>" in content.lower():
        # Reasoning models (Qwen3, DeepSeek-R1, ...) inline <think>...</think> before the JSON --
        # strip it the same way llm_judge/split_reasoning does, just without needing the whole helper.
        import re
        content = re.sub(r"<think>.*?</think>", "", content, flags=re.S | re.I).strip()
    parsed = json.loads(content)
    raw_score = float(parsed.get("score", 0.0))
    return {"score": max(0.0, min(1.0, raw_score / 10.0)), "reason": str(parsed.get("reason", ""))}


def _score_moderation(text: str) -> Dict[str, Any]:
    """Thin reimplementation of assets/ai/moderation_scorer's own rule-based risk heuristic
    for a single piece of text, inverted to a 0.0-1.0 confidence/safety score (1.0 - risk_score)
    so every scorer kind in this gate shares the same "higher is better" direction."""
    risk_score = 0.0
    flags: List[str] = []
    lowered = text.lower()
    risk_keywords = ("urgent", "act now", "click here", "free money", "guaranteed", "wire transfer", "lottery", "prize")
    for kw in risk_keywords:
        if kw in lowered:
            risk_score += 0.3
            flags.append(kw)
    if len(text.strip()) < 10:
        risk_score += 0.1
        flags.append("very_short")
    elif len(text) > 5000:
        risk_score += 0.05
        flags.append("very_long")
    risk_score = min(risk_score, 1.0)
    return {"score": 1.0 - risk_score, "reason": f"risk_score={risk_score:.3f}, flags={flags}" if flags else f"risk_score={risk_score:.3f}"}


def _score_python_callable(value: Any, scorer_cfg: Dict[str, Any], text_field: Optional[str]) -> Dict[str, Any]:
    dotted_path = scorer_cfg.get("dotted_path")
    if not dotted_path or ":" not in dotted_path:
        raise ValueError("scorer.kind='python_callable' requires dotted_path='module.path:function_name'")
    module_path, func_name = dotted_path.split(":", 1)
    module = importlib.import_module(module_path)
    func = getattr(module, func_name, None)
    if func is None or not callable(func):
        raise ValueError(f"scorer.dotted_path={dotted_path!r}: {func_name!r} is not a callable attribute of {module_path!r}")
    arg = value
    if hasattr(arg, "value") and hasattr(arg, "metadata"):
        arg = arg.value
    if text_field:
        try:
            import pandas as pd
            if isinstance(arg, pd.DataFrame):
                arg = arg[text_field].iloc[-1] if text_field in arg.columns else arg
        except ImportError:
            pass
        if isinstance(arg, dict) and text_field in arg:
            arg = arg[text_field]
    score = float(func(arg))
    return {"score": max(0.0, min(1.0, score)), "reason": f"python_callable: {dotted_path}"}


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


class LlmConfidenceGateComponent(dg.Component, dg.Model, dg.Resolvable):
    """Attach a confidence/quality threshold to any existing asset and gate it when the
    asset's score falls below the threshold -- see module docstring for the full design
    (the 4 pluggable scorer kinds, and why there is no synthetic retry action)."""

    asset_key: str = Field(description="Asset key this check attaches to (must already be defined elsewhere in the project).")
    check_name: Optional[str] = Field(default=None, description="Name for the generated check. Defaults to '{asset_key sanitized}_confidence_gate'.")
    description: Optional[str] = Field(default=None, description="Check description shown in the Dagster catalog.")
    blocking: bool = Field(default=True, description="If True (default), a below-threshold result blocks downstream assets. Set False for a warn-only gate.")
    severity_on_failure: Literal["error", "warn"] = Field(
        default="error",
        description="AssetCheckSeverity shown in the UI for a below-threshold result -- independent of `blocking` (a 'warn' severity can still block if `blocking=True`, and vice versa).",
    )

    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Only for scorer.kind llm_judge. Its key and address are used instead of its api_key_env_var.")
    scorer: Dict[str, Any] = Field(
        description=(
            "kind: 'metadata_field' | 'python_callable' | 'llm_judge' | 'moderation_scorer'.\n"
            "  metadata_field: {kind, metadata_key} -- reads a numeric value the target asset's "
            "latest materialization already stamped into its own metadata. Cheapest -- no extra "
            "LLM call, no IO-manager load of the asset's data.\n"
            "  python_callable: {kind, dotted_path: 'module.path:function_name'} -- called as "
            "function_name(value) -> float against the target asset's whole materialized output "
            "(or value[text_field] when text_field is set and the output is a DataFrame/dict).\n"
            "  llm_judge: {kind, text_field, model, api_key_env_var, criteria, rubric} -- a fresh "
            "litellm judge call scoring the target asset's own text output (0-10 internally, "
            "normalized to 0.0-1.0).\n"
            "  moderation_scorer: {kind, text_field} -- rule-based risk heuristic (no LLM call), "
            "inverted to a 0.0-1.0 confidence/safety score.\n"
            "text_field (python_callable/llm_judge/moderation_scorer only): column/key name to "
            "read when the target asset's materialized output is a DataFrame or dict; omit when "
            "the output is already the bare text/value to score."
        ),
    )
    threshold: float = Field(default=0.5, ge=0.0, le=1.0, description="Score floor (0.0-1.0). Below this, the check fails.")

    op_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags on the check's underlying op. Note: Dagster's asset_check decorator has no group_name/owners of its own (unlike @asset) -- those live on the TARGET asset's own component.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, tags=('op_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Llm Confidence Gate', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        scorer = dict(self.scorer or {})
        kind = scorer.get("kind")
        if kind not in ("metadata_field", "python_callable", "llm_judge", "moderation_scorer"):
            raise ValueError(
                f"LlmConfidenceGateComponent: scorer.kind must be one of 'metadata_field', "
                f"'python_callable', 'llm_judge', 'moderation_scorer'; got {kind!r}"
            )
        if kind == "metadata_field" and not scorer.get("metadata_key"):
            raise ValueError("LlmConfidenceGateComponent: scorer.kind='metadata_field' requires scorer.metadata_key")
        if kind == "python_callable" and not scorer.get("dotted_path"):
            raise ValueError("LlmConfidenceGateComponent: scorer.kind='python_callable' requires scorer.dotted_path")

        asset_key = dg.AssetKey.from_user_string(self.asset_key)
        threshold = self.threshold
        text_field = scorer.get("text_field")
        metadata_key = scorer.get("metadata_key")
        severity = dg.AssetCheckSeverity.WARN if self.severity_on_failure == "warn" else dg.AssetCheckSeverity.ERROR
        check_name = self.check_name or f"{asset_key.to_python_identifier()}_confidence_gate"
        op_tags = dict(self.op_tags or {}) or None

        check_kwargs: Dict[str, Any] = dict(
            asset=asset_key,
            name=check_name,
            description=self.description or f"Fails when scorer.kind={kind!r}'s score drops below threshold {threshold}.",
            blocking=self.blocking,
            op_tags=op_tags,
        )
        model_connection = self.llm_resource_key
        if model_connection and kind == "llm_judge":
            check_kwargs["required_resource_keys"] = {model_connection}

        if kind == "metadata_field":
            @dg.asset_check(**check_kwargs)
            def _confidence_gate(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
                records = context.instance.fetch_materializations(asset_key, limit=1, ascending=False).records
                if not records:
                    return dg.AssetCheckResult(
                        passed=True,
                        metadata={"note": dg.MetadataValue.text("No materializations found — treating as pass on first run.")},
                    )
                mat = records[0].asset_materialization
                md = (mat.metadata or {}) if mat else {}
                if metadata_key not in md:
                    return dg.AssetCheckResult(
                        passed=False,
                        severity=severity,
                        metadata={"reason": dg.MetadataValue.text(f"target asset's latest materialization has no {metadata_key!r} metadata key")},
                    )
                raw = getattr(md[metadata_key], "value", None)
                score = float(raw) if raw is not None else None
                if score is None:
                    return dg.AssetCheckResult(
                        passed=False,
                        severity=severity,
                        metadata={"reason": dg.MetadataValue.text(f"metadata key {metadata_key!r} value could not be read as a number")},
                    )
                passed = score >= threshold
                return dg.AssetCheckResult(
                    passed=passed,
                    severity=severity,
                    metadata={
                        "score": dg.MetadataValue.float(score),
                        "threshold": dg.MetadataValue.float(threshold),
                        "scorer_kind": dg.MetadataValue.text(kind),
                    },
                )
        else:
            @dg.asset_check(**check_kwargs)
            def _confidence_gate(context: dg.AssetCheckExecutionContext, upstream: Any) -> dg.AssetCheckResult:
                if kind == "llm_judge":
                    text = _extract_text_value(upstream, text_field)
                    result = _score_llm_judge(text, scorer, _model_login(context, model_connection) if model_connection else None)
                elif kind == "moderation_scorer":
                    text = _extract_text_value(upstream, text_field)
                    result = _score_moderation(text)
                else:  # python_callable
                    result = _score_python_callable(upstream, scorer, text_field)
                score = result["score"]
                passed = score >= threshold
                return dg.AssetCheckResult(
                    passed=passed,
                    severity=severity,
                    metadata={
                        "score": dg.MetadataValue.float(score),
                        "threshold": dg.MetadataValue.float(threshold),
                        "scorer_kind": dg.MetadataValue.text(kind),
                        "reason": dg.MetadataValue.text(result.get("reason", "")),
                    },
                )

        return dg.Definitions(asset_checks=[_confidence_gate])
