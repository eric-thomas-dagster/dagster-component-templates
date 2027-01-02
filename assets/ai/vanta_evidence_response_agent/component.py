"""Vanta Evidence Response Agent Component.

Reads a DataFrame of Vanta controls (typically from `vanta_controls_ingestion`)
and uses an LLM to draft evidence responses / control narratives per row.

Compliance auditors routinely ask "explain how you meet control X". This
component drafts that narrative programmatically from the control description
(and optional internal-context column, e.g. runbook excerpts, tool inventories).
The output is a first draft — a human reviewer should still sign it off.

Row-wise pattern mirrors `langchain_chain_asset`, but with a fixed prompt
scaffold tuned for compliance framing.
"""

from typing import Any, Dict, List, Optional, Union

import dagster as dg
import pandas as pd
from dagster import AssetExecutionContext, AssetIn, AssetKey
from pydantic import Field


DEFAULT_SYSTEM_PROMPT = (
    "You are a compliance analyst drafting evidence responses for a SOC 2 / "
    "ISO 27001 audit. Given a control id and description, write a concise, "
    "auditor-ready narrative (3-6 sentences) explaining how the organization "
    "satisfies the control. Use plain, professional English. Avoid marketing "
    "language. If internal context is provided, ground the narrative in it "
    "and do NOT invent specifics that aren't in the context."
)



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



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


class VantaEvidenceResponseAgentComponent(dg.Component, dg.Model, dg.Resolvable):
    """Draft evidence responses for Vanta controls with an LLM.

    Reads an upstream DataFrame of Vanta controls, produces a draft response
    per row, and writes it into `response_column`.

    Example:

        ```yaml
        type: dagster_community_components.VantaEvidenceResponseAgentComponent
        attributes:
          asset_name: vanta_control_narratives
          upstream_asset_key: vanta_soc2_controls
          llm_provider: openai
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
          control_id_column: control_id
          control_description_column: description
          response_column: draft_response
        ```
    """

    asset_name: str = Field(description="Dagster asset name")

    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream asset key providing a DataFrame of Vanta controls",
    )

    # --- LLM configuration --------------------------------------------------

    llm_provider: str = Field(
        default="openai",
        description="LLM provider: 'openai' or 'anthropic'",
    )

    model: str = Field(
        default="gpt-5.4-mini",
        description="Model name (provider-specific), e.g. 'gpt-5.4-mini', 'claude-haiku-4-5-20251001'",
    )

    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: str = Field(
        default="OPENAI_API_KEY",
        description="Env var containing the LLM provider API key",
        json_schema_extra={"ui:widget": "env_var"},
    )

    temperature: float = Field(default=0.2, description="Sampling temperature (low = more deterministic). With Anthropic, ignored on current Claude models (Fable, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) and by Anthropic SDK 2.x, which reject sampling parameters.")

    max_tokens: int = Field(default=800, description="Max tokens per response")

    system_prompt: str = Field(
        default=DEFAULT_SYSTEM_PROMPT,
        description="System prompt setting the compliance-analyst persona.",
    )

    # --- DataFrame column mapping ------------------------------------------

    control_id_column: Union[str, int] = Field(
        default="control_id",
        description="Column holding the control identifier",
    )

    control_description_column: Union[str, int] = Field(
        default="description",
        description="Column holding the control description text",
    )

    context_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Optional column holding internal context (runbooks, tool inventories) to ground the narrative.",
    )

    response_column: Union[str, int] = Field(
        default="draft_response",
        description="Column name to write the draft response into",
    )

    # --- Processing knobs ---------------------------------------------------

    max_rows: Optional[int] = Field(
        default=None,
        description="Cap the number of rows processed (useful for testing / cost control)",
    )

    batch_log_every: int = Field(
        default=10,
        description="Log progress every N rows",
    )

    # --- Standard asset metadata --------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")

    group_name: Optional[str] = Field(default="vanta", description="Asset group")

    owners: Optional[List[str]] = Field(default=None, description="Asset owners")

    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags")

    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Default: ['ai', 'vanta']",
    )

    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream keys")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Vanta Evidence Response Agent', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        model_connection = self.resource_key
        _self = self
        _kinds = list(self.kinds or []) or ["ai", "vanta"]
        _all_tags = dict(self.asset_tags or {})
        for k in _kinds:
            _all_tags[f"dagster/kind/{k}"] = ""

        @dg.asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=dg.AssetKey.from_user_string(_self.asset_name),
            description=_self.description or f"LLM-drafted Vanta control narratives ({_self.llm_provider}/{_self.model})",
            group_name=_self.group_name,
            owners=_self.owners or [],
            tags=_all_tags,
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(_self.upstream_asset_key))},
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def vanta_evidence_response_agent_asset(
            context: AssetExecutionContext, upstream: pd.DataFrame
        ) -> pd.DataFrame:
            import os

            df = upstream.copy()
            if _self.max_rows:
                df = df.head(_self.max_rows)

            login = _model_login(context, model_connection, _self.api_key_env_var, sdk=True)
            api_key = login.get("api_key")
            if not api_key:
                raise ValueError(
                    f"Env var {_self.api_key_env_var!r} is not set. "
                    f"Export it before running this asset."
                )

            provider = _self.llm_provider.lower()
            if provider == "openai":
                from openai import OpenAI
                client = OpenAI(**login)

                def _call(system: str, user: str) -> str:
                    resp = _openai_create(
                        client.chat.completions.create,
                        model=_self.model,
                        temperature=_self.temperature,
                        max_tokens=_self.max_tokens,
                        messages=[
                            {"role": "system", "content": system},
                            {"role": "user", "content": user},
                        ],
                    )
                    return resp.choices[0].message.content or ""

            elif provider == "anthropic":
                import anthropic
                client = anthropic.Anthropic(**login)

                def _call(system: str, user: str) -> str:
                    resp = client.messages.create(**_drop_unsupported_sampling(client.messages.create, dict(
                        model=_self.model,
                        max_tokens=_self.max_tokens,
                        temperature=_self.temperature,
                        system=system,
                        messages=[{"role": "user", "content": user}],
                    )))
                    return resp.content[0].text if resp.content else ""

            else:
                raise ValueError(
                    f"Unsupported llm_provider: {provider!r}. Use 'openai' or 'anthropic'."
                )

            # Validate columns
            for col in (_self.control_id_column, _self.control_description_column):
                if col not in df.columns:
                    raise ValueError(
                        f"Column {col!r} not found in upstream DataFrame. "
                        f"Available: {list(df.columns)}"
                    )
            if _self.context_column and _self.context_column not in df.columns:
                context.log.warning(
                    f"context_column={_self.context_column!r} not in upstream columns; ignoring."
                )

            context.log.info(
                f"Drafting evidence responses over {len(df)} controls "
                f"({provider}/{_self.model})"
            )

            responses: List[Optional[str]] = []
            for i, row in enumerate(df.itertuples(index=False)):
                row_dict = row._asdict()
                cid = row_dict.get(_self.control_id_column, "")
                cdesc = row_dict.get(_self.control_description_column, "")
                cctx = (
                    row_dict.get(_self.context_column, "")
                    if _self.context_column and _self.context_column in df.columns
                    else ""
                )

                user_prompt_parts = [
                    f"Control ID: {cid}",
                    f"Control description:\n{cdesc}",
                ]
                if cctx:
                    user_prompt_parts.append(f"Internal context:\n{cctx}")
                user_prompt_parts.append(
                    "Draft the evidence response (3-6 sentences)."
                )
                user_prompt = "\n\n".join(user_prompt_parts)

                try:
                    response = _call(_self.system_prompt, user_prompt)
                except Exception as e:
                    context.log.warning(f"Row {i} (control {cid!r}) failed: {e}")
                    response = None
                responses.append(response)

                if (i + 1) % _self.batch_log_every == 0:
                    context.log.info(f"Processed {i + 1}/{len(df)} controls")

            df[_self.response_column] = responses
            context.log.info(f"Drafted {sum(1 for r in responses if r)} / {len(df)} responses")

            return df

        return dg.Definitions(assets=[vanta_evidence_response_agent_asset])
