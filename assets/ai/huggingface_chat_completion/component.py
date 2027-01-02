"""HuggingFace router chat-completion component.

Calls the HuggingFace router (``https://router.huggingface.co/v1``) using
the standard OpenAI SDK. The router exposes hundreds of hosted chat
models (Kimi-K2, Llama-3.3, Mistral, Qwen, DeepSeek, etc.) through a
single OpenAI-compatible endpoint — so this component is a drop-in
chat-completion runner that doesn't care about per-vendor SDKs.

Different from ``huggingface_pipeline``:

  - ``huggingface_pipeline`` runs ``transformers.pipeline()`` tasks
    (text-classification, object-detection, summarization, …) either
    locally or via the *task-specific* Inference API endpoints.
  - This component runs **chat completions** against the router. Output
    is an assistant message + token usage. Same shape as OpenAI /
    Anthropic chat-completion components.

For pure-OpenAI customers there are dedicated ``openai_*`` components.
This component is for **HF-routed** chat: any model on the HF Hub that
exposes a chat-completion endpoint.
"""

from typing import Any, Dict, List, Optional

import dagster as dg
from dagster import (
    AssetExecutionContext,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import ConfigDict, Field


HF_ROUTER_BASE_URL = "https://router.huggingface.co/v1"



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


class HuggingfaceChatCompletionComponent(Component, Model, Resolvable):
    # `model` shadows Pydantic / Dagster Resolvable parent attr; alias in YAML.
    model_config = ConfigDict(populate_by_name=True)
    """Call a chat-completion model via the HuggingFace router (OpenAI-compatible).

    Example (simple prompt, Kimi-K2):
        ```yaml
        type: dagster_community_components.HuggingfaceChatCompletionComponent
        attributes:
          asset_key: hf/chat/photosynthesis
          model: moonshotai/Kimi-K2-Instruct-0905
          prompt: "Describe the process of photosynthesis."
          hf_token_env_var: HF_TOKEN
        ```

    Example (full messages array + temperature):
        ```yaml
        type: dagster_community_components.HuggingfaceChatCompletionComponent
        attributes:
          asset_key: hf/chat/scientist
          model: meta-llama/Llama-3.3-70B-Instruct
          messages:
            - role: system
              content: "You are an expert physicist. Be precise."
            - role: user
              content: "Explain Hawking radiation in two sentences."
          temperature: 0.3
          max_tokens: 500
          hf_token_env_var: HF_TOKEN
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'hf/chat/summary').")
    model_id: str = Field(
        alias="model",
        description=(
            "HF Hub model id available on the router (e.g. "
            "'moonshotai/Kimi-K2-Instruct-0905', "
            "'meta-llama/Llama-3.3-70B-Instruct', 'mistralai/Mistral-7B-Instruct-v0.3'). "
            "Aliased to `model:` in YAML."
        ),
    )
    prompt: Optional[str] = Field(
        default=None,
        description=(
            "Simple single-user-message prompt. Mutually exclusive with "
            "`messages`. Use this for the common 'one question, one answer' shape."
        ),
    )
    messages: Optional[List[Dict[str, str]]] = Field(
        default=None,
        description=(
            "OpenAI-shaped chat messages: [{role, content}, ...]. "
            "Mutually exclusive with `prompt`."
        ),
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here. Use a LiteLLM connection that holds your Hugging Face token.")
    hf_token_env_var: str = Field(
        default="HF_TOKEN",
        description="Env var with HuggingFace token (default 'HF_TOKEN').",
        json_schema_extra={"ui:widget": "env_var"},
    )
    temperature: Optional[float] = Field(default=None, description="Sampling temperature (0.0–2.0).")
    max_tokens: Optional[int] = Field(default=None, description="Max output tokens.")
    top_p: Optional[float] = Field(default=None, description="Nucleus sampling top_p.")
    base_url: str = Field(
        default=HF_ROUTER_BASE_URL,
        description="OpenAI-compatible base URL. Default is the HF router.",
    )
    extra_kwargs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Additional kwargs forwarded to chat.completions.create() (e.g. stop, response_format).",
    )

    group_name: Optional[str] = Field(default="huggingface", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Key-value catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'huggingface').")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this asset depends on.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Huggingface Chat Completion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.resource_key
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("huggingface")

        @asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=dg.AssetKey(self.asset_key.split("/")),
            description=self.description or f"HF chat-completion via {self.model_id}",
            group_name=self.group_name,
            kinds=kinds,
            owners=self.owners,
            tags=self.asset_tags,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def huggingface_chat_completion_asset(context: AssetExecutionContext) -> MaterializeResult:
            import os
            try:
                from openai import OpenAI
            except ImportError:
                raise ImportError(
                    "huggingface_chat_completion requires the 'openai' package. "
                    "Install with: pip install openai"
                )

            login = _model_login(context, model_connection, _self.hf_token_env_var, sdk=True)
            token = login.get("api_key")
            if not token:
                raise ValueError(
                    f"HuggingFace token not found in env var {_self.hf_token_env_var!r}. "
                    f"The router requires authentication."
                )

            if _self.prompt is not None and _self.messages is not None:
                raise ValueError("Set either `prompt` or `messages`, not both.")
            if _self.prompt is None and _self.messages is None:
                raise ValueError("Set one of `prompt` or `messages`.")

            if _self.prompt is not None:
                messages = [{"role": "user", "content": _self.prompt}]
            else:
                assert _self.messages is not None  # narrowed by the validation above
                messages = list(_self.messages)

            client = OpenAI(base_url=login.get("base_url") or _self.base_url, api_key=token)

            kwargs: Dict[str, Any] = {"model": _self.model_id, "messages": messages}
            if _self.temperature is not None:
                kwargs["temperature"] = _self.temperature
            if _self.max_tokens is not None:
                kwargs["max_tokens"] = _self.max_tokens
            if _self.top_p is not None:
                kwargs["top_p"] = _self.top_p
            if _self.extra_kwargs:
                kwargs.update(_self.extra_kwargs)

            context.log.info(
                f"HF chat: model={_self.model_id} messages={len(messages)} "
                f"temperature={_self.temperature} max_tokens={_self.max_tokens}"
            )

            completion = client.chat.completions.create(**kwargs)
            choice = completion.choices[0]
            content = choice.message.content or ""
            usage = getattr(completion, "usage", None)

            context.log.info(f"HF chat response: {content[:200]}{'...' if len(content) > 200 else ''}")

            metadata: Dict[str, Any] = {
                "model": _self.model_id,
                "base_url": _self.base_url,
                "finish_reason": choice.finish_reason or "(none)",
                "response": MetadataValue.md(content),
                "response_length_chars": len(content),
                "message_count": len(messages),
            }
            if usage is not None:
                metadata.update({
                    "prompt_tokens": getattr(usage, "prompt_tokens", None),
                    "completion_tokens": getattr(usage, "completion_tokens", None),
                    "total_tokens": getattr(usage, "total_tokens", None),
                })

            return MaterializeResult(metadata=metadata)

        return Definitions(assets=[huggingface_chat_completion_asset])
