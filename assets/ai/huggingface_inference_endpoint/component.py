"""HuggingFace Inference Endpoints — dedicated-endpoint client.

Calls a [dedicated HuggingFace Inference Endpoint](https://huggingface.co/inference-endpoints)
that **you** deployed (paid, scaled, dedicated to one model). Different
from ``huggingface_pipeline`` ``mode: inference_api`` which uses the
shared public Inference API.

Use this when:

  - The customer has provisioned a dedicated endpoint (auto-scale,
    private VPC option, predictable latency) and wants Dagster to call it.
  - The model is too large for the shared Inference API.
  - SLA / availability matters (the dedicated endpoint has uptime
    guarantees the shared API doesn't).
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


class HuggingfaceInferenceEndpointComponent(Component, Model, Resolvable):
    """Call a dedicated HuggingFace Inference Endpoint.

    Example (named endpoint):
        ```yaml
        type: dagster_community_components.HuggingfaceInferenceEndpointComponent
        attributes:
          asset_key: hf/endpoint/sentiment
          endpoint_name: my-sentiment-endpoint  # named endpoint in your HF account
          task: text-classification
          inputs:
            - "I love this product!"
            - "Terrible experience."
          hf_token_env_var: HF_TOKEN
        ```

    Example (endpoint URL):
        ```yaml
        type: dagster_community_components.HuggingfaceInferenceEndpointComponent
        attributes:
          asset_key: hf/endpoint/sentiment
          endpoint_url: https://abc123.us-east-1.aws.endpoints.huggingface.cloud
          task: text-classification
          inputs:
            - "I love this product!"
          hf_token_env_var: HF_TOKEN
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'hf/endpoint/sentiment').")
    task: str = Field(
        description=(
            "Inference task — text-classification, object-detection, "
            "image-classification, summarization, etc."
        ),
    )
    inputs: List[str] = Field(description="List of inputs to send to the endpoint.")
    endpoint_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of a dedicated endpoint in your HF account. Looked up via "
            "huggingface_hub.HfApi().get_inference_endpoint(). Mutually "
            "exclusive with endpoint_url."
        ),
    )
    endpoint_url: Optional[str] = Field(
        default=None,
        description=(
            "Direct endpoint URL (e.g. https://xxxx.aws.endpoints.huggingface.cloud). "
            "Use this if you already know the URL. Mutually exclusive with endpoint_name."
        ),
    )
    namespace: Optional[str] = Field(
        default=None,
        description="HF namespace (username / org) — required if endpoint_name is in another account.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hugging Face login in this project (a service_login_resource component). It fills in whichever of these are left empty: hf_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hf_token_env_var: Optional[str] = Field(default=None, 
        description="Env var with HF token. Required to call the endpoint.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    call_kwargs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra kwargs passed to each inference call (e.g. {'candidate_labels': [...]}).",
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
        return ComponentFormConfig(label='Huggingface Inference Endpoint', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"hf_token_env_var": "secret_env_var"}, required=["hf_token_env_var"], service="Hugging Face")
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("huggingface")

        @asset(
            key=dg.AssetKey(self.asset_key.split("/")),
            description=self.description or f"HF Inference Endpoint: {self.endpoint_name or self.endpoint_url}",
            group_name=self.group_name,
            kinds=kinds,
            owners=self.owners,
            tags=self.asset_tags,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def huggingface_inference_endpoint_asset(context: AssetExecutionContext) -> MaterializeResult:
            import os
            import json

            token = os.environ.get(_self.hf_token_env_var, "")
            if not token:
                raise ValueError(
                    f"HuggingFace token not found in env var {_self.hf_token_env_var!r}. "
                    f"Dedicated endpoints require authentication."
                )

            try:
                from huggingface_hub import InferenceClient, HfApi
            except ImportError:
                raise ImportError(
                    "huggingface_inference_endpoint requires the 'huggingface_hub' "
                    "package. Install with: pip install huggingface-hub"
                )

            if _self.endpoint_url and _self.endpoint_name:
                raise ValueError("Set endpoint_name OR endpoint_url, not both.")
            if not _self.endpoint_url and not _self.endpoint_name:
                raise ValueError("Set endpoint_name OR endpoint_url.")

            if _self.endpoint_url:
                model_url = _self.endpoint_url
                endpoint_status = "(url-provided)"
            else:
                api = HfApi(token=token)
                ep = api.get_inference_endpoint(name=_self.endpoint_name, namespace=_self.namespace)
                model_url = ep.url
                endpoint_status = str(ep.status) if hasattr(ep, "status") else "(unknown)"
                context.log.info(
                    f"Resolved endpoint {_self.endpoint_name!r} → {model_url} (status={endpoint_status})"
                )

            client = InferenceClient(model=model_url, token=token)
            ckw = dict(_self.call_kwargs or {})

            _method_map = {
                "text-classification": client.text_classification,
                "image-classification": client.image_classification,
                "object-detection": client.object_detection,
                "zero-shot-classification": client.zero_shot_classification,
                "summarization": client.summarization,
                "translation": client.translation,
                "feature-extraction": client.feature_extraction,
                "fill-mask": client.fill_mask,
                "automatic-speech-recognition": client.automatic_speech_recognition,
                "audio-classification": client.audio_classification,
            }
            fn = _method_map.get(_self.task)

            results: List[Any] = []
            for i, item in enumerate(_self.inputs):
                try:
                    if fn is not None:
                        out = fn(item, **ckw)
                    else:
                        out = client.post(json={"inputs": item, **ckw})
                    if hasattr(out, "model_dump"):
                        out = out.model_dump()
                    results.append(out)
                    context.log.info(f"[{i+1}/{len(_self.inputs)}] {str(item)[:60]!r} → ok")
                except Exception as e:
                    context.log.warning(f"[{i+1}/{len(_self.inputs)}] {item!r} failed: {e}")
                    results.append({"error": str(e)})

            success_count = sum(1 for r in results if not (isinstance(r, dict) and "error" in r))
            preview = json.dumps(results[: min(5, len(results))], default=str, indent=2)

            return MaterializeResult(
                metadata={
                    "endpoint_name": _self.endpoint_name or "(direct URL)",
                    "endpoint_url": MetadataValue.url(model_url),
                    "endpoint_status": endpoint_status,
                    "task": _self.task,
                    "input_count": len(_self.inputs),
                    "success_count": success_count,
                    "failure_count": len(_self.inputs) - success_count,
                    "preview": MetadataValue.md(f"```json\n{preview}\n```"),
                }
            )

        return Definitions(assets=[huggingface_inference_endpoint_asset])
