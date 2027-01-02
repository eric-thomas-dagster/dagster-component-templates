"""HuggingFace pipeline component — single-input, no-DataFrame.

Run any ``transformers.pipeline()`` task on a list of inputs and surface
each result in Dagster's asset catalog. Two execution modes:

  - ``mode: local`` — runs ``transformers.pipeline(task, model)`` in-process.
    Heavy first run (model download); fast after.
  - ``mode: inference_api`` — calls the HuggingFace Inference API via
    ``huggingface_hub.InferenceClient``. Zero local compute; needs a HF
    token. Some models are pay-as-you-go on the HF side.

Designed for the "demo HuggingFace in 5 minutes" path: no upstream
DataFrame asset, no pandas, just a list of strings / URLs / image paths
in the ``inputs:`` field.

For batch inference over a DataFrame column, use the task-specific
components instead (``image_object_detector``, ``text_classifier``,
``sentiment_analyzer``, etc.).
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


class HuggingfacePipelineComponent(Component, Model, Resolvable):
    # `model` is a Pydantic / Dagster Resolvable-reserved name. We expose
    # it in YAML via Field(alias="model") + populate_by_name so users keep
    # writing `model: facebook/detr-resnet-50` and the attribute is
    # `model_id` internally — no parent-attribute shadow warning.
    model_config = ConfigDict(populate_by_name=True)
    """Run a HuggingFace pipeline task on a list of inputs.

    Example (local mode — text classification):
        ```yaml
        type: dagster_community_components.HuggingfacePipelineComponent
        attributes:
          asset_key: hf/sentiment
          task: text-classification
          model: cardiffnlp/twitter-roberta-base-sentiment-latest
          mode: local
          inputs:
            - "I love this product!"
            - "Terrible experience, would not recommend."
            - "It's fine. Nothing special."
        ```

    Example (Inference API mode — object detection):
        ```yaml
        type: dagster_community_components.HuggingfacePipelineComponent
        attributes:
          asset_key: hf/detect_objects
          task: object-detection
          model: facebook/detr-resnet-50
          mode: inference_api
          inputs:
            - https://huggingface.co/datasets/mishig/sample_images/resolve/main/cats.jpg
          hf_token_env_var: HF_TOKEN
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'hf/sentiment' or 'ml/detect_objects').")
    task: str = Field(
        description=(
            "HuggingFace pipeline task name. Any task supported by "
            "transformers.pipeline() — text-classification, object-detection, "
            "image-classification, zero-shot-classification, summarization, "
            "translation, audio-classification, fill-mask, etc."
        ),
    )
    model_id: str = Field(
        alias="model",
        description=(
            "HuggingFace Hub model id (e.g. 'facebook/detr-resnet-50', "
            "'cardiffnlp/twitter-roberta-base-sentiment-latest'). Any public "
            "or gated model on the Hub. Aliased to `model:` in YAML."
        ),
    )
    inputs: List[str] = Field(
        description=(
            "List of inputs to run inference on. Each item is passed to the "
            "pipeline as-is — strings for NLP tasks, URLs or file paths for "
            "image / audio tasks. No DataFrame needed."
        ),
    )
    mode: str = Field(
        default="local",
        description=(
            "'local' to run via transformers.pipeline() in-process, or "
            "'inference_api' to call the HuggingFace Inference API "
            "(huggingface_hub.InferenceClient)."
        ),
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hugging Face login in this project (a service_login_resource component). It fills in whichever of these are left empty: hf_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hf_token_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding the HuggingFace token. Required for "
            "mode=inference_api or for gated models in local mode."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    pipeline_kwargs: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Extra kwargs passed to transformers.pipeline() — e.g. "
            "{'device': 0} for GPU, {'use_fast': True}, etc."
        ),
    )
    call_kwargs: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Extra kwargs passed to each pipeline call — e.g. "
            "{'top_k': 5}, {'candidate_labels': ['positive', 'negative']}."
        ),
    )

    group_name: Optional[str] = Field(default="huggingface", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners — team names ('team:ml') or emails.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Key-value tags applied in the catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'huggingface').")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this asset depends on.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Huggingface Pipeline', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"hf_token_env_var": "secret_env_var"}, service="Hugging Face")
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("huggingface")

        @asset(
            key=dg.AssetKey(self.asset_key.split("/")),
            description=self.description or f"HuggingFace {self.task} via {self.model_id}",
            group_name=self.group_name,
            kinds=kinds,
            owners=self.owners,
            tags=self.asset_tags,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def huggingface_pipeline_asset(context: AssetExecutionContext) -> MaterializeResult:
            import os
            import json

            token = os.environ.get(_self.hf_token_env_var or "", "") or None
            inputs = list(_self.inputs)
            pkw = dict(_self.pipeline_kwargs or {})
            ckw = dict(_self.call_kwargs or {})

            results: List[Any] = []

            if _self.mode == "local":
                try:
                    from transformers import pipeline as hf_pipeline
                except ImportError:
                    raise ImportError(
                        "huggingface_pipeline 'local' mode requires the 'transformers' "
                        "package. Install with: pip install 'transformers[torch]'"
                    )
                if token and "token" not in pkw:
                    pkw["token"] = token
                context.log.info(f"Loading {_self.task} pipeline with model={_self.model_id}")
                pipe = hf_pipeline(task=_self.task, model=_self.model_id, **pkw)
                for i, item in enumerate(inputs):
                    try:
                        out = pipe(item, **ckw)
                        results.append(out)
                        context.log.info(f"[{i+1}/{len(inputs)}] {item[:60]!r} → {str(out)[:120]}")
                    except Exception as e:
                        context.log.warning(f"[{i+1}/{len(inputs)}] {item!r} failed: {e}")
                        results.append({"error": str(e)})

            elif _self.mode == "inference_api":
                try:
                    from huggingface_hub import InferenceClient
                except ImportError:
                    raise ImportError(
                        "huggingface_pipeline 'inference_api' mode requires the "
                        "'huggingface_hub' package. Install with: pip install huggingface-hub"
                    )
                client = InferenceClient(model=_self.model_id, token=token)
                _method_map = {
                    "text-classification": client.text_classification,
                    "token-classification": client.token_classification,
                    "image-classification": client.image_classification,
                    "object-detection": client.object_detection,
                    "image-segmentation": client.image_segmentation,
                    "zero-shot-classification": client.zero_shot_classification,
                    "zero-shot-image-classification": client.zero_shot_image_classification,
                    "summarization": client.summarization,
                    "translation": client.translation,
                    "feature-extraction": client.feature_extraction,
                    "fill-mask": client.fill_mask,
                    "sentence-similarity": client.sentence_similarity,
                    "automatic-speech-recognition": client.automatic_speech_recognition,
                    "audio-classification": client.audio_classification,
                }
                fn = _method_map.get(_self.task)
                if fn is None:
                    context.log.warning(
                        f"Task {_self.task!r} not in the explicit method map — falling "
                        f"back to InferenceClient.post(). Pass call_kwargs as needed."
                    )
                for i, item in enumerate(inputs):
                    try:
                        if fn is not None:
                            out = fn(item, **ckw)
                        else:
                            out = client.post(json={"inputs": item, **ckw})
                        results.append(_normalize_inference_output(out))
                        context.log.info(f"[{i+1}/{len(inputs)}] {item[:60]!r} → ok")
                    except Exception as e:
                        context.log.warning(f"[{i+1}/{len(inputs)}] {item!r} failed: {e}")
                        results.append({"error": str(e)})
            else:
                raise ValueError(f"mode must be 'local' or 'inference_api', got: {_self.mode!r}")

            success_count = sum(1 for r in results if not (isinstance(r, dict) and "error" in r))
            preview = json.dumps(results[: min(5, len(results))], default=str, indent=2)

            return MaterializeResult(
                metadata={
                    "task": _self.task,
                    "model": _self.model_id,
                    "mode": _self.mode,
                    "input_count": len(inputs),
                    "success_count": success_count,
                    "failure_count": len(inputs) - success_count,
                    "preview": MetadataValue.md(f"```json\n{preview}\n```"),
                }
            )

        return Definitions(assets=[huggingface_pipeline_asset])


def _normalize_inference_output(out: Any) -> Any:
    """Convert HF InferenceClient return objects into JSON-friendly shapes."""
    if hasattr(out, "model_dump"):
        try:
            return out.model_dump()
        except Exception:
            pass
    if isinstance(out, list):
        return [_normalize_inference_output(x) for x in out]
    if isinstance(out, dict):
        return {k: _normalize_inference_output(v) for k, v in out.items()}
    return out
