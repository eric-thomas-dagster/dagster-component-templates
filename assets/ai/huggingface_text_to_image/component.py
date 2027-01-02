"""HuggingFace text-to-image generation component.

Generates images from text prompts via ``huggingface_hub.InferenceClient.text_to_image()``.
Supports multi-provider routing (``provider="wavespeed"``, ``"falai"``,
``"replicate"``, etc.) so customers can get to the cheapest / fastest
backend without rewriting Dagster code.

Each prompt becomes one PNG saved to ``output_dir``. The asset emits a
``MaterializeResult`` with the list of file paths in metadata.
"""

import os
import re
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


def _slug(s: str, max_len: int = 40) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_]+", "_", s.lower()).strip("_")
    return cleaned[:max_len] or "image"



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


class HuggingfaceTextToImageComponent(Component, Model, Resolvable):
    # `model` shadows Pydantic / Dagster Resolvable parent attr; alias in YAML.
    model_config = ConfigDict(populate_by_name=True)
    """Generate images from text prompts via HuggingFace InferenceClient.

    Example (FLUX.1-dev via wavespeed provider):
        ```yaml
        type: dagster_community_components.HuggingfaceTextToImageComponent
        attributes:
          asset_key: hf/images/airship
          model: black-forest-labs/FLUX.1-dev
          provider: wavespeed
          prompts:
            - "A steampunk airship in the clouds"
            - "A cyberpunk city at night, neon reflections in rain puddles"
          output_dir: ./generated_images
          hf_token_env_var: HF_TOKEN
        ```

    Example (default provider, single prompt):
        ```yaml
        type: dagster_community_components.HuggingfaceTextToImageComponent
        attributes:
          asset_key: hf/images/sample
          model: stabilityai/stable-diffusion-xl-base-1.0
          prompts:
            - "A serene mountain landscape at sunset, photorealistic"
          output_dir: ./generated_images
          hf_token_env_var: HF_TOKEN
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'hf/images/marketing_hero').")
    model_id: str = Field(
        alias="model",
        description=(
            "Text-to-image HF Hub model id (e.g. 'black-forest-labs/FLUX.1-dev', "
            "'stabilityai/stable-diffusion-xl-base-1.0'). Aliased to `model:` in YAML."
        ),
    )
    prompts: List[str] = Field(description="List of text prompts. One PNG per prompt.")
    provider: Optional[str] = Field(
        default=None,
        description=(
            "Inference provider to route through. Common options: 'wavespeed', "
            "'falai', 'replicate', 'together'. Leave unset for HF default routing."
        ),
    )
    output_dir: str = Field(
        default="./generated_images",
        description="Directory to write generated PNGs (relative to working dir).",
    )
    filename_template: str = Field(
        default="{asset}_{index}_{slug}.png",
        description=(
            "Filename template. Placeholders: {asset} (sanitized asset_key), "
            "{index} (zero-padded), {slug} (slugged prompt)."
        ),
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hugging Face login in this project (a service_login_resource component). It fills in whichever of these are left empty: hf_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hf_token_env_var: str = Field(
        default="HF_TOKEN",
        description="Env var with HF token.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    generation_kwargs: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Extra kwargs for text_to_image() — e.g. {'guidance_scale': 7.5, "
            "'num_inference_steps': 30, 'width': 1024, 'height': 1024}."
        ),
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
        return ComponentFormConfig(label='Huggingface Text To Image', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"hf_token_env_var": "secret_env_var"}, service="Hugging Face")
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("huggingface")

        @asset(
            key=dg.AssetKey(self.asset_key.split("/")),
            description=self.description or f"HF text-to-image via {self.model_id}",
            group_name=self.group_name,
            kinds=kinds,
            owners=self.owners,
            tags=self.asset_tags,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def huggingface_text_to_image_asset(context: AssetExecutionContext) -> MaterializeResult:
            try:
                from huggingface_hub import InferenceClient
            except ImportError:
                raise ImportError(
                    "huggingface_text_to_image requires the 'huggingface_hub' package. "
                    "Install with: pip install huggingface-hub"
                )

            token = os.environ.get(_self.hf_token_env_var, "")
            if not token:
                raise ValueError(
                    f"HuggingFace token not found in env var {_self.hf_token_env_var!r}. "
                    f"Text-to-image requires authentication."
                )

            client_kwargs: Dict[str, Any] = {"api_key": token}
            if _self.provider:
                client_kwargs["provider"] = _self.provider

            client = InferenceClient(**client_kwargs)

            output_dir = os.path.abspath(_self.output_dir)
            os.makedirs(output_dir, exist_ok=True)

            asset_slug = re.sub(r"[^a-zA-Z0-9_]+", "_", _self.asset_key.lower()).strip("_") or "image"
            gkw = dict(_self.generation_kwargs or {})

            saved_paths: List[str] = []
            errors: List[Dict[str, str]] = []

            for i, prompt in enumerate(_self.prompts):
                try:
                    context.log.info(
                        f"[{i+1}/{len(_self.prompts)}] generating: {prompt[:80]!r} "
                        f"via model={_self.model_id} provider={_self.provider or '(default)'}"
                    )
                    image = client.text_to_image(prompt, model=_self.model_id, **gkw)
                    filename = _self.filename_template.format(
                        asset=asset_slug,
                        index=f"{i:03d}",
                        slug=_slug(prompt),
                    )
                    path = os.path.join(output_dir, filename)
                    image.save(path, format="PNG")
                    saved_paths.append(path)
                    context.log.info(f"  → saved {path}")
                except Exception as e:
                    context.log.warning(f"  → failed: {e}")
                    errors.append({"prompt": prompt, "error": str(e)})

            metadata: Dict[str, Any] = {
                "model": _self.model_id,
                "provider": _self.provider or "(default)",
                "output_dir": output_dir,
                "prompt_count": len(_self.prompts),
                "saved_count": len(saved_paths),
                "failed_count": len(errors),
                "saved_paths": MetadataValue.md(
                    "\n".join(f"- `{p}`" for p in saved_paths) or "_(no images saved)_"
                ),
            }
            if errors:
                metadata["errors"] = MetadataValue.md(
                    "\n".join(f"- `{e['prompt'][:60]}` → {e['error']}" for e in errors)
                )

            return MaterializeResult(metadata=metadata)

        return Definitions(assets=[huggingface_text_to_image_asset])
