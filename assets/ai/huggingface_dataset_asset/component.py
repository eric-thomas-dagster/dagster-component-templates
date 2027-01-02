"""HuggingFace Hub dataset — observable source asset.

Surfaces a [HuggingFace Hub dataset](https://huggingface.co/datasets) as a
Dagster ``observable_source_asset``. On each observation, it polls the Hub
API via ``huggingface_hub.HfApi().dataset_info()`` and emits an
``ObserveResult`` with the dataset's current downloads, likes, last-modified
timestamp, configs, and file count.

The dataset itself lives on the HF Hub — Dagster surfaces its **metadata
in the catalog**, not its contents. Pair with ``huggingface_pipeline``
(``call_kwargs: {dataset_url: ...}``) or your own loader to actually
consume the data downstream.
"""

from typing import Any, Dict, List, Optional

import dagster as dg
from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    ObserveResult,
    Resolvable,
    observable_source_asset,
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


class HuggingfaceDatasetAssetComponent(Component, Model, Resolvable):
    """Observe a HuggingFace Hub dataset's metadata as a Dagster source asset.

    Example:
        ```yaml
        type: dagster_community_components.HuggingfaceDatasetAssetComponent
        attributes:
          asset_key: hf/datasets/imdb
          dataset_id: imdb
          hf_token_env_var: HF_TOKEN   # optional, for gated/private datasets
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'hf/datasets/imdb').")
    dataset_id: str = Field(
        description=(
            "HuggingFace Hub dataset id (e.g. 'imdb', 'glue', or "
            "'mozilla-foundation/common_voice_16_0' for namespaced datasets)."
        ),
    )
    revision: Optional[str] = Field(
        default=None,
        description="Optional revision (branch / tag / commit hash) to inspect.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hugging Face login in this project (a service_login_resource component). It fills in whichever of these are left empty: hf_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hf_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with HF token (required for gated / private datasets).",
        json_schema_extra={"ui:widget": "env_var"},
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
        return ComponentFormConfig(label='Huggingface Dataset Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"hf_token_env_var": "secret_env_var"}, service="Hugging Face")
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("huggingface")

        @observable_source_asset(
            key=dg.AssetKey(self.asset_key.split("/")),
            description=self.description or f"HuggingFace Hub dataset: {self.dataset_id}",
            group_name=self.group_name,
            kinds=kinds,
            owners=self.owners,
            tags=self.asset_tags,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def huggingface_dataset_asset(context) -> ObserveResult:
            import os
            try:
                from huggingface_hub import HfApi
            except ImportError:
                raise ImportError(
                    "huggingface_dataset_asset requires the 'huggingface_hub' "
                    "package. Install with: pip install huggingface-hub"
                )

            token = os.environ.get(_self.hf_token_env_var or "", "") or None
            api = HfApi(token=token)

            try:
                info = api.dataset_info(_self.dataset_id, revision=_self.revision)
            except Exception as e:
                context.log.error(f"HfApi.dataset_info({_self.dataset_id!r}) failed: {e}")
                return ObserveResult(
                    metadata={
                        "dataset_id": _self.dataset_id,
                        "error": str(e),
                        "hub_url": f"https://huggingface.co/datasets/{_self.dataset_id}",
                    }
                )

            file_count = len(info.siblings or [])
            configs: List[str] = []
            cards: Dict[str, Any] = {}
            card_data = getattr(info, "card_data", None)
            if card_data is not None:
                if hasattr(card_data, "to_dict"):
                    try:
                        cards = card_data.to_dict()
                    except Exception:
                        cards = {}
                elif isinstance(card_data, dict):
                    cards = card_data
            try:
                cfg = cards.get("configs", [])
                if isinstance(cfg, list):
                    for c in cfg:
                        if isinstance(c, dict) and "config_name" in c:
                            configs.append(c["config_name"])
                        elif isinstance(c, str):
                            configs.append(c)
            except Exception:
                pass

            context.log.info(
                f"hf:dataset/{_self.dataset_id} — "
                f"downloads={info.downloads} likes={info.likes} files={file_count}"
            )

            return ObserveResult(
                metadata={
                    "dataset_id": _self.dataset_id,
                    "downloads": int(info.downloads or 0),
                    "likes": int(info.likes or 0),
                    "last_modified": str(info.last_modified) if info.last_modified else None,
                    "private": bool(getattr(info, "private", False)),
                    "gated": getattr(info, "gated", False) if hasattr(info, "gated") else None,
                    "file_count": file_count,
                    "configs": ", ".join(configs) if configs else "(default)",
                    "task_categories": ", ".join(cards.get("task_categories", []) or []),
                    "license": cards.get("license") or "(unspecified)",
                    "hub_url": MetadataValue.url(f"https://huggingface.co/datasets/{_self.dataset_id}"),
                }
            )

        return Definitions(assets=[huggingface_dataset_asset])
