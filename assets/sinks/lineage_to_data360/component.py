"""Lineage → Precisely Data360 Govern component.

Sink that pushes the upstream ``lineage_graph`` into Precisely Data360
Govern (the data catalog formerly known as Infogix). Mirrors the shape
of every other ``lineage_to_*`` component in this registry; the only
catalog-specific code is ``_transform`` (Dagster lineage → Data360
object + lineage payloads) and ``_push`` (POST to the Data360 catalog
REST endpoint with OAuth2 client-credentials auth).

Auth follows the same DIS-style OAuth2 client-credentials flow as
``precisely_dis_dq_check``. Endpoints follow Data360 Govern's
documented Catalog REST API:

  - POST {catalog_base}/objects           — upsert asset
  - POST {catalog_base}/lineage           — upsert edge

Validation level: **code** — YAML loads, build_defs returns the sink
asset, runtime path requires a Data360 tenant. Promotes to ``live``
once a customer pilot exercises the catalog endpoint.

Docs: https://help.precisely.com/r/Data360-Govern
"""
import json
import os
from typing import Dict, List, Optional

import dagster as dg
from pydantic import Field


DATA360_DEFAULT_TOKEN_URL = "https://api.data.precisely.com/oauth/token"


def _transform(payload):
    """Dagster lineage_graph → list of (object, edges) to upsert in Data360."""
    ss = payload.get("source_system", {})
    deployment = ss.get("deployment", "")
    ui_url = ss.get("dagster_ui_url", "")
    asset_type = ss.get("data360_asset_type", "DagsterAsset")

    parent_map = {}
    for edge in payload["edges"]:
        parent_map.setdefault(edge["downstream"], []).append(edge["upstream"])

    objects = []
    edges = []
    for node in payload["nodes"]:
        key_str = node["asset_key_string"]
        custom_props = {
            "dagster_group": node["group"] or "",
            "dagster_kinds": ",".join(node["kinds"]),
            "dagster_deployment": deployment,
        }
        for k, v in node.get("metadata", {}).items():
            custom_props[k] = str(v)

        objects.append({
            "objectIdentifier": key_str,
            "assetType": asset_type,
            "name": key_str,
            "description": node.get("description", ""),
            "externalUrl": f"{ui_url}/assets/{'/'.join(node['asset_key'])}" if ui_url else "",
            "customProperties": custom_props,
        })

        for upstream in parent_map.get(key_str, []):
            edges.append({
                "sourceIdentifier": upstream,
                "sourceAssetType": asset_type,
                "targetIdentifier": key_str,
                "targetAssetType": asset_type,
                "lineageType": "DATA_FLOW",
            })

    return objects, edges


def _push(log, objects, edges, catalog_base, token_url, client_id_env, client_secret_env, timeout_seconds):
    import requests
    client_id = os.environ.get(client_id_env, "")
    client_secret = os.environ.get(client_secret_env, "")
    if not client_id or not client_secret:
        raise RuntimeError(
            f"Data360 creds missing: set {client_id_env} and {client_secret_env}."
        )
    # OAuth2 client-credentials.
    token_resp = requests.post(
        token_url,
        data={"grant_type": "client_credentials"},
        auth=(client_id, client_secret),
        timeout=timeout_seconds,
    )
    token_resp.raise_for_status()
    token = token_resp.json()["access_token"]
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }

    base = catalog_base.rstrip("/")
    pushed_objects = 0
    pushed_edges = 0
    for obj in objects:
        resp = requests.post(f"{base}/objects", json=obj, headers=headers, timeout=timeout_seconds)
        resp.raise_for_status()
        pushed_objects += 1
    for edge in edges:
        resp = requests.post(f"{base}/lineage", json=edge, headers=headers, timeout=timeout_seconds)
        resp.raise_for_status()
        pushed_edges += 1
    log.info(f"Data360: upserted {pushed_objects} objects + {pushed_edges} lineage edges")
    return pushed_objects, pushed_edges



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


class LineageToData360Component(dg.Component, dg.Model, dg.Resolvable):
    """Lineage → Precisely Data360 Govern — sink asset that depends on lineage_graph.

    Example:
        ```yaml
        type: dagster_community_components.LineageToData360Component
        attributes:
          asset_name: lineage_to_data360
          upstream_asset_key: lineage_graph
          catalog_url: https://api.data.precisely.com/data360/catalog
          client_id_env: PRECISELY_DIS_CLIENT_ID
          client_secret_env: PRECISELY_DIS_CLIENT_SECRET
        ```

    Pair with the registry's ``lineage_graph_extractor`` component as
    the upstream — it produces the canonical lineage payload every
    ``lineage_to_*`` sink consumes.
    """

    asset_name: str = Field(default="lineage_to_data360", description="Output sink asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(
        default="lineage_graph",
        description="Upstream asset emitting the canonical lineage payload (lineage_graph_extractor).",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Precisely Data360 login in this project (a service_login_resource component). It fills in whichever of these are left empty: catalog_url, client_id_env, client_secret_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    catalog_url: str = Field(
        default="https://api.data.precisely.com/data360/catalog",
        description="Data360 Govern Catalog REST base URL.",
    )
    token_url: str = Field(
        default=DATA360_DEFAULT_TOKEN_URL,
        description="OAuth2 token endpoint (override for non-global Data360 tenants).",
    )
    client_id_env: str = Field(
        default="PRECISELY_DIS_CLIENT_ID",
        description="Env var with the Data360 OAuth2 client_id.",
    )
    client_secret_env: str = Field(
        default="PRECISELY_DIS_CLIENT_SECRET",
        description="Env var with the Data360 OAuth2 client_secret.",
    )
    request_timeout_seconds: int = Field(
        default=30,
        ge=1,
        description="Per-request HTTP timeout.",
    )
    only_push_on_change: bool = Field(
        default=True,
        description=(
            "If true, skip the catalog POST when the upstream payload_hash "
            "matches the last successfully pushed hash. Stored as asset "
            "metadata across runs."
        ),
    )

    group_name: str = Field(default="lineage")
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Lineage To Data360', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"catalog_url": "base_url", "client_id_env": "client_id_env_var", "client_secret_env": "secret_env_var"}, service="Precisely Data360")
        _self = self
        upstream_key = dg.AssetKey.from_user_string(self.upstream_asset_key)
        kinds = list(self.kinds) if self.kinds else ["lineage", "data360", "precisely"]
        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        @dg.asset(
            key=dg.AssetKey.from_user_string(_self.asset_name),
            ins={"upstream": dg.AssetIn(key=upstream_key)},
            group_name=_self.group_name,
            description=_self.description or "Push Dagster lineage_graph to Precisely Data360 Govern.",
            owners=_self.owners or [],
            tags=tags,
        )
        def _asset(context: dg.AssetExecutionContext, upstream) -> dg.MaterializeResult:
            payload = upstream if isinstance(upstream, dict) else json.loads(upstream)

            # Hash-based dedup. We store the last pushed hash in materialization
            # metadata; if it matches the upstream's payload_hash, skip.
            payload_hash = payload.get("payload_hash") or ""
            if _self.only_push_on_change and payload_hash:
                # Best-effort fetch of the last materialization's metadata.
                # If the lookup fails, fall through to push.
                try:
                    instance = context.instance
                    last = instance.get_latest_materialization_event(context.asset_key)
                    last_meta = (last.dagster_event.event_specific_data.materialization.metadata
                                 if last and last.dagster_event and last.dagster_event.event_specific_data
                                 else {})
                    last_hash = last_meta.get("payload_hash")
                    if last_hash and getattr(last_hash, "value", None) == payload_hash:
                        return dg.MaterializeResult(
                            metadata={
                                "skipped": dg.MetadataValue.bool(True),
                                "reason": "payload_hash unchanged",
                                "payload_hash": payload_hash,
                            },
                        )
                except Exception:
                    pass  # fall through to push

            objects, edges = _transform(payload)
            pushed_objects, pushed_edges = _push(
                context.log, objects, edges,
                _self.catalog_url, _self.token_url,
                _self.client_id_env, _self.client_secret_env,
                _self.request_timeout_seconds,
            )

            return dg.MaterializeResult(
                metadata={
                    "objects_pushed": dg.MetadataValue.int(pushed_objects),
                    "lineage_edges_pushed": dg.MetadataValue.int(pushed_edges),
                    "data360/catalog_url": dg.MetadataValue.url(_self.catalog_url),
                    "payload_hash": payload_hash,
                },
            )

        return dg.Definitions(assets=[_asset])
