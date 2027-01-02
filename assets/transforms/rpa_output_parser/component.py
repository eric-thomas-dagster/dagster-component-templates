"""RPAOutputParserComponent.

Normalizes the vendor-specific `output_payload` metadata that the DCC
RPA integration components (uipath_orchestrator_integration,
automation_anywhere_integration, blue_prism_integration,
power_automate_integration) emit on each materialization into a single
flat DataFrame shape:

    vendor  run_id  status  asset_key  materialized_at  output_field  raw_payload

Reads the upstream RPA asset(s) via `context.instance.get_latest_materialization_event`,
extracts the `output_payload` JSON metadata, extracts the vendor-specific
output-carrying field (UiPath OutputArguments, AA bot_input echo, BP
inputs, PA trigger_input echo), and materializes one DataFrame row per
upstream asset.

Solves the RPA cross-vendor mess: downstream `extract` / `classify`
steps in an AgenticPipeline can consume a uniform shape regardless of
which bot vendor produced the raw data.
"""
from typing import Any, List

import dagster as dg
from dagster import AssetExecutionContext
from pydantic import ConfigDict, Field


# The output-payload field name that carries the raw bot output for each vendor.
# The RPA integration components emit output_payload.<field> with the vendor's
# native input/output shape.
_VENDOR_OUTPUT_FIELD = {
    "uipath": "output_arguments",
    "automation_anywhere": "bot_input",
    "blue_prism": "inputs",
    "power_automate": "trigger_input",
}


def _unwrap_metadata_value(md_value: Any) -> Any:
    """Extract the underlying python value from a MetadataValue."""
    if md_value is None:
        return None
    for attr in ("value", "text", "data", "url", "path"):
        if hasattr(md_value, attr):
            v = getattr(md_value, attr)
            if v is not None:
                return v
    return md_value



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


class RPAOutputParserComponent(dg.Component, dg.Model, dg.Resolvable):
    """Normalize RPA output_payload across vendors into a flat DataFrame.

    Materializes one DataFrame row per upstream RPA asset's latest
    materialization. Downstream extract / classify / AgenticPipeline steps
    consume a single shape regardless of the source vendor.
    """

    model_config = ConfigDict(extra="forbid")

    asset_name: str = Field(description="Name of the resulting normalized DataFrame asset.")
    upstream_asset_keys: Union[str, List[str]] = Field(
        description="Slash-separated asset keys of upstream RPA assets (from uipath_orchestrator_integration, automation_anywhere_integration, blue_prism_integration, power_automate_integration).",
    )
    group_name: str = Field(default="rpa_normalized", description="Dagster asset group.")
    kinds: List[str] = Field(default_factory=lambda: ["python", "rpa", "normalized"], description="Asset kinds to attach.")
    description: str = Field(default="", description="Prose description shown in the Dagster UI.")
    fail_on_missing_upstream: bool = Field(
        default=False,
        description="If true, raise when any upstream has no materialization on record; else emit a row with status='MISSING'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds',), csv=(), tags=())

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="multi", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='RPA Output Parser', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        upstream_keys = [dg.AssetKey(k.split("/")) for k in self.upstream_asset_keys]
        _asset_name = self.asset_name
        _kinds = set(self.kinds)
        _group = self.group_name
        _desc = self.description or (
            f"Normalized RPA output DataFrame combining {len(upstream_keys)} upstream RPA asset(s). "
            f"One row per vendor with columns: vendor, run_id, status, asset_key, materialized_at, output_field, raw_payload."
        )
        _fail_on_missing = self.fail_on_missing_upstream

        @dg.asset(
            name=_asset_name,
            kinds=_kinds,
            group_name=_group,
            deps=upstream_keys,
            description=_desc,
            metadata={
                "tier": "silver",
                "domain": "rpa_normalized",
                "vendor_agnostic": True,
            },
        )
        def _rpa_parser(context: AssetExecutionContext) -> "list":
            rows = []
            for asset_key in upstream_keys:
                event = context.instance.get_latest_materialization_event(asset_key)
                if event is None:
                    if _fail_on_missing:
                        raise dg.Failure(description=f"No materialization on record for upstream {asset_key.to_user_string()!r}")
                    rows.append({
                        "vendor": "unknown", "run_id": None, "status": "MISSING",
                        "asset_key": asset_key.to_user_string(), "materialized_at": None,
                        "output_field": None, "raw_payload": None,
                    })
                    continue

                md = event.dagster_event.event_specific_data.materialization.metadata
                payload = _unwrap_metadata_value(md.get("output_payload"))
                if not isinstance(payload, dict):
                    context.log.warning(
                        f"Upstream {asset_key.to_user_string()!r} materialization has no `output_payload` "
                        f"metadata (dict); got {type(payload).__name__}. Skipping normalization."
                    )
                    rows.append({
                        "vendor": "unknown", "run_id": None, "status": "MISSING_PAYLOAD",
                        "asset_key": asset_key.to_user_string(), "materialized_at": event.timestamp,
                        "output_field": None, "raw_payload": payload,
                    })
                    continue

                vendor = str(payload.get("vendor", "unknown"))
                output_field_name = _VENDOR_OUTPUT_FIELD.get(vendor)
                output_field = payload.get(output_field_name) if output_field_name else None
                rows.append({
                    "vendor": vendor,
                    "run_id": payload.get("run_id"),
                    "status": payload.get("status"),
                    "asset_key": asset_key.to_user_string(),
                    "materialized_at": event.timestamp,
                    "output_field": output_field,
                    "raw_payload": payload,
                })

            context.log.info(f"[NORMALIZE] {len(rows)} rows: " + ", ".join(f"{r['vendor']}:{r['status']}" for r in rows))
            context.add_output_metadata({
                "dagster/row_count": len(rows),
                "row_count": len(rows),
                "vendors": dg.MetadataValue.json(sorted({r["vendor"] for r in rows})),
                "status_counts": dg.MetadataValue.json({s: sum(1 for r in rows if r["status"] == s) for s in sorted({r["status"] for r in rows})}),
                "preview": dg.MetadataValue.json(rows[:5]),
            })
            return rows

        return dg.Definitions(assets=[_rpa_parser])
