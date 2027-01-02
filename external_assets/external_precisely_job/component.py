"""External Precisely Connect ETL job — declare-only AssetSpec.

Surfaces a Precisely Connect ETL job-run as an external asset in the
Dagster catalog. Precisely runs the job; Dagster observes / materializes
via the paired ``precisely_job_sensor``.

Pattern:

  1. Declare the external asset with this component:
        external_precisely_job_asset.asset_key = "precisely/etl/load_customers"
  2. Pair with ``precisely_job_sensor`` (sets the same ``asset_key`` field).
     When the sensor sees a terminal SUCCESS on the configured job-run-id,
     it emits ``AssetMaterialization(asset_key=...)`` — which lights up this
     external asset in the Dagster catalog.

No execution function — Dagster never "runs" a Precisely job because
Precisely does not publish a submit endpoint. The asset's purpose is
*catalog presence*: it shows up in the asset graph, downstream assets
can ``deps: [precisely/etl/load_customers]``, and the materialization
history reflects sensor-detected Precisely runs.
"""
from typing import Dict, List, Optional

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


class ExternalPreciselyJobAsset(dg.Component, dg.Model, dg.Resolvable):
    """Declare a Precisely Connect ETL job as an external Dagster asset.

    Example:
        ```yaml
        type: dagster_community_components.ExternalPreciselyJobAsset
        attributes:
          asset_key: precisely/etl/load_customers
          job_id: "abc-123-xyz"
          host: https://precisely.mycompany.com
          group_name: precisely
        ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'precisely/etl/load_customers').")
    job_id: Optional[str] = Field(
        default=None,
        description="Precisely Connect ETL job ID (the stable id, not run-id).",
    )
    job_run_id: Optional[str] = Field(
        default=None,
        description="Specific job-run id this asset represents (optional metadata).",
    )
    host: Optional[str] = Field(
        default=None,
        description="Precisely Connect ETL host URL — surfaced as a clickable link in the catalog.",
    )
    group_name: Optional[str] = Field(default="precisely", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'precisely').")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='External Precisely Job Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("precisely")
        kinds.add("etl")

        metadata: Dict[str, object] = {
            "dagster.observability_type": "external",
        }
        if self.job_id:
            metadata["precisely_job_id"] = self.job_id
        if self.job_run_id:
            metadata["precisely_job_run_id"] = self.job_run_id
        if self.host:
            metadata["precisely_host"] = dg.MetadataValue.url(self.host)

        spec = dg.AssetSpec(
            key=dg.AssetKey.from_user_string(self.asset_key),
            group_name=self.group_name,
            description=self.description or (
                f"Precisely Connect ETL run "
                f"{self.job_id or self.job_run_id or '(unspecified id)'} — "
                f"declared external; updated via precisely_job_sensor."
            ),
            kinds=kinds,
            owners=self.owners,
            tags=self.tags,
            metadata=metadata,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        return dg.Definitions(assets=[spec])
