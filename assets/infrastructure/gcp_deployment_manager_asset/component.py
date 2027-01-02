"""GcpDeploymentManagerAssetComponent.

Deploy a GCP Deployment Manager configuration (.yaml or jinja) as a Dagster asset.
"""

import json
import os
from typing import Optional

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


class GcpDeploymentManagerAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deploy a GCP Deployment Manager configuration (.yaml or jinja) as a Dagster asset."""


    asset_name: str = Field(description="Dagster asset name for this DM deployment")
    project_id: str = Field(description="GCP project ID")
    deployment_name: str = Field(description="Deployment Manager deployment name (idempotent)")
    config_file: str = Field(description="Local path to deployment config (YAML / jinja)")
    properties: Optional[dict] = Field(default=None, description="Inline property overrides")
    preview: bool = Field(default=False, description="Preview only (don't apply)")

    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="infrastructure")
    deps: Optional[list[str]] = Field(default=None)
    owners: Optional[list[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[list[str]] = Field(default=None)
    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: str = Field(default="exponential")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Gcp Deployment Manager Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        retry = None
        if self.retry_policy_max_retries:
            retry = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=dg.Backoff.EXPONENTIAL if self.retry_policy_backoff == "exponential" else dg.Backoff.LINEAR,
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or "Deploy a GCP Deployment Manager configuration (.yaml or jinja) as a Dagster asset.",
            group_name=self.group_name,
            kinds=set(self.kinds or ['gcp', 'deployment-manager']),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry,
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            import yaml, subprocess

            # Use gcloud CLI for simplicity (the python SDK works but adds heavy deps)
            cmd = [
                "gcloud", "deployment-manager", "deployments",
                "describe" if False else "create",
                _self.deployment_name,
                f"--project={_self.project_id}",
                f"--config={_self.config_file}",
            ]
            # describe to detect existence, then create OR update
            check = subprocess.run(["gcloud", "deployment-manager", "deployments", "describe",
                                    _self.deployment_name, f"--project={_self.project_id}"],
                                    capture_output=True, text=True, encoding="utf-8", errors="replace")
            exists = check.returncode == 0
            verb = "update" if exists else "create"
            cmd = ["gcloud", "deployment-manager", "deployments", verb, _self.deployment_name,
                   f"--project={_self.project_id}", f"--config={_self.config_file}"]
            if _self.preview:
                cmd.append("--preview")

            result = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
            if result.returncode != 0:
                raise Exception(f"gcloud deployment-manager {verb} failed: {result.stderr}")
            context.log.info(result.stdout)

            return dg.MaterializeResult(metadata={
                "deployment_name": dg.MetadataValue.text(_self.deployment_name),
                "verb": dg.MetadataValue.text(verb),
                "preview": dg.MetadataValue.bool(_self.preview),
            })

        return dg.Definitions(assets=[_asset])
