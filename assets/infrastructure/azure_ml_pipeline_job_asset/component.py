"""Azure Machine Learning pipeline run as an asset (ADF / Synapse "Machine Learning Execute
Pipeline" activity, AzureMLExecutePipeline).

Submits a run of a **published pipeline** or a **pipeline endpoint** by POSTing to its REST
endpoint with an Entra ID token, then (by default) waits for the run to finish.

- The endpoint URL: `pipeline_rest_endpoint` -- the "REST endpoint" Azure ML studio shows on the
  published pipeline / pipeline endpoint page (the SDK's `PublishedPipeline.endpoint` /
  `PipelineEndpoint.endpoint`). Or give `region` + `published_pipeline_id` (ADF mlPipelineId) or
  `pipeline_endpoint_id` (ADF mlPipelineEndpointId) and the URL is derived from the workspace; the
  derived form follows the published URL pattern but has NOT been checked against a live
  workspace, so prefer the URL from studio.
- The body: `ExperimentName`, `ParameterAssignments` (ADF mlPipelineParameters),
  `DataPathAssignments` (ADF dataPathAssignments), `Description`, `Tags`, `RunSource: API`, plus
  anything in `extra_body` (e.g. a pipeline version for an endpoint).
- The run id comes from the response's `Id`. Waiting polls the run with azure-ai-ml
  (`MLClient.jobs.get(run_id).status`) until Completed, Failed, Canceled or NotResponding.

Published pipelines are an Azure ML SDK v1 feature (v1 is past end of support); this component
exists to run pipelines that ADF already triggers.
"""
import os
import time
from typing import Any, Dict, List, Optional

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    Failure,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field

TERMINAL_STATUSES = {"Completed", "Failed", "Canceled", "NotResponding"}
_API_BASE = "https://{region}.api.azureml.ms/pipelines/v1.0/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.MachineLearningServices/workspaces/{ws}"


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
        found, others = None, []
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
                others.append(str(name))
                if name == chosen:
                    found = attributes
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


class AzureMLPipelineJobAssetComponent(Component, Model, Resolvable):
    """Run an Azure ML published pipeline / pipeline endpoint and wait for it.

    ```yaml
    type: dagster_community_components.AzureMLPipelineJobAssetComponent
    attributes:
      asset_name: ml/score_customers
      subscription_id: 00000000-0000-0000-0000-000000000000
      resource_group: ml-rg
      workspace_name: ml-ws
      pipeline_rest_endpoint: https://eastus.api.azureml.ms/pipelines/v1.0/subscriptions/.../PipelineRuns/PipelineSubmit/abc
      experiment_name: nightly-scoring
      parameters: {run_date: "2026-12-14"}
    ```
    """

    asset_name: str = Field(description="Dagster asset key ('/' for a key path).")
    subscription_id: str = Field(description="Azure subscription of the Azure ML workspace.")
    resource_group: str = Field(description="Resource group of the workspace.")
    workspace_name: str = Field(description="Azure ML workspace name.")
    pipeline_rest_endpoint: Optional[str] = Field(
        default=None,
        description="The published pipeline's / pipeline endpoint's REST endpoint URL, as Azure ML studio shows it. Preferred over the derived URL.",
    )
    region: Optional[str] = Field(default=None, description="Workspace region (e.g. 'eastus'), to derive the URL when pipeline_rest_endpoint is unset.")
    published_pipeline_id: Optional[str] = Field(default=None, description="Published pipeline id (ADF mlPipelineId), with region.")
    pipeline_endpoint_id: Optional[str] = Field(default=None, description="Pipeline endpoint id (ADF mlPipelineEndpointId), with region.")
    pipeline_version: Optional[str] = Field(default=None, description="Pipeline endpoint version (ADF version); sent as the pipelineVersion query parameter on a derived endpoint URL. Unset: the endpoint's default.")
    experiment_name: str = Field(description="Experiment the run is recorded under (ADF experimentName).")
    parameters: Optional[Dict[str, Any]] = Field(default=None, description="Pipeline parameters (ADF mlPipelineParameters), sent as ParameterAssignments.")
    data_path_assignments: Optional[Dict[str, Any]] = Field(default=None, description="ADF dataPathAssignments, sent as DataPathAssignments.")
    run_description: Optional[str] = Field(default=None, description="Run description (Description).")
    run_tags: Optional[Dict[str, str]] = Field(default=None, description="Run tags (Tags).")
    extra_body: Optional[Dict[str, Any]] = Field(default=None, description="Other keys merged into the request body as is.")
    wait_for_completion: bool = Field(default=True, description="Wait for the run to finish; false returns once it is submitted.")
    poll_interval_seconds: float = Field(default=30.0, description="Seconds between status polls.")
    timeout_seconds: float = Field(default=7 * 24 * 3600, description="Give up waiting after this many seconds (ADF's activity default is 7 days).")
    token_scope: str = Field(default="https://management.azure.com/.default", description="Entra ID scope of the token sent to the endpoint.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Entra app login in this project (a service_login_resource component). It fills in whichever of these are left empty: tenant_id_env_var, client_id_env_var, client_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    tenant_id_env_var: Optional[str] = Field(default=None, description="Env var with the tenant ID (service principal). With the two below; else DefaultAzureCredential.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="Env var with the application (client) ID.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var with the client secret.", json_schema_extra={"ui:widget": "env_var"})
    dry_run: bool = Field(default=False, description="Log the request; nothing is sent and no credential is built.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this run follows.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default azure, azureml).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("kinds", "owners", "deps"), strs=("run_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Azure ML Pipeline Run", editable=True)

    def submit_url(self) -> str:
        if self.pipeline_rest_endpoint:
            return self.pipeline_rest_endpoint
        if not self.region or not (self.published_pipeline_id or self.pipeline_endpoint_id):
            raise ValueError(
                "azure_ml_pipeline_job_asset: set pipeline_rest_endpoint, or region with published_pipeline_id or pipeline_endpoint_id."
            )
        base = _API_BASE.format(region=self.region, sub=self.subscription_id, rg=self.resource_group, ws=self.workspace_name)
        if self.published_pipeline_id:
            return f"{base}/PipelineRuns/PipelineSubmit/{self.published_pipeline_id}"
        url = f"{base}/PipelineRuns/PipelineEndpointSubmit/Id/{self.pipeline_endpoint_id}"
        return url + (f"?pipelineVersion={self.pipeline_version}" if self.pipeline_version else "")

    def request_body(self) -> Dict[str, Any]:
        body: Dict[str, Any] = {"ExperimentName": self.experiment_name, "RunSource": "API"}
        body["ParameterAssignments"] = dict(self.parameters or {})
        if self.data_path_assignments:
            body["DataPathAssignments"] = self.data_path_assignments
        if self.run_description:
            body["Description"] = self.run_description
        if self.run_tags:
            body["Tags"] = self.run_tags
        body.update(self.extra_body or {})
        return body

    def credential(self):
        from azure.identity import ClientSecretCredential, DefaultAzureCredential

        values = [os.environ.get(v) if v else None for v in (self.tenant_id_env_var, self.client_id_env_var, self.client_secret_env_var)]
        if all(values):
            return ClientSecretCredential(*values)
        return DefaultAzureCredential()

    def job_status(self, credential, run_id: str) -> Dict[str, Any]:
        """{status, error} of a run, via azure-ai-ml (a v1 pipeline run is a job of the workspace)."""
        from azure.ai.ml import MLClient

        client = MLClient(credential, self.subscription_id, self.resource_group, self.workspace_name)
        job = client.jobs.get(run_id)
        return {"status": str(getattr(job, "status", "")), "studio_url": getattr(job, "studio_url", None)}

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"tenant_id_env_var": "tenant_id_env_var", "client_id_env_var": "client_id_env_var", "client_secret_env_var": "secret_env_var"}, service="Microsoft Entra app")
        self.submit_url()  # validate at load
        cfg = self

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Azure ML pipeline run in {self.workspace_name} ({self.experiment_name})",
            owners=self.owners or [],
            kinds=set(self.kinds or ["azure", "azureml"]),
            deps=[AssetKey.from_user_string(d) for d in (self.deps or [])],
        )
        def azure_ml_pipeline_run(context: AssetExecutionContext) -> MaterializeResult:
            url, body = cfg.submit_url(), cfg.request_body()
            md: Dict[str, Any] = {"workspace": MetadataValue.text(cfg.workspace_name), "experiment": MetadataValue.text(cfg.experiment_name)}
            if cfg.dry_run:
                context.log.info(f"[DRY RUN] would POST {url} with {body}")
                return MaterializeResult(metadata={**md, "dry_run": MetadataValue.bool(True)})
            import requests

            credential = cfg.credential()
            token = credential.get_token(cfg.token_scope).token
            resp = requests.post(url, json=body, headers={"Authorization": f"Bearer {token}"}, timeout=120)
            if resp.status_code >= 300:
                raise Failure(description=f"Azure ML pipeline submit failed ({resp.status_code}): {resp.text[:500]}")
            payload = resp.json() if resp.content else {}
            run_id = payload.get("Id") or payload.get("id") or payload.get("RunId")
            if not run_id:
                raise Failure(description=f"Azure ML pipeline submit returned no run id: {str(payload)[:500]}")
            context.log.info(f"Azure ML pipeline run submitted: {run_id}")
            md["run_id"] = MetadataValue.text(str(run_id))
            if not cfg.wait_for_completion:
                return MaterializeResult(metadata={**md, "status": MetadataValue.text("submitted")})
            waited, last = 0.0, {}
            while True:
                last = cfg.job_status(credential, str(run_id))
                status = last.get("status")
                context.log.info(f"Azure ML run {run_id}: {status}")
                if status in TERMINAL_STATUSES:
                    break
                if waited >= cfg.timeout_seconds:
                    raise Failure(description=f"Azure ML run {run_id} did not finish in {cfg.timeout_seconds:.0f} s (last status {status}).")
                time.sleep(cfg.poll_interval_seconds)
                waited += cfg.poll_interval_seconds
            if last.get("studio_url"):
                md["studio_url"] = MetadataValue.url(last["studio_url"])
            md["status"] = MetadataValue.text(status)
            if status != "Completed":
                raise Failure(description=f"Azure ML run {run_id} ended {status}.", metadata=md)
            return MaterializeResult(metadata=md)

        return Definitions(assets=[azure_ml_pipeline_run])
