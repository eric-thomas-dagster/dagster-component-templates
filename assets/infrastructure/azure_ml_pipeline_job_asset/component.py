"""Azure Machine Learning pipeline run as an asset.

Submits a run of a **published pipeline** or a **pipeline endpoint** by POSTing to its REST
endpoint with an Entra ID token, then (by default) waits for the run to finish.

- The endpoint URL: `pipeline_rest_endpoint` -- the "REST endpoint" Azure ML studio shows on the
  published pipeline / pipeline endpoint page (the SDK's `PublishedPipeline.endpoint` /
  `PipelineEndpoint.endpoint`). Or give `region` + `published_pipeline_id` or
  `pipeline_endpoint_id` and the URL is derived from the workspace; the
  derived form follows the published URL pattern but has NOT been checked against a live
  workspace, so prefer the URL from studio.
- The body: `ExperimentName`, `ParameterAssignments`,
  `DataPathAssignments`, `Description`, `Tags`, `RunSource: API`, plus
  anything in `extra_body` (e.g. a pipeline version for an endpoint).
- The run id comes from the response's `Id`. Waiting polls the run with azure-ai-ml
  (`MLClient.jobs.get(run_id).status`) until Completed, Failed, Canceled or NotResponding.

Published pipelines are an Azure ML SDK v1 feature (v1 is past end of support); this component
keeps the ones you already have running.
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


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions-def builder


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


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
    published_pipeline_id: Optional[str] = Field(default=None, description="Published pipeline id, with region.")
    pipeline_endpoint_id: Optional[str] = Field(default=None, description="Pipeline endpoint id, with region.")
    pipeline_version: Optional[str] = Field(default=None, description="Pipeline endpoint version; sent as the pipelineVersion query parameter on a derived endpoint URL. Unset: the endpoint's default.")
    experiment_name: str = Field(description="Experiment the run is recorded under.")
    parameters: Optional[Dict[str, Any]] = Field(default=None, description="Pipeline parameters, sent as ParameterAssignments.")
    data_path_assignments: Optional[Dict[str, Any]] = Field(default=None, description="Data path values for the pipeline's datapath parameters, sent as DataPathAssignments.")
    run_description: Optional[str] = Field(default=None, description="Run description (Description).")
    run_tags: Optional[Dict[str, str]] = Field(default=None, description="Run tags (Tags).")
    extra_body: Optional[Dict[str, Any]] = Field(default=None, description="Other keys merged into the request body as is.")
    wait_for_completion: bool = Field(default=True, description="Wait for the run to finish; false returns once it is submitted.")
    poll_interval_seconds: float = Field(default=30.0, description="Seconds between status polls.")
    timeout_seconds: float = Field(default=7 * 24 * 3600, description="Give up waiting after this many seconds.")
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
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in parameters, data_path_assignments, run_description, run_tags and extra_body.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this run follows.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default azure, azureml).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, csv=('partition_values',), lists=("kinds", "owners", "deps"), strs=("run_tags",))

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
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Azure ML pipeline run in {self.workspace_name} ({self.experiment_name})",
            owners=self.owners or [],
            kinds=set(self.kinds or ["azure", "azureml"]),
            deps=[AssetKey.from_user_string(d) for d in (self.deps or [])],
        )
        def azure_ml_pipeline_run(context: AssetExecutionContext) -> MaterializeResult:
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = cfg.model_copy(update=_substitute_partition(
                {f: getattr(cfg, f) for f in ('parameters', 'data_path_assignments', 'run_description', 'run_tags', 'extra_body')}, _partition_vars(context)))
            url, body = run_config.submit_url(), run_config.request_body()
            md: Dict[str, Any] = {"workspace": MetadataValue.text(run_config.workspace_name), "experiment": MetadataValue.text(run_config.experiment_name)}
            if run_config.dry_run:
                context.log.info(f"[DRY RUN] would POST {url} with {body}")
                return MaterializeResult(metadata={**md, "dry_run": MetadataValue.bool(True)})
            import requests

            credential = run_config.credential()
            token = credential.get_token(run_config.token_scope).token
            resp = requests.post(url, json=body, headers={"Authorization": f"Bearer {token}"}, timeout=120)
            if resp.status_code >= 300:
                raise Failure(description=f"Azure ML pipeline submit failed ({resp.status_code}): {resp.text[:500]}")
            payload = resp.json() if resp.content else {}
            run_id = payload.get("Id") or payload.get("id") or payload.get("RunId")
            if not run_id:
                raise Failure(description=f"Azure ML pipeline submit returned no run id: {str(payload)[:500]}")
            context.log.info(f"Azure ML pipeline run submitted: {run_id}")
            md["run_id"] = MetadataValue.text(str(run_id))
            if not run_config.wait_for_completion:
                return MaterializeResult(metadata={**md, "status": MetadataValue.text("submitted")})
            waited, last = 0.0, {}
            while True:
                last = run_config.job_status(credential, str(run_id))
                status = last.get("status")
                context.log.info(f"Azure ML run {run_id}: {status}")
                if status in TERMINAL_STATUSES:
                    break
                if waited >= run_config.timeout_seconds:
                    raise Failure(description=f"Azure ML run {run_id} did not finish in {run_config.timeout_seconds:.0f} s (last status {status}).")
                time.sleep(run_config.poll_interval_seconds)
                waited += run_config.poll_interval_seconds
            if last.get("studio_url"):
                md["studio_url"] = MetadataValue.url(last["studio_url"])
            md["status"] = MetadataValue.text(status)
            if status != "Completed":
                raise Failure(description=f"Azure ML run {run_id} ended {status}.", metadata=md)
            return MaterializeResult(metadata=md)

        return Definitions(assets=[azure_ml_pipeline_run])
