"""EnrichedPowerBIWorkspaceComponent -- dagster_powerbi.PowerBIWorkspaceComponent
(0.29.31, verified against the actual installed package source) plus a real
refresh-history observation sensor.

## Why

This repo's house rule: every external-system component must observe as well
as execute. The native `dagster_powerbi.PowerBIWorkspaceComponent` can only
TRIGGER a semantic-model refresh (`enable_semantic_model_refresh`, which calls
`PowerBIWorkspace.trigger_and_poll_refresh`) -- confirmed by reading its own
source that it has no sensor, no field related to one, and nothing that reads
`GET .../datasets/{id}/refreshes`. A semantic model refreshed by Power BI's
own schedule, or by a human in the Power BI portal, is invisible to Dagster.

## What this does

Wraps the native component unchanged (constructs it internally from
pass-through config, calls its own `build_defs`, re-exposes every asset /
resource / schedule / check / job it produces) and layers one ADDITIONAL
opt-in sensor (`polling_sensor: true`) that polls the real Power BI REST API
refresh-history endpoint for every semantic model `enable_semantic_model_refresh`
made refreshable, and emits `AssetObservation` for newly-Completed refreshes.

## A real, honest limitation -- read before relying on this for dedup

Verified live against Microsoft's own Power BI REST API docs
(learn.microsoft.com/rest/api/power-bi/datasets/get-refresh-history-in-group,
.../refresh-dataset-in-group): each refresh-history entry carries a
`refreshType` (`Scheduled` / `OnDemand` / `ViaApi` / `ViaXmlaEndpoint` /
`ViaEnhancedApi` / `OnDemandTraining`). It is tempting to filter out
`refreshType == "ViaApi"` on the theory that that's "the one Dagster itself
triggered" -- **the docs do not support that filter.** `ViaApi` means "any
API call triggered this," not specifically Dagster's; another integration,
a script, or a service principal could also produce `ViaApi`. The docs
explicitly decline to map the trigger-refresh POST endpoint to a guaranteed
`refreshType` value. For that reason, this sensor does NOT filter by
`refreshType` by default -- it observes every newly-Completed refresh and
tags the observation with the real `refresh_type` / `request_id` / `status`
so a viewer can judge the source themselves. Some overlap with Dagster's own
`AssetMaterialization` (when Dagster's `enable_semantic_model_refresh` asset
triggered a refresh) is expected and visible, not hidden. Set
`exclude_refresh_types` if you've independently confirmed a filter is safe
for your tenant.
"""

import json
import os
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
import requests
from pydantic import Field


_POWERBI_BASE_API_URL = "https://api.powerbi.com/v1.0/myorg"
_POWERBI_LOGIN_URL = "https://login.microsoftonline.com/{tenant_id}/oauth2/token"

# Confirmed terminal/known states from Microsoft's own refresh-history docs.
_TERMINAL_STATUSES = {"Completed", "Failed"}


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


def _get_powerbi_api_token(
    *,
    token_env_var: Optional[str],
    client_id_env_var: Optional[str],
    client_secret_env_var: Optional[str],
    tenant_id_env_var: Optional[str],
) -> str:
    """Resolve a Power BI API bearer token -- direct token OR service-principal
    client-credentials grant, mirroring `dagster_powerbi.PowerBIToken` /
    `PowerBIServicePrincipal` exactly (same login URL, same grant body)."""
    if token_env_var:
        token = os.environ.get(token_env_var)
        if not token:
            raise ValueError(f"EnrichedPowerBIWorkspaceComponent: env var {token_env_var!r} is unset.")
        return token
    if client_id_env_var and client_secret_env_var and tenant_id_env_var:
        client_id = os.environ.get(client_id_env_var)
        client_secret = os.environ.get(client_secret_env_var)
        tenant_id = os.environ.get(tenant_id_env_var)
        if not (client_id and client_secret and tenant_id):
            raise ValueError(
                "EnrichedPowerBIWorkspaceComponent: client_id_env_var/client_secret_env_var/"
                "tenant_id_env_var are all set but one or more resolve to an empty value."
            )
        resp = requests.post(
            url=_POWERBI_LOGIN_URL.format(tenant_id=tenant_id),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data=(
                "grant_type=client_credentials"
                "&resource=https://analysis.windows.net/powerbi/api"
                f"&client_id={client_id}"
                f"&client_secret={client_secret}"
            ),
            allow_redirects=True,
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()["access_token"]
    raise ValueError(
        "EnrichedPowerBIWorkspaceComponent: supply either `token_env_var` or all three of "
        "`client_id_env_var`/`client_secret_env_var`/`tenant_id_env_var`."
    )


def _build_powerbi_credentials(
    *,
    token_env_var: Optional[str],
    client_id_env_var: Optional[str],
    client_secret_env_var: Optional[str],
    tenant_id_env_var: Optional[str],
):
    """Build the native `dagster_powerbi` credentials resource the wrapped
    component expects -- a direct import construction, not YAML resolution.

    Only raises when NEITHER auth shape is *configured at all* (a real
    component-wiring error). An env var that resolves to empty at
    `build_defs` time is NOT treated as an error here -- the real
    `dagster_powerbi` resources themselves don't validate credential values
    until a real network call is made, and L1 manifest validation only
    exercises `build_defs`, never a real materialization or sensor tick.
    Matches this repo's established convention (e.g. `fabric_workspace`'s
    `FabricResource`, which never raises for a missing credential either).
    """
    from dagster_powerbi import PowerBIServicePrincipal, PowerBIToken

    if token_env_var:
        return PowerBIToken(api_token=os.environ.get(token_env_var) or "")
    if client_id_env_var and client_secret_env_var and tenant_id_env_var:
        return PowerBIServicePrincipal(
            client_id=os.environ.get(client_id_env_var) or "",
            client_secret=os.environ.get(client_secret_env_var) or "",
            tenant_id=os.environ.get(tenant_id_env_var) or "",
        )
    raise ValueError(
        "EnrichedPowerBIWorkspaceComponent: supply either `token_env_var` or all three of "
        "`client_id_env_var`/`client_secret_env_var`/`tenant_id_env_var`."
    )


def _fetch_refresh_history(
    *, workspace_id: str, dataset_id: str, api_token: str, top: int,
) -> List[Dict[str, Any]]:
    """GET groups/{workspace_id}/datasets/{dataset_id}/refreshes?$top={top}

    Verified against Microsoft's own live docs (learn.microsoft.com/rest/api/
    power-bi/datasets/get-refresh-history-in-group): response is
    `{"value": [...]}`, newest first, each entry carrying `status`,
    `refreshType`, `requestId`, `startTime`, `endTime`,
    `serviceExceptionJson`. Written as its own direct call -- not reusing
    `PowerBIWorkspace._fetch_json`, which is a private (underscore-prefixed)
    method of the upstream package, not part of its public API.
    """
    url = f"{_POWERBI_BASE_API_URL}/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
    resp = requests.get(
        url,
        headers={"Authorization": f"Bearer {api_token}", "Content-Type": "application/json"},
        params={"$top": top},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json().get("value", [])


def _collect_refreshable_semantic_models(inner_defs: dg.Definitions) -> Dict[str, str]:
    """Return `{asset_key_user_string: dataset_id}` for every semantic-model
    asset the wrapped component marked refreshable -- same tag/metadata keys
    the native component's own `_should_spec_be_refreshable` /
    `build_semantic_model_refresh_asset_definition` read (confirmed by
    reading `dagster_powerbi`'s own source), so this only ever picks up
    datasets `enable_semantic_model_refresh` actually covered.
    """
    out: Dict[str, str] = {}
    for assets_def in list(inner_defs.assets or []):
        specs_by_key = getattr(assets_def, "specs_by_key", None)
        if specs_by_key:
            items = specs_by_key.items()
        else:
            # Bare AssetSpec (non-refreshable semantic models, dashboards, reports).
            spec = assets_def if isinstance(assets_def, dg.AssetSpec) else None
            if spec is None:
                continue
            items = [(spec.key, spec)]
        for key, spec in items:
            if spec.tags.get("dagster-powerbi/asset_type") != "semantic_model":
                continue
            dataset_id = spec.metadata.get("dagster-powerbi/id")
            if dataset_id is None:
                continue
            dataset_id = getattr(dataset_id, "value", dataset_id)
            out[key.to_user_string()] = str(dataset_id)
    return out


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


class EnrichedPowerBIWorkspaceComponent(dg.Component, dg.Model, dg.Resolvable):
    """`dagster_powerbi.PowerBIWorkspaceComponent` plus a real refresh-history
    observation sensor.

    Pass-through fields mirror the native component's own config shape
    (workspace credentials + workspace_id + use_workspace_scan +
    enable_semantic_model_refresh) -- everything it produces is re-exposed
    unchanged. `polling_sensor: true` additionally polls each refreshable
    semantic model's REAL Power BI refresh history (not just the refreshes
    Dagster itself triggered) and emits `AssetObservation` for new ones.

    See this module's docstring for a real, verified limitation: Power BI's
    `refreshType` field can NOT be used to reliably exclude Dagster's own
    triggered refreshes -- the docs don't support that filter, so by default
    nothing is excluded and the raw `refresh_type` is just surfaced as
    observation metadata.
    """

    workspace_id: str = Field(description="Power BI workspace (group) GUID.")
    token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a direct Power BI API access token. Mutually exclusive with the service-principal fields below.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Entra app login in this project (a service_login_resource component). It fills in whichever of these are left empty: client_id_env_var, client_secret_env_var, tenant_id_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    client_id_env_var: Optional[str] = Field(
        default=None, description="Env var holding the Entra service-principal client ID.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    client_secret_env_var: Optional[str] = Field(
        default=None, description="Env var holding the Entra service-principal client secret.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tenant_id_env_var: Optional[str] = Field(
        default=None, description="Env var holding the Entra tenant ID.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    use_workspace_scan: bool = Field(
        default=True,
        description="Passed through to the native component -- scan the whole workspace via admin APIs (fast, needs admin consent) vs. per-item calls.",
    )
    enable_semantic_model_refresh: Union[bool, List[str]] = Field(
        default=False,
        description="Passed through to the native component -- True enables Dagster-triggered refresh for every semantic model; a list of names enables it for only those.",
    )

    polling_sensor: bool = Field(
        default=False,
        description="Opt-in sensor polling each refreshable semantic model's REAL Power BI refresh history and emitting AssetObservation for newly-Completed refreshes -- including ones Power BI's own schedule or a human triggered, which Dagster has no other way to see.",
    )
    sensor_name: str = Field(
        default="powerbi_refresh_observer",
        description="Sensor name. Only used when polling_sensor=true.",
    )
    check_interval_seconds: int = Field(
        default=300, description="Sensor tick interval. Only used when polling_sensor=true.",
    )
    refresh_history_top: int = Field(
        default=10,
        description="$top passed to the refresh-history endpoint each poll (Power BI's own default, if unset, is the last 60 entries).",
    )
    exclude_refresh_types: Optional[List[str]] = Field(
        default=None,
        description=(
            "Refresh-history `refreshType` values to skip (e.g. ['ViaApi']) if you've "
            "independently confirmed in your tenant that value is safe to exclude as "
            "'Dagster's own trigger'. Not set by default -- see this module's docstring "
            "for why that filter isn't reliable in general."
        ),
    )
    process_backlog_on_first_run: bool = Field(
        default=False,
        description="If false (default), the sensor's first tick for each dataset only records a watermark -- it does not emit AssetObservations for refreshes that already existed before the sensor started.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("exclude_refresh_types", "enable_semantic_model_refresh"))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Enriched PowerBI Workspace", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"client_id_env_var": "client_id_env_var", "client_secret_env_var": "secret_env_var", "tenant_id_env_var": "tenant_id_env_var"}, service="Microsoft Entra app")
        from dagster_powerbi import PowerBIWorkspace, PowerBIWorkspaceComponent

        credentials = _build_powerbi_credentials(
            token_env_var=self.token_env_var,
            client_id_env_var=self.client_id_env_var,
            client_secret_env_var=self.client_secret_env_var,
            tenant_id_env_var=self.tenant_id_env_var,
        )
        workspace = PowerBIWorkspace(credentials=credentials, workspace_id=self.workspace_id)
        inner = PowerBIWorkspaceComponent(
            workspace=workspace,
            use_workspace_scan=self.use_workspace_scan,
            enable_semantic_model_refresh=self.enable_semantic_model_refresh,
        )
        inner_defs = inner.build_defs(context)

        sensors = list(inner_defs.sensors or [])
        if self.polling_sensor:
            dataset_ids_by_asset_key = _collect_refreshable_semantic_models(inner_defs)
            sensors.append(self._build_observation_sensor(dataset_ids_by_asset_key))

        return dg.Definitions(
            assets=inner_defs.assets,
            resources=inner_defs.resources,
            sensors=sensors,
            schedules=inner_defs.schedules,
            asset_checks=inner_defs.asset_checks,
            jobs=inner_defs.jobs,
            loggers=inner_defs.loggers,
        )

    def _build_observation_sensor(self, dataset_ids_by_asset_key: Dict[str, str]):
        sensor_name = self.sensor_name
        check_interval_seconds = self.check_interval_seconds
        refresh_history_top = self.refresh_history_top
        exclude_types = set(self.exclude_refresh_types or [])
        process_backlog_on_first_run = self.process_backlog_on_first_run
        workspace_id = self.workspace_id
        token_env_var = self.token_env_var
        client_id_env_var = self.client_id_env_var
        client_secret_env_var = self.client_secret_env_var
        tenant_id_env_var = self.tenant_id_env_var

        @dg.sensor(name=sensor_name, minimum_interval_seconds=check_interval_seconds)
        def _powerbi_refresh_observer(context: dg.SensorEvaluationContext):
            if not dataset_ids_by_asset_key:
                return dg.SensorResult(skip_reason="No refreshable semantic models found (enable_semantic_model_refresh matched nothing).")

            cursor_state: Dict[str, str] = json.loads(context.cursor) if context.cursor else {}
            api_token = _get_powerbi_api_token(
                token_env_var=token_env_var,
                client_id_env_var=client_id_env_var,
                client_secret_env_var=client_secret_env_var,
                tenant_id_env_var=tenant_id_env_var,
            )

            events: List[dg.AssetObservation] = []
            new_cursor_state = dict(cursor_state)

            for asset_key_str, dataset_id in dataset_ids_by_asset_key.items():
                watermark = cursor_state.get(dataset_id)
                is_first_tick = watermark is None

                try:
                    history = _fetch_refresh_history(
                        workspace_id=workspace_id, dataset_id=dataset_id,
                        api_token=api_token, top=refresh_history_top,
                    )
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"powerbi_refresh_observer: refresh-history fetch failed for dataset {dataset_id}: {e}")
                    continue

                # Newest first (per Microsoft's docs); walk oldest->newest so we
                # emit in chronological order and the watermark ends on the newest.
                completed = [
                    r for r in reversed(history)
                    if r.get("status") in _TERMINAL_STATUSES and r.get("startTime")
                ]
                new_watermark = watermark
                for r in completed:
                    start_time = r["startTime"]
                    if watermark is not None and start_time <= watermark:
                        continue
                    new_watermark = start_time if new_watermark is None or start_time > new_watermark else new_watermark
                    if is_first_tick and not process_backlog_on_first_run:
                        continue
                    refresh_type = r.get("refreshType")
                    if refresh_type in exclude_types:
                        continue
                    events.append(
                        dg.AssetObservation(
                            asset_key=dg.AssetKey.from_user_string(asset_key_str),
                            metadata={
                                "refresh_status": r.get("status"),
                                "refresh_type": refresh_type,
                                "request_id": r.get("requestId"),
                                "start_time": start_time,
                                "end_time": r.get("endTime"),
                                "service_exception": r.get("serviceExceptionJson") or "",
                            },
                        )
                    )
                if new_watermark is not None:
                    new_cursor_state[dataset_id] = new_watermark

            if not events:
                return dg.SensorResult(cursor=json.dumps(new_cursor_state), skip_reason="No new completed refreshes since last tick.")
            return dg.SensorResult(asset_events=events, cursor=json.dumps(new_cursor_state))

        return _powerbi_refresh_observer
