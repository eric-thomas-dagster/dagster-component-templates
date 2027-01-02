"""DagsterMaterializationsToPrometheusSensorComponent.

Listen for AssetMaterialization events across the workspace (or a
filtered set of asset keys) and push per-asset materialization metrics
to a Prometheus-compatible endpoint (Push Gateway / VictoriaMetrics
import / Mimir-via-gateway).

Counter: `dagster_asset_materialization_count{asset_key, location}`
Gauge:   `dagster_asset_last_materialization_timestamp{asset_key, location}`

This complements `dagster_runs_to_prometheus_sensor` (which is
job-level) — this one is asset-level. Useful for dashboards like:
"which assets were last materialized > 24h ago" (freshness over PromQL).

Uses Dagster's `@multi_asset_sensor` so a single sensor evaluation can
fan out across many asset keys per tick.
"""
import os
from typing import List, Optional

import dagster as dg
from pydantic import Field


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value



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


class DagsterMaterializationsToPrometheusSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Push per-asset materialization metrics to Prometheus / VM / Push Gateway.

    Example (watch all assets, push to local Push Gateway):

        ```yaml
        type: dagster_community_components.DagsterMaterializationsToPrometheusSensorComponent
        attributes:
          sensor_name: dagster_asset_materializations
          base_url_env_var: PROM_PUSHGATEWAY_URL
          target_kind: push_gateway
          push_job: dagster_assets
          location_label: prod-east
        ```

    Example (watch only specific assets):

        ```yaml
        type: dagster_community_components.DagsterMaterializationsToPrometheusSensorComponent
        attributes:
          sensor_name: critical_asset_freshness
          base_url_env_var: VM_BASE_URL
          target_kind: vm_import
          watch_asset_keys:
            - orders_clean
            - revenue_daily_summary
          location_label: prod-east
        ```
    """

    sensor_name: str = Field(description="Dagster sensor name.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Prometheus push target login in this project (a service_login_resource component). It fills in whichever of these are left empty: base_url_env_var, bearer_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    base_url_env_var: Optional[str] = Field(default=None, description="Env var with target base URL.", json_schema_extra={"ui:widget": "env_var"})
    target_kind: str = Field(
        default="push_gateway",
        description="One of: push_gateway | vm_import. Mimir support via Push Gateway pattern.",
    )
    push_job: str = Field(default="dagster_assets", description="Push Gateway 'job' grouping key.")
    location_label: str = Field(default="default", description="Deployment / region label.")
    watch_asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Slash-joined asset keys to watch. None = watch all assets in the workspace.",
    )
    bearer_token_env_var: Optional[str] = Field(default=None, description="Env var with bearer token.", json_schema_extra={"ui:widget": "env_var"})
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    interval_seconds: int = Field(default=60, ge=10, description="Sensor poll interval.")
    request_timeout_seconds: int = Field(default=15, ge=1)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Materializations To Prometheus Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"base_url_env_var": "base_url_env_var", "bearer_token_env_var": "secret_env_var"}, required=["base_url_env_var"], service="Prometheus push target")
        _self = self

        # When watch_asset_keys is None, we want to watch the workspace. The
        # cleanest way is to use a generic @sensor that pulls from the instance's
        # event log; multi_asset_sensor requires explicit AssetKey arguments.
        explicit_keys = [dg.AssetKey.from_user_string(k) for k in (self.watch_asset_keys or [])]

        if explicit_keys:
            @dg.multi_asset_sensor(
                name=self.sensor_name,
                monitored_assets=explicit_keys,
                minimum_interval_seconds=self.interval_seconds,
                default_status=(
                    dg.DefaultSensorStatus.RUNNING
                    if self.default_status.upper() == "RUNNING"
                    else dg.DefaultSensorStatus.STOPPED
                ),
            )
            def _the_sensor(context: dg.MultiAssetSensorEvaluationContext):
                latest = context.latest_materialization_records_by_key()
                pushed = 0
                for asset_key, record in latest.items():
                    if record is None:
                        continue
                    if _self._push_materialization(context, asset_key.to_user_string(), record):
                        pushed += 1
                if pushed:
                    context.advance_all_cursors()
                return dg.SkipReason(f"Pushed {pushed} materializations.")
            sensor = _the_sensor
        else:
            # Workspace-wide: poll event log via the instance.
            @dg.sensor(
                name=self.sensor_name,
                minimum_interval_seconds=self.interval_seconds,
                default_status=(
                    dg.DefaultSensorStatus.RUNNING
                    if self.default_status.upper() == "RUNNING"
                    else dg.DefaultSensorStatus.STOPPED
                ),
            )
            def _the_sensor(context: dg.SensorEvaluationContext):
                import json
                instance = context.instance
                cursor_data = json.loads(context.cursor) if context.cursor else {}
                last_event_id = int(cursor_data.get("last_event_id") or 0)

                from dagster import EventRecordsFilter, DagsterEventType
                records = instance.get_event_records(
                    event_records_filter=EventRecordsFilter(
                        event_type=DagsterEventType.ASSET_MATERIALIZATION,
                        after_cursor=last_event_id or None,
                    ),
                    limit=200,
                )
                pushed = 0
                new_last_id = last_event_id
                for r in records:
                    asset_mat = r.asset_materialization
                    if asset_mat is None:
                        continue
                    if _self._push_materialization(context, asset_mat.asset_key.to_user_string(), r):
                        pushed += 1
                    new_last_id = max(new_last_id, r.storage_id)
                if new_last_id > last_event_id:
                    context.update_cursor(json.dumps({"last_event_id": new_last_id}))
                return dg.SkipReason(f"Pushed {pushed} materializations.")
            sensor = _the_sensor

        return dg.Definitions(sensors=[sensor])

    def _push_materialization(self, context, asset_key_str: str, record) -> bool:
        try:
            import requests
        except ImportError:
            return False
        base_url = os.environ.get(self.base_url_env_var, "")
        if not base_url:
            return False

        ts = int(getattr(record, "timestamp", 0) or 0)
        body = (
            f'# HELP dagster_asset_materialization_count Asset materialization events.\n'
            f'# TYPE dagster_asset_materialization_count counter\n'
            f'dagster_asset_materialization_count{{asset_key="{asset_key_str}",location="{self.location_label}"}} 1\n'
            f'# HELP dagster_asset_last_materialization_timestamp Unix timestamp of last materialization.\n'
            f'# TYPE dagster_asset_last_materialization_timestamp gauge\n'
            f'dagster_asset_last_materialization_timestamp{{asset_key="{asset_key_str}",location="{self.location_label}"}} {ts}\n'
        )

        base = base_url.rstrip("/")
        headers = {"Content-Type": "text/plain; version=0.0.4"}
        if self.bearer_token_env_var and os.environ.get(self.bearer_token_env_var):
            headers["Authorization"] = f"Bearer {_require_env(self.bearer_token_env_var)}"
        if self.target_kind == "vm_import":
            url = f"{base}/api/v1/import/prometheus"
        else:
            # Sanitize for Push Gateway URL — slashes in asset keys break the URL.
            safe = asset_key_str.replace("/", "__")
            url = f"{base}/metrics/job/{self.push_job}/asset/{safe}"
        try:
            resp = requests.post(url, data=body.encode("utf-8"), headers=headers, timeout=self.request_timeout_seconds)
            resp.raise_for_status()
            return True
        except Exception as exc:
            context.log.warning(f"Failed to push materialization for {asset_key_str}: {exc}")
            return False
