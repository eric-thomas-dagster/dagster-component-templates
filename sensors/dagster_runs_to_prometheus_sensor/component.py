"""DagsterRunsToPrometheusSensorComponent.

Listen to Dagster run lifecycle events (started / succeeded / failed) and
push metrics to a Prometheus-compatible endpoint on each event. Works
against:

  - Prometheus Push Gateway      → `target_kind: push_gateway`  (default)
  - VictoriaMetrics import API   → `target_kind: vm_import`
  - Mimir / Cortex remote-write  → `target_kind: remote_write`

All three speak Prometheus text format on push; Mimir / Cortex additionally
accept snappy-compressed protobuf via `/api/v1/push`. This component
ships the text-format paths today; remote_write is deferred to a v2 (the
prometheus_client lib's push_to_gateway covers all three target URLs but
not the snappy protobuf encoding — for Mimir at scale, customers
typically front Mimir with a Push Gateway anyway).

Metrics pushed per run-status event:

  dagster_run_duration_seconds{job_name, status, location}  <gauge>
  dagster_run_count{job_name, status, location}             <counter>
  dagster_run_last_finished_timestamp{job_name, status}     <gauge, unix>

The sensor is **stateless** w.r.t. cumulative counters — the gateway side
aggregates. Each run-finish event publishes its own metric line; the
push-gateway / VM stores it; Prometheus / Grafana queries it.

Pairs with:
  - `prometheus_resource` / `victoriametrics_resource`
  - `dataframe_to_prometheus` (data-plane sink — distinct from this
    operational-telemetry sensor)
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


class DagsterRunsToPrometheusSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Push Dagster run lifecycle metrics to Prometheus Push Gateway / VM / Mimir.

    Example (local Push Gateway):

        ```yaml
        type: dagster_community_components.DagsterRunsToPrometheusSensorComponent
        attributes:
          sensor_name: dagster_runs_to_prometheus
          base_url_env_var: PROM_PUSHGATEWAY_URL    # e.g. http://localhost:9091
          target_kind: push_gateway
          push_job: dagster_runs
          location_label: prod-east
        ```

    Example (VictoriaMetrics):

        ```yaml
        type: dagster_community_components.DagsterRunsToPrometheusSensorComponent
        attributes:
          sensor_name: dagster_runs_to_vm
          base_url_env_var: VM_BASE_URL              # e.g. http://localhost:8428
          target_kind: vm_import
          push_job: dagster_runs
          location_label: prod-east
        ```
    """

    sensor_name: str = Field(description="Dagster sensor name.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Prometheus push target login in this project (a service_login_resource component). It fills in whichever of these are left empty: base_url_env_var, bearer_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    base_url_env_var: Optional[str] = Field(default=None, 
        description="Env var with the target base URL (push gateway / VM / Mimir endpoint).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    target_kind: str = Field(
        default="push_gateway",
        description="One of: push_gateway | vm_import | remote_write. Controls the URL path used.",
    )
    push_job: str = Field(
        default="dagster_runs",
        description="Prometheus Push Gateway 'job' grouping key.",
    )
    location_label: str = Field(
        default="default",
        description="Free-form label added to every pushed metric — usually the Dagster deployment / region.",
    )
    monitor_jobs: Optional[List[str]] = Field(
        default=None,
        description="If set, only emit metrics for these Dagster job names. None = all.",
    )
    bearer_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with bearer token (vmauth / Push Gateway behind ingress).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    request_timeout_seconds: int = Field(default=15, ge=1)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Runs To Prometheus Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"base_url_env_var": "base_url_env_var", "bearer_token_env_var": "secret_env_var"}, required=["base_url_env_var"], service="Prometheus push target")
        _self = self

        @dg.run_status_sensor(
            name=self.sensor_name,
            run_status=dg.DagsterRunStatus.SUCCESS,
            monitored_jobs=None,
            default_status=(
                dg.DefaultSensorStatus.RUNNING
                if self.default_status.upper() == "RUNNING"
                else dg.DefaultSensorStatus.STOPPED
            ),
        )
        def _on_success(context: dg.RunStatusSensorContext):
            _self._push_run(context, status="success")

        @dg.run_status_sensor(
            name=f"{self.sensor_name}_failures",
            run_status=dg.DagsterRunStatus.FAILURE,
            monitored_jobs=None,
            default_status=(
                dg.DefaultSensorStatus.RUNNING
                if self.default_status.upper() == "RUNNING"
                else dg.DefaultSensorStatus.STOPPED
            ),
        )
        def _on_failure(context: dg.RunStatusSensorContext):
            _self._push_run(context, status="failure")

        return dg.Definitions(sensors=[_on_success, _on_failure])

    # ----------------------------------------------------------------- pushing

    def _push_run(self, context: "dg.RunStatusSensorContext", status: str) -> None:
        try:
            import requests
        except ImportError:
            context.log.warning("requests not installed — skipping Prometheus push.")
            return

        base_url = os.environ.get(self.base_url_env_var, "")
        if not base_url:
            context.log.warning(f"{self.base_url_env_var} not set — skipping push.")
            return

        run = context.dagster_run
        job_name = run.job_name or "unknown_job"
        if self.monitor_jobs and job_name not in self.monitor_jobs:
            return

        # context.dagster_run is a DagsterRun -- it has no start_time/end_time
        # attribute at all (confirmed via DagsterRun._fields); those only
        # exist on the RunRecord wrapper from get_run_records().
        record = next(iter(context.instance.get_run_records(
            filters=dg.RunsFilter(run_ids=[run.run_id]), limit=1,
        )), None)
        start_time = record.start_time if record else None
        end_time = record.end_time if record else None

        duration_seconds = 0.0
        if start_time and end_time:
            duration_seconds = float(end_time - start_time)
        elif start_time:
            import time
            duration_seconds = max(0.0, time.time() - float(start_time))

        finished_ts = int(end_time or 0)

        # Prometheus text-format body — three series per push.
        body = (
            f'# HELP dagster_run_duration_seconds Run duration in seconds.\n'
            f'# TYPE dagster_run_duration_seconds gauge\n'
            f'dagster_run_duration_seconds{{job_name="{job_name}",status="{status}",location="{self.location_label}"}} {duration_seconds}\n'
            f'# HELP dagster_run_count Cumulative count of completed runs by status.\n'
            f'# TYPE dagster_run_count counter\n'
            f'dagster_run_count{{job_name="{job_name}",status="{status}",location="{self.location_label}"}} 1\n'
            f'# HELP dagster_run_last_finished_timestamp Unix timestamp of last finished run.\n'
            f'# TYPE dagster_run_last_finished_timestamp gauge\n'
            f'dagster_run_last_finished_timestamp{{job_name="{job_name}",status="{status}",location="{self.location_label}"}} {finished_ts}\n'
        )

        url, headers = self._target_url_and_headers(base_url, job_name)
        try:
            resp = requests.post(
                url,
                data=body.encode("utf-8"),
                headers=headers,
                timeout=self.request_timeout_seconds,
            )
            resp.raise_for_status()
            context.log.info(
                f"Pushed Dagster run metrics → {self.target_kind} ({url}) "
                f"for {job_name} status={status} duration={duration_seconds:.2f}s"
            )
        except Exception as exc:
            context.log.warning(f"Failed to push Dagster run metrics: {exc}")

    def _target_url_and_headers(self, base_url: str, job_name: str) -> tuple:
        base_url = base_url.rstrip("/")
        headers = {"Content-Type": "text/plain; version=0.0.4"}
        if self.bearer_token_env_var and os.environ.get(self.bearer_token_env_var):
            headers["Authorization"] = f"Bearer {_require_env(self.bearer_token_env_var)}"

        if self.target_kind == "vm_import":
            # VictoriaMetrics: text-format ingest.
            return f"{base_url}/api/v1/import/prometheus", headers
        if self.target_kind == "remote_write":
            # Mimir / Cortex / VM remote-write — but we send text-format here
            # (which works for VM but NOT Mimir). Customers on Mimir at scale
            # should front it with a Push Gateway. Documented in the README.
            return f"{base_url}/api/v1/push", headers
        # Default: Push Gateway grouping URL.
        # POST /metrics/job/<job>/dagster_job/<dagster_job>
        return (
            f"{base_url}/metrics/job/{self.push_job}/dagster_job/{job_name}",
            headers,
        )
