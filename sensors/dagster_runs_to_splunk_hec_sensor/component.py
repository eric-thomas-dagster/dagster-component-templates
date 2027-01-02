"""DagsterRunsToSplunkHecSensorComponent.

Push Dagster run lifecycle events (success + failure) directly to
Splunk via the HTTP Event Collector (HEC). Parallels the existing
`dagster_runs_to_prometheus_sensor` (Push Gateway / VM) and
`dagster_runs_to_influxdb_sensor` (line protocol) — same
`@run_status_sensor` shape, Splunk-native wire format.

Use this if Splunk is your observability backend and you'd rather
ship run events directly via HEC than route them through an OTel
Collector. For the OTel-Collector path (works with Splunk too via
the Splunk Distribution of OpenTelemetry Collector), use
`dagster_runs_to_otlp_sensor` instead.

What lands in Splunk per run-status event:

    {
      "event": "Dagster run <id> for job <name> success (Xs)",
      "sourcetype": "dagster:run_event",
      "source": "dagster",
      "host": "<location_label>",
      "index": "<configured>",
      "fields": {
        "dagster_run_id":          "<uuid>",
        "dagster_job_name":        "<name>",
        "dagster_status":          "success" | "failure",
        "dagster_duration_seconds": <float>,
        "dagster_failure_step":    "<step>" (failure only)
      }
    }

Query in Splunk Web:
    search index=<index> dagster_status=failure | table _time, dagster_job_name, dagster_failure_step, _raw
"""
import json
import os
import time
from typing import List, Optional

import dagster as dg
from pydantic import Field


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


class DagsterRunsToSplunkHecSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Push Dagster run lifecycle events to Splunk via HEC.

    Example:

        ```yaml
        type: dagster_community_components.DagsterRunsToSplunkHecSensorComponent
        attributes:
          sensor_name: dagster_runs_to_splunk
          hec_url_env_var: SPLUNK_HEC_URL
          hec_token_env_var: SPLUNK_HEC_TOKEN
          index: dagster
          sourcetype: dagster:run_event
          location_label: prod-east
        ```
    """

    sensor_name: str = Field(description="Dagster sensor name.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Splunk HEC login in this project (a service_login_resource component). It fills in whichever of these are left empty: hec_url_env_var, hec_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hec_url_env_var: Optional[str] = Field(default=None, 
        description="Env var with Splunk HEC endpoint (e.g. https://splunk.acme.com:8088/services/collector).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    hec_token_env_var: Optional[str] = Field(default=None, 
        description="Env var with the Splunk HEC token.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    index: Optional[str] = Field(
        default=None,
        description="Splunk index to write into. Defaults to the HEC token's default.",
    )
    sourcetype: str = Field(
        default="dagster:run_event",
        description="Splunk `sourcetype` field.",
    )
    source: str = Field(
        default="dagster",
        description="Splunk `source` field.",
    )
    location_label: str = Field(
        default="default",
        description="Splunk `host` field — usually deployment / region.",
    )
    monitor_jobs: Optional[List[str]] = Field(
        default=None,
        description="If set, only emit for these Dagster job names. None = all.",
    )
    verify_ssl: bool = Field(
        default=True,
        description="Verify Splunk's TLS cert. Set false for self-signed dev splunks.",
    )
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    request_timeout_seconds: int = Field(default=15, ge=1)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Runs To Splunk Hec Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"hec_url_env_var": "base_url_env_var", "hec_token_env_var": "secret_env_var"}, required=["hec_url_env_var", "hec_token_env_var"], service="Splunk HEC")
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
            context.log.warning("requests not installed — skipping Splunk HEC push.")
            return

        hec_url = os.environ.get(self.hec_url_env_var, "")
        hec_token = os.environ.get(self.hec_token_env_var, "")
        if not (hec_url and hec_token):
            context.log.warning(
                f"{self.hec_url_env_var} / {self.hec_token_env_var} not set — skipping push."
            )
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
            duration_seconds = max(0.0, time.time() - float(start_time))

        fields: dict = {
            "dagster_run_id": run.run_id,
            "dagster_job_name": job_name,
            "dagster_status": status,
            "dagster_duration_seconds": duration_seconds,
        }

        event_text = (
            f"Dagster run {run.run_id} for job {job_name} "
            f"{status} ({duration_seconds:.2f}s)"
        )

        if status == "failure":
            failure_step = None
            err_msg = None
            try:
                failure_event = getattr(context, "failure_event", None)
                if failure_event:
                    failure_step = getattr(failure_event, "step_key", None)
                    err_msg = (
                        getattr(failure_event, "message", None)
                        or getattr(failure_event, "logging_tags", {}).get("error")
                    )
            except Exception:
                pass
            fields["dagster_failure_step"] = failure_step or ""
            if err_msg:
                event_text = (
                    f"{event_text} step={failure_step or '?'} "
                    f"err={str(err_msg)[:500]}"
                )

        evt: dict = {
            "event": event_text,
            "sourcetype": self.sourcetype,
            "source": self.source,
            "host": self.location_label,
            "fields": fields,
        }
        if self.index:
            evt["index"] = self.index

        # Splunk HEC accepts a single JSON object (or newline-delimited
        # JSON for batches). One run event = one POST.
        headers = {
            "Authorization": f"Splunk {hec_token}",
            "Content-Type": "application/json",
        }
        try:
            resp = requests.post(
                hec_url.rstrip("/"),
                data=json.dumps(evt).encode("utf-8"),
                headers=headers,
                timeout=self.request_timeout_seconds,
                verify=self.verify_ssl,
            )
            resp.raise_for_status()
            context.log.info(
                f"Pushed run event → Splunk HEC for {job_name} status={status} "
                f"duration={duration_seconds:.2f}s"
            )
        except Exception as exc:
            context.log.warning(f"Failed to push run event to Splunk HEC: {exc}")
