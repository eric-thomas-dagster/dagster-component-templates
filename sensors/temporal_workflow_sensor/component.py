"""Temporal Workflow Sensor Component.

Polls Temporal via the ``temporalio`` SDK for the terminal status of a
Workflow (by workflow_id) or the most-recently-closed workflow matching a
List filter, and emits an AssetMaterialization / AssetObservation on
terminal success. Fires a Dagster job on the same terminal-success event.

Workflow status codes (temporalio.client.WorkflowExecutionStatus):
  - COMPLETED   → success
  - FAILED      → terminal failure
  - CANCELED    → terminal failure
  - TERMINATED  → terminal failure
  - TIMED_OUT   → terminal failure
  - CONTINUED_AS_NEW → treat as success (chained run)
In-progress: RUNNING.

Auth: local dev-server (no auth), Temporal Cloud API key, or mTLS. Same
as ``temporal_workflow_trigger``.

Pair with ``external_temporal_workflow`` (Case A — Temporal owns the schedule)
or ``temporal_workflow_trigger`` with ``asset_event_type=observation``
(Case B — Dagster fires + observes).

Docs: https://docs.temporal.io/develop/python
"""
from typing import Dict, Optional

import dagster as dg
from dagster import (
    AssetMaterialization,
    AssetObservation,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field

TEMPORAL_SUCCESS = {"COMPLETED", "CONTINUED_AS_NEW"}
TEMPORAL_FAIL = {"FAILED", "CANCELED", "TERMINATED", "TIMED_OUT"}


def _validate_temporal_config(
    target_host: str,
    namespace: str,
    api_key_env_var: Optional[str],
    log,
    minimum_interval_seconds: Optional[int] = None,
) -> Optional[int]:
    """Preflight validation for Temporal Cloud / API-key auth.

    - Detects Temporal Cloud (`.tmprl.cloud` in host).
    - Warns if Cloud namespace lacks `.<account_id>` suffix.
    - Requires temporalio>=1.8.0 when api_key_env_var is set.
    - Warns + clamps sub-60s poll interval on Cloud (Visibility rate limits).
    """
    is_cloud = ".tmprl.cloud" in (target_host or "").lower()
    if is_cloud and "." not in (namespace or ""):
        log.warning(
            f"[temporal] namespace={namespace!r} looks incomplete for Temporal Cloud — "
            f"Cloud namespaces are '<name>.<account_id>' (e.g. 'myns.abcde')."
        )
    if api_key_env_var:
        try:
            import temporalio
            ver = getattr(temporalio, "__version__", "0")
            major, minor, *_ = (int(x) for x in ver.split(".")[:2])
            if (major, minor) < (1, 8):
                raise RuntimeError(
                    f"api_key_env_var is set but temporalio=={ver} doesn't support API-key auth. "
                    f"Upgrade: pip install 'temporalio>=1.8.0'."
                )
        except (AttributeError, ValueError):
            pass
    if minimum_interval_seconds is not None and is_cloud and minimum_interval_seconds < 60:
        log.warning(
            f"[temporal] minimum_interval_seconds={minimum_interval_seconds} is aggressive for "
            f"Temporal Cloud — Visibility API is rate-limited; clamping to 60."
        )
        return 60
    return minimum_interval_seconds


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


class TemporalWorkflowSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Fire a Dagster job when a Temporal Workflow reaches a terminal state.

    Two modes — set exactly one of ``workflow_id`` or ``list_filter``:

      - ``workflow_id`` — watch one specific workflow by ID. Useful when
        Dagster knows the workflow_id (e.g. it triggered it or it's fixed
        per Temporal Schedule).

      - ``list_filter`` — Temporal Visibility List filter, e.g.
        ``WorkflowType='NightlyAggregationWorkflow' AND ExecutionStatus!='Running'``
        — sensor picks the most-recently-closed matching workflow.

    Example:
        ```yaml
        type: dagster_community_components.TemporalWorkflowSensorComponent
        attributes:
          sensor_name: temporal_nightly_done
          list_filter: "WorkflowType='NightlyAggregationWorkflow' AND ExecutionStatus!='Running'"
          target_host: localhost:7233
          namespace: default
          job_name: downstream_processing_job
          asset_key: temporal/etl/nightly_aggregation
        ```
    """

    sensor_name: str = Field(description="Unique sensor name.")
    workflow_id: Optional[str] = Field(
        default=None,
        description="Specific Temporal Workflow ID to watch. Set this OR list_filter.",
    )
    list_filter: Optional[str] = Field(
        default=None,
        description=(
            "Temporal Visibility SQL-ish filter, e.g. "
            "'WorkflowType=\"NightlyAggWorkflow\" AND ExecutionStatus!=\"Running\"'. "
            "Sensor watches the most-recently-closed matching workflow. Set this OR workflow_id."
        ),
    )
    job_name: str = Field(description="Dagster job to trigger on terminal success.")
    asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional Dagster asset key. When set, sensor emits AssetMaterialization "
            "(default) or AssetObservation on terminal success. '/'-separated."
        ),
    )
    asset_event_type: str = Field(
        default="materialization",
        description=(
            "'materialization' (default) or 'observation'. Use 'observation' when "
            "paired with temporal_workflow_trigger to avoid double-counting materializations."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Temporal login in this project (a service_login_resource component). It fills in whichever of these are left empty: target_host, api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    target_host: str = Field(
        default="localhost:7233",
        description="Temporal frontend host:port.",
    )
    namespace: str = Field(default="default", description="Temporal namespace.")
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var with Temporal Cloud API key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tls_cert_env_var: Optional[str] = Field(
        default=None,
        description="mTLS client cert env var (pair with tls_key_env_var).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tls_key_env_var: Optional[str] = Field(
        default=None,
        description="mTLS client private key env var.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tls_server_root_ca_env_var: Optional[str] = Field(
        default=None,
        description="Env var with a PEM-encoded custom root CA.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls.")
    default_status: str = Field(default="running", description="'running' or 'stopped'.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Temporal Workflow Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"target_host": "base_url", "api_key_env_var": "secret_env_var"}, service="Temporal")
        if bool(self.workflow_id) == bool(self.list_filter):
            raise ValueError(
                f"temporal_workflow_sensor {self.sensor_name!r}: set exactly one of "
                f"`workflow_id` or `list_filter`."
            )

        _self = self
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name,
        )
        def temporal_workflow_sensor(context: SensorEvaluationContext, **_resources):
            import asyncio
            import os

            try:
                from temporalio.client import Client
                from temporalio.service import TLSConfig
            except ImportError:
                return SensorResult(skip_reason="temporalio not installed")

            try:
                _validate_temporal_config(
                    target_host=_self.target_host,
                    namespace=_self.namespace,
                    api_key_env_var=_self.api_key_env_var,
                    log=context.log,
                    minimum_interval_seconds=_self.minimum_interval_seconds,
                )
            except RuntimeError as e:
                return SensorResult(skip_reason=str(e))

            async def _poll():
                tls_cfg = None
                if _self.tls_cert_env_var and _self.tls_key_env_var:
                    cert = os.environ.get(_self.tls_cert_env_var, "").encode()
                    key = os.environ.get(_self.tls_key_env_var, "").encode()
                    root = None
                    if _self.tls_server_root_ca_env_var:
                        root = os.environ.get(_self.tls_server_root_ca_env_var, "").encode() or None
                    tls_cfg = TLSConfig(
                        client_cert=cert or None,
                        client_private_key=key or None,
                        server_root_ca_cert=root,
                    )
                elif _self.api_key_env_var:
                    tls_cfg = True

                client_kwargs = {"target_host": _self.target_host, "namespace": _self.namespace}
                if tls_cfg is not None:
                    client_kwargs["tls"] = tls_cfg
                if _self.api_key_env_var:
                    ak = os.environ.get(_self.api_key_env_var)
                    if not ak:
                        return None, f"api_key_env_var {_self.api_key_env_var!r} not set"
                    client_kwargs["api_key"] = ak

                client = await Client.connect(**client_kwargs)

                if _self.workflow_id:
                    handle = client.get_workflow_handle(_self.workflow_id)
                    desc = await handle.describe()
                    return desc, None

                # List filter — pick the most-recently-closed matching workflow.
                latest = None
                async for wf in client.list_workflows(query=_self.list_filter, limit=10):
                    if latest is None or (wf.close_time and (latest.close_time is None or wf.close_time > latest.close_time)):
                        latest = wf
                return latest, None

            try:
                wf, err = asyncio.run(_poll())
            except Exception as e:  # noqa: BLE001
                return SensorResult(skip_reason=f"Temporal poll error: {e}")

            if err:
                return SensorResult(skip_reason=err)
            if not wf:
                return SensorResult(skip_reason="No matching workflow yet.")

            # WorkflowExecutionStatus is an enum; .name is the string.
            status_name = getattr(getattr(wf, "status", None), "name", None) or str(getattr(wf, "status", ""))
            wf_id = getattr(wf, "id", None) or getattr(wf, "workflow_id", None) or "(unknown)"
            run_id = getattr(wf, "run_id", None) or ""
            close_time = getattr(wf, "close_time", None)

            cursor = context.cursor or ""
            cursor_key = f"{wf_id}:{run_id}"

            if status_name in TEMPORAL_SUCCESS and cursor_key != cursor:
                asset_events = []
                if _self.asset_key:
                    ak = dg.AssetKey(_self.asset_key.split("/"))
                    md = {
                        "temporal_workflow_id": wf_id,
                        "temporal_run_id": run_id,
                        "temporal_status": status_name,
                        "temporal_namespace": _self.namespace,
                    }
                    if close_time is not None:
                        md["temporal_close_time"] = str(close_time)
                    cls = AssetObservation if _self.asset_event_type == "observation" else AssetMaterialization
                    asset_events.append(
                        cls(
                            asset_key=ak,
                            description=f"Temporal workflow {wf_id} → {status_name}",
                            metadata=md,
                        )
                    )
                return SensorResult(
                    run_requests=[RunRequest(
                        run_key=cursor_key,
                        tags={
                            "temporal/workflow_id": wf_id,
                            "temporal/run_id": run_id,
                            "temporal/status": status_name,
                            "temporal/namespace": _self.namespace,
                        },
                    )],
                    asset_events=asset_events or None,
                    cursor=cursor_key,
                )

            if status_name in TEMPORAL_FAIL:
                return SensorResult(skip_reason=f"Workflow {wf_id} terminal failure: {status_name}")

            return SensorResult(skip_reason=f"Workflow {wf_id} status: {status_name}")

        return dg.Definitions(sensors=[temporal_workflow_sensor])
