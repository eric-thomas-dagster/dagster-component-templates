"""Prefect Flow Run Sensor — Dagster sensor watching completed Prefect flow runs.

Polls the Prefect API for flow runs that entered a terminal state since
the last tick and launches a Dagster job for each. Use it when Prefect
owns some upstream work (durable execution, runtime task graph) and
Dagster wants to consume the result into its asset catalog.

Works against local Prefect server or Prefect Cloud.

Docs: https://docs.prefect.io/latest/develop/read-flows/
"""
import os
from datetime import datetime, timedelta, timezone
from typing import List, Optional

import dagster as dg
from pydantic import Field


# BEGIN run settings helper (inlined per sensor; keep copies identical, see tests/test_sensor_starts_any_job.py)
def _for_any_job(request):
    """The run request, with settings any job can take.

    Without an op_name, what happened was put on an op called "config". Dagster allows no op of that name, so every such
    run failed before it started. The run gets the same values as JSON in its tag "sensor/event" instead. A tag has to be
    short, so past 4,000 characters the longest values are left out and named in "left_out"."""
    import json

    settings = dict(request.run_config or {})
    ops = dict(settings.get("ops") or {})
    if "config" not in ops:
        return request
    event = ops.pop("config")
    event = event.get("config", event) if isinstance(event, dict) else event
    settings = {**settings, "ops": ops} if ops else {k: v for k, v in settings.items() if k != "ops"}
    text, left_out = json.dumps(event, default=str), []
    while len(text) > 4000 and isinstance(event, dict) and event:
        longest = max(event, key=lambda name: len(json.dumps(event[name], default=str)))
        event = {name: value for name, value in event.items() if name != longest}
        left_out.append(longest)
        text = json.dumps({**event, "left_out": left_out}, default=str)
    return type(request)(
        run_key=request.run_key,
        run_config=settings,
        tags={**request.tags, "sensor/event": text[:4000]},
        job_name=request.job_name,
        partition_key=request.partition_key,
    )
# END run settings helper


def _prefect_run_url(api_url: str, ui_url: Optional[str], flow_run_id) -> str:
    """Build a link into the Prefect UI for a flow run. Same convention as
    the prefect_flow_run and prefect_resource components — duplicated here
    rather than imported, since components in this registry are self-
    contained (see FIELD_CONVENTIONS.md)."""
    base = (ui_url or api_url).rstrip("/").removesuffix("/api")
    return f"{base}/runs/flow-run/{flow_run_id}"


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


class PrefectFlowRunSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Sensor that fires when Prefect flow runs enter a terminal state.

    Example — fire a Dagster job for every completed run of a specific deployment:

        ```yaml
        type: dagster_community_components.PrefectFlowRunSensorComponent
        attributes:
          sensor_name: on_document_parsed
          job_name: index_parsed_document_job
          deployment_name: "document-parser/main"    # filter
          states: [COMPLETED]                        # only successes; add FAILED to catch failures
          api_url: http://127.0.0.1:4200/api
          minimum_interval_seconds: 15
          partition_mode: dynamic_partition
          dynamic_partitions_name: prefect_flow_runs
          # partition_key_template — how to derive the Dagster partition_key
          # from a flow_run. Available: {flow_run_id}, {flow_name}, {deployment_name}.
          partition_key_template: "{flow_run_id}"
        ```
    """

    sensor_name: str = Field(description="Sensor name.")
    job_name: str = Field(description="Dagster job launched when a flow run finishes.")

    # Filters
    flow_name: Optional[str] = Field(
        default=None,
        description="Only fire for runs of this flow name. Combined with deployment_name AND-style.",
    )
    deployment_name: Optional[str] = Field(
        default=None,
        description="Only fire for runs of this deployment. Combined with flow_name AND-style.",
    )
    states: List[str] = Field(
        default_factory=lambda: ["COMPLETED"],
        description=(
            "Prefect state types to react to. Choose from COMPLETED, FAILED, "
            "CRASHED, CANCELLED. Default: only COMPLETED (success)."
        ),
    )
    look_back_minutes: int = Field(
        default=60,
        description=(
            "How far back to scan Prefect for terminal flow runs on the FIRST "
            "tick (before a cursor is established). Subsequent ticks use the "
            "cursor timestamp."
        ),
    )

    # Connection
    api_url: str = Field(default="http://127.0.0.1:4200/api")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Prefect connection in this project (a prefect_resource component). It fills in whichever of these are left empty: api_url, api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    ui_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL of the Prefect UI, for the flow_run_url field included in "
            "partition_mode='run_config' run_config. Defaults to api_url with its "
            "trailing '/api' stripped. Prefect Cloud needs this set explicitly."
        ),
    )

    # Cadence
    minimum_interval_seconds: int = Field(default=30)
    default_status: str = Field(default="running", description="'running' | 'stopped'.")

    # Partition mode — same pattern as filesystem_monitor
    partition_mode: str = Field(
        default="run_config",
        description=(
            "'run_config' → emit flow_run info as run_config (legacy); "
            "'static_partition' → RunRequest(partition_key=<from template>); "
            "'dynamic_partition' → also registers each key on the given "
            "DynamicPartitionsDefinition first."
        ),
    )
    partition_key_template: str = Field(
        default="{flow_run_id}",
        description=(
            "Template for the partition_key per flow run. Available fields: "
            "{flow_run_id}, {flow_name}, {deployment_name}."
        ),
    )
    dynamic_partitions_name: Optional[str] = Field(default=None)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Prefect Flow Run Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_url": "api_url", "api_key_env_var": "api_key_env_var"})
        _self = self
        from dagster._core.definitions.sensor_definition import DefaultSensorStatus
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status.lower() == "running"
            else DefaultSensorStatus.STOPPED
        )

        if self.partition_mode == "dynamic_partition" and not self.dynamic_partitions_name:
            raise ValueError(
                "PrefectFlowRunSensorComponent: partition_mode='dynamic_partition' "
                "requires dynamic_partitions_name."
            )

        def _apply_env():
            os.environ["PREFECT_API_URL"] = _self.api_url
            if _self.api_key_env_var:
                key = os.environ.get(_self.api_key_env_var)
                if key:
                    os.environ["PREFECT_API_KEY"] = key

        @dg.sensor(
            name=self.sensor_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=default_status,
            job_name=self.job_name,
        )
        def _prefect_sensor(context: dg.SensorEvaluationContext):
            _apply_env()
            from prefect.client.orchestration import get_client
            from prefect.client.schemas.filters import (
                FlowRunFilter, FlowRunFilterState, FlowRunFilterStateType,
                FlowRunFilterEndTime, FlowFilter, FlowFilterName,
                DeploymentFilter, DeploymentFilterName,
            )
            from prefect.client.schemas.objects import StateType

            # Cursor = latest end_time seen. Fall back to look_back_minutes.
            if context.cursor:
                try:
                    cursor_dt = datetime.fromisoformat(context.cursor)
                except Exception:
                    cursor_dt = datetime.now(timezone.utc) - timedelta(minutes=_self.look_back_minutes)
            else:
                cursor_dt = datetime.now(timezone.utc) - timedelta(minutes=_self.look_back_minutes)

            wanted_states = []
            for s in _self.states:
                try:
                    wanted_states.append(StateType(s))
                except Exception:
                    context.log.warning(f"unknown Prefect state {s!r}, skipping")

            import asyncio

            async def _fetch():
                async with get_client() as client:
                    flow_filter = None
                    if _self.flow_name:
                        flow_filter = FlowFilter(name=FlowFilterName(any_=[_self.flow_name]))
                    dep_filter = None
                    if _self.deployment_name:
                        dep_filter = DeploymentFilter(name=DeploymentFilterName(any_=[_self.deployment_name]))
                    run_filter = FlowRunFilter(
                        state=FlowRunFilterState(
                            type=FlowRunFilterStateType(any_=wanted_states),
                        ) if wanted_states else None,
                        end_time=FlowRunFilterEndTime(after_=cursor_dt),
                    )
                    # END_TIME_ASC is not a valid sort value on a real server
                    # (verified live: 422 "Input should be 'ID_DESC', ...
                    # 'END_TIME_DESC'" — there's no ASC variant for end_time).
                    # Every tick of this sensor would have failed against a
                    # real Prefect instance. Sort DESC instead; latest_end
                    # below is computed via a running max(), independent of
                    # iteration order, so no other logic needed to change.
                    return await client.read_flow_runs(
                        flow_filter=flow_filter,
                        deployment_filter=dep_filter,
                        flow_run_filter=run_filter,
                        limit=200,
                        sort="END_TIME_DESC",
                    )

            flow_runs = asyncio.run(_fetch())
            if not flow_runs:
                return dg.SensorResult(skip_reason="no new terminal flow runs")

            # Build a name lookup for flow + deployment (needed for the template).
            # For MVP, we just use the flow_run's own fields.
            run_requests = []
            new_partition_keys: List[str] = []
            latest_end = cursor_dt
            for fr in flow_runs:
                if fr.end_time and fr.end_time > latest_end:
                    latest_end = fr.end_time
                key = _self.partition_key_template.format(
                    flow_run_id=str(fr.id),
                    flow_name=str(getattr(fr, "flow_name", "") or ""),
                    deployment_name=(_self.deployment_name or ""),
                )
                if _self.partition_mode in ("static_partition", "dynamic_partition"):
                    new_partition_keys.append(key)
                    run_requests.append(dg.RunRequest(
                        run_key=str(fr.id),
                        partition_key=key,
                    ))
                else:
                    run_requests.append(_for_any_job(dg.RunRequest(
                        run_key=str(fr.id),
                        run_config={"ops": {"config": {
                            "flow_run_id": str(fr.id),
                            "flow_run_name": str(getattr(fr, "name", "")),
                            "flow_run_url": _prefect_run_url(_self.api_url, _self.ui_url, fr.id),
                            "state_type": getattr(getattr(fr, "state_type", None), "value", ""),
                            "deployment_name": _self.deployment_name or "",
                            "end_time": fr.end_time.isoformat() if fr.end_time else "",
                        }}},
                    )))

            dynamic_requests = []
            if new_partition_keys and _self.partition_mode == "dynamic_partition" and _self.dynamic_partitions_name:
                dynamic_requests = [dg.AddDynamicPartitionsRequest(
                    partitions_def_name=_self.dynamic_partitions_name,
                    partition_keys=new_partition_keys,
                )]

            context.log.info(
                f"picked up {len(run_requests)} completed Prefect flow run(s); "
                f"new cursor={latest_end.isoformat()}"
            )
            return dg.SensorResult(
                run_requests=run_requests,
                cursor=latest_end.isoformat(),
                dynamic_partitions_requests=dynamic_requests,
            )

        return dg.Definitions(sensors=[_prefect_sensor])
