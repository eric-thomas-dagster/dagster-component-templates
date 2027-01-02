"""HuggingFace Space status sensor.

Watches a [HuggingFace Space](https://huggingface.co/spaces) and fires a
Dagster ``RunRequest`` when the Space's stage transitions to ``RUNNING``
(default) — useful for triggering downstream Dagster work after a Space
finishes rebuilding / restarting after a model push.

Polls ``huggingface_hub.HfApi().space_info()`` for the current stage.
Standard Space stages: ``NO_APP_FILE``, ``CONFIG_ERROR``, ``BUILDING``,
``BUILD_ERROR``, ``RUNNING``, ``RUNNING_BUILDING``, ``RUNTIME_ERROR``,
``DELETING``, ``STOPPED``, ``PAUSED``, ``SLEEPING``.
"""

from typing import List, Optional

import dagster as dg
from dagster import (
    AssetMaterialization,
    Component,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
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


# Reference: https://huggingface.co/docs/huggingface_hub/en/package_reference/hf_api#huggingface_hub.SpaceStage
SPACE_TERMINAL_RUNNING = {"RUNNING", "RUNNING_BUILDING"}
SPACE_TERMINAL_FAIL = {"BUILD_ERROR", "CONFIG_ERROR", "NO_APP_FILE", "RUNTIME_ERROR"}
SPACE_TRANSIENT = {"BUILDING", "STOPPED", "PAUSED", "SLEEPING", "DELETING"}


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


class HuggingfaceSpaceStatusSensorComponent(Component, Model, Resolvable):
    """Fire a Dagster RunRequest when a HuggingFace Space reaches a target stage.

    Example (fire on RUNNING after a rebuild):
        ```yaml
        type: dagster_community_components.HuggingfaceSpaceStatusSensorComponent
        attributes:
          sensor_name: space_rebuilt
          space_id: my-org/my-app
          target_stages: ["RUNNING"]
          job_name: downstream_eval_job
          hf_token_env_var: HF_TOKEN
          minimum_interval_seconds: 60
        ```
    """

    sensor_name: str = Field(description="Unique sensor name.")
    space_id: str = Field(
        description="HuggingFace Space id (e.g. 'gradio/hello_world' or 'my-org/my-app').",
    )
    target_stages: Optional[List[str]] = Field(
        default=None,
        description=(
            "Space stages that should trigger a RunRequest. Default: "
            "['RUNNING']. Other valid stages: BUILDING, BUILD_ERROR, "
            "RUNNING_BUILDING, RUNTIME_ERROR, STOPPED, PAUSED, SLEEPING."
        ),
    )
    job_name: str = Field(description="Dagster job to trigger when the Space hits a target stage.")
    asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional Dagster asset key. When set, the sensor also yields "
            "AssetMaterialization(asset_key=...) on each target-stage transition "
            "— which lights up the matching external_huggingface_space asset. "
            "Use '/' separators for nested keys."
        ),
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hugging Face login in this project (a service_login_resource component). It fills in whichever of these are left empty: hf_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hf_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with HF token (required for gated / private Spaces).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    minimum_interval_seconds: int = Field(default=60, description="Seconds between Hub API polls.")
    default_status: str = Field(default="running", description="'running' or 'stopped'.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Huggingface Space Status Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"hf_token_env_var": "secret_env_var"}, service="Hugging Face")
        _self = self
        targets = set(s.upper() for s in (self.target_stages or ["RUNNING"]))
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
        def huggingface_space_status_sensor(context: SensorEvaluationContext, **_resources):
            import os
            try:
                from huggingface_hub import HfApi
            except ImportError:
                return SensorResult(skip_reason="huggingface_hub not installed")

            token = os.environ.get(_self.hf_token_env_var or "", "") or None
            api = HfApi(token=token)

            try:
                info = api.space_info(_self.space_id)
            except Exception as e:
                return SensorResult(skip_reason=f"HfApi.space_info({_self.space_id!r}) failed: {e}")

            runtime = getattr(info, "runtime", None)
            stage = getattr(runtime, "stage", None) if runtime else None
            stage_str = (str(stage).upper() if stage else "(unknown)")
            last_modified = str(getattr(info, "last_modified", ""))

            # Cursor key combines stage + last_modified so a Space that stays in
            # RUNNING but gets re-pushed still fires once.
            cursor_key = f"{stage_str}|{last_modified}"
            prev_cursor = context.cursor or ""

            if stage_str in targets and cursor_key != prev_cursor:
                asset_events = []
                if _self.asset_key:
                    asset_events.append(AssetMaterialization(
                        asset_key=dg.AssetKey(_self.asset_key.split("/")),
                        description=f"HF Space {_self.space_id} → {stage_str}",
                        metadata={
                            "huggingface_space_id": _self.space_id,
                            "huggingface_space_stage": stage_str,
                            "huggingface_space_last_modified": last_modified,
                            "hub_url": dg.MetadataValue.url(f"https://huggingface.co/spaces/{_self.space_id}"),
                        },
                    ))
                return SensorResult(
                    run_requests=[_for_any_job(RunRequest(
                        run_key=cursor_key,
                        run_config={"ops": {"config": {
                            "huggingface_space_id": _self.space_id,
                            "huggingface_space_stage": stage_str,
                            "huggingface_space_last_modified": last_modified,
                        }}},
                    ))],
                    asset_events=asset_events or None,
                    cursor=cursor_key,
                )

            if stage_str in SPACE_TERMINAL_FAIL:
                return SensorResult(skip_reason=f"Space {_self.space_id} in failure stage {stage_str}")

            return SensorResult(skip_reason=f"Space {_self.space_id} stage: {stage_str} (waiting for {targets})")

        return Definitions(sensors=[huggingface_space_status_sensor])
