"""DagsterRunsToInfluxdbSensorComponent.

Listen to Dagster run lifecycle events (succeeded / failed) and write
metrics to InfluxDB 2.x / 3.x via the `/api/v2/write` line-protocol
endpoint on each event. Also works against AWS Timestream for InfluxDB
— same SDK, same wire protocol.

Line-protocol shape per push:

    dagster_run,job_name=<name>,status=<success|failure>,location=<label> \
      duration_seconds=<float>,run_id="<uuid>",finished_ts=<int>i \
      <unix_nanos>

Tags: `job_name`, `status`, `location` (low-cardinality, indexed).
Fields: `duration_seconds`, `run_id`, `finished_ts`.

Pairs with:
  - `influxdb_resource` / `dataframe_to_influxdb` (data-plane sink)
"""
import os
from typing import List, Optional

import dagster as dg
from pydantic import Field


def _escape_lp(value: str) -> str:
    """InfluxDB line-protocol escape: spaces / commas / equals in tag values."""
    return value.replace(" ", r"\ ").replace(",", r"\,").replace("=", r"\=")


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


class DagsterRunsToInfluxdbSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Push Dagster run lifecycle metrics to InfluxDB 2.x / 3.x as line protocol.

    Example:

        ```yaml
        type: dagster_community_components.DagsterRunsToInfluxdbSensorComponent
        attributes:
          sensor_name: dagster_runs_to_influxdb
          base_url_env_var: INFLUX_URL      # e.g. http://localhost:8086
          token_env_var: INFLUX_TOKEN
          org: my-org
          bucket: dagster-runs
          measurement: dagster_run
          location_label: prod-east
        ```
    """

    sensor_name: str = Field(description="Dagster sensor name.")
    base_url_env_var: str = Field(description="Env var with InfluxDB base URL (e.g. http://localhost:8086).", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a InfluxDB connection in this project (a influxdb_resource component). It fills in whichever of these are left empty: token_env_var, org.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    token_env_var: Optional[str] = Field(default=None, description="Env var with the InfluxDB write token.", json_schema_extra={"ui:widget": "env_var"})
    org: Optional[str] = Field(default=None, description="InfluxDB org name (URL query param).")
    bucket: str = Field(description="Destination bucket for the metrics.")
    measurement: str = Field(default="dagster_run", description="InfluxDB measurement name.")
    location_label: str = Field(
        default="default",
        description="Free-form low-cardinality tag — usually the Dagster deployment / region.",
    )
    monitor_jobs: Optional[List[str]] = Field(
        default=None,
        description="If set, only emit metrics for these Dagster job names. None = all.",
    )
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    request_timeout_seconds: int = Field(default=15, ge=1)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Runs To Influxdb Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"token_env_var": "token_env_var", "org": "org"}, required=["token_env_var", "org"])
        _self = self

        @dg.run_status_sensor(
            name=self.sensor_name,
            run_status=dg.DagsterRunStatus.SUCCESS,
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
            default_status=(
                dg.DefaultSensorStatus.RUNNING
                if self.default_status.upper() == "RUNNING"
                else dg.DefaultSensorStatus.STOPPED
            ),
        )
        def _on_failure(context: dg.RunStatusSensorContext):
            _self._push_run(context, status="failure")

        return dg.Definitions(sensors=[_on_success, _on_failure])

    def _push_run(self, context: "dg.RunStatusSensorContext", status: str) -> None:
        try:
            import requests
        except ImportError:
            context.log.warning("requests not installed — skipping InfluxDB push.")
            return

        base_url = os.environ.get(self.base_url_env_var, "")
        token = os.environ.get(self.token_env_var, "")
        if not (base_url and token):
            context.log.warning(
                f"{self.base_url_env_var} / {self.token_env_var} not set — skipping push."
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
            import time
            duration_seconds = max(0.0, time.time() - float(start_time))

        finished_ts = int(end_time or 0)
        # Line protocol timestamp = unix nanos. Use end_time when available.
        ts_nanos = (finished_ts or int(__import__("time").time())) * 1_000_000_000

        tags = (
            f"job_name={_escape_lp(job_name)},"
            f"status={_escape_lp(status)},"
            f"location={_escape_lp(self.location_label)}"
        )
        fields = (
            f"duration_seconds={duration_seconds},"
            f'run_id="{run.run_id}",'
            f"finished_ts={finished_ts}i"
        )
        line = f"{_escape_lp(self.measurement)},{tags} {fields} {ts_nanos}\n"

        url = f"{base_url.rstrip('/')}/api/v2/write"
        headers = {
            "Authorization": f"Token {token}",
            "Content-Type": "text/plain; charset=utf-8",
        }
        params = {"org": self.org, "bucket": self.bucket, "precision": "ns"}
        try:
            resp = requests.post(
                url,
                data=line.encode("utf-8"),
                headers=headers,
                params=params,
                timeout=self.request_timeout_seconds,
            )
            resp.raise_for_status()
            context.log.info(
                f"Pushed Dagster run metrics → InfluxDB "
                f"for {job_name} status={status} duration={duration_seconds:.2f}s"
            )
        except Exception as exc:
            context.log.warning(f"Failed to push Dagster run metrics to InfluxDB: {exc}")
