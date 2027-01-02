"""VictoriaMetricsCardinalitySensorComponent.

Poll VictoriaMetrics's `/api/v1/status/tsdb` cardinality stats and emit a
RunRequest (or SkipReason with detail) when total series cardinality
crosses a configurable threshold.

VictoriaMetrics, like Prometheus, performs poorly past ~10M active
series — runaway cardinality is typically the first sign of a misnamed
label (think `user_id` tag instead of field). This sensor surfaces
that *before* it bites query latency.

Endpoint:
  GET {base_url}/api/v1/status/tsdb?topN={topN}
  → {
      "status": "ok",
      "data": {
        "totalSeries": <int>,
        "totalLabelValuePairs": <int>,
        "seriesCountByMetricName": [{"name":..., "value":...}, ...],
        "labelValueCountByLabelName": [{"name":..., "value":...}, ...]
      }
    }

Sensor states:
  - cardinality < threshold_series  → SkipReason with current count
  - cardinality ≥ threshold_series  → RunRequest (if target_job_name set)
                                       OR SkipReason with WARN-prefix
                                       (so it's visible in the UI even
                                       without a target job).

Docs:
  https://docs.victoriametrics.com/single-server-victoriametrics/#tsdb-stats
"""
import json
import os
from typing import Optional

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


class VictoriaMetricsCardinalitySensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Watch VM series cardinality; emit RunRequest or warning SkipReason past threshold.

    Example (watch + alert without a target job):

        ```yaml
        type: dagster_community_components.VictoriaMetricsCardinalitySensorComponent
        attributes:
          sensor_name: vm_high_cardinality_watch
          base_url_env_var: VM_BASE_URL
          threshold_series: 1000000      # warn past 1M series
          interval_seconds: 300          # poll every 5 min
        ```

    Example (trigger a remediation job when cardinality spikes):

        ```yaml
        type: dagster_community_components.VictoriaMetricsCardinalitySensorComponent
        attributes:
          sensor_name: vm_cardinality_alert
          base_url_env_var: VM_BASE_URL
          threshold_series: 5000000
          target_job_name: my_cardinality_drop_job
          interval_seconds: 60
        ```
    """

    sensor_name: str = Field(description="Dagster sensor name.")
    interval_seconds: int = Field(default=300, ge=10, description="Sensor poll interval in seconds.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")

    base_url_env_var: str = Field(
        default="VM_BASE_URL",
        description="Env var with VictoriaMetrics base URL (e.g. http://localhost:8428).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a VictoriaMetrics connection in this project (a victoriametrics_resource component). It fills in whichever of these are left empty: bearer_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    bearer_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with bearer token (for vmauth-fronted clusters).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    threshold_series: int = Field(
        default=1_000_000,
        ge=1,
        description="Series-count threshold. When totalSeries crosses this, fire RunRequest (or warning SkipReason).",
    )
    top_n_metrics: int = Field(
        default=10,
        ge=1,
        le=100,
        description="topN metrics by cardinality to surface in the sensor evaluation. Surfaced via SkipReason/RunRequest tags.",
    )

    target_job_name: Optional[str] = Field(
        default=None,
        description="If set, emit a RunRequest against this job when threshold is breached. If None, just SkipReason with the warning detail.",
    )
    target_job_tags: Optional[dict] = Field(
        default=None,
        description="Tags to attach to the RunRequest's run config.",
    )

    request_timeout_seconds: int = Field(default=30, ge=1)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Victoria Metrics Cardinality Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"bearer_token_env_var": "bearer_token_env_var"})
        _self = self

        @dg.sensor(
            name=self.sensor_name,
            minimum_interval_seconds=self.interval_seconds,
            default_status=(
                dg.DefaultSensorStatus.RUNNING
                if self.default_status.upper() == "RUNNING"
                else dg.DefaultSensorStatus.STOPPED
            ),
            job_name=self.target_job_name,
        )
        def _the_sensor(context: dg.SensorEvaluationContext):
            try:
                import requests
            except ImportError:
                raise ImportError("victoriametrics_cardinality_sensor requires `requests`")

            base_url = os.environ.get(_self.base_url_env_var, "")
            if not base_url:
                return dg.SkipReason(
                    f"{_self.base_url_env_var} not set — cannot poll VM."
                )
            base_url = base_url.rstrip("/")
            headers = {}
            if _self.bearer_token_env_var and os.environ.get(_self.bearer_token_env_var):
                headers["Authorization"] = f"Bearer {_require_env(_self.bearer_token_env_var)}"

            try:
                resp = requests.get(
                    f"{base_url}/api/v1/status/tsdb",
                    params={"topN": _self.top_n_metrics},
                    headers=headers,
                    timeout=_self.request_timeout_seconds,
                )
                resp.raise_for_status()
                payload = resp.json()
            except Exception as exc:
                return dg.SkipReason(f"VM cardinality poll failed: {exc}")

            data = payload.get("data") or {}
            total_series = int(data.get("totalSeries") or 0)
            total_label_pairs = int(data.get("totalLabelValuePairs") or 0)
            top_metrics = data.get("seriesCountByMetricName") or []

            # Persist last-seen total in cursor for delta visibility.
            prior = json.loads(context.cursor) if context.cursor else {}
            prior_total = int(prior.get("totalSeries") or 0)
            new_cursor = json.dumps({"totalSeries": total_series})

            # Use top metric names + counts as compact context.
            top_summary = ", ".join(
                f"{m.get('name')}={m.get('value')}"
                for m in top_metrics[: min(5, _self.top_n_metrics)]
            )
            common = (
                f"totalSeries={total_series:,} "
                f"(Δ={total_series - prior_total:+,} vs last poll) "
                f"totalLabelPairs={total_label_pairs:,} "
                f"top5: {top_summary}"
            )

            if total_series < _self.threshold_series:
                context.update_cursor(new_cursor)
                return dg.SkipReason(f"OK below threshold ({_self.threshold_series:,}). {common}")

            context.update_cursor(new_cursor)
            if _self.target_job_name:
                run_key = f"cardinality_breach_{total_series}"
                return dg.RunRequest(
                    run_key=run_key,
                    tags={
                        **(_self.target_job_tags or {}),
                        "vm/cardinality_total_series": str(total_series),
                        "vm/cardinality_total_label_pairs": str(total_label_pairs),
                    },
                )
            # No target job — surface as a warning SkipReason (UI-visible).
            return dg.SkipReason(f"WARN: cardinality ≥ threshold ({_self.threshold_series:,}). {common}")

        return dg.Definitions(sensors=[_the_sensor])
