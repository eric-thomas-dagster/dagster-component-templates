"""Pulsar Observation Sensor Component."""
from typing import Optional
import dagster as dg
import json
from dagster import AssetKey, AssetMaterialization, AssetObservation, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from pydantic import Field

class PulsarObservationSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    sensor_name: str = Field(description="Unique sensor name")
    asset_key: str = Field(description="Asset key of the ExternalPulsarAsset to observe")
    service_url: str = Field(default="", description="Pulsar service URL")
    topic: str = Field(description="Pulsar topic name")
    admin_url: Optional[str] = Field(default=None, description="Pulsar admin URL (default: HTTP port of service_url)")
    jwt_token_env_var: Optional[str] = Field(default=None, description="Env var with JWT auth token", json_schema_extra={"ui:widget": "env_var"})
    check_interval_seconds: int = Field(default=300, description="Seconds between health checks")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Pulsar connection in this project. Its login is used instead of the "
            "connection settings here. A resource written in Python with .observe(source) -> "
            "{'data_version': ..., **metadata} also works, and is asked instead."
        ),
    )

    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster UI "
            "and downstream AutomationCondition.eager() fires naturally on "
            "parent updates. When False, emit AssetObservation — free of "
            "Dagster+ credit charges, but the target asset renders as "
            "observed-external (dashed border, gray) and downstream "
            "conditions that gate on ~any_deps_missing() (including "
            "eager()) will not fire. Both event types carry the same "
            "dagster/data_version tag."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Pulsar Observation Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.resource_key or self.service_url):
            raise ValueError("pulsar_observation_sensor: choose a connection (resource_key) or fill in service_url.")
        _self = self
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.check_interval_seconds,
            required_resource_keys=required_resource_keys,
            asset_selection=dg.AssetSelection.keys(
                dg.AssetKey.from_user_string(_self.asset_key)
            ),
        )
        def _pulsar_obs(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if _self.emit_materialization else AssetObservation
            # ── Resource-backed path (v0.10.46) ─────────────────────────────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                _rk_client = connection
                if _rk_client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    _rk_observed = dict(_rk_client.observe(_self.topic))
                except Exception as _rk_e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {_rk_e}")
                    return SensorResult(skip_reason=f"resource observe failed: {_rk_e}")
                _rk_dv = str(_rk_observed.pop("data_version", ""))
                return SensorResult(asset_events=[_event_cls(
                    asset_key=AssetKey.from_user_string(_self.asset_key),
                    metadata=_rk_observed,
                    tags={DATA_VERSION_TAG: _rk_dv} if _rk_dv else None,
                )])
            import os, urllib.request, json as _json
            # Use Pulsar admin REST API to get topic stats
            service_url = getattr(connection, "service_url", _self.service_url)
            admin_url = getattr(connection, "admin_url", "") or _self.admin_url
            if not admin_url:
                # Derive admin URL from service URL
                admin_url = service_url.replace("pulsar://", "http://").replace("pulsar+ssl://", "https://")
                # Replace broker port 6650 with admin port 8080
                admin_url = admin_url.replace(":6650", ":8080").replace(":6651", ":8443")

            # Build topic REST path: persistent/public/default/my-topic
            topic = _self.topic
            if topic.startswith("persistent://") or topic.startswith("non-persistent://"):
                # persistent://public/default/my-topic -> admin/v2/persistent/public/default/my-topic/stats
                scheme_end = topic.index("://") + 3
                rest_path = topic[topic.index("://") - len(topic.split("://")[0]):].lstrip("://")
                # simpler: strip scheme
                parts = topic.replace("persistent://", "").replace("non-persistent://", "")
                kind = "persistent" if "persistent://" in topic else "non-persistent"
                stats_url = f"{admin_url}/admin/v2/{kind}/{parts}/stats"
            else:
                stats_url = f"{admin_url}/admin/v2/persistent/public/default/{topic}/stats"

            headers = {}
            token = os.environ.get(_self.jwt_token_env_var or "", "") if connection is None else connection.jwt_token
            if token:
                headers["Authorization"] = f"Bearer {token}"

            metadata = {"topic": _self.topic, "service_url": service_url}
            try:
                req = urllib.request.Request(stats_url, headers=headers)
                with urllib.request.urlopen(req, timeout=10) as resp:
                    stats = _json.loads(resp.read())
                metadata["producer_count"] = stats.get("producersCount", 0)
                metadata["subscription_count"] = stats.get("subscriptionsCount", 0)
                metadata["msg_rate_in"] = stats.get("msgRateIn", 0.0)
                metadata["storage_size_bytes"] = stats.get("storageSize", 0)
            except Exception as e:
                context.log.warning(f"Could not fetch Pulsar stats: {e}")

            return SensorResult(asset_events=[_event_cls(
                asset_key=AssetKey.from_user_string(_self.asset_key),
                metadata=metadata,
                tags={DATA_VERSION_TAG: json.dumps(metadata, sort_keys=True, default=str)},
            )])

        return dg.Definitions(sensors=[_pulsar_obs])
