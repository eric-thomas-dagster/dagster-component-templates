"""Event Hubs Observation Sensor Component."""
from typing import Optional
import dagster as dg
import json
from dagster import AssetKey, AssetMaterialization, AssetObservation, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from pydantic import Field

class EventHubsObservationSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    sensor_name: str = Field(description="Unique sensor name")
    asset_key: str = Field(description="Asset key of the ExternalEventHubsAsset to observe")
    namespace: str = Field(default="", description="Azure Event Hubs namespace")
    eventhub_name: str = Field(description="Event Hub name")
    connection_string_env_var: Optional[str] = Field(default=None, description="Env var with connection string", json_schema_extra={"ui:widget": "env_var"})
    check_interval_seconds: int = Field(default=300, description="Seconds between health checks")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of an Event Hubs connection in this project. Its login is used instead of "
            "the connection settings here. A resource written in Python with .observe(source) -> "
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
        return ComponentFormConfig(label='Event Hubs Observation Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.resource_key or self.namespace or self.connection_string_env_var):
            raise ValueError("eventhubs_observation_sensor: choose a connection (resource_key) or fill in namespace or connection_string_env_var.")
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
        def _eventhubs_obs(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if _self.emit_materialization else AssetObservation
            # ── Resource-backed path (v0.10.46) ─────────────────────────────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                _rk_client = connection
                if _rk_client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    _rk_observed = dict(_rk_client.observe(f'{_self.namespace}/{_self.eventhub_name}'))
                except Exception as _rk_e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {_rk_e}")
                    return SensorResult(skip_reason=f"resource observe failed: {_rk_e}")
                _rk_dv = str(_rk_observed.pop("data_version", ""))
                return SensorResult(asset_events=[_event_cls(
                    asset_key=AssetKey.from_user_string(_self.asset_key),
                    metadata=_rk_observed,
                    tags={DATA_VERSION_TAG: _rk_dv} if _rk_dv else None,
                )])
            try:
                from azure.eventhub import EventHubConsumerClient
            except ImportError:
                return SensorResult(skip_reason="azure-eventhub not installed")

            try:
                if connection is not None:
                    client = connection.get_consumer_client(_self.eventhub_name)
                elif _self.connection_string_env_var:
                    import os
                    conn_str = os.environ.get(_self.connection_string_env_var, "")
                    client = EventHubConsumerClient.from_connection_string(
                        conn_str, consumer_group="$Default", eventhub_name=_self.eventhub_name)
                else:
                    from azure.identity import DefaultAzureCredential
                    fully_qualified_namespace = f"{_self.namespace}.servicebus.windows.net"
                    client = EventHubConsumerClient(
                        fully_qualified_namespace=fully_qualified_namespace,
                        eventhub_name=_self.eventhub_name,
                        consumer_group="$Default",
                        credential=DefaultAzureCredential(),
                    )
            except Exception as e:
                return SensorResult(skip_reason=f"Connect failed: {e}")

            try:
                partition_ids = client.get_partition_ids()
                partition_count = len(partition_ids)
                props = []
                for pid in partition_ids:
                    try:
                        p = client.get_partition_properties(pid)
                        props.append(p)
                    except Exception:
                        pass
                client.close()
            except Exception as e:
                return SensorResult(skip_reason=f"GetPartitions failed: {e}")

            last_seq = max((p.get("last_enqueued_sequence_number", 0) for p in props), default=0)
            metadata = {
                "partition_count": partition_count,
                "max_last_enqueued_sequence_number": last_seq,
                # every partition counts on its own: the highest number alone misses events in the others
                "last_enqueued_sequence_numbers": {str(p.get("id", i)): p.get("last_enqueued_sequence_number", 0) for i, p in enumerate(props)},
                "eventhub_name": _self.eventhub_name,
                "namespace": _self.namespace or getattr(connection, "fully_qualified_namespace", ""),
            }
            return SensorResult(asset_events=[_event_cls(
                asset_key=AssetKey.from_user_string(_self.asset_key),
                metadata=metadata,
                tags={DATA_VERSION_TAG: json.dumps(metadata, sort_keys=True, default=str)},
            )])

        return dg.Definitions(sensors=[_eventhubs_obs])
