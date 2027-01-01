"""Kafka Observation Sensor Component.

Polls a Kafka topic's end-offsets on a schedule and emits an AssetObservation
tagged with a DataVersion. Downstream AutomationCondition.newly_updated() /
.eager() fires when the DataVersion changes — i.e. when the topic has new
messages relative to the prior tick.

Two operating modes:

- resource_key set (declarative / demo-mode / shared client): sensor calls
  `context.resources.<resource_key>.observe(topic)`. The resource returns a
  dict of the form `{"data_version": "...", **metadata}`. This is the
  preferred contract — it lets you plug in a demo-mode observer or a shared
  admin-client wrapper without touching the sensor.

- resource_key unset (real Kafka broker): sensor constructs a KafkaConsumer
  against `bootstrap_servers`, reads per-partition end-offsets, and derives a
  DataVersion from the sorted `{partition: end_offset}` JSON (repartition-safe).
"""
import json
from typing import Any, Optional

import dagster as dg
from dagster import AssetKey, AssetMaterialization, AssetObservation, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from pydantic import Field


class KafkaObservationSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    sensor_name: str = Field(description="Unique sensor name")
    asset_key: str = Field(description="Asset key of the ExternalKafkaAsset to observe")
    bootstrap_servers: str = Field(default="", description="Comma-separated Kafka broker addresses (ignored when resource_key is set)")
    topic: str = Field(description="Kafka topic name")
    consumer_group: Optional[str] = Field(
        default=None,
        description="Kafka consumer group to watch: each observation also says how many messages it still has to read (consumer_lag)",
    )
    check_interval_seconds: int = Field(default=300, description="Seconds between health checks")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Kafka connection in this project. Its login is used instead of the "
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
        return ComponentFormConfig(label='Kafka Observation Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.resource_key or self.bootstrap_servers):
            raise ValueError("kafka_observation_sensor: choose a connection (resource_key) or fill in bootstrap_servers.")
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
        def _kafka_obs(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if _self.emit_materialization else AssetObservation
            # ── Resource-backed path (preferred) ────────────────────────────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    observed: dict[str, Any] = dict(client.observe(_self.topic, **({"consumer_group": _self.consumer_group} if _self.consumer_group else {})))
                except Exception as e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {e}")
                    return SensorResult(skip_reason=f"resource observe failed: {e}")
                data_version = str(observed.pop("data_version", ""))
                return SensorResult(asset_events=[_event_cls(
                    asset_key=AssetKey.from_user_string(_self.asset_key),
                    metadata=observed,
                    tags={DATA_VERSION_TAG: data_version} if data_version else None,
                )])

            # ── Native kafka-python path ────────────────────────────────────
            try:
                from kafka import KafkaConsumer, TopicPartition
            except ImportError:
                return SensorResult(skip_reason="kafka-python not installed")

            try:
                consumer = KafkaConsumer(bootstrap_servers=_self.bootstrap_servers, group_id=_self.consumer_group, enable_auto_commit=False)
                partitions = consumer.partitions_for_topic(_self.topic) or set()
                tps = [TopicPartition(_self.topic, p) for p in partitions]
                end_offsets = consumer.end_offsets(tps) if tps else {}
                total_messages = sum(end_offsets.values())
                behind = _consumer_lag(consumer, tps, end_offsets, _self.consumer_group)
                consumer.close()
            except Exception as e:
                return SensorResult(skip_reason=f"Offset query failed: {e}")

            # Per-partition offsets → repartition-safe DataVersion.
            offsets_by_partition = {str(tp.partition): int(off) for tp, off in end_offsets.items()}
            data_version = json.dumps(offsets_by_partition, sort_keys=True)

            metadata = {
                "partition_count": len(partitions),
                "total_end_offset": total_messages,
                "topic": _self.topic,
                "bootstrap_servers": _self.bootstrap_servers,
                **behind,
            }
            return SensorResult(asset_events=[_event_cls(
                asset_key=AssetKey.from_user_string(_self.asset_key),
                metadata=metadata,
                tags={DATA_VERSION_TAG: data_version},
            )])

        return dg.Definitions(sensors=[_kafka_obs])


def _consumer_lag(consumer, tps, end_offsets, group) -> dict:
    """How many messages the group still has to read. Nothing confirmed yet, or confirmed messages since deleted: from the first one there is."""
    if not group:
        return {}
    first = consumer.beginning_offsets(tps) if tps else {}
    return {"consumer_group": group, "consumer_lag": int(sum(end_offsets[t] - max(consumer.committed(t) or 0, first[t]) for t in tps))}
