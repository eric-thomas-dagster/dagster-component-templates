"""Kafka Monitor Sensor Component.

Monitors a Kafka topic for new messages and triggers jobs when messages are detected.
Passes message information via run_config to downstream assets.
"""

import json
from typing import List, Optional

from dagster import (
    AssetSelection,
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    Component,
    ComponentLoadContext,
    Definitions,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
    Resolvable,
    Model,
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


# BEGIN run tag text (inlined per component; keep copies identical, see tests/test_message_triggers.py)
def _tag_text(text, max_chars):
    """Text for a run tag: cut to `max_chars`, with a note saying so."""
    text = text.replace("\x00", "")  # Postgres can't store it
    if len(text) <= max_chars:
        return text
    note = f"\n[cut: {len(text)} characters in all]"
    return text[: max_chars - len(note)] + note
# END run tag text


# BEGIN message trigger helpers (inlined per component; keep copies identical, see tests/test_message_triggers.py)
def _message_target(component):
    """What each message starts: (the sensor's own target, the assets to run or None, the run tag for the message or None)."""
    name = f"{type(component).__name__} {component.sensor_name!r}"
    if bool(component.job_name) == bool(component.asset_keys):
        raise ValueError(f"{name}: set {'only one of' if component.job_name else 'either'} job_name or asset_keys.")
    if component.job_name:
        return {"job_name": component.job_name}, None, component.event_payload_tag or None
    keys = [AssetKey.from_user_string(k) for k in component.asset_keys]
    return {"asset_selection": AssetSelection.assets(*keys)}, keys, component.event_payload_tag or "agentic/input"


def _message_run(run_key, text, run_config, assets, tag, max_chars, tags=None):
    """The run one message starts. With `assets` there is no job op to configure, so only the tag carries the message."""
    tags = dict(tags or {})
    if tag:
        tags[tag] = _tag_text(text, max_chars)
    if assets:
        return RunRequest(run_key=run_key, asset_selection=assets, tags=tags)
    return RunRequest(run_key=run_key, run_config=run_config, tags=tags)
# END message trigger helpers


class KafkaMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring a Kafka topic for new messages.

    This sensor polls a Kafka topic for new messages and triggers jobs when
    messages are detected. Message content is passed to downstream assets via
    run_config. Offsets are tracked in the sensor cursor to avoid reprocessing.

    Example:
        ```yaml
        type: dagster_community_components.KafkaMonitorSensorComponent
        attributes:
          sensor_name: kafka_events_sensor
          bootstrap_servers: localhost:9092
          topic: user-events
          group_id: dagster-sensor-group
          job_name: process_kafka_messages_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(
        description="Unique name for this sensor"
    )

    bootstrap_servers: str = Field(
        default="",
        description="Comma-separated list of Kafka broker addresses (e.g., 'broker1:9092,broker2:9092')"
    )

    topic: str = Field(
        description="Name of the Kafka topic to monitor"
    )

    group_id: str = Field(
        description="Kafka consumer group ID for this sensor"
    )

    job_name: Optional[str] = Field(
        default=None,
        description="Name of the job to run for each message. Set this or asset_keys.",
    )

    asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Slash-separated asset keys to run for each message, such as an agent's. Set this or job_name.",
    )

    event_payload_tag: Optional[str] = Field(
        default=None,
        description="Run tag that holds the message as text. With asset_keys it is 'agentic/input' unless set, which "
                    "agentic_pipeline reads as {input}. With job_name no tag is added unless set.",
    )

    max_payload_tag_chars: int = Field(
        default=4000,
        description="Longest event_payload_tag value. A longer message is cut, with a note saying so. Minimum 256.",
        ge=256,
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    max_messages_per_poll: int = Field(
        default=100,
        description="Maximum number of messages to consume per sensor evaluation"
    )

    one_run_per_check: bool = Field(
        default=False,
        description="Start one run for everything a check finds, instead of one run per message. For busy topics, and for runs that read the topic themselves.",
    )

    poll_timeout_seconds: float = Field(
        default=5.0,
        description="Seconds to wait for messages during each poll call"
    )

    security_protocol: str = Field(
        default="PLAINTEXT",
        description="Kafka security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)"
    )

    sasl_mechanism: Optional[str] = Field(
        default=None,
        description="SASL mechanism when using SASL_PLAINTEXT or SASL_SSL (e.g., PLAIN, SCRAM-SHA-256)"
    )

    sasl_username_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the SASL username",
        json_schema_extra={"ui:widget": "env_var"},
    )

    sasl_password_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the SASL password",
        json_schema_extra={"ui:widget": "env_var"},
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Kafka connection in this project. Its login is used instead of the "
            "connection settings here. A resource written in Python with .poll(source, cursor) -> [{id, ts, "
            "source, payload}] also works, and is asked instead."
        ),
    )

    op_name: Optional[str] = Field(
        default="config",
        description="Name of the op to give what happened to, as `{'ops': {op_name: {'config': {...}}}}`. Leave it as 'config' and the run gets it as JSON in its tag sensor/event instead, which works for any job.",
    )

    source_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional asset key (e.g. 'kafka_user_events') to receive an "
            "AssetObservation on every tick that yields new messages. Metadata "
            "includes topic, new_messages, last_event_id, last_event_ts — lets "
            "an observable-source asset in the graph show a live timeline of "
            "message arrivals in the Dagster UI."
        ),
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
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
        return ComponentFormConfig(label='Kafka Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not (self.resource_key or self.bootstrap_servers):
            raise ValueError("kafka_monitor: choose a connection (resource_key) or fill in bootstrap_servers.")
        sensor_name = self.sensor_name
        configured_servers = self.bootstrap_servers
        topic = self.topic
        group_id = self.group_id
        sensor_target, run_assets, message_tag = _message_target(self)
        max_payload_tag_chars = self.max_payload_tag_chars
        minimum_interval_seconds = self.minimum_interval_seconds
        max_messages_per_poll = self.max_messages_per_poll
        poll_timeout_seconds = self.poll_timeout_seconds
        security_protocol = self.security_protocol
        sasl_mechanism = self.sasl_mechanism
        sasl_username_env_var = self.sasl_username_env_var
        sasl_password_env_var = self.sasl_password_env_var
        default_status_str = self.default_status
        resource_key = self.resource_key
        op_name = self.op_name or "config"
        one_run_per_check = self.one_run_per_check
        source_asset_key = self.source_asset_key

        default_status = (
            DefaultSensorStatus.RUNNING
            if default_status_str == "running"
            else DefaultSensorStatus.STOPPED
        )

        required_resource_keys = {resource_key} if resource_key else set()

        _event_cls = AssetMaterialization if self.emit_materialization else AssetObservation

        def _observation(new_messages: int, last_id: Optional[str], last_ts) -> list:
            if not source_asset_key or new_messages == 0:
                return []
            return [
                _event_cls(
                    asset_key=AssetKey.from_user_string(source_asset_key),
                    metadata={
                        "topic": topic,
                        "new_messages": new_messages,
                        "last_event_id": last_id or "",
                        "last_event_ts": str(last_ts) if last_ts is not None else "",
                    },
                )
            ]

        def _together(run_requests, texts, last_id):
            """One run for these messages: what it is given is the list of them."""
            if not one_run_per_check or not run_requests:
                return run_requests
            return [_for_any_job(_message_run(
                run_key=f"{topic}-up-to-{last_id}",
                text=json.dumps(texts, ensure_ascii=False),
                run_config={"ops": {op_name: {"config": {
                    "topic": topic, "new_messages": len(texts), "last_event_id": str(last_id), "messages": texts,
                }}}},
                assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
            ))]

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            **sensor_target,
            required_resource_keys=required_resource_keys,
        )
        def kafka_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that polls a Kafka topic for new messages."""
            import os

            # ── Resource-backed path (demo-mode seam or shared client) ──────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            bootstrap_servers = configured_servers or getattr(connection, "bootstrap_servers", "")
            if resource_key and (connection is None or hasattr(connection, "poll")):
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    events = client.poll(topic, context.cursor)
                except Exception as e:
                    context.log.error(f"resource '{resource_key}'.poll failed: {e}")
                    return SensorResult(skip_reason=f"resource poll failed: {e}")

                run_requests = []
                texts = []
                last_id = context.cursor
                last_ts = None
                for event in events or []:
                    eid = str(event.get("id"))
                    ets = event.get("ts")
                    src = event.get("source", topic)
                    payload = event.get("payload")
                    payload_str = payload if isinstance(payload, str) else json.dumps(payload)
                    texts.append(payload_str)
                    # Try to derive partition/offset from id if formatted "partition-offset"
                    partition_val, offset_val = 0, 0
                    if "-" in eid:
                        p, _, o = eid.rpartition("-")
                        try:
                            partition_val = int(p)
                            offset_val = int(o)
                        except ValueError:
                            pass
                    run_requests.append(
                        _for_any_job(_message_run(
                            run_key=f"{topic}-{eid}",
                            text=payload_str,
                            run_config={
                                "ops": {
                                    op_name: {
                                        "config": {
                                            # Native kafka shape (backward compat)
                                            "topic": topic,
                                            "partition": partition_val,
                                            "offset": offset_val,
                                            "key": "",
                                            "value": payload_str,
                                            "timestamp_ms": ets if isinstance(ets, int) else 0,
                                            "bootstrap_servers": bootstrap_servers,
                                            # Resource-contract shape
                                            "id": eid,
                                            "ts": ets,
                                            "source": src,
                                            "payload": payload_str,
                                        }
                                    }
                                }
                            },
                            assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
                        ))
                    )
                    last_id = eid
                    last_ts = ets

                if run_requests:
                    context.log.info(
                        f"Found {len(run_requests)} new message(s) on topic '{topic}' (via resource '{resource_key}')"
                    )
                    return SensorResult(
                        run_requests=_together(run_requests, texts, last_id),
                        cursor=last_id,
                        asset_events=_observation(len(run_requests), last_id, last_ts),
                    )
                return SensorResult(skip_reason=f"No new messages on topic '{topic}' (via resource '{resource_key}')")

            # ── kafka-python native path ────────────────────────────────────
            try:
                from kafka import KafkaConsumer, TopicPartition
                from kafka.errors import KafkaError  # noqa: F401
            except ImportError:
                return SensorResult(
                    skip_reason="kafka-python is not installed. Run: pip install kafka-python"
                )

            # Build consumer config
            consumer_config = {
                "bootstrap_servers": bootstrap_servers,
                "group_id": group_id,
                "security_protocol": security_protocol,
                "enable_auto_commit": False,
                "auto_offset_reset": "earliest",
                "consumer_timeout_ms": int(poll_timeout_seconds * 1000),
            }

            if sasl_mechanism and connection is None:
                consumer_config["sasl_mechanism"] = sasl_mechanism

                if sasl_username_env_var:
                    username = os.environ.get(sasl_username_env_var)
                    if not username:
                        return SensorResult(
                            skip_reason=f"Environment variable '{sasl_username_env_var}' is not set"
                        )
                    consumer_config["sasl_plain_username"] = username

                if sasl_password_env_var:
                    password = os.environ.get(sasl_password_env_var)
                    if not password:
                        return SensorResult(
                            skip_reason=f"Environment variable '{sasl_password_env_var}' is not set"
                        )
                    consumer_config["sasl_plain_password"] = password

            # Load offset cursor: {"partition_id": offset, ...}
            cursor_data = {}
            if context.cursor:
                try:
                    cursor_data = json.loads(context.cursor)
                except json.JSONDecodeError:
                    context.log.warning("Could not parse cursor, starting from stored offsets")

            run_requests = []
            texts = []
            new_cursor_data = dict(cursor_data)
            last_event_id: Optional[str] = None
            last_event_ts = None

            try:
                if connection is not None:
                    login = ("bootstrap_servers", "security_protocol")  # the connection has its own
                    consumer = connection.get_consumer(**{k: v for k, v in consumer_config.items() if k not in login})
                else:
                    consumer = KafkaConsumer(**consumer_config)

                # Get partition assignment for the topic
                partitions = consumer.partitions_for_topic(topic)
                if partitions is None:
                    consumer.close()
                    return SensorResult(skip_reason=f"Topic '{topic}' not found or no partitions available")

                topic_partitions = [TopicPartition(topic, p) for p in partitions]
                consumer.assign(topic_partitions)

                # Seek to stored offsets (or beginning/end for new partitions)
                for tp in topic_partitions:
                    partition_key = str(tp.partition)
                    if partition_key in cursor_data:
                        # Resume from stored offset
                        consumer.seek(tp, cursor_data[partition_key])
                    else:
                        # New partition — start from earliest
                        consumer.seek_to_beginning(tp)

                # Poll messages up to the max
                messages_consumed = 0
                try:
                    for message in consumer:
                        if messages_consumed >= max_messages_per_poll:
                            break

                        partition_key = str(message.partition)
                        offset = message.offset
                        key = message.key.decode("utf-8", errors="replace") if message.key else ""
                        value = message.value.decode("utf-8", errors="replace") if message.value else ""
                        timestamp_ms = message.timestamp
                        texts.append(value)

                        run_requests.append(
                            _for_any_job(_message_run(
                                run_key=f"{topic}-{message.partition}-{offset}",
                                text=value,
                                run_config={
                                    "ops": {
                                        op_name: {
                                            "config": {
                                                # Native kafka shape (backward compat)
                                                "topic": topic,
                                                "partition": message.partition,
                                                "offset": offset,
                                                "key": key,
                                                "value": value,
                                                "timestamp_ms": timestamp_ms,
                                                "bootstrap_servers": bootstrap_servers,
                                                # Resource-contract shape (parity w/ demo-mode)
                                                "id": f"{message.partition}-{offset}",
                                                "ts": timestamp_ms,
                                                "source": topic,
                                                "payload": value,
                                            }
                                        }
                                    }
                                },
                                assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
                            ))
                        )

                        # Track the next offset to consume (offset + 1)
                        new_cursor_data[partition_key] = offset + 1
                        messages_consumed += 1
                        last_event_id = f"{message.partition}-{offset}"
                        last_event_ts = timestamp_ms

                except StopIteration:
                    # consumer_timeout_ms reached — no more messages
                    pass

                consumer.close()

            except Exception as e:
                context.log.error(f"Error consuming from Kafka topic '{topic}': {e}")
                return SensorResult(skip_reason=f"Error consuming from Kafka: {e}")

            if run_requests:
                context.log.info(f"Found {len(run_requests)} new message(s) on topic '{topic}'")
                return SensorResult(
                    run_requests=_together(run_requests, texts, "_".join(f"{p}-{o}" for p, o in sorted(new_cursor_data.items()))),
                    cursor=json.dumps(new_cursor_data),
                    asset_events=_observation(len(run_requests), last_event_id, last_event_ts),
                )

            return SensorResult(skip_reason=f"No new messages on topic '{topic}'")

        return Definitions(sensors=[kafka_sensor])
