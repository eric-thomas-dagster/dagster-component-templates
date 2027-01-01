"""MQTT Monitor Sensor Component.

Subscribes to an MQTT broker topic, collects messages for a brief window, and
triggers jobs when messages are received. Passes message information via run_config
to downstream assets.
"""

import json
import threading
import time
from typing import Optional

from dagster import (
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


class MQTTMonitorSensorComponent(Component, Model, Resolvable):
    """Component for subscribing to an MQTT broker topic for new messages.

    This sensor connects to an MQTT broker, subscribes to a topic, collects
    messages for a configurable window, then disconnects. Message content is
    passed to downstream assets via run_config.

    Ideal for IoT sensor data, telemetry pipelines, and device event streams.

    Example:
        ```yaml
        type: dagster_community_components.MQTTMonitorSensorComponent
        attributes:
          sensor_name: mqtt_telemetry_sensor
          broker_host: mqtt.example.com
          topic: sensors/factory/+/temperature
          job_name: process_telemetry_job
          minimum_interval_seconds: 60
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    broker_host: str = Field(default="", description="MQTT broker hostname or IP address")

    topic: str = Field(
        description="MQTT topic to subscribe to. Supports wildcards: + (single level), # (multi-level)"
    )

    job_name: str = Field(description="Name of the job to trigger when messages are received")

    broker_port: int = Field(
        default=1883,
        description="MQTT broker port (default: 1883, TLS: 8883)"
    )

    qos: int = Field(
        default=1,
        description="MQTT Quality of Service level (0=at most once, 1=at least once, 2=exactly once)"
    )

    collect_window_seconds: float = Field(
        default=5.0,
        description="Seconds to listen for messages before disconnecting each evaluation"
    )

    max_messages_per_poll: int = Field(
        default=100,
        description="Maximum number of messages to collect per evaluation"
    )

    client_id: Optional[str] = Field(
        default=None,
        description="A name of its own for this sensor, e.g. 'dagster-orders'. With one, the broker holds messages sent between two looks (needs qos 1 or 2). Without one, only messages sent while the sensor is looking are seen."
    )

    use_tls: bool = Field(default=False, description="Whether to use TLS for the connection")

    username_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the MQTT username",
        json_schema_extra={"ui:widget": "env_var"},
    )

    password_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the MQTT password",
        json_schema_extra={"ui:widget": "env_var"},
    )

    minimum_interval_seconds: int = Field(
        default=60,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of an MQTT connection in this project. Its login is used instead of the "
            "connection settings here."
        ),
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='MQTT Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not (self.resource_key or self.broker_host):
            raise ValueError("mqtt_monitor: choose a connection (resource_key) or fill in broker_host.")
        sensor_name = self.sensor_name
        configured_host = self.broker_host
        topic = self.topic
        job_name = self.job_name
        configured_port = self.broker_port
        qos = self.qos
        collect_window_seconds = self.collect_window_seconds
        max_messages_per_poll = self.max_messages_per_poll
        client_id = self.client_id
        use_tls = self.use_tls
        username_env_var = self.username_env_var
        password_env_var = self.password_env_var
        minimum_interval_seconds = self.minimum_interval_seconds
        default_status_str = self.default_status
        resource_key = self.resource_key

        default_status = (
            DefaultSensorStatus.RUNNING
            if default_status_str == "running"
            else DefaultSensorStatus.STOPPED
        )

        required_resource_keys = {resource_key} if resource_key else set()

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            job_name=job_name,
            required_resource_keys=required_resource_keys,
        )
        def mqtt_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that subscribes to an MQTT topic and collects messages."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            import os
            import uuid

            broker_host = getattr(connection, "broker_host", configured_host)
            broker_port = getattr(connection, "broker_port", configured_port)

            try:
                import paho.mqtt.client as mqtt
            except ImportError:
                return SensorResult(
                    skip_reason="paho-mqtt is not installed. Run: pip install paho-mqtt"
                )

            collected = []
            done_event = threading.Event()

            def on_connect(client, userdata, flags, rc):
                if rc == 0:
                    client.subscribe(topic, qos=qos)
                else:
                    context.log.error(f"MQTT connection failed with code {rc}")
                    done_event.set()

            def on_message(client, userdata, msg):
                payload = msg.payload.decode("utf-8", errors="replace")
                collected.append({
                    "topic": msg.topic,
                    "payload": payload,
                    "qos": msg.qos,
                    "retain": msg.retain,
                    "timestamp_s": time.time(),
                })
                if len(collected) >= max_messages_per_poll:
                    done_event.set()

            cid = client_id or f"dagster-sensor-{uuid.uuid4().hex[:8]}"
            if connection is not None:
                client = connection.get_client(client_id=cid, **({"keep_messages": True} if client_id else {}))
            else:
                client = mqtt.Client(client_id=cid, clean_session=not client_id)

                if use_tls:
                    client.tls_set()

                if username_env_var:
                    username = os.environ.get(username_env_var, "")
                    password = os.environ.get(password_env_var, "") if password_env_var else ""
                    client.username_pw_set(username, password)

            client.on_connect = on_connect
            client.on_message = on_message

            try:
                client.connect(broker_host, broker_port, keepalive=60)
                client.loop_start()
                done_event.wait(timeout=collect_window_seconds)
                client.loop_stop()
                client.disconnect()
            except Exception as e:
                context.log.error(f"Error connecting to MQTT broker {broker_host}:{broker_port}: {e}")
                return SensorResult(skip_reason=f"Error connecting to MQTT broker: {e}")

            run_requests = []
            for i, msg_data in enumerate(collected):
                # Use topic + timestamp as run_key for deduplication
                run_key = f"{msg_data['topic']}-{msg_data['timestamp_s']}-{i}"
                run_requests.append(
                    _for_any_job(RunRequest(
                        run_key=run_key,
                        run_config={
                            "ops": {
                                "config": {
                                    "topic": msg_data["topic"],
                                    "payload": msg_data["payload"],
                                    "qos": msg_data["qos"],
                                    "retain": msg_data["retain"],
                                    "timestamp_s": msg_data["timestamp_s"],
                                    "broker_host": broker_host,
                                }
                            }
                        },
                    ))
                )

            if run_requests:
                context.log.info(f"Collected {len(run_requests)} MQTT message(s) from topic '{topic}'")
                return SensorResult(run_requests=run_requests)

            return SensorResult(skip_reason=f"No MQTT messages received on topic '{topic}'")

        return Definitions(sensors=[mqtt_sensor])
