"""RabbitMQ Monitor Sensor Component.

Polls a RabbitMQ queue for new messages and triggers jobs when messages are received.
Passes message information via run_config to downstream assets. Messages are
acknowledged after RunRequests are created.
"""

import uuid
from typing import List, Optional

from dagster import (
    AssetKey,
    AssetSelection,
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


class RabbitMQMonitorSensorComponent(Component, Model, Resolvable):
    """Component for polling a RabbitMQ queue for new messages.

    This sensor uses basic_get to poll a RabbitMQ queue without holding a
    persistent consumer connection. Messages are acknowledged after RunRequests
    are created.

    Example:
        ```yaml
        type: dagster_community_components.RabbitMQMonitorSensorComponent
        attributes:
          sensor_name: rabbitmq_events_sensor
          host: localhost
          queue_name: data-ingestion-queue
          job_name: process_rabbitmq_messages_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    host: str = Field(default="", description="RabbitMQ broker hostname or IP address")

    queue_name: str = Field(description="Name of the RabbitMQ queue to monitor")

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

    port: int = Field(default=5672, description="RabbitMQ AMQP port (default: 5672, TLS: 5671)")

    virtual_host: str = Field(default="/", description="RabbitMQ virtual host")

    username_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the RabbitMQ username",
        json_schema_extra={"ui:widget": "env_var"},
    )

    password_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the RabbitMQ password",
        json_schema_extra={"ui:widget": "env_var"},
    )

    use_tls: bool = Field(default=False, description="Whether to use TLS for the connection")

    max_messages_per_poll: int = Field(
        default=100,
        description="Maximum number of messages to consume per evaluation"
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a RabbitMQ connection in this project. Its login is used instead of the "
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
        return ComponentFormConfig(label='Rabbit MQ Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not (self.resource_key or self.host):
            raise ValueError("rabbitmq_monitor: choose a connection (resource_key) or fill in host.")
        sensor_name = self.sensor_name
        host = self.host
        queue_name = self.queue_name
        sensor_target, run_assets, message_tag = _message_target(self)
        max_payload_tag_chars = self.max_payload_tag_chars
        port = self.port
        virtual_host = self.virtual_host
        username_env_var = self.username_env_var
        password_env_var = self.password_env_var
        use_tls = self.use_tls
        max_messages_per_poll = self.max_messages_per_poll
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
            **sensor_target,
            required_resource_keys=required_resource_keys,
        )
        def rabbitmq_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that polls a RabbitMQ queue for new messages."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            import os
            import ssl

            try:
                import pika
            except ImportError:
                return SensorResult(skip_reason="pika is not installed. Run: pip install pika")

            if connection is None:
                # Resolve credentials
                username = os.environ.get(username_env_var, "guest") if username_env_var else "guest"
                password = os.environ.get(password_env_var, "guest") if password_env_var else "guest"

                credentials = pika.PlainCredentials(username, password)
                params = pika.ConnectionParameters(
                    host=host,
                    port=port,
                    virtual_host=virtual_host,
                    credentials=credentials,
                    ssl_options=pika.SSLOptions(ssl.create_default_context(), host) if use_tls else None,
                    connection_attempts=2,
                    retry_delay=1,
                )

            run_requests = []
            channel = None
            opened = None

            try:
                opened = pika.BlockingConnection(params) if connection is None else connection.get_connection()
                channel = opened.channel()

                for _ in range(max_messages_per_poll):
                    method_frame, properties, body = channel.basic_get(
                        queue=queue_name, auto_ack=False
                    )
                    if method_frame is None:
                        break  # Queue is empty

                    delivery_tag = method_frame.delivery_tag
                    routing_key = method_frame.routing_key
                    exchange = method_frame.exchange
                    message_id = getattr(properties, "message_id", "") or ""
                    content_type = getattr(properties, "content_type", "") or ""
                    body_str = body.decode("utf-8", errors="replace") if body else ""

                    run_key = message_id if message_id else f"{queue_name}-{delivery_tag}"
                    if run_assets and not message_id:
                        # delivery_tag starts at 1 again on every tick, and Dagster skips a run_key it has seen.
                        run_key = f"{queue_name}-{uuid.uuid4().hex}"
                    run_requests.append(
                        _for_any_job(_message_run(
                            run_key=run_key,
                            text=body_str,
                            run_config={
                                "ops": {
                                    "config": {
                                        "queue": queue_name,
                                        "routing_key": routing_key,
                                        "exchange": exchange,
                                        "message_id": message_id,
                                        "body": body_str,
                                        "content_type": content_type,
                                    }
                                }
                            },
                            assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
                        ))
                    )

                    channel.basic_ack(delivery_tag=delivery_tag)

            except Exception as e:
                context.log.error(f"Error polling RabbitMQ queue '{queue_name}' on {getattr(connection, 'host', host)}: {e}")
                return SensorResult(skip_reason=f"Error polling RabbitMQ: {e}")
            finally:
                if opened and not opened.is_closed:
                    opened.close()

            if run_requests:
                context.log.info(f"Received {len(run_requests)} message(s) from RabbitMQ queue '{queue_name}'")
                return SensorResult(run_requests=run_requests)

            return SensorResult(skip_reason=f"No messages in RabbitMQ queue '{queue_name}'")

        return Definitions(sensors=[rabbitmq_sensor])
