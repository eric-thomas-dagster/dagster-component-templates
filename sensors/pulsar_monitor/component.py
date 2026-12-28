"""Apache Pulsar Monitor Sensor Component.

Monitors an Apache Pulsar topic for new messages and triggers jobs when messages
are detected. Passes message information via run_config to downstream assets.
Messages are acknowledged after RunRequests are created.
"""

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


class PulsarMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring an Apache Pulsar topic for new messages.

    This sensor creates a durable subscription on a Pulsar topic, receives
    messages up to a configured limit, and triggers jobs when messages are
    detected. Messages are acknowledged after RunRequests are created.

    Example:
        ```yaml
        type: dagster_community_components.PulsarMonitorSensorComponent
        attributes:
          sensor_name: pulsar_events_sensor
          service_url: pulsar://localhost:6650
          topic: persistent://public/default/events
          subscription_name: dagster-sensor-sub
          job_name: process_pulsar_messages_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    service_url: str = Field(
        default="",
        description="Pulsar service URL (e.g., 'pulsar://localhost:6650' or 'pulsar+ssl://host:6651')"
    )

    topic: str = Field(
        description="Pulsar topic name (e.g., 'persistent://public/default/my-topic')"
    )

    subscription_name: str = Field(
        description="Durable subscription name. Pulsar tracks the position per subscription."
    )

    job_name: str = Field(description="Name of the job to trigger when messages are detected")

    subscription_type: str = Field(
        default="Shared",
        description="Subscription type: Exclusive, Shared, Failover, or Key_Shared"
    )

    max_messages_per_poll: int = Field(
        default=100,
        description="Maximum number of messages to consume per evaluation"
    )

    receive_timeout_ms: int = Field(
        default=5000,
        description="Milliseconds to wait for each message before stopping the poll"
    )

    jwt_token_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing a JWT auth token",
        json_schema_extra={"ui:widget": "env_var"},
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Pulsar connection in this project. Its login is used instead of the "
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
        return ComponentFormConfig(label='Pulsar Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not (self.resource_key or self.service_url):
            raise ValueError("pulsar_monitor: choose a connection (resource_key) or fill in service_url.")
        sensor_name = self.sensor_name
        service_url = self.service_url
        topic = self.topic
        subscription_name = self.subscription_name
        job_name = self.job_name
        subscription_type = self.subscription_type
        max_messages_per_poll = self.max_messages_per_poll
        receive_timeout_ms = self.receive_timeout_ms
        jwt_token_env_var = self.jwt_token_env_var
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
        def pulsar_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that monitors an Apache Pulsar topic for new messages."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            import os

            try:
                import pulsar
            except ImportError:
                return SensorResult(
                    skip_reason="pulsar-client is not installed. Run: pip install pulsar-client"
                )

            # Build auth if JWT token is provided
            auth = None
            if jwt_token_env_var and connection is None:
                token = os.environ.get(jwt_token_env_var)
                if not token:
                    return SensorResult(
                        skip_reason=f"Environment variable '{jwt_token_env_var}' is not set"
                    )
                auth = pulsar.AuthenticationToken(token)

            sub_type_map = {
                "Exclusive": pulsar.ConsumerType.Exclusive,
                "Shared": pulsar.ConsumerType.Shared,
                "Failover": pulsar.ConsumerType.Failover,
                "Key_Shared": pulsar.ConsumerType.KeyShared,
            }
            consumer_type = sub_type_map.get(subscription_type, pulsar.ConsumerType.Shared)

            client = None
            consumer = None
            run_requests = []

            try:
                client = pulsar.Client(service_url, authentication=auth) if connection is None else connection.get_client()
                consumer = client.subscribe(
                    topic=topic,
                    subscription_name=subscription_name,
                    consumer_type=consumer_type,
                )

                for _ in range(max_messages_per_poll):
                    try:
                        msg = consumer.receive(timeout_millis=receive_timeout_ms)
                    except Exception:
                        break  # Timeout — no more messages

                    message_id = str(msg.message_id())
                    data = msg.data().decode("utf-8", errors="replace")
                    publish_time = msg.publish_timestamp()
                    event_time = msg.event_timestamp()
                    partition_key = msg.partition_key() or ""
                    properties = dict(msg.properties())

                    run_requests.append(
                        _for_any_job(RunRequest(
                            run_key=f"{topic}-{message_id}",
                            run_config={
                                "ops": {
                                    "config": {
                                        "topic": topic,
                                        "message_id": message_id,
                                        "data": data,
                                        "publish_timestamp_ms": publish_time,
                                        "event_timestamp_ms": event_time,
                                        "partition_key": partition_key,
                                        "properties": str(properties),
                                        "subscription": subscription_name,
                                    }
                                }
                            },
                        ))
                    )

                    consumer.acknowledge(msg)

            except Exception as e:
                context.log.error(f"Error reading from Pulsar topic '{topic}': {e}")
                return SensorResult(skip_reason=f"Error reading from Pulsar: {e}")
            finally:
                if consumer:
                    consumer.close()
                if client:
                    client.close()

            if run_requests:
                context.log.info(f"Received {len(run_requests)} message(s) from Pulsar topic '{topic}'")
                return SensorResult(run_requests=run_requests)

            return SensorResult(skip_reason=f"No new messages on Pulsar topic '{topic}'")

        return Definitions(sensors=[pulsar_sensor])
