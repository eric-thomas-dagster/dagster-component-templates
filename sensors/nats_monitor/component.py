"""NATS JetStream Monitor Sensor Component.

Monitors a NATS JetStream consumer for new messages and triggers jobs when
messages are detected. Passes message information via run_config to downstream
assets. Messages are acknowledged after RunRequests are created.
"""

import os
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


# BEGIN nats connect (inlined per component; keep copies identical, see tests/test_table_write_options.py)
async def _connect_nats(options):
    """nats.connect, but giving up with the server's reason. By itself it goes on trying a wrong password for minutes."""
    import nats

    said = []

    async def note(error):
        said.append(str(error) or type(error).__name__)

    try:
        return await nats.connect(**{"max_reconnect_attempts": 2, "reconnect_time_wait": 1, "connect_timeout": 10, "error_cb": note, **options})
    except Exception as e:
        raise ConnectionError(f"Could not connect to NATS: {said[-1] if said else e}") from e
# END nats connect


class NATSMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring a NATS JetStream consumer for new messages.

    This sensor fetches messages from a durable JetStream consumer and triggers
    jobs when messages are detected. Messages are acknowledged after RunRequests
    are created. JetStream tracks consumer position server-side.

    Example:
        ```yaml
        type: dagster_community_components.NATSMonitorSensorComponent
        attributes:
          sensor_name: nats_events_sensor
          servers: nats://localhost:4222
          stream_name: EVENTS
          consumer_name: dagster-sensor
          job_name: process_nats_messages_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    servers: str = Field(
        default="",
        description="Comma-separated NATS server URLs (e.g., 'nats://localhost:4222')"
    )

    stream_name: str = Field(description="JetStream stream name")

    consumer_name: str = Field(
        description="Durable JetStream consumer name. Must be pre-created on the server."
    )

    job_name: str = Field(description="Name of the job to trigger when messages are detected")

    subject_filter: Optional[str] = Field(
        default=None,
        description="Optional subject filter to scope which messages are processed"
    )

    max_messages_per_poll: int = Field(
        default=100,
        description="Maximum number of messages to fetch per evaluation"
    )

    fetch_timeout_seconds: float = Field(
        default=5.0,
        description="Seconds to wait for messages during each fetch call"
    )

    credentials_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the path to a NATS .creds file",
        json_schema_extra={"ui:widget": "env_var"},
    )

    jwt_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing a NATS JWT token",
        json_schema_extra={"ui:widget": "env_var"},
    )

    nkey_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing a NATS NKey seed",
        json_schema_extra={"ui:widget": "env_var"},
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a NATS connection in this project. Its login is used instead of the "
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
        return ComponentFormConfig(label='NATS Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not (self.resource_key or self.servers):
            raise ValueError("nats_monitor: choose a connection (resource_key) or fill in servers.")
        sensor_name = self.sensor_name
        servers = self.servers
        stream_name = self.stream_name
        consumer_name = self.consumer_name
        job_name = self.job_name
        subject_filter = self.subject_filter
        max_messages_per_poll = self.max_messages_per_poll
        fetch_timeout_seconds = self.fetch_timeout_seconds
        credentials_env_var = self.credentials_env_var
        jwt_env_var = self.jwt_env_var
        nkey_env_var = self.nkey_env_var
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
        def nats_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that fetches messages from a NATS JetStream consumer."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            import asyncio

            try:
                import nats
            except ImportError:
                return SensorResult(
                    skip_reason="nats-py is not installed. Run: pip install nats-py"
                )

            if connection is not None:
                connect_kwargs = connection.connect_options()
            else:
                connect_kwargs = {"servers": [s.strip() for s in servers.split(",")]}
                if credentials_env_var:
                    creds_path = os.environ.get(credentials_env_var)
                    if not creds_path:
                        return SensorResult(
                            skip_reason=f"Environment variable '{credentials_env_var}' is not set"
                        )
                    connect_kwargs["user_credentials"] = creds_path
                elif jwt_env_var and nkey_env_var:
                    from nats.aio.client import RawCredentials

                    connect_kwargs["user_credentials"] = RawCredentials(
                        f"-----BEGIN NATS USER JWT-----\n{os.environ.get(jwt_env_var, '')}\n------END NATS USER JWT------\n\n"
                        f"-----BEGIN USER NKEY SEED-----\n{os.environ.get(nkey_env_var, '')}\n------END USER NKEY SEED------\n"
                    )

            run_requests = []

            async def fetch_messages():
                nc = await _connect_nats(connect_kwargs)
                js = nc.jetstream()

                try:
                    try:
                        await js.consumer_info(stream_name, consumer_name)
                    except nats.js.errors.NotFoundError:
                        # Without it every look would say "nothing new", however many messages wait.
                        await js.stream_info(stream_name)  # fails when the stream itself is missing
                        await js.add_consumer(stream_name, durable_name=consumer_name, ack_policy="explicit")
                        context.log.info(f"Made consumer '{consumer_name}' on NATS stream '{stream_name}'")
                    consumer = await js.pull_subscribe_bind(consumer_name, stream=stream_name)
                    try:
                        msgs = await consumer.fetch(
                            batch=max_messages_per_poll,
                            timeout=fetch_timeout_seconds,
                        )
                    except nats.errors.TimeoutError:
                        msgs = []  # nothing new

                    for msg in msgs:
                        subject = msg.subject
                        data = msg.data.decode("utf-8", errors="replace") if msg.data else ""
                        headers = dict(msg.headers) if msg.headers else {}
                        seq = msg.metadata.sequence.stream if msg.metadata else 0
                        timestamp_ns = int(msg.metadata.timestamp.timestamp() * 1e9) if msg.metadata else 0

                        if subject_filter and subject_filter not in subject:
                            await msg.ack()
                            continue

                        run_requests.append(
                            _for_any_job(RunRequest(
                                run_key=f"{stream_name}-{seq}",
                                run_config={
                                    "ops": {
                                        "config": {
                                            "stream": stream_name,
                                            "consumer": consumer_name,
                                            "subject": subject,
                                            "sequence": seq,
                                            "data": data,
                                            "headers": str(headers),
                                            "timestamp_ns": timestamp_ns,
                                        }
                                    }
                                },
                            ))
                        )
                        await msg.ack()

                finally:
                    await nc.drain()

            try:
                asyncio.run(fetch_messages())
            except Exception as e:
                context.log.error(f"Error fetching from NATS JetStream '{stream_name}': {e}")
                return SensorResult(skip_reason=f"Error fetching from NATS: {e}")

            if run_requests:
                context.log.info(
                    f"Received {len(run_requests)} message(s) from NATS stream '{stream_name}'"
                )
                return SensorResult(run_requests=run_requests)

            return SensorResult(skip_reason=f"No new messages in NATS stream '{stream_name}'")

        return Definitions(sensors=[nats_sensor])
