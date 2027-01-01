"""Redis Streams Monitor Sensor Component.

Monitors a Redis Stream for new entries and triggers jobs when entries are detected.
Passes entry information via run_config to downstream assets. The last-seen entry
ID is tracked in the sensor cursor.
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


def _text(value):
    """Redis answers in bytes, unless its connection asks for text. Either way, text."""
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value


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


class RedisStreamsMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring a Redis Stream for new entries.

    This sensor uses XREAD to poll a Redis Stream for entries newer than the
    last-seen entry ID. The cursor stores the last entry ID, enabling exactly-once
    processing across sensor evaluations.

    Example:
        ```yaml
        type: dagster_community_components.RedisStreamsMonitorSensorComponent
        attributes:
          sensor_name: redis_stream_sensor
          stream_name: events:incoming
          job_name: process_stream_entries_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    stream_name: str = Field(description="Name of the Redis Stream to monitor (e.g., 'events:incoming')")

    job_name: str = Field(description="Name of the job to trigger when entries are detected")

    host: str = Field(default="localhost", description="Redis host")

    port: int = Field(default=6379, description="Redis port")

    db: int = Field(default=0, description="Redis database index")

    password_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the Redis password",
        json_schema_extra={"ui:widget": "env_var"},
    )

    use_tls: bool = Field(default=False, description="Whether to use TLS for the Redis connection")

    max_entries_per_poll: int = Field(
        default=100,
        description="Maximum number of stream entries to read per evaluation"
    )

    one_run_per_check: bool = Field(
        default=False,
        description="Start one run for everything a check finds, instead of one run per entry. For busy streams, and for runs that read the stream themselves.",
    )

    start_from_beginning: bool = Field(
        default=False,
        description="On first run, read from the beginning of the stream. "
                    "If false, only reads entries that arrive after the sensor starts."
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered RedisResourceComponent (resources/redis_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "host/port/password_env_var/db/use_tls fields -- lets one credential serve this sensor and other "
            "components without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Redis Streams Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        stream_name = self.stream_name
        job_name = self.job_name
        host = self.host
        port = self.port
        db = self.db
        password_env_var = self.password_env_var
        use_tls = self.use_tls
        max_entries_per_poll = self.max_entries_per_poll
        start_from_beginning = self.start_from_beginning
        minimum_interval_seconds = self.minimum_interval_seconds
        default_status_str = self.default_status
        resource_key = self.resource_key
        one_run_per_check = self.one_run_per_check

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
        def redis_streams_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that reads new entries from a Redis Stream."""
            import os

            # The cursor is the last entry seen. "$" is an older version's "only new ones", which never found any: it means
            # "from this moment", and each look was a new moment.
            last_id = context.cursor if context.cursor != "$" else None

            if resource_key:
                # Credentials/host/port come from the registered RedisResource;
                # its get_client() returns a ready-to-use redis.Redis client.
                try:
                    r = getattr(context.resources, resource_key).get_client()
                    r.ping()
                except Exception as e:
                    context.log.error(f"Failed to connect to Redis via resource '{resource_key}': {e}")
                    return SensorResult(skip_reason=f"Failed to connect to Redis: {e}")
            else:
                try:
                    import redis
                except ImportError:
                    return SensorResult(skip_reason="redis is not installed. Run: pip install redis")

                password = os.environ.get(password_env_var) if password_env_var else None

                try:
                    r = redis.Redis(
                        host=host,
                        port=port,
                        db=db,
                        password=password,
                        ssl=use_tls,
                        decode_responses=True,
                    )
                    r.ping()
                except Exception as e:
                    context.log.error(f"Failed to connect to Redis at {host}:{port}: {e}")
                    return SensorResult(skip_reason=f"Failed to connect to Redis: {e}")

            run_requests = []

            try:
                if not last_id:
                    newest = [] if start_from_beginning else r.xrevrange(stream_name, count=1)
                    last_id = _text(newest[0][0]) if newest else "0-0"
                    if newest:
                        return SensorResult(skip_reason=f"Watching '{stream_name}' for entries after {last_id}", cursor=last_id)
                results = r.xread(
                    streams={stream_name: last_id},
                    count=max_entries_per_poll,
                    block=None,  # don't wait; 0 would wait forever
                )
            except Exception as e:
                context.log.error(f"Error reading Redis Stream '{stream_name}': {e}")
                return SensorResult(skip_reason=f"Error reading Redis Stream: {e}")

            # A shared connection has its own address; a cluster client has no single pool.
            pool = getattr(getattr(r, "connection_pool", None), "connection_kwargs", None) or {}
            shared = getattr(context.resources, resource_key) if resource_key else None
            at_host = pool.get("host") or getattr(shared, "host", host)
            at_port = pool.get("port") or getattr(shared, "port", port)
            new_last_id = last_id
            found = []
            if results:
                # redis-py gives a list of pairs, or a dict of (nested) lists with the newer protocol.
                for _stream, entries in results.items() if isinstance(results, dict) else results:
                    if entries and isinstance(entries[0], list):
                        entries = [e for chunk in entries for e in chunk]
                    for entry_id, fields in entries:
                        entry_id = _text(entry_id)
                        fields = {_text(k): _text(v) for k, v in fields.items()}
                        found.append({"entry_id": entry_id, **fields})
                        run_requests.append(
                            _for_any_job(RunRequest(
                                run_key=f"{stream_name}-{entry_id}",
                                run_config={
                                    "ops": {
                                        "config": {
                                            "stream_name": stream_name,
                                            "entry_id": entry_id,
                                            "fields": str(fields),
                                            "host": at_host,
                                            "port": at_port,
                                        }
                                    }
                                },
                            ))
                        )
                        new_last_id = entry_id

            if run_requests:
                context.log.info(f"Found {len(run_requests)} new entry(s) in Redis Stream '{stream_name}'")
                if one_run_per_check:
                    import json

                    run_requests = [_for_any_job(RunRequest(
                        run_key=f"{stream_name}-up-to-{new_last_id}",
                        run_config={"ops": {"config": {"stream_name": stream_name, "new_entries": len(found), "last_entry_id": new_last_id, "entries": json.dumps(found, ensure_ascii=False)}}},
                    ))]
                return SensorResult(run_requests=run_requests, cursor=new_last_id)

            return SensorResult(
                skip_reason=f"No new entries in Redis Stream '{stream_name}'",
                cursor=new_last_id,
            )

        return Definitions(sensors=[redis_streams_sensor])
