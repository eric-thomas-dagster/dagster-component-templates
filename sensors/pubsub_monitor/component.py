"""Google Pub/Sub Monitor Sensor Component.

Pulls messages from a Google Cloud Pub/Sub subscription and triggers jobs when
messages are received. Passes message information via run_config to downstream
assets. Messages are acknowledged after RunRequests are created.
"""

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


class PubSubMonitorSensorComponent(Component, Model, Resolvable):
    """Component for pulling messages from a Google Cloud Pub/Sub subscription.

    This sensor pulls messages from a Pub/Sub subscription and triggers jobs when
    messages are received. Messages are acknowledged after RunRequests are created.

    Authentication uses Application Default Credentials (ADC): Workload Identity,
    GOOGLE_APPLICATION_CREDENTIALS, or gcloud CLI login.

    Example:
        ```yaml
        type: dagster_community_components.PubSubMonitorSensorComponent
        attributes:
          sensor_name: pubsub_events_sensor
          project: my-gcp-project
          subscription: my-subscription
          job_name: process_pubsub_messages_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    project: str = Field(description="GCP project ID")

    subscription: str = Field(
        description="Pub/Sub subscription name (short name, not full path)"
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

    max_messages_per_pull: int = Field(
        default=100,
        description="Maximum number of messages to pull per evaluation"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Pub/Sub connection in this project. Its login is used instead of the "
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
        return ComponentFormConfig(label='Pub Sub Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        project = self.project
        subscription = self.subscription
        sensor_target, run_assets, message_tag = _message_target(self)
        max_payload_tag_chars = self.max_payload_tag_chars
        minimum_interval_seconds = self.minimum_interval_seconds
        max_messages_per_pull = self.max_messages_per_pull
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
        def pubsub_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that pulls messages from a Pub/Sub subscription."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            try:
                from google.cloud import pubsub_v1
            except ImportError:
                return SensorResult(
                    skip_reason="google-cloud-pubsub is not installed. Run: pip install google-cloud-pubsub"
                )

            subscription_path = f"projects/{project}/subscriptions/{subscription}"

            try:
                if connection is not None:
                    connection._ensure_creds_env()  # the connection's service account
                subscriber = pubsub_v1.SubscriberClient()
            except Exception as e:
                context.log.error(f"Failed to create Pub/Sub client: {e}")
                return SensorResult(skip_reason=f"Failed to create Pub/Sub client: {e}")

            run_requests = []
            ack_ids = []

            try:
                response = subscriber.pull(
                    request={
                        "subscription": subscription_path,
                        "max_messages": max_messages_per_pull,
                    }
                )
            except Exception as e:
                context.log.error(f"Error pulling from Pub/Sub subscription '{subscription}': {e}")
                return SensorResult(skip_reason=f"Error pulling Pub/Sub messages: {e}")
            finally:
                subscriber.close()

            for received_message in response.received_messages:
                msg = received_message.message
                message_id = msg.message_id
                data = msg.data.decode("utf-8", errors="replace") if msg.data else ""
                attributes = dict(msg.attributes)
                publish_time = msg.publish_time

                run_requests.append(
                    _for_any_job(_message_run(
                        run_key=message_id,
                        text=data,
                        run_config={
                            "ops": {
                                "config": {
                                    "message_id": message_id,
                                    "data": data,
                                    "attributes": str(attributes),
                                    "publish_time": publish_time.isoformat(),
                                    "subscription": subscription,
                                    "project": project,
                                }
                            }
                        },
                        assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
                    ))
                )
                ack_ids.append(received_message.ack_id)

            # Acknowledge messages after creating RunRequests
            if ack_ids:
                try:
                    subscriber = pubsub_v1.SubscriberClient()
                    subscriber.acknowledge(
                        request={"subscription": subscription_path, "ack_ids": ack_ids}
                    )
                    subscriber.close()
                except Exception as e:
                    context.log.warning(f"Failed to acknowledge Pub/Sub messages: {e}")

            if run_requests:
                context.log.info(f"Received {len(run_requests)} message(s) from Pub/Sub subscription '{subscription}'")
                return SensorResult(run_requests=run_requests)

            return SensorResult(skip_reason=f"No messages in Pub/Sub subscription '{subscription}'")

        return Definitions(sensors=[pubsub_sensor])
