"""SQS Monitor Sensor Component.

Polls an AWS SQS queue for new messages and triggers jobs when messages are received.
Passes message information via run_config to downstream assets. Messages are deleted
from the queue after RunRequests are created.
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


class SQSMonitorSensorComponent(Component, Model, Resolvable):
    """Component for polling an AWS SQS queue for new messages.

    This sensor polls an SQS queue for new messages and triggers jobs when
    messages are received. Message content is passed to downstream assets via
    run_config. Messages are deleted from the queue after RunRequests are created.

    Example:
        ```yaml
        type: dagster_community_components.SQSMonitorSensorComponent
        attributes:
          sensor_name: sqs_events_sensor
          queue_url: https://sqs.us-east-1.amazonaws.com/123456789/my-queue
          job_name: process_sqs_messages_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    queue_url: str = Field(
        description="Full URL of the SQS queue to poll "
                    "(e.g., 'https://sqs.us-east-1.amazonaws.com/123456789/my-queue')"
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
        default=10,
        description="Maximum number of messages to receive per evaluation (1–10, SQS limit)"
    )

    visibility_timeout_seconds: int = Field(
        default=30,
        description="Seconds a message stays hidden from other consumers while being processed"
    )

    region_name: Optional[str] = Field(
        default=None,
        description="AWS region name. Uses default boto3 region if not set."
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of an SQS connection in this project. Its login is used instead of the "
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
        return ComponentFormConfig(label='SQS Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        queue_url = self.queue_url
        sensor_target, run_assets, message_tag = _message_target(self)
        max_payload_tag_chars = self.max_payload_tag_chars
        minimum_interval_seconds = self.minimum_interval_seconds
        max_messages_per_poll = min(max(self.max_messages_per_poll, 1), 10)
        visibility_timeout_seconds = self.visibility_timeout_seconds
        region_name = self.region_name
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
        def sqs_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that polls an SQS queue for new messages."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            try:
                import boto3
            except ImportError:
                return SensorResult(skip_reason="boto3 is not installed. Run: pip install boto3")

            try:
                sqs = boto3.client("sqs", region_name=region_name) if connection is None else connection.get_client()
            except Exception as e:
                context.log.error(f"Failed to create SQS client: {e}")
                return SensorResult(skip_reason=f"Failed to create SQS client: {e}")

            run_requests = []
            receipts_to_delete = []

            try:
                response = sqs.receive_message(
                    QueueUrl=queue_url,
                    MaxNumberOfMessages=max_messages_per_poll,
                    VisibilityTimeout=visibility_timeout_seconds,
                    AttributeNames=["All"],
                    MessageAttributeNames=["All"],
                )
            except Exception as e:
                context.log.error(f"Error receiving SQS messages from {queue_url}: {e}")
                return SensorResult(skip_reason=f"Error receiving SQS messages: {e}")

            for msg in response.get("Messages", []):
                message_id = msg["MessageId"]
                receipt_handle = msg["ReceiptHandle"]
                body = msg.get("Body", "")
                attributes = msg.get("Attributes", {})
                sent_timestamp = attributes.get("SentTimestamp", "")

                run_requests.append(
                    _for_any_job(_message_run(
                        run_key=message_id,
                        text=body,
                        run_config={
                            "ops": {
                                "config": {
                                    "message_id": message_id,
                                    "receipt_handle": receipt_handle,
                                    "body": body,
                                    "sent_timestamp": sent_timestamp,
                                    "queue_url": queue_url,
                                    "attributes": str(attributes),
                                }
                            }
                        },
                        assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
                    ))
                )
                receipts_to_delete.append(receipt_handle)

            # Delete messages after creating RunRequests
            if receipts_to_delete:
                try:
                    entries = [
                        {"Id": str(i), "ReceiptHandle": r}
                        for i, r in enumerate(receipts_to_delete)
                    ]
                    sqs.delete_message_batch(QueueUrl=queue_url, Entries=entries)
                except Exception as e:
                    context.log.warning(f"Failed to delete SQS messages after polling: {e}")

            if run_requests:
                context.log.info(f"Received {len(run_requests)} message(s) from SQS queue")
                return SensorResult(run_requests=run_requests)

            return SensorResult(skip_reason="No messages in SQS queue")

        return Definitions(sensors=[sqs_sensor])
