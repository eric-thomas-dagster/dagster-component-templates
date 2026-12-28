"""Azure Event Grid Sensor Component.

Receives Azure Event Grid events delivered to an Azure Storage Queue or an Azure
Service Bus queue / topic subscription (Event Grid's two pull-friendly endpoint
types), filters them on event type and subject, and starts one run per matching
event with a run config built from the event.

Event Grid pushes events; Dagster sensors poll. Point an Event Grid subscription at a
Storage Queue or Service Bus entity and this sensor drains it each tick. Both the
Event Grid schema (eventType, eventTime, topic, dataVersion) and the CloudEvents 1.0
schema (type, time, source, specversion) are understood. Storage Queue messages
written by Event Grid are base64-encoded JSON; plain JSON is accepted too.

The Azure SDKs are imported lazily on the first tick, so the code location loads
without them.
"""

import base64
import fnmatch
import json
import os
import re
from typing import Any, Dict, List, Literal, Optional

from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field, model_validator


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


def _decode_events(raw) -> List[Dict[str, Any]]:
    """Events in one queue message: JSON or base64 JSON, one event or an array."""
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, (dict, list)):
        obj = raw
    else:
        text = str(raw).strip()
        try:
            obj = json.loads(text)
        except (json.JSONDecodeError, ValueError):
            try:
                obj = json.loads(base64.b64decode(text, validate=True).decode("utf-8"))
            except Exception as e:
                raise ValueError(f"message is neither JSON nor base64 JSON: {text[:80]!r}") from e
    if isinstance(obj, dict):
        obj = [obj]
    if not isinstance(obj, list):
        raise ValueError(f"message JSON is not an event object or array: {type(obj).__name__}")
    return [e for e in obj if isinstance(e, dict)]


def _normalize_event(ev: Dict[str, Any]) -> Dict[str, Any]:
    """Common fields for the Event Grid and CloudEvents schemas."""
    subject = ev.get("subject") or ""
    out = {
        "id": str(ev.get("id") or ""),
        "event_type": ev.get("eventType") or ev.get("type") or "",
        "subject": subject,
        "event_time": ev.get("eventTime") or ev.get("time") or "",
        "topic": ev.get("topic") or ev.get("source") or "",
        "data_version": ev.get("dataVersion") or ev.get("dataversion") or "",
        "data": ev.get("data") if ev.get("data") is not None else {},
    }
    # Blob Storage subjects: /blobServices/default/containers/<container>/blobs/<path>
    m = re.match(r"^/blobServices/default/containers/([^/]+)/blobs/(.+)$", subject)
    out["container"] = m.group(1) if m else ""
    out["blob_path"] = m.group(2) if m else ""
    out["file_name"] = out["blob_path"].rsplit("/", 1)[-1] if m else ""
    return out


def _dig(obj, dotted):
    cur = obj
    for part in dotted.split("."):
        if isinstance(cur, dict):
            cur = cur.get(part)
        elif isinstance(cur, list) and part.isdigit() and int(part) < len(cur):
            cur = cur[int(part)]
        else:
            return None
    return cur


_PLACEHOLDER = re.compile(r"\{(id|event_type|subject|event_time|topic|data_version|container|blob_path|file_name|data(?:\.[A-Za-z0-9_\-.]+)?)\}")


def _lookup(name, event):
    if name == "data":
        return event["data"]
    if name.startswith("data."):
        return _dig(event["data"], name[len("data."):])
    return event.get(name)


def _render(template, event):
    """Substitute {id}, {event_type}, {subject}, {data.url}, ... in every string.

    A string that is exactly one placeholder keeps the value's type (dict, int, ...);
    other braces are left alone."""
    if isinstance(template, dict):
        return {k: _render(v, event) for k, v in template.items()}
    if isinstance(template, list):
        return [_render(v, event) for v in template]
    if isinstance(template, str):
        whole = _PLACEHOLDER.fullmatch(template)
        if whole:
            return _lookup(whole.group(1), event)

        def _sub(m):
            v = _lookup(m.group(1), event)
            if v is None:
                return ""
            return json.dumps(v) if isinstance(v, (dict, list)) else str(v)

        return _PLACEHOLDER.sub(_sub, template)
    return template


def _matches(event, event_types, subject_begins_with, subject_ends_with, subject_pattern):
    if event_types and not any(fnmatch.fnmatchcase(event["event_type"], t) for t in event_types):
        return False
    subject = event["subject"]
    if subject_begins_with and not subject.startswith(subject_begins_with):
        return False
    if subject_ends_with and not subject.endswith(subject_ends_with):
        return False
    if subject_pattern and not re.search(subject_pattern, subject):
        return False
    return True


class EventGridSensorComponent(Component, Model, Resolvable):
    """Start Dagster runs from Azure Event Grid events delivered to a Storage Queue or Service Bus.

    Example:
        ```yaml
        type: dagster_community_components.EventGridSensorComponent
        attributes:
          sensor_name: blob_created_events
          job_name: ingest_blob_job
          source: storage_queue
          storage_account_name: mystorage
          queue_name: eventgrid-blob-events
          event_types: [Microsoft.Storage.BlobCreated]
          subject_begins_with: /blobServices/default/containers/landing/blobs/
          subject_ends_with: .csv
          run_config_template:
            ops:
              ingest:
                config:
                  url: "{data.url}"
                  file_name: "{file_name}"
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    job_name: str = Field(description="Name of the job to run for each matching event")

    source: Literal["storage_queue", "service_bus"] = Field(
        default="storage_queue",
        description=(
            "Where the Event Grid subscription delivers events: 'storage_queue' (an Azure "
            "Storage Queue endpoint) or 'service_bus' (a Service Bus queue, or a topic + "
            "subscription)."
        ),
    )

    queue_name: Optional[str] = Field(
        default=None,
        description="Storage Queue name (source storage_queue), or Service Bus queue name (source service_bus; or use topic_name + subscription_name).",
    )

    storage_account_name: Optional[str] = Field(
        default=None,
        description="Storage account name, for source storage_queue with DefaultAzureCredential (https://<account>.queue.core.windows.net). Not needed with connection_string_env_var.",
    )

    fully_qualified_namespace: Optional[str] = Field(
        default=None,
        description="Service Bus namespace host (e.g. 'mynamespace.servicebus.windows.net'), for source service_bus with DefaultAzureCredential.",
    )

    topic_name: Optional[str] = Field(
        default=None,
        description="Service Bus topic (source service_bus); needs subscription_name.",
    )

    subscription_name: Optional[str] = Field(
        default=None,
        description="Service Bus topic subscription (with topic_name).",
    )

    connection_string_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Environment variable holding the Storage account or Service Bus connection "
            "string. Unset: DefaultAzureCredential (managed identity, AZURE_* env vars, az login)."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )

    event_types: Optional[List[str]] = Field(
        default=None,
        description=(
            "Only events whose type matches one of these (glob patterns allowed, e.g. "
            "'Microsoft.Storage.Blob*'). Unset: every type."
        ),
    )

    subject_begins_with: Optional[str] = Field(
        default=None,
        description="Only events whose subject starts with this, e.g. '/blobServices/default/containers/landing/blobs/'.",
    )

    subject_ends_with: Optional[str] = Field(
        default=None,
        description="Only events whose subject ends with this, e.g. '.csv'.",
    )

    subject_pattern: Optional[str] = Field(
        default=None,
        description="Only events whose subject matches this regular expression (re.search).",
    )

    run_config_template: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Run config for each run. Strings may use {id}, {event_type}, {subject}, "
            "{event_time}, {topic}, {data_version}, {data} (the whole data object), "
            "{data.<path>} (e.g. {data.url}, {data.contentLength}) and, for Blob Storage "
            "events, {container}, {blob_path} and {file_name}. A string that is exactly one "
            "placeholder keeps the value's type. Unset: the event under ops.<target_op_name>"
            ".config, or ops.config when target_op_name is unset."
        ),
    )

    target_op_name: Optional[str] = Field(
        default=None,
        description="Op/asset name to nest the default run config under (ops.<target_op_name>.config). Ignored when run_config_template is set.",
    )

    delete_unmatched: bool = Field(
        default=True,
        description=(
            "Remove messages whose events all fail the filters (default true), so they "
            "are not received again every tick. False leaves them for another consumer "
            "(they reappear after the visibility timeout / lock expires)."
        ),
    )

    max_messages_per_poll: int = Field(
        default=32,
        description="Most queue messages to receive per tick.",
    )

    visibility_timeout_seconds: int = Field(
        default=300,
        description="Storage Queue only: seconds a received message stays hidden before it can be received again if not deleted.",
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations",
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)",
    )

    @model_validator(mode="after")
    def _validate(self):
        if self.max_messages_per_poll < 1:
            raise ValueError("max_messages_per_poll must be >= 1")
        if self.subject_pattern:
            try:
                re.compile(self.subject_pattern)
            except re.error as e:
                raise ValueError(f"subject_pattern is not a valid regular expression: {e}") from e
        if self.source == "storage_queue":
            if not self.queue_name:
                raise ValueError("source storage_queue needs queue_name")
            if not self.connection_string_env_var and not self.storage_account_name:
                raise ValueError("source storage_queue needs connection_string_env_var or storage_account_name")
        else:
            if not self.queue_name and not (self.topic_name and self.subscription_name):
                raise ValueError("source service_bus needs queue_name, or topic_name + subscription_name")
            if not self.connection_string_env_var and not self.fully_qualified_namespace:
                raise ValueError("source service_bus needs connection_string_env_var or fully_qualified_namespace")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Event Grid Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        cfg = self
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running" else DefaultSensorStatus.STOPPED
        )
        source_label = (
            f"storage queue {cfg.queue_name}" if cfg.source == "storage_queue"
            else f"service bus {cfg.queue_name or f'{cfg.topic_name}/{cfg.subscription_name}'}"
        )

        def _run_config(event):
            if cfg.run_config_template is not None:
                return _render(cfg.run_config_template, event)
            body = {k: event[k] for k in ("id", "event_type", "subject", "event_time", "topic", "data")}
            if cfg.target_op_name:
                return {"ops": {cfg.target_op_name: {"config": body}}}
            return {"ops": {"config": body}}

        def _handle(raw, context, run_requests):
            """Run requests for one message. Returns True when the message should be removed."""
            try:
                events = _decode_events(raw)
            except ValueError as e:
                context.log.warning(f"event_grid_sensor: skipping undecodable message: {e}")
                return cfg.delete_unmatched
            matched = False
            for ev in events:
                event = _normalize_event(ev)
                # Event Grid's subscription validation handshake is not a data event.
                if event["event_type"] == "Microsoft.EventGrid.SubscriptionValidationEvent":
                    continue
                if not _matches(event, cfg.event_types, cfg.subject_begins_with,
                                cfg.subject_ends_with, cfg.subject_pattern):
                    continue
                matched = True
                run_requests.append(_for_any_job(RunRequest(
                    run_key=event["id"] or None,
                    run_config=_run_config(event),
                    tags={"event_grid/event_type": event["event_type"][:63]},
                )))
            return matched or cfg.delete_unmatched

        def _drain_storage_queue(context, run_requests):
            try:
                from azure.storage.queue import QueueClient
            except ImportError as e:
                raise ImportError(
                    "event_grid_sensor source storage_queue needs azure-storage-queue: "
                    "pip install azure-storage-queue azure-identity"
                ) from e
            if cfg.connection_string_env_var:
                conn_str = os.environ.get(cfg.connection_string_env_var)
                if not conn_str:
                    raise ValueError(f"environment variable {cfg.connection_string_env_var!r} is not set")
                client = QueueClient.from_connection_string(conn_str, cfg.queue_name)
            else:
                from azure.identity import DefaultAzureCredential
                client = QueueClient(
                    account_url=f"https://{cfg.storage_account_name}.queue.core.windows.net",
                    queue_name=cfg.queue_name,
                    credential=DefaultAzureCredential(),
                )
            with client:
                messages = client.receive_messages(
                    messages_per_page=min(cfg.max_messages_per_poll, 32),
                    visibility_timeout=cfg.visibility_timeout_seconds,
                    max_messages=cfg.max_messages_per_poll,
                )
                for msg in messages:
                    if _handle(msg.content, context, run_requests):
                        client.delete_message(msg)

        def _drain_service_bus(context, run_requests):
            try:
                from azure.servicebus import ServiceBusClient
            except ImportError as e:
                raise ImportError(
                    "event_grid_sensor source service_bus needs azure-servicebus: "
                    "pip install azure-servicebus azure-identity"
                ) from e
            if cfg.connection_string_env_var:
                conn_str = os.environ.get(cfg.connection_string_env_var)
                if not conn_str:
                    raise ValueError(f"environment variable {cfg.connection_string_env_var!r} is not set")
                client = ServiceBusClient.from_connection_string(conn_str)
            else:
                from azure.identity import DefaultAzureCredential
                client = ServiceBusClient(
                    fully_qualified_namespace=cfg.fully_qualified_namespace,
                    credential=DefaultAzureCredential(),
                )
            with client:
                receiver = (
                    client.get_queue_receiver(queue_name=cfg.queue_name) if cfg.queue_name
                    else client.get_subscription_receiver(
                        topic_name=cfg.topic_name, subscription_name=cfg.subscription_name,
                    )
                )
                with receiver:
                    for msg in receiver.receive_messages(
                        max_message_count=cfg.max_messages_per_poll, max_wait_time=5,
                    ):
                        body = b"".join(
                            c if isinstance(c, (bytes, bytearray)) else str(c).encode("utf-8")
                            for c in msg.body
                        )
                        if _handle(body, context, run_requests):
                            receiver.complete_message(msg)
                        else:
                            receiver.abandon_message(msg)

        @sensor(
            name=cfg.sensor_name,
            job_name=cfg.job_name,
            minimum_interval_seconds=cfg.minimum_interval_seconds,
            default_status=default_status,
        )
        def event_grid_sensor(context: SensorEvaluationContext):
            run_requests: List[RunRequest] = []
            try:
                if cfg.source == "storage_queue":
                    _drain_storage_queue(context, run_requests)
                else:
                    _drain_service_bus(context, run_requests)
            except ImportError as e:
                return SensorResult(skip_reason=str(e))
            except Exception as e:
                context.log.error(f"event_grid_sensor: error reading {source_label}: {e}")
                if run_requests:
                    # Messages already removed must still start their runs.
                    return SensorResult(run_requests=run_requests)
                return SensorResult(skip_reason=f"Error reading {source_label}: {e}")
            if run_requests:
                context.log.info(f"event_grid_sensor: {len(run_requests)} matching event(s) from {source_label}")
                return SensorResult(run_requests=run_requests)
            return SensorResult(skip_reason=f"No matching Event Grid events in {source_label}")

        return Definitions(sensors=[event_grid_sensor])
