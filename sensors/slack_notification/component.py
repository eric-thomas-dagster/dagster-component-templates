"""Slack Notification Sensor Component."""

from typing import Optional
import os
import time
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError
from dagster import (
    Component,
    Resolvable,
    Model,
    Definitions,
    SensorDefinition,
    RunRequest,
    SkipReason,
    SensorEvaluationContext,
    ComponentLoadContext,
    DefaultSensorStatus,
)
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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class _ConnectionSettings(Model):
    """What a Slack connection says. Its token stays in the variable it names."""

    resource_key: Optional[str] = None
    token_env_var: Optional[str] = None


def _token_variable(connection: str, context) -> str:
    """The variable the connection's bot token is in. It is read when the sensor ticks."""
    found = _use_connection(_ConnectionSettings(resource_key=connection), context, {"token_env_var": "token_env_var"}).token_env_var
    if not found:
        raise ValueError(f"resource_key: the connection {connection!r} has no bot token. Reading a channel needs one, a webhook can only post.")
    return found


class SlackNotificationSensorComponent(Component, Model, Resolvable):
    """
    Monitor Slack channels for new messages and trigger jobs.

    This sensor polls a Slack channel for new messages and triggers a job
    when messages match specified criteria. It uses cursor-based tracking
    to avoid reprocessing messages.
    """

    sensor_name: str = Field(description="Name of the sensor")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). Its bot token is used instead of slack_token.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_token: Optional[str] = Field(default=None, description="Slack Bot token (use ${SLACK_TOKEN} for env var). Required without a connection.")
    channel_id: str = Field(description="Slack channel ID to monitor")
    job_name: str = Field(description="Name of the job to trigger")
    keyword_filter: Optional[str] = Field(
        default="",
        description="Only trigger on messages containing this keyword"
    )
    user_filter: Optional[str] = Field(
        default="",
        description="Only trigger on messages from this user ID"
    )
    minimum_interval_seconds: int = Field(
        default=60,
        description="How often to check for new messages"
    )
    default_status: str = Field(
        default="RUNNING",
        description="Default sensor status (RUNNING or STOPPED)"
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Slack Notification Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions for the Slack sensor."""

        # Capture fields for closure
        token_env_var = _token_variable(self.resource_key, context) if self.resource_key else None
        if not self.resource_key and self.slack_token is None:
            raise ValueError("SlackNotificationSensorComponent: set slack_token, or resource_key to a Slack connection.")
        slack_token = os.getenv("SLACK_TOKEN", self.slack_token)
        channel_id = self.channel_id
        job_name = self.job_name
        keyword_filter = self.keyword_filter
        user_filter = self.user_filter

        def sensor_fn(sensor_context: SensorEvaluationContext):
            """Sensor evaluation function."""
            token = os.environ.get(token_env_var) if token_env_var else slack_token
            if token_env_var and not token:
                raise RuntimeError(f"The connection {self.resource_key!r} reads its bot token from {token_env_var}, which isn't set.")
            try:
                # Initialize Slack client
                client = WebClient(token=token)

                # Get last processed timestamp from cursor
                last_timestamp = float(sensor_context.cursor or "0")

                # Fetch recent messages
                response = client.conversations_history(
                    channel=channel_id,
                    oldest=str(last_timestamp),
                    limit=100
                )

                messages = response.get("messages", [])

                if not messages:
                    return SkipReason(f"No new messages in channel {channel_id}")

                # Filter messages by criteria
                filtered_messages = []
                for msg in messages:
                    # Skip if message is from a bot
                    if msg.get("bot_id"):
                        continue

                    # Apply keyword filter
                    if keyword_filter and keyword_filter.lower() not in msg.get("text", "").lower():
                        continue

                    # Apply user filter
                    if user_filter and msg.get("user") != user_filter:
                        continue

                    filtered_messages.append(msg)

                if not filtered_messages:
                    # Update cursor even if no matches
                    if messages:
                        latest_timestamp = max(float(msg.get("ts", "0")) for msg in messages)
                        sensor_context.update_cursor(str(latest_timestamp))
                    return SkipReason(f"No messages matching filters in channel {channel_id}")

                # Sort by timestamp
                filtered_messages.sort(key=lambda m: float(m.get("ts", "0")))

                # Update cursor to latest message
                latest_timestamp = float(filtered_messages[-1].get("ts", "0"))
                sensor_context.update_cursor(str(latest_timestamp))

                # Create run requests for each matching message
                for msg in filtered_messages:
                    yield _for_any_job(RunRequest(
                        run_key=f"slack-{channel_id}-{msg['ts']}",
                        run_config={
                            "ops": {
                                "config": {
                                    "message_text": msg.get("text", ""),
                                    "user_id": msg.get("user", ""),
                                    "channel_id": channel_id,
                                    "timestamp": msg.get("ts", ""),
                                    "thread_ts": msg.get("thread_ts"),
                                }
                            }
                        },
                        tags={
                            "slack_channel": channel_id,
                            "slack_user": msg.get("user", "unknown"),
                            "source": "slack_sensor",
                        }
                    ))

                sensor_context.log.info(
                    f"Triggered {len(filtered_messages)} runs for new Slack messages"
                )

            except SlackApiError as e:
                sensor_context.log.error(f"Slack API error: {e.response['error']}")
                return SkipReason(f"Slack API error: {e.response['error']}")
            except Exception as e:
                sensor_context.log.error(f"Error in Slack sensor: {str(e)}")
                return SkipReason(f"Error: {str(e)}")

        # Create the sensor
        sensor = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            job_name=job_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=(
                DefaultSensorStatus.RUNNING
                if self.default_status == "RUNNING"
                else DefaultSensorStatus.STOPPED
            ),
        )

        return Definitions(sensors=[sensor])
