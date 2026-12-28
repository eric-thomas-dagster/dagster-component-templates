"""Webhook Inbox Sensor Component.

Polls the local JSONL "inbox" file that `resources/webhook_inbox_receiver` appends to and
triggers jobs when new webhook callbacks arrive. This is the second half of a two-piece
pattern -- see `README.md` in this directory for why inbound webhooks need two components,
not one: a Dagster sensor is a poll loop evaluated by the Dagster daemon on an interval; it
cannot itself bind a port and receive a pushed HTTP request. `webhook_inbox_receiver` is the
always-on process that does that; this sensor is the ordinary polling consumer of what it
writes, exactly like `sqs_monitor` polls SQS or `s3_monitor` polls S3 -- just pointed at a
local file instead of an AWS service.

Cursor = a line count into the inbox file. Appends to that file are single `f.write(...)`
calls under a lock (see webhook_inbox_receiver), so a line is either fully written or not
present at all in a reader's view -- EXCEPT for the file's trailing partial line if a read
happens to land mid-write. This sensor defends against that: it only advances its cursor
past lines that both end in a newline AND parse as valid JSON; a half-written or corrupt
last line is left for the next tick rather than crashing the sensor or losing the event.

Opt-in per-event mode (`per_event_runs: true`) tags each run with the event's id, received_at, path
and its 1-based line in the inbox, and hands the full event to the run -- as JSON in the
`agentic/input` run tag that agentic_pipeline reads as `{input}`, as op config, and/or as a dynamic
partition keyed by the event id (`event_payload_target`). agentic_pipeline's `jsonl_lookup` source
reads one event back out of the shared inbox file by that id. Unset, nothing changes.
"""
import hashlib
import json
import os
from typing import List, Literal, Optional

from dagster import (
    AddDynamicPartitionsRequest,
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


def _dotted_lookup(obj, dotted_path: str):
    """Walks a dotted path (e.g. 'data.job.id') into a parsed JSON value. Returns None on any
    missing key / non-dict intermediate -- callers fall back to a content hash in that case."""
    current = obj
    for part in dotted_path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _event_id_for(body, event_id_field: str) -> str:
    """The event_id_field is a best-effort convenience, not a guaranteed dedupe key -- webhook
    payloads have no universal id convention the way S3 keys/etags do. Falls back to a stable
    hash of the whole payload (sorted keys) when the configured field is absent, documented
    here rather than silently treated as equivalent to a real vendor-assigned id."""
    value = _dotted_lookup(body, event_id_field) if isinstance(body, dict) else None
    if value is not None:
        return str(value)
    try:
        canonical = json.dumps(body, sort_keys=True, default=str)
    except TypeError:
        canonical = str(body)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def read_new_inbox_lines(inbox_path: str, start_line: int, max_events: Optional[int] = None):
    """Reads lines [start_line:] from inbox_path. Returns (records, next_cursor_line,
    skipped_malformed_count).

    A line is only counted toward next_cursor_line (i.e. will never be re-read) when it ends
    with '\\n' AND parses as JSON. A line ending in '\\n' that fails to parse is logged/skipped
    but STILL advances the cursor (a permanently corrupt line must not wedge the sensor
    forever). A line NOT ending in '\\n' is a write still in progress -- the read stops there
    entirely and that line is retried next tick.
    """
    numbered, cursor, skipped = read_new_inbox_lines_numbered(inbox_path, start_line, max_events)
    return [record for _line_no, record in numbered], cursor, skipped


def read_new_inbox_lines_numbered(inbox_path: str, start_line: int, max_events: Optional[int] = None):
    """read_new_inbox_lines, but each record comes as (1-based line number, record) -- the line
    number is how a run can find its event again in the shared inbox file."""
    if not os.path.isfile(inbox_path):
        return [], start_line, 0

    with open(inbox_path, "r", encoding="utf-8") as f:
        lines = f.readlines()  # each element keeps its trailing '\n', except possibly the last

    records = []
    skipped = 0
    cursor = start_line
    for i in range(start_line, len(lines)):
        line = lines[i]
        if not line.endswith("\n"):
            break  # partial write in progress -- stop here, retry this line next tick
        stripped = line.strip()
        cursor = i + 1
        if not stripped:
            continue
        try:
            records.append((i + 1, json.loads(stripped)))
        except ValueError:
            skipped += 1
            continue
        if max_events is not None and len(records) >= max_events:
            break

    return records, cursor, skipped


# BEGIN event payload helpers -- the same block (same field names, same behavior) lives in
# webhook_inbox_sensor, zendesk_ticket_sensor and jira_issue_sensor; keep them in step.
EVENT_PAYLOAD_TARGETS = ("tag", "run_config", "dynamic_partition")
MIN_PAYLOAD_TAG_CHARS = 256


def _dotted_get(obj, dotted_path: str):
    """(value, found) for a dotted path ('fields.status.name') into nested dicts."""
    current = obj
    for part in dotted_path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None, False
        current = current[part]
    return current, True


def project_payload_fields(event, payload_fields):
    """Keep only `payload_fields` (dotted paths) of `event`, nested as in the original. A path the
    event lacks is left out. No fields -> the whole event."""
    if not payload_fields:
        return event
    out: dict = {}
    for path in payload_fields:
        value, found = _dotted_get(event, path)
        if not found:
            continue
        parts = path.split(".")
        node = out
        for part in parts[:-1]:
            child = node.get(part)
            if not isinstance(child, dict):
                child = node[part] = {}
            node = child
        node[parts[-1]] = value
    return out


def payload_tag_value(payload, event_id: str, pointer, max_chars: int) -> str:
    """The event as compact JSON for a run tag. Over `max_chars` it becomes a smaller, still-valid
    JSON envelope instead: {event_id, truncated: true, original_chars, full_event_at: <pointer>,
    preview: <start of the JSON text>}, so the run knows it holds a partial event and where the
    whole one is."""
    full = json.dumps(payload, default=str, separators=(",", ":"))
    if len(full) <= max_chars:
        return full
    envelope = {"event_id": event_id, "truncated": True, "original_chars": len(full), "full_event_at": pointer}
    bare = json.dumps(envelope, default=str, separators=(",", ":"))
    preview = full[: max(max_chars - len(bare) - len(',"preview":""'), 0)]
    while preview:
        candidate = json.dumps({**envelope, "preview": preview}, default=str, separators=(",", ":"))
        if len(candidate) <= max_chars:
            return candidate
        # JSON escaping grew it (quotes, backslashes): cut by the overshoot and retry.
        preview = preview[: len(preview) - (len(candidate) - max_chars)]
    return bare


def check_event_options(per_event_runs, targets, op_name, partition_name, max_chars):
    """Load-time validation of the per-event options. Returns the de-duplicated target list."""
    targets = list(dict.fromkeys(targets or []))
    unknown = [t for t in targets if t not in EVENT_PAYLOAD_TARGETS]
    if unknown:
        raise ValueError(f"event_payload_target: unknown value(s) {unknown}; allowed: {list(EVENT_PAYLOAD_TARGETS)}")
    if targets and not per_event_runs:
        raise ValueError("event_payload_target is set but per_event_runs is false; set per_event_runs: true")
    if "run_config" in targets and not op_name:
        raise ValueError("event_payload_target 'run_config' needs event_payload_op (the op/asset op name to configure)")
    if "dynamic_partition" in targets and not partition_name:
        raise ValueError("event_payload_target 'dynamic_partition' needs dynamic_partition_name")
    if max_chars < MIN_PAYLOAD_TAG_CHARS:
        raise ValueError(f"max_payload_tag_chars must be >= {MIN_PAYLOAD_TAG_CHARS}, got {max_chars}")
    return targets


def event_run_parts(targets, *, event_id, payload, pointer, payload_tag, op_name, max_chars):
    """(tags, run_config, partition_key) carrying one event to its run, per `targets`."""
    tags, run_config, partition_key = {}, {}, None
    if "tag" in targets:
        tags[payload_tag] = payload_tag_value(payload, event_id, pointer, max_chars)
    if "run_config" in targets:
        run_config = {"ops": {op_name: {"config": {"event_id": event_id, "event": payload}}}}
    if "dynamic_partition" in targets:
        partition_key = event_id
    return tags, run_config, partition_key
# END event payload helpers


class WebhookInboxSensorComponent(Component, Model, Resolvable):
    """Component for polling a local webhook inbox JSONL file for new callbacks.

    Pairs with `resources/webhook_inbox_receiver`, which writes one JSONL line per accepted
    POST to that same `inbox_path`. See this directory's README.md for the full two-piece
    pattern and a worked end-to-end example.

    Example:
        ```yaml
        type: dagster_community_components.WebhookInboxSensorComponent
        attributes:
          sensor_name: ocr_callback_sensor
          inbox_path: /var/lib/webhooks/inbox.jsonl
          job_name: process_ocr_callback_job
          minimum_interval_seconds: 15
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    inbox_path: str = Field(
        description="Path to the JSONL inbox file written by webhook_inbox_receiver. Must be "
                    "the same path/filesystem the receiver's --inbox-path points at."
    )

    job_name: Optional[str] = Field(
        default=None, description="Name of the job to run for each webhook. Set this or asset_keys."
    )

    asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Slash-separated asset keys to run for each webhook, such as an agent's. Set this or job_name. Turns on "
                    "per_event_runs. Unless per_event_runs or event_payload_target is set, the event goes in the "
                    "event_payload_tag run tag.",
    )

    op_name: Optional[str] = Field(
        default=None,
        description="Name of the op to give what happened to, as `{'ops': {op_name: {'config': {...}}}}`. Leave it as 'config' and the run gets it as JSON in its tag sensor/event instead, which works for any job.",
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    max_events_per_tick: int = Field(
        default=100,
        description="Maximum number of new inbox lines to turn into RunRequests in a single "
                    "evaluation. Caps how much work one tick does after a large backlog; the "
                    "remainder is picked up on the next tick."
    )

    partition_mode: str = Field(
        default="run_config",
        description=(
            "How a new webhook event is surfaced to downstream assets:\n"
            "  'run_config' (default) -- yields RunRequest with the event (received_at, "
            "remote_addr, path, body) in run_config.\n"
            "  'dynamic_partition' -- registers event_id_field's value (or a content hash "
            "fallback -- see event_id_field) as a dynamic partition via "
            "AddDynamicPartitionsRequest, then yields RunRequest(partition_key=event_id). "
            "Requires dynamic_partitions_name."
        ),
    )

    dynamic_partitions_name: Optional[str] = Field(
        default=None,
        description="Required when partition_mode is 'dynamic_partition'. Must match the "
                    "downstream asset's dynamic partition definition name.",
    )

    event_id_field: str = Field(
        default="id",
        description="Dotted-path key (e.g. 'job.id') looked up in each webhook payload to use "
                    "as a dedupe/partition key. Webhooks have no universal id convention, so "
                    "when this field is absent from a given payload, a stable hash of the full "
                    "payload is used instead -- documented behavior, not a guaranteed-unique id."
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )
    # --- per-event options (opt-in; all unset = the sensor behaves exactly as before) ---
    per_event_runs: bool = Field(
        default=False,
        description="Turn on per-event mode: one RunRequest per webhook event, run_key = its stable id, tagged with the "
                    "webhook event's identifiers, and carrying the webhook event itself as event_payload_target says. Needed "
                    "for event_payload_target.",
    )
    event_payload_target: List[Literal["tag", "run_config", "dynamic_partition"]] = Field(
        default_factory=list,
        description="Where the full webhook event goes on its run (any combination; needs per_event_runs): 'tag' -- as JSON "
                    "in the event_payload_tag run tag (default 'agentic/input', which agentic_pipeline reads as {input}); "
                    "'run_config' -- as {'ops': {event_payload_op: {'config': {'event_id', 'event'}}}}; "
                    "'dynamic_partition' -- the webhook event id is added to dynamic_partition_name and that partition is "
                    "requested.",
    )
    event_payload_tag: str = Field(
        default="agentic/input",
        description="Run tag that holds the webhook event JSON for target 'tag'. The default is agentic_pipeline's "
                    "run_input_tag default, so `{input}` in that pipeline's prompts becomes the webhook event.",
    )
    event_payload_op: Optional[str] = Field(
        default=None,
        description="Op name (an asset's op name) that receives the webhook event as config for target 'run_config'. That "
                    "op must declare config fields event_id and event, or the run is rejected.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="DynamicPartitionsDefinition name for target 'dynamic_partition' -- the same name as the target "
                    "asset's (agentic_pipeline: partition_type dynamic + dynamic_partition_name).",
    )
    payload_fields: Optional[List[str]] = Field(
        default=None,
        description="Dotted paths of the webhook event to keep in the payload (e.g. ['event_id', 'body.type', 'body.data.id']; the event is {event_id, received_at, remote_addr, path, body}); others are dropped. Unset "
                    "= the whole webhook event. Use it to stay under max_payload_tag_chars.",
    )
    max_payload_tag_chars: int = Field(
        default=4000,
        description="Longest event_payload_tag value. A larger webhook event is replaced by a valid JSON envelope "
                    "{event_id, truncated: true, original_chars, full_event_at, preview} pointing at the whole webhook event "
                    "(inbox_path + 1-based inbox_line + event_id). Minimum 256. run_config is not truncated.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Webhook Inbox Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        inbox_path = self.inbox_path
        if bool(self.job_name) == bool(self.asset_keys):
            raise ValueError(f"WebhookInboxSensorComponent {sensor_name!r}: set {'only one of' if self.job_name else 'either'} "
                             "job_name or asset_keys.")
        run_assets = [AssetKey.from_user_string(k) for k in self.asset_keys] if self.asset_keys else None
        sensor_target = {"asset_selection": AssetSelection.assets(*run_assets)} if run_assets else {"job_name": self.job_name}
        op_name = self.op_name or "config"
        minimum_interval_seconds = self.minimum_interval_seconds
        max_events_per_tick = self.max_events_per_tick
        partition_mode = (self.partition_mode or "run_config").lower()
        dynamic_partitions_name = self.dynamic_partitions_name
        event_id_field = self.event_id_field or "id"
        default_status_str = self.default_status

        if partition_mode not in ("run_config", "dynamic_partition"):
            raise ValueError(f"partition_mode must be 'run_config' | 'dynamic_partition', got {partition_mode!r}")
        # Assets have no job op to configure, so each event is carried the per-event way.
        per_event_runs = self.per_event_runs or bool(run_assets)
        event_targets = self.event_payload_target or (["tag"] if run_assets and not self.per_event_runs else [])
        # per_event_runs' dynamic_partition_name and the older partition_mode's dynamic_partitions_name
        # name the same thing; either satisfies either.
        partition_def_name = dynamic_partitions_name or self.dynamic_partition_name
        if partition_mode == "dynamic_partition" and not partition_def_name:
            raise ValueError("partition_mode='dynamic_partition' requires dynamic_partitions_name.")
        payload_targets = check_event_options(
            per_event_runs, event_targets, self.event_payload_op or self.op_name,
            partition_def_name, self.max_payload_tag_chars,
        )
        if per_event_runs and partition_mode == "dynamic_partition" and "dynamic_partition" not in payload_targets:
            payload_targets.append("dynamic_partition")
        payload_op = self.event_payload_op or self.op_name
        payload_tag = self.event_payload_tag
        payload_fields = self.payload_fields
        max_payload_tag_chars = self.max_payload_tag_chars

        default_status = (
            DefaultSensorStatus.RUNNING
            if default_status_str == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            **sensor_target,
        )
        def webhook_inbox_sensor(context: SensorEvaluationContext):
            """Sensor that polls a local webhook inbox JSONL file for new callbacks."""
            try:
                start_line = int(context.cursor) if context.cursor else 0
            except (TypeError, ValueError):
                context.log.warning(f"Unparseable cursor {context.cursor!r} -- restarting from line 0")
                start_line = 0

            numbered, next_cursor, skipped = read_new_inbox_lines_numbered(inbox_path, start_line, max_events_per_tick)
            records = [record for _line_no, record in numbered]

            if skipped:
                context.log.warning(f"Skipped {skipped} malformed inbox line(s) in {inbox_path}")

            if not records:
                context.update_cursor(str(next_cursor))
                return SensorResult(skip_reason=f"No new webhook events in {inbox_path}")

            run_requests = []
            new_partition_keys = []
            if per_event_runs:
                for line_no, record in numbered:
                    rec = record if isinstance(record, dict) else {}
                    body = rec.get("body")
                    event_id = _event_id_for(body, event_id_field)
                    event = {
                        "event_id": event_id,
                        "received_at": rec.get("received_at", ""),
                        "remote_addr": rec.get("remote_addr", ""),
                        "path": rec.get("path", ""),
                        "body": body,
                    }
                    tags = {
                        "webhook/event_id": event_id,
                        "webhook/received_at": str(rec.get("received_at", "")),
                        "webhook/path": str(rec.get("path", "")),
                        "webhook/inbox_line": str(line_no),
                    }
                    extra_tags, run_config, partition_key = event_run_parts(
                        payload_targets, event_id=event_id, payload=project_payload_fields(event, payload_fields),
                        pointer={"inbox_path": inbox_path, "inbox_line": line_no, "event_id": event_id},
                        payload_tag=payload_tag, op_name=payload_op, max_chars=max_payload_tag_chars,
                    )
                    tags.update(extra_tags)
                    if partition_key is not None:
                        new_partition_keys.append(partition_key)
                    run_requests.append(RunRequest(
                        run_key=event_id, tags=tags, run_config=run_config, partition_key=partition_key,
                        asset_selection=run_assets,
                    ))
            for record in ([] if per_event_runs else records):  # the pre-per-event path, unchanged
                body = record.get("body") if isinstance(record, dict) else None
                event_id = _event_id_for(body, event_id_field)

                if partition_mode == "dynamic_partition":
                    new_partition_keys.append(event_id)
                    run_requests.append(RunRequest(run_key=event_id, partition_key=event_id))
                else:
                    run_requests.append(
                        _for_any_job(RunRequest(
                            run_key=event_id,
                            run_config={
                                "ops": {
                                    op_name: {
                                        "config": {
                                            "event_id": event_id,
                                            "received_at": record.get("received_at", "") if isinstance(record, dict) else "",
                                            "remote_addr": record.get("remote_addr", "") if isinstance(record, dict) else "",
                                            "path": record.get("path", "") if isinstance(record, dict) else "",
                                            "body": body,
                                        }
                                    }
                                }
                            },
                        ))
                    )

            dynamic_partitions_requests = (
                [AddDynamicPartitionsRequest(partitions_def_name=partition_def_name,
                                             partition_keys=list(dict.fromkeys(new_partition_keys)))]
                if new_partition_keys and partition_def_name else []
            )

            context.log.info(f"Found {len(run_requests)} new webhook event(s) in {inbox_path} (partition_mode={partition_mode}, per_event_runs={per_event_runs})")
            context.update_cursor(str(next_cursor))
            return SensorResult(run_requests=run_requests, dynamic_partitions_requests=dynamic_partitions_requests)

        return Definitions(sensors=[webhook_inbox_sensor])
