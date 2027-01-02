"""Message Queue Component.

One queue, and what you want done with it. Fill in only the parts you need:

- `table_name`: save waiting messages into a database table, one row per message. A sensor starts it when messages wait.
- `job_name` or `asset_keys`: start one run per message (a job, or assets such as an agent).
- `upstream_asset_key`: send each row of another step to the queue.

Works with Azure Storage queues, Amazon SQS and RabbitMQ (`service`). A message leaves the queue only once it has been
saved, or its run has been asked for.
"""
import json
import os
import uuid
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
import pandas as pd
from dagster import AssetKey, AssetSelection, RunRequest
from pydantic import Field, model_validator


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# BEGIN table-write options (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _table_write_options(engine, df, rows=1000):
    """How DataFrame.to_sql should write `df` to this database.

    Every value of a multi-row INSERT is a parameter, and databases take a limited number (SQL Server 2,100, and 1,000
    rows; SQLite and Postgres 32,766). On SQL Server pandas makes VARCHAR columns, which turn letters the server's code
    page lacks into '?', so text goes into NVARCHAR columns. ClickHouse makes no table without a table engine, and its
    columns take no empty values unless told to: a table that isn't there yet becomes a MergeTree of nullable columns."""
    mssql = engine.dialect.name == "mssql"
    if engine.dialect.name.startswith("clickhouse"):
        from sqlalchemy import DDL, event

        kinds = {"big_integer": "Int64", "integer": "Int32", "small_integer": "Int16", "float": "Float64", "boolean": "Bool",
                 "date": "Date32", "datetime": "DateTime64(6)", "TIMESTAMP": "DateTime64(6)"}

        def _clickhouse_table(conn, clause, many, one, *_):
            if getattr(clause, "__visit_name__", "") == "create_table" and getattr(clause.element, "engine", None) is None:
                names = conn.dialect.identifier_preparer
                columns = ", ".join(f"{names.quote_identifier(c.name)} Nullable({kinds.get(c.type.__visit_name__, 'String')})" for c in clause.element.columns)
                clause = DDL(f"CREATE TABLE {names.format_table(clause.element)} ({columns}) ENGINE = MergeTree ORDER BY tuple()".replace("%", "%%"))
            return clause, many, one

        event.listen(engine, "before_execute", _clickhouse_table, retval=True)
    rows = min(rows or 1000, 1000) if mssql else rows or 1000
    options = {"method": "multi", "chunksize": max(1, min(rows, (2000 if mssql else 30000) // max(1, len(df.columns))))}
    if mssql:
        from urllib.parse import unquote

        from sqlalchemy import NVARCHAR, VARCHAR
        from sqlalchemy.dialects.mssql import DATETIME2

        server = unquote(str(getattr(getattr(engine, "engine", engine), "url", ""))).lower()
        fabric = "datawarehouse.fabric.microsoft.com" in server or "datawarehouse.pbidedicated.windows.net" in server
        synapse = "sql.azuresynapse.net" in server
        text = [c for i, c in enumerate(df.columns) if df.iloc[:, i].map(lambda v: isinstance(v, str)).any()]
        # A Fabric warehouse has no NVARCHAR and no DATETIME; its VARCHAR holds every letter.
        options["dtype"] = {c: VARCHAR(None) if fabric else NVARCHAR(4000 if synapse else None) for c in text}
        if fabric:
            options["dtype"].update({c: DATETIME2(6) for i, c in enumerate(df.columns) if str(df.dtypes.iloc[i]).startswith("datetime64")})
        if synapse:  # takes one row per INSERT
            options["method"] = None
    return options
# END table-write options


# BEGIN message store (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _store_messages(df, db_url, table, schema, if_exists):
    """Write messages to a table. They are often nested; a table cell takes text."""
    import json

    from sqlalchemy import create_engine

    for col in df.columns:
        if df[col].map(lambda v: isinstance(v, (dict, list))).any():
            df[col] = df[col].map(lambda v: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v)
    engine = create_engine(db_url)
    try:
        df.to_sql(table, con=engine, schema=schema, if_exists=if_exists, index=False, **_table_write_options(engine, df))
    finally:
        engine.dispose()
# END message store


def _resolve_db_url(context, resource_key, database_url, database_url_env_var):
    """Resolve a SQLAlchemy-compatible database URL.

    Precedence: a registered resource (WHERE to connect, e.g. postgres_resource)
    if resource_key is set and the resource exposes a 'connection_string'
    property, otherwise a literal database_url, otherwise database_url_env_var.
    The write mechanics (HOW) are unchanged either way -- this only resolves
    the URL that sqlalchemy.create_engine() then connects with.
    """
    import os

    if resource_key:
        resource = getattr(context.resources, resource_key, None)
        if resource is None:
            raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
        url = getattr(resource, "connection_string", None)
        if not url:
            raise ValueError(
                f"Resource {resource_key!r} ({type(resource).__name__}) does not expose a "
                "'connection_string' property, so it can't be used to determine the database "
                "URL automatically. Use database_url / database_url_env_var instead."
            )
        return url
    if database_url:
        return database_url
    if database_url_env_var:
        if database_url_env_var not in os.environ:
            raise KeyError(f"Env var '{database_url_env_var}' is not set")
        return _require_env(database_url_env_var)
    raise ValueError("Set 'resource_key', 'database_url', or 'database_url_env_var'.")


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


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


class _Message:
    def __init__(self, id, text, handle, **info):
        self.id, self.text, self.handle, self.info = id, text, handle, info


def _unpacked(text):
    """A message as written. Azure Functions and the Azure portal store messages as base64: JSON inside is unpacked."""
    import base64

    for candidate in (lambda: text, lambda: base64.b64decode(text, validate=True).decode("utf-8")):
        try:
            found = candidate()
            json.loads(found)
            return found
        except ValueError:
            continue
    return text


class _AzureQueue:
    """Azure Storage queues."""

    def __init__(self, component, connection):
        if connection is not None:
            service = connection.get_queue_client()
        else:
            from azure.storage.queue import QueueServiceClient
            service = QueueServiceClient.from_connection_string(_require_env(component.connection_env_var))
        self.queue = service.get_queue_client(component.queue_name)
        self.as_base64 = component.base64_messages

    def waiting(self):
        return self.queue.get_queue_properties().approximate_message_count or 0

    def receive(self, most, hide_seconds):
        for m in self.queue.receive_messages(messages_per_page=min(32, most), max_messages=most, visibility_timeout=hide_seconds):
            yield _Message(m.id, _unpacked(m.content), m, sent_at=m.inserted_on.isoformat() if m.inserted_on else "", times_read=m.dequeue_count)

    def remove(self, messages):
        for m in messages:
            self.queue.delete_message(m.handle)

    def give_back(self, messages):
        for m in messages:
            self.queue.update_message(m.handle, visibility_timeout=0)

    def create(self):
        from azure.core.exceptions import ResourceExistsError
        try:
            self.queue.create_queue()
        except ResourceExistsError:
            pass

    def send(self, texts):
        import base64
        for text in texts:
            self.queue.send_message(base64.b64encode(text.encode("utf-8")).decode() if self.as_base64 else text)

    def close(self):
        pass


class _SqsQueue:
    """Amazon SQS. `queue_name` is the queue's name or its full address."""

    def __init__(self, component, connection):
        if connection is not None:
            self.client = connection.get_client()
        else:
            import boto3
            self.client = boto3.client("sqs", region_name=component.region_name)
        self.name, self._url = component.queue_name, component.queue_name if "://" in component.queue_name else None

    @property
    def url(self):
        if self._url is None:
            self._url = self.client.get_queue_url(QueueName=self.name)["QueueUrl"]
        return self._url

    def waiting(self):
        found = self.client.get_queue_attributes(QueueUrl=self.url, AttributeNames=["ApproximateNumberOfMessages"])
        return int(found["Attributes"]["ApproximateNumberOfMessages"])

    def receive(self, most, hide_seconds):
        count = 0
        while count < most:
            found = self.client.receive_message(
                QueueUrl=self.url, MaxNumberOfMessages=min(10, most - count), VisibilityTimeout=hide_seconds,
                WaitTimeSeconds=1, AttributeNames=["All"],
            ).get("Messages", [])
            if not found:
                return
            for m in found:
                count += 1
                about = m.get("Attributes", {})
                yield _Message(m["MessageId"], m["Body"], m["ReceiptHandle"], sent_at=about.get("SentTimestamp", ""), times_read=int(about.get("ApproximateReceiveCount", 1)))

    def _in_tens(self, call, entries):
        for i in range(0, len(entries), 10):
            failed = call(QueueUrl=self.url, Entries=entries[i : i + 10]).get("Failed", [])
            if failed:
                raise Exception(f"{self.name}: {len(failed)} messages were refused: {failed[0].get('Message') or failed[0].get('Code')}")

    def remove(self, messages):
        self._in_tens(self.client.delete_message_batch, [{"Id": str(i), "ReceiptHandle": m.handle} for i, m in enumerate(messages)])

    def give_back(self, messages):
        self._in_tens(self.client.change_message_visibility_batch, [{"Id": str(i), "ReceiptHandle": m.handle, "VisibilityTimeout": 0} for i, m in enumerate(messages)])

    def create(self):
        if self._url is None:
            try:
                self.url
            except self.client.exceptions.QueueDoesNotExist:
                extra = {"Attributes": {"FifoQueue": "true"}} if self.name.endswith(".fifo") else {}
                self._url = self.client.create_queue(QueueName=self.name, **extra)["QueueUrl"]

    def send(self, texts):
        in_order = self.url.endswith(".fifo")
        entries = [
            {"Id": str(i), "MessageBody": text, **({"MessageGroupId": "dagster", "MessageDeduplicationId": uuid.uuid4().hex} if in_order else {})}
            for i, text in enumerate(texts)
        ]
        batch, size = [], 0
        for entry in entries:  # one call holds ten messages and 256 KB
            length = len(entry["MessageBody"].encode("utf-8"))
            if batch and (len(batch) == 10 or size + length > 250_000):
                self._in_tens(self.client.send_message_batch, batch)
                batch, size = [], 0
            batch.append(entry)
            size += length
        if batch:
            self._in_tens(self.client.send_message_batch, batch)

    def close(self):
        pass


class _RabbitQueue:
    """RabbitMQ. Messages not removed go back to the queue when the connection closes."""

    def __init__(self, component, connection):
        if connection is not None:
            self.connection = connection.get_connection()
        else:
            import pika
            self.connection = pika.BlockingConnection(pika.URLParameters(_require_env(component.connection_env_var)))
        self.name, self.channel = component.queue_name, self.connection.channel()

    def waiting(self):
        return self.channel.queue_declare(self.name, passive=True).method.message_count

    def receive(self, most, hide_seconds):
        for _ in range(most):
            method, about, body = self.channel.basic_get(self.name, auto_ack=False)
            if method is None:
                return
            yield _Message(about.message_id or f"{self.name}-{uuid.uuid4().hex}", body.decode("utf-8", "replace"), method.delivery_tag, times_read=2 if method.redelivered else 1)

    def remove(self, messages):
        for m in messages:
            self.channel.basic_ack(m.handle)

    def give_back(self, messages):
        for m in messages:
            self.channel.basic_nack(m.handle, requeue=True)

    def create(self):
        import pika
        try:
            self.channel.queue_declare(self.name, passive=True)
        except pika.exceptions.ChannelClosedByBroker:  # not there yet
            self.channel = self.connection.channel()
            self.channel.queue_declare(self.name, durable=True)

    def send(self, texts):
        import pika
        self.channel.confirm_delivery()
        for text in texts:
            self.channel.basic_publish("", self.name, text.encode("utf-8"), pika.BasicProperties(delivery_mode=2, content_type="application/json", message_id=uuid.uuid4().hex), mandatory=True)

    def close(self):
        if self.connection.is_open:
            self.connection.close()


class _ServiceBusQueue:
    """Azure Service Bus. `queue_name` is a queue, or 'topic/subscription' to read and 'topic/' to send to a topic."""

    def __init__(self, component, connection):
        from azure.servicebus import AutoLockRenewer, ServiceBusClient

        self.connection, self.component = connection, component
        self.client = connection.get_client() if connection is not None else ServiceBusClient.from_connection_string(_require_env(component.connection_env_var))
        self.topic, _, self.subscription = component.queue_name.rpartition("/") if "/" in component.queue_name else ("", "", component.queue_name)
        self.renewer, self.receiver = AutoLockRenewer(max_lock_renewal_duration=6 * 3600), None

    def _receiver(self, **kwargs):
        if self.topic:
            return self.client.get_subscription_receiver(self.topic, self.subscription, **kwargs)
        return self.client.get_queue_receiver(self.subscription, **kwargs)

    def _admin(self):
        from azure.servicebus.management import ServiceBusAdministrationClient

        if self.connection is not None:
            return self.connection.get_admin_client()
        return ServiceBusAdministrationClient.from_connection_string(_require_env(self.component.connection_env_var))

    def waiting(self):
        with self._receiver() as receiver:  # counting them needs the Manage right, looking only Listen
            return len(receiver.peek_messages(max_message_count=100))

    def receive(self, most, hide_seconds):
        self.receiver = self._receiver(auto_lock_renewer=self.renewer)
        count = 0
        while count < most:
            found = self.receiver.receive_messages(max_message_count=min(100, most - count), max_wait_time=3)
            if not found:
                return
            for m in found:
                count += 1
                sent_at = m.enqueued_time_utc.isoformat() if m.enqueued_time_utc else ""
                yield _Message(f"{m.sequence_number}-{sent_at}", str(m), m, sent_at=sent_at, times_read=(m.delivery_count or 0) + 1)

    def remove(self, messages):
        for m in messages:
            self.receiver.complete_message(m.handle)

    def give_back(self, messages):
        for m in messages:
            self.receiver.abandon_message(m.handle)

    def create(self):
        if self.topic:
            return
        try:
            self._admin().create_queue(self.subscription)
        except Exception:  # it is there, or the login may not make queues: sending says so if it is missing
            pass

    def send(self, texts):
        from azure.servicebus import ServiceBusMessage

        with (self.client.get_topic_sender(self.topic) if self.topic else self.client.get_queue_sender(self.subscription)) as sender:
            batch = sender.create_message_batch()
            for text in texts:
                try:
                    batch.add_message(ServiceBusMessage(text))
                except ValueError:  # the batch is full, or this one message is larger than the queue takes
                    if len(batch):
                        sender.send_messages(batch)
                    batch = sender.create_message_batch()
                    batch.add_message(ServiceBusMessage(text))
            if len(batch):
                sender.send_messages(batch)

    def close(self):
        self.renewer.close()
        if self.receiver is not None:
            self.receiver.close()
        self.client.close()


_SERVICES = {"azure_queue": _AzureQueue, "servicebus": _ServiceBusQueue, "sqs": _SqsQueue, "rabbitmq": _RabbitQueue}


def _rows_of(text):
    """The table rows in one message: a JSON object is one, a list of objects several, anything else a `message` column."""
    try:
        found = json.loads(text)
    except ValueError:
        return [{"message": text}]
    rows = found if isinstance(found, list) else [found]
    return rows if rows and all(isinstance(r, dict) for r in rows) else [{"message": text}]


class MessageQueueComponent(dg.Component, dg.Model, dg.Resolvable):
    """Work with one message queue: save its messages to a table, start runs from them, or send rows to it.

    Example:
        ```yaml
        type: dagster_community_components.MessageQueueComponent
        attributes:
          service: azure_queue
          queue_name: orders
          resource_key: adls_resource
          action: save_to_table
          table_name: raw_orders
          database_url_env_var: DATABASE_URL
        ```
    """

    service: Literal["azure_queue", "servicebus", "sqs", "rabbitmq"] = Field(description="Where the queue is: 'azure_queue' (Azure Storage), 'servicebus' (Azure Service Bus), 'sqs' (Amazon SQS) or 'rabbitmq'.")
    queue_name: str = Field(description="Name of the queue, e.g. 'orders'. For Amazon SQS the full queue address works too. For a Service Bus topic: 'topic/subscription' to read, 'topic/' to send.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a connection in this project: an Azure storage, Service Bus, Amazon SQS or RabbitMQ one. Its login is used instead of the connection settings here.",
    )
    connection_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable holding the connection string of the storage account (azure_queue) or of the Service Bus namespace (servicebus), or the address with login, amqp://… (rabbitmq). Set this or resource_key. Amazon SQS uses the machine's own AWS login.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    region_name: Optional[str] = Field(default=None, description="Amazon SQS only: the AWS region.")
    action: Literal["save_to_table", "start_runs", "send_rows"] = Field(
        description="What to do with the queue: 'save_to_table' saves its messages as they arrive, 'start_runs' starts a job or agent for each message, 'send_rows' puts a step's rows in it."
    )

    table_name: Optional[str] = Field(default=None, description="Table to save the messages in.")
    asset_name: Optional[str] = Field(default=None, description="Name of the step that saves messages. The table's name unless set.")
    database_url_env_var: Optional[str] = Field(default=None, description="Environment variable holding the database address. Set this or database_resource_key.", json_schema_extra={"ui:widget": "env_var"})
    database_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a database connection in this project, instead of database_url_env_var.")
    schema_name: Optional[str] = Field(default=None, description="Schema of the table.")
    if_exists: Literal["append", "replace", "fail"] = Field(default="append", description="When the table is already there: 'append' adds the rows, 'replace' starts it over, 'fail' stops.")
    max_messages: int = Field(default=10000, ge=1, description="Most messages to save in one run.")
    hide_seconds: int = Field(default=300, ge=1, description="Seconds other readers don't see the messages while a run saves them (azure_queue and sqs: the others keep them until the run is done).")

    job_name: Optional[str] = Field(default=None, description="Start this job once per message. The message is in the run's tag sensor/event.")
    asset_keys: Optional[List[str]] = Field(default=None, description="Run these assets, such as an agent, once per message. The message is in the run's tag agentic/input, which agentic_pipeline reads as {input}.")
    event_payload_tag: Optional[str] = Field(default=None, description="Another name for the run tag that holds the message as text.")
    max_payload_tag_chars: int = Field(default=4000, ge=256, description="Longest message text in the run tag. A longer one is cut, with a note saying so.")

    watch: bool = Field(default=True, description="When saving to a table: look in the queue and start the step when messages are waiting. Off: run it yourself or on a schedule.")
    sensor_name: Optional[str] = Field(default=None, description="Name of the sensor that looks in the queue. '<queue>_messages' unless set.")
    minimum_interval_seconds: int = Field(default=30, ge=1, description="Seconds between two looks in the queue.")
    max_runs_per_look: int = Field(default=10, ge=1, le=100, description="With job_name or asset_keys: most messages to take in one look.")
    default_status: Literal["running", "stopped"] = Field(default="running", description="Whether the sensor is on from the start.")

    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="Step whose rows to send. Each row is one message, as JSON.")
    send_asset_name: Optional[str] = Field(default=None, description="Name of the step that sends. 'send_to_<queue>' unless set.")
    create_if_missing: bool = Field(default=True, description="When sending: make the queue if it does not exist yet.")
    base64_messages: bool = Field(default=False, description="azure_queue only: write messages as base64. Turn on when Azure Functions reads the queue: it expects that by default.")

    partition_type: Optional[Literal["daily", "weekly", "monthly", "hourly", "cron", "static", "dynamic"]] = Field(default=None, description="When sending: work in partitions, and send only the rows of the partition being run.")
    partition_start: Optional[str] = Field(default=None, description="First partition, as an ISO date such as '2026-01-01'. Needed for partitions by time.")
    partition_date_column: Optional[str] = Field(default=None, description="Column with the date or time that says which partition a row belongs to.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static partitions, e.g. 'north,south'.")
    partition_static_column: Optional[str] = Field(default=None, description="Column with the value that says which static or dynamic partition a row belongs to.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set, when partition_type is 'dynamic'.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Cron expression, when partition_type is 'cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition names, when partition_type is 'cron'.")
    partition_end_offset: int = Field(default=0, description="1 also offers the day (week, hour…) that is still going on.")
    partition_timezone: Optional[str] = Field(default=None, description="Time zone of the partitions, e.g. 'America/New_York'. UTC unless set.")

    include_preview_metadata: bool = Field(default=True, description="Show a few of the rows on the run.")
    preview_rows: int = Field(default=10, ge=1, description="How many rows to show.")
    group_name: Optional[str] = Field(default=None, description="Group of the steps on the map.")
    description: Optional[str] = Field(default=None, description="Description of the step.")
    deps: Optional[List[str]] = Field(default=None, description="Steps that must run before the one that saves messages.")
    owners: Optional[List[str]] = Field(default=None, description="Owners: 'team:name' or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Tags for the steps.")
    kinds: Optional[List[str]] = Field(default=None, description="Kinds shown on the steps. The service and 'sql' unless set.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Times to try again when a step fails.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between two tries.")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="'fixed', 'linear' or 'exponential' waiting between tries.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("asset_keys", "deps", "owners", "kinds"), csv=("partition_values",), tags=("asset_tags",))

    @model_validator(mode="after")
    def _check(self):
        name = f"message_queue {self.queue_name!r}"
        needs = {"save_to_table": ("table_name",), "start_runs": ("job_name", "asset_keys"), "send_rows": ("upstream_asset_key",)}
        given = [f for f in needs[self.action] if getattr(self, f)]
        if len(given) != 1:
            raise ValueError(f"{name}: action {self.action} needs {' or '.join(needs[self.action])}{', not both' if given else ''}.")
        other = [f for a, fields in needs.items() if a != self.action for f in fields if getattr(self, f)]
        if other:
            raise ValueError(f"{name}: {', '.join(other)} does not go with action {self.action}. Add a second message_queue for it.")
        if self.table_name and bool(self.database_url_env_var) == bool(self.database_resource_key):
            raise ValueError(f"{name}: table_name needs a database: set database_url_env_var or database_resource_key, one of them.")
        if self.service != "sqs" and not (self.resource_key or self.connection_env_var):
            raise ValueError(f"{name}: choose a connection (resource_key) or fill in connection_env_var.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig

        return ComponentFormConfig(label="Message Queue", editable=True)

    def _open(self, context):
        return _SERVICES[self.service](self, getattr(context.resources, self.resource_key) if self.resource_key else None)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        slug = "".join(c if c.isalnum() else "_" for c in self.queue_name.rstrip("/").rsplit("/", 1)[-1])
        assets, sensors = [], []
        connection = {self.resource_key} if self.resource_key else set()
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            backoff = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                backoff=None if backoff == "fixed" else dg.Backoff[backoff.upper()],
            )
        shared = dict(group_name=self.group_name, owners=self.owners or None, tags=self.asset_tags or None, retry_policy=retry_policy)
        if self.table_name:
            assets.append(self._save_step(connection, shared))
        if self.upstream_asset_key:
            assets.append(self._send_step(slug, connection, shared))
        if self.job_name or self.asset_keys or (self.table_name and self.watch):
            sensors.append(self._sensor(slug, connection, assets))
        return dg.Definitions(assets=assets, sensors=sensors)

    def _preview(self, df):
        if not self.include_preview_metadata:
            return {}
        return {"preview": dg.MetadataValue.md(df.head(self.preview_rows).to_markdown(index=False) or "")}

    def _save_step(self, connection, shared):
        component = self

        @dg.asset(
            key=AssetKey.from_user_string(self.asset_name or self.table_name),
            description=self.description or f"Messages from the queue {self.queue_name}, saved into {self.table_name}.",
            kinds=set(self.kinds or [self.service.split("_")[0], "sql"]),
            deps=[AssetKey.from_user_string(k) for k in self.deps or []],
            required_resource_keys=connection | ({self.database_resource_key} if self.database_resource_key else set()),
            **shared,
        )
        def save_messages(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            db_url = _resolve_db_url(context, component.database_resource_key, None, component.database_url_env_var)
            table = f"{component.schema_name}.{component.table_name}" if component.schema_name else component.table_name
            queue = component._open(context)
            messages, seen = [], set()
            try:
                for message in queue.receive(component.max_messages, component.hide_seconds):
                    if message.id in seen:  # its hiding time ran out while reading: everything waiting has been read
                        break
                    seen.add(message.id)
                    messages.append(message)
                rows = [row for message in messages for row in _rows_of(message.text)]
                if not rows:
                    context.log.info("No messages are waiting.")
                    return dg.MaterializeResult(metadata={"dagster/row_count": 0, "messages_saved": 0, "table": table})
                df = pd.DataFrame(rows)
                try:
                    _store_messages(df, db_url, component.table_name, component.schema_name, component.if_exists)
                except Exception:
                    try:
                        queue.give_back(messages)
                        context.log.warning(f"Saving failed: the {len(messages)} messages are back in the queue.")
                    except Exception as e:  # they come back by themselves
                        context.log.warning(f"Saving failed: the {len(messages)} messages come back after {component.hide_seconds} seconds ({e}).")
                    raise
                queue.remove(messages)
            finally:
                queue.close()
            return dg.MaterializeResult(metadata={"dagster/row_count": len(df), "messages_saved": len(messages), "table": table, **component._preview(df)})

        return save_messages

    def _send_step(self, slug, connection, shared):
        component = self
        values = ",".join(self.partition_values) if isinstance(self.partition_values, list) else self.partition_values
        partitions = _build_partitions_def(
            self.partition_type, self.partition_start, values, self.dynamic_partition_name, None,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        @dg.asset(
            key=AssetKey.from_user_string(self.send_asset_name or f"send_to_{slug}"),
            ins={"upstream": dg.AssetIn(key=AssetKey.from_user_string(self.upstream_asset_key))},
            description=(None if self.table_name else self.description) or f"Sends each row to the queue {self.queue_name}.",
            kinds=set(self.kinds or [self.service.split("_")[0]]),
            partitions_def=partitions,
            required_resource_keys=connection,
            **shared,
        )
        def send_rows(context: dg.AssetExecutionContext, upstream: Any) -> dg.MaterializeResult:
            df = pd.concat(upstream.values(), ignore_index=True) if isinstance(upstream, dict) else upstream
            if context.has_partition_key or context.has_partition_key_range:
                if component.partition_date_column and isinstance(partitions, dg.TimeWindowPartitionsDefinition):
                    window, when = context.partition_time_window, pd.to_datetime(df[component.partition_date_column], errors="coerce")
                    when = when.dt.tz_localize(window.start.tzinfo) if when.dt.tz is None else when
                    df = df[(when >= pd.Timestamp(window.start)) & (when < pd.Timestamp(window.end))]
                elif component.partition_static_column:
                    df = df[df[component.partition_static_column].astype(str).isin([str(k) for k in context.partition_keys])]
            # pandas writes dates as ISO text and empty cells as null, which plain JSON cannot
            texts = [json.dumps(row, ensure_ascii=False) for row in json.loads(df.to_json(orient="records", date_format="iso", default_handler=str))]
            queue = component._open(context)
            try:
                if component.create_if_missing:
                    queue.create()
                queue.send(texts)
            finally:
                queue.close()
            return dg.MaterializeResult(metadata={"messages_sent": len(texts), "queue": component.queue_name, **component._preview(df)})

        return send_rows

    def _sensor(self, slug, connection, assets):
        component, name = self, self.sensor_name or f"{slug}_messages"
        saves = bool(self.table_name)
        if saves:
            target, run_assets, tag = {"asset_selection": AssetSelection.assets(assets[0].key)}, [assets[0].key], None
        elif self.job_name:
            target, run_assets, tag = {"job_name": self.job_name}, None, self.event_payload_tag
        else:
            run_assets = [AssetKey.from_user_string(k) for k in self.asset_keys]
            target, tag = {"asset_selection": AssetSelection.assets(*run_assets)}, self.event_payload_tag or "agentic/input"

        @dg.sensor(
            name=name, minimum_interval_seconds=self.minimum_interval_seconds, required_resource_keys=connection,
            default_status=dg.DefaultSensorStatus.RUNNING if self.default_status == "running" else dg.DefaultSensorStatus.STOPPED,
            description=f"Looks in the queue {self.queue_name}.", **target,
        )
        def message_sensor(context: dg.SensorEvaluationContext, **_resources):
            try:
                queue = component._open(context)
            except Exception as e:
                return dg.SensorResult(skip_reason=f"Could not reach the queue {component.queue_name!r}: {e}")
            try:
                if saves:
                    waiting = queue.waiting()
                    if not waiting:
                        return dg.SensorResult(skip_reason="No messages are waiting.")
                    going = [dg.DagsterRunStatus.QUEUED, dg.DagsterRunStatus.NOT_STARTED, dg.DagsterRunStatus.STARTING, dg.DagsterRunStatus.STARTED]
                    if context.instance.get_runs(dg.RunsFilter(tags={"message_queue": name}, statuses=going), limit=1):
                        return dg.SensorResult(skip_reason=f"{waiting} messages are waiting; the last run is still going.")
                    return dg.SensorResult(run_requests=[RunRequest(asset_selection=run_assets, tags={"message_queue": name})])
                requests = []
                for message in queue.receive(component.max_runs_per_look, 60):
                    event = {"message_id": message.id, "body": message.text, "queue_name": component.queue_name, **message.info}
                    requests.append(_for_any_job(_message_run(
                        run_key=message.id, text=message.text, run_config={"ops": {"config": event}},
                        assets=run_assets, tag=tag, max_chars=component.max_payload_tag_chars,
                    )))
                    try:
                        queue.remove([message])
                    except Exception as e:  # it comes back later with the same run key: no second run
                        context.log.warning(f"Could not take message {message.id} out of the queue: {e}")
                return dg.SensorResult(run_requests=requests) if requests else dg.SensorResult(skip_reason="No messages are waiting.")
            except Exception as e:
                context.log.error(f"Could not read the queue {component.queue_name!r}: {e}")
                return dg.SensorResult(skip_reason=f"Could not read the queue {component.queue_name!r}: {str(e).splitlines()[0] if str(e) else type(e).__name__}")
            finally:
                queue.close()

        return message_sensor
