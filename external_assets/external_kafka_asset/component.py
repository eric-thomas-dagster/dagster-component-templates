"""External Kafka Asset Component.

Set `create_observation_sensor: true` to also get the polling sensor that
`KafkaObservationSensorComponent` provides standalone -- one component,
one YAML, asset + sensor wired together automatically. The standalone
sensor component is unaffected and still exists for cases where the
sensor needs to observe an asset_key defined elsewhere.
"""
import json
import re
from typing import Any, Dict, List, Optional
import dagster as dg
from pydantic import Field

def _safe_sensor_name_part(s: str) -> str:
    """Sanitize a vendor identifier (which may contain '-', '.', '/', '+', etc.)
    into a valid Dagster sensor-name fragment (must match ^[A-Za-z0-9_]+$)."""
    return re.sub(r"[^A-Za-z0-9_]", "_", s)


def _s3_sink_check_landed_partitions(
    entries, s3_sink, partitions_def, event_cls, confirmed_by_key, max_per_tick, context,
):
    """For each entry, check whether a Kafka Connect S3 sink has flushed
    anything under '{topics_dir}/{topic}/' with a LastModified after a given
    (not-yet-confirmed) partition's window end -- Kafka offsets existing
    doesn't mean a downstream consumer reading the sink's S3 output can see
    that day's data yet. Reuses the exact boto3 list_objects_v2/paginator
    idiom `external_s3_asset`'s own sensor already uses. Returns
    (new_events, updated confirmed_by_key dict)."""
    if partitions_def is None or not hasattr(partitions_def, "time_window_for_partition_key"):
        return [], confirmed_by_key  # only time-window partitions_defs have a window to compare against

    try:
        import boto3
    except ImportError:
        context.log.warning("s3_sink is configured but boto3 is not installed -- skipping S3 landing checks this tick.")
        return [], confirmed_by_key

    try:
        s3 = boto3.client("s3", region_name=s3_sink.region_name)
    except Exception as ex:
        context.log.error(f"s3_sink: boto3 client construction failed: {ex}")
        return [], confirmed_by_key

    new_events = []
    updated = dict(confirmed_by_key)

    all_keys = partitions_def.get_partition_keys()  # already respects this component's own end_offset
    for e in entries:
        key_str = e["key"]
        confirmed = set(updated.get(key_str, []))
        unconfirmed = [k for k in all_keys if k not in confirmed][:max_per_tick]
        if not unconfirmed:
            continue

        prefix = f"{s3_sink.topics_dir}/{e['topic']}/"
        latest = None
        try:
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=s3_sink.bucket, Prefix=prefix):
                for o in page.get("Contents", []):
                    lm = o.get("LastModified")
                    if lm and (latest is None or lm > latest):
                        latest = lm
        except Exception as ex:
            context.log.error(f"s3_sink: list s3://{s3_sink.bucket}/{prefix} failed: {ex}")
            continue
        if latest is None:
            continue  # nothing has ever landed for this topic yet

        for partition_key in unconfirmed:
            window_end = partitions_def.time_window_for_partition_key(partition_key).end
            if latest <= window_end:
                continue  # most recent flush is still before this partition's window closed
            new_events.append(event_cls(
                asset_key=dg.AssetKey.from_user_string(key_str),
                partition=partition_key,
                metadata={
                    "s3_sink/bucket": s3_sink.bucket,
                    "s3_sink/prefix": prefix,
                    "s3_sink/last_modified": latest.isoformat(),
                },
            ))
            confirmed.add(partition_key)
        updated[key_str] = sorted(confirmed)

    return new_events, updated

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


class KafkaS3SinkConfig(dg.Model):
    """A Kafka Connect S3 sink connector flushing this topic's data to S3 --
    separate from this component's own Kafka offset observation, since
    "the offset exists" doesn't mean "the day's data has landed in S3" for
    downstream consumers reading from the sink's output, not from Kafka
    directly."""

    bucket: str = Field(description="S3 bucket the Kafka Connect S3 sink connector writes to.")
    region_name: Optional[str] = Field(default=None, description="AWS region for the S3 client. Defaults to boto3's own region resolution.")
    topics_dir: str = Field(default="topics", description="S3 key prefix under which the sink connector organizes per-topic output (e.g. 'topics' for keys like 'topics/<topic>/...').")


class ExternalKafkaAsset(dg.Component, dg.Model, dg.Resolvable):
    bootstrap_servers: str = Field(default="", description="Comma-separated Kafka broker addresses")
    asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Dagster asset key for a single topic. Mutually exclusive with `topics:` -- use "
            "this (with `topic:`) to declare exactly one topic, or `topics:` to declare several "
            "from one component instance sharing bootstrap_servers and one observation sensor."
        ),
    )
    topic: Optional[str] = Field(
        default=None,
        description="Kafka topic name for a single topic. Mutually exclusive with `topics:`.",
    )
    topics: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Declare several Kafka topics as external assets from one component instance, "
            "instead of one ExternalKafkaAsset YAML block (and, with "
            "create_observation_sensor=true, one polling sensor and one Kafka connection) per "
            "topic. Each entry: `key` (Dagster asset key, required), `topic` (Kafka topic name, "
            "required), plus optional `deps` (list of upstream asset key strings), `owners` "
            "(list of strings), `metadata` (dict), `group_name`, `description`. All entries "
            "share this component's bootstrap_servers, partitioning config, and (if enabled) ONE "
            "sensor that polls every topic's offsets over a single Kafka connection per tick -- "
            "set `sensor_name` explicitly when using `topics:` with create_observation_sensor=true "
            "(there's no single topic name to derive a default from). Mutually exclusive with the "
            "top-level `asset_key`/`topic` fields."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    description: Optional[str] = Field(default=None, description="Human-readable description")

    create_observation_sensor: bool = Field(
        default=False,
        description=(
            "Also create the polling sensor that keeps this external asset's health/data-version "
            "current (same logic as the standalone KafkaObservationSensorComponent). "
            "When False (default), this component only declares the AssetSpec -- pair it with a "
            "separate KafkaObservationSensorComponent yourself if you want observation."
        ),
    )
    sensor_name: Optional[str] = Field(
        default=None,
        description=(
            "Unique sensor name. Defaults to '{topic}__observation_sensor' in single-topic mode "
            "(asset_key/topic). Required when using `topics:` (no single topic name to derive a "
            "default from). Only used when create_observation_sensor=True."
        ),
    )
    consumer_group: Optional[str] = Field(
        default=None,
        description="Kafka consumer group to watch: the observation sensor also says how many messages it still has to read in each topic (consumer_lag)",
    )
    check_interval_seconds: int = Field(
        default=300,
        description="Seconds between health checks. Only used when create_observation_sensor=True.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Kafka connection in this project. Its login is used instead of the "
            "connection settings here. A resource written in Python with .observe(source) -> "
            "{'data_version': ..., **metadata} also works, and is asked instead."
        ),
    )
    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), the sensor emits AssetMaterialization (asset shows healthy/green, "
            "downstream AutomationCondition.eager() fires on parent updates). When False, emits "
            "AssetObservation instead (no Dagster+ credit charge, but eager()-style conditions won't "
            "fire). Only used when create_observation_sensor=True."
        ),
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'static'|'dynamic'|'multi', or None for unpartitioned.",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="ISO start date for time-based partition types (e.g. '2024-01-01').",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static / multi partition types.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec; overrides flat fields when set.",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds badge, replacing the default. Default: ['kafka', 'streaming'].",
    )
    s3_sink: Optional[KafkaS3SinkConfig] = Field(
        default=None,
        description=(
            "Optional Kafka Connect S3 sink connector flushing this topic's data to S3. When set "
            "(and create_observation_sensor=true with a daily/weekly/monthly/hourly/cron "
            "partitions_def), the sensor also checks whether an object under "
            "'{topics_dir}/{topic}/' has a LastModified after a given partition's window end, and "
            "once confirmed emits a partitioned observation/materialization for that partition -- "
            "once per partition, cursored, never re-emitted after it's confirmed."
        ),
    )
    s3_sink_max_partitions_per_tick: int = Field(
        default=10,
        description=(
            "Max not-yet-confirmed partitions (oldest first) to check against S3 per sensor tick, "
            "per topic. Bounds the catch-up cost on the first tick against a long-lived "
            "partitions_def; remaining partitions are picked up on later ticks."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds',), csv=('partition_values',), tags=())

    def _resolve_topic_entries(self) -> List[Dict[str, Any]]:
        """Normalize the single-topic (asset_key/topic) and multi-topic (topics:) shapes
        into one list of `{key, topic, deps, owners, metadata, group_name, description}` dicts.
        """
        has_single = bool(self.asset_key or self.topic)
        has_multi = bool(self.topics)
        if has_single and has_multi:
            raise ValueError(
                "Set either asset_key/topic (single topic) or topics: (several topics), not both."
            )
        if not has_single and not has_multi:
            raise ValueError("Set either asset_key/topic (single topic) or topics: (several topics).")

        if has_single:
            if not self.asset_key or not self.topic:
                raise ValueError("Both asset_key and topic are required in single-topic mode.")
            return [{
                "key": self.asset_key,
                "topic": self.topic,
                "deps": None,
                "owners": None,
                "metadata": None,
                "group_name": self.group_name,
                "description": self.description,
            }]

        entries = []
        seen_keys = set()
        for i, raw in enumerate(self.topics):
            if not isinstance(raw, dict):
                raise ValueError(f"topics[{i}] must be a mapping, got {type(raw).__name__}")
            key = raw.get("key")
            topic = raw.get("topic")
            if not key:
                raise ValueError(f"topics[{i}] is missing required field 'key'")
            if not topic:
                raise ValueError(f"topics[{i}] ({key!r}) is missing required field 'topic'")
            if key in seen_keys:
                raise ValueError(f"topics: duplicate key {key!r}")
            seen_keys.add(key)
            entries.append({
                "key": key,
                "topic": topic,
                "deps": raw.get("deps"),
                "owners": raw.get("owners"),
                "metadata": raw.get("metadata"),
                "group_name": raw.get("group_name", self.group_name),
                "description": raw.get("description"),
            })
        return entries

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='External Kafka Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.resource_key or self.bootstrap_servers):
            raise ValueError("external_kafka_asset: choose a connection (resource_key) or fill in bootstrap_servers.")
        entries = self._resolve_topic_entries()
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        spec_kinds = set(self.kinds) if self.kinds else {"kafka", "streaming"}
        specs = []
        for e in entries:
            metadata = {
                "bootstrap_servers": self.bootstrap_servers,
                "topic": e["topic"],
                "dagster.observability_type": "external",
            }
            if e["metadata"]:
                metadata.update(e["metadata"])
            specs.append(dg.AssetSpec(
                key=dg.AssetKey.from_user_string(e["key"]),
                group_name=e["group_name"],
                description=e["description"] or f"Kafka topic {e['topic']}",
                kinds=spec_kinds,
                deps=[dg.AssetKey.from_user_string(d) for d in e["deps"]] if e["deps"] else None,
                owners=e["owners"] or None,
                metadata=metadata,
                partitions_def=partitions_def,
            ))

        if not self.create_observation_sensor:
            return dg.Definitions(assets=specs)

        is_multi = self.topics is not None
        if is_multi and not self.sensor_name:
            raise ValueError(
                "sensor_name is required when using topics: with create_observation_sensor=true "
                "(there's no single topic name to derive a default from)."
            )
        sensor_name = self.sensor_name or f"{_safe_sensor_name_part(entries[0]['topic'])}__observation_sensor"
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()
        _entries = entries
        _self = self

        @dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=self.check_interval_seconds,
            required_resource_keys=required_resource_keys,
            asset_selection=dg.AssetSelection.assets(*[dg.AssetKey.from_user_string(e["key"]) for e in _entries]),
        )
        def _kafka_obs(context: dg.SensorEvaluationContext, **_resources):
            from dagster._core.definitions.data_version import DATA_VERSION_TAG
            _event_cls = dg.AssetMaterialization if _self.emit_materialization else dg.AssetObservation
            events = []

            cursor_state = json.loads(context.cursor) if context.cursor else {}
            confirmed_by_key = cursor_state.get("s3_sink_confirmed", {})

            def _finish(events):
                if _self.s3_sink:
                    s3_events, new_confirmed = _s3_sink_check_landed_partitions(
                        _entries, _self.s3_sink, partitions_def, _event_cls, confirmed_by_key,
                        _self.s3_sink_max_partitions_per_tick, context,
                    )
                    events = events + s3_events
                    new_cursor = json.dumps({"s3_sink_confirmed": new_confirmed})
                else:
                    new_cursor = context.cursor or ""
                if not events:
                    return dg.SensorResult(cursor=new_cursor, skip_reason="no topics observed this tick")
                return dg.SensorResult(asset_events=events, cursor=new_cursor)

            # ── Resource-backed path (preferred): one client.observe() call per topic ──
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "observe")):
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return dg.SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                for e in _entries:
                    try:
                        observed: dict[str, Any] = dict(client.observe(e["topic"], **({"consumer_group": _self.consumer_group} if _self.consumer_group else {})))
                    except Exception as ex:
                        context.log.error(f"resource '{resource_key}'.observe({e['topic']!r}) failed: {ex}")
                        continue
                    data_version = str(observed.pop("data_version", ""))
                    events.append(_event_cls(
                        asset_key=dg.AssetKey.from_user_string(e["key"]),
                        metadata=observed,
                        tags={DATA_VERSION_TAG: data_version} if data_version else None,
                    ))
                return _finish(events)

            # ── Native kafka-python path: ONE connection, polled for every topic ──
            try:
                from kafka import KafkaConsumer, TopicPartition
            except ImportError:
                return dg.SensorResult(skip_reason="kafka-python not installed")

            try:
                consumer = KafkaConsumer(bootstrap_servers=_self.bootstrap_servers, group_id=_self.consumer_group, enable_auto_commit=False)
            except Exception as ex:
                return dg.SensorResult(skip_reason=f"Kafka connection failed: {ex}")

            try:
                for e in _entries:
                    topic = e["topic"]
                    try:
                        partitions = consumer.partitions_for_topic(topic) or set()
                        tps = [TopicPartition(topic, p) for p in partitions]
                        end_offsets = consumer.end_offsets(tps) if tps else {}
                        behind = _consumer_lag(consumer, tps, end_offsets, _self.consumer_group)
                    except Exception as ex:
                        context.log.error(f"Offset query for topic {topic!r} failed: {ex}")
                        continue
                    total_messages = sum(end_offsets.values())
                    # Per-partition offsets → repartition-safe DataVersion.
                    offsets_by_partition = {str(tp.partition): int(off) for tp, off in end_offsets.items()}
                    data_version = json.dumps(offsets_by_partition, sort_keys=True)
                    obs_metadata = {
                        "partition_count": len(partitions),
                        "total_end_offset": total_messages,
                        "topic": topic,
                        "bootstrap_servers": _self.bootstrap_servers,
                        **behind,
                    }
                    events.append(_event_cls(
                        asset_key=dg.AssetKey.from_user_string(e["key"]),
                        metadata=obs_metadata,
                        tags={DATA_VERSION_TAG: data_version},
                    ))
            finally:
                consumer.close()

            return _finish(events)

        return dg.Definitions(assets=specs, sensors=[_kafka_obs])


def _consumer_lag(consumer, tps, end_offsets, group) -> dict:
    """How many messages the group still has to read. Nothing confirmed yet, or confirmed messages since deleted: from the first one there is."""
    if not group:
        return {}
    first = consumer.beginning_offsets(tps) if tps else {}
    return {"consumer_group": group, "consumer_lag": int(sum(end_offsets[t] - max(consumer.committed(t) or 0, first[t]) for t in tps))}
