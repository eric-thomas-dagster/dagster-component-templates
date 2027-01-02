"""Kafka to Database Asset Component.

Consumes a batch of messages from a Kafka topic and writes them to a database
table via SQLAlchemy. Designed to be triggered by kafka_monitor.

Each message body is expected to be JSON. The batch size is configurable.
"""
from typing import Literal, Any, Dict, List, Optional, Union
import dagster as dg
from dagster import AssetCheckExecutionContext, AssetExecutionContext, Config
from pydantic import Field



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



def _reach_kafka(consumer, topic, said):
    """Fail now when Kafka can't be reached or refuses the login, with its own reason.

    A consumer itself only keeps trying, which looks the same as a topic without messages. `said` is filled by the
    consumer's error_cb."""
    try:
        consumer.list_topics(topic, timeout=20)
    except Exception as e:
        consumer.poll(1)  # hands over what error_cb was told
        raise RuntimeError(f"Could not read from Kafka: {'; '.join(dict.fromkeys(said)) or e}") from e


def _reader(value_format, connection):
    """How a message's bytes become a record."""
    import json

    if value_format == "avro":
        from confluent_kafka.schema_registry.avro import AvroDeserializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        read = AvroDeserializer(connection.schema_registry())
        return lambda value, topic: read(value, SerializationContext(topic, MessageField.VALUE))
    if value_format == "text":
        return lambda value, topic: {"value": value.decode("utf-8", errors="replace")}
    # A schema registry puts a 0 and the schema's number (4 bytes) in front of its JSON.
    return lambda value, topic: json.loads((value[5:] if value[:1] == b"\x00" else value).decode("utf-8"))


def _registry_trouble(error):
    """Whether the schema registry didn't answer, rather than the message being unreadable."""
    while error is not None:
        status = getattr(error, "http_status_code", None)
        if status is not None:
            return status != 404  # 404: it has no such schema
        if isinstance(error, OSError) or type(error).__module__.split(".")[0] in ("httpx", "httpcore", "requests", "urllib3"):
            return True
        error = error.__cause__ or error.__context__
    return False


def _origin(msg, topic):
    import datetime

    kind, at = msg.timestamp()
    key = msg.key()
    return {
        "_topic": topic, "_partition": msg.partition(), "_offset": msg.offset(),
        "_key": key.decode("utf-8", errors="replace") if key is not None else None,
        "_message_time": datetime.datetime.fromtimestamp(at / 1000, datetime.timezone.utc).replace(tzinfo=None) if kind else None,
    }


def _remove_same_messages(conn, schema, table, df):
    """Take out the rows of these very messages, left by a run that stopped after writing and before confirming."""
    import sqlalchemy as sa

    if not sa.inspect(conn).has_table(table, schema=schema):
        return
    there = {c["name"] for c in sa.inspect(conn).get_columns(table, schema=schema)}
    if not {"_topic", "_partition", "_offset"} <= there:
        raise ValueError(f"Table {table!r} was made without include_message_info: it has no _topic, _partition and _offset columns. Add them, or use another table.")
    t = sa.table(table, sa.column("_topic"), sa.column("_partition"), sa.column("_offset"), schema=schema)
    for (topic, partition), rows in df.groupby(["_topic", "_partition"]):
        conn.execute(sa.delete(t).where(t.c._topic == topic, t.c._partition == int(partition), t.c._offset.between(int(rows["_offset"].min()), int(rows["_offset"].max()))))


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



def _build_kafka_landing_checks(asset_key, asset_checks_cfg, resource_key, database_url, database_url_env_var):
    """One @dg.asset_check per `asset_checks:` entry: `sql`'s first row's first column is a
    violation count (0 passes, any other value fails) -- same convention as sql_transform's own
    `checks:` field. `{partition_key}` in `sql` is substituted with the run's partition key,
    matching table_name's own token-substitution style (no Jinja here, unlike sql_transform,
    since this component never had a template engine to begin with)."""
    if not asset_checks_cfg:
        return []
    defs = []
    for i, check_cfg in enumerate(asset_checks_cfg):
        if not isinstance(check_cfg, dict) or not check_cfg.get("name") or not check_cfg.get("sql"):
            raise ValueError(f"asset_checks[{i}] must be a mapping with at least 'name' and 'sql'.")
        defs.append(_make_kafka_landing_check(
            asset_key=asset_key,
            check_name=check_cfg["name"],
            check_sql_template=check_cfg["sql"],
            blocking=bool(check_cfg.get("blocking", False)),
            resource_key=resource_key,
            database_url=database_url,
            database_url_env_var=database_url_env_var,
        ))
    return defs


def _make_kafka_landing_check(asset_key, check_name, check_sql_template, blocking, resource_key, database_url, database_url_env_var):
    """Factory function, not a default-argument trick inside the `asset_checks:` loop -- a plain
    closure over loop variables would have every check share the LAST entry's sql/name (the same
    late-binding bug sql_transform's own per-item factory function already guards against)."""

    @dg.asset_check(asset=asset_key, name=check_name, blocking=blocking,
                     required_resource_keys={resource_key} if resource_key else set())
    def _check(context: AssetCheckExecutionContext):
        from sqlalchemy import create_engine, text as _sql_text

        db_url = _resolve_db_url(context, resource_key, database_url, database_url_env_var)
        rendered = check_sql_template
        if getattr(context, "has_partition_key", False):
            rendered = rendered.replace("{partition_key}", context.partition_key)
        engine = create_engine(db_url)
        try:
            with engine.begin() as conn:
                result = conn.execute(_sql_text(rendered))
                row = result.fetchone()
                count = row[0] if row else 0
        finally:
            engine.dispose()
        return dg.AssetCheckResult(passed=(count in (0, None)), metadata={"violation_count": count})

    return _check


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


class KafkaToDatabaseAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Consume messages from a Kafka topic and write them to a database table.

    Triggered by kafka_monitor passing topic/partition/offset via run_config,
    or run on a schedule to drain a topic batch.

    Example:
        ```yaml
        type: dagster_community_components.KafkaToDatabaseAssetComponent
        attributes:
          asset_name: kafka_events_ingest
          bootstrap_servers_env_var: KAFKA_BOOTSTRAP_SERVERS
          database_url_env_var: DATABASE_URL
          topic: events
          table_name: raw_events
          max_messages: 10000
        ```
    """

    asset_name: str = Field(description="Dagster asset name")
    bootstrap_servers: Optional[str] = Field(
        default=None,
        description="Kafka bootstrap servers (comma-separated). Set this OR bootstrap_servers_env_var.",
    )
    bootstrap_servers_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Kafka bootstrap servers. Set this OR bootstrap_servers.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    kafka_resource_key: Optional[str] = Field(
        default=None,
        description="Key of a Kafka connection in this project (KafkaResourceComponent, resources/kafka_resource): its addresses, login and certificates are used instead of the bootstrap_servers, security and sasl fields. Distinct from resource_key, which is where the rows go.",
        json_schema_extra={"x-dagster-resource-type": ["KafkaResource"], "ui:widget": "resource-picker"},
    )
    database_url: Optional[str] = Field(
        default=None,
        description="SQLAlchemy database URL. Set this OR database_url_env_var.",
    )
    database_url_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the SQLAlchemy database URL. Set this OR database_url.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    topic: str = Field(description="Kafka topic to consume from")
    consumer_group: str = Field(default="dagster-ingestion", description="Kafka consumer group ID")
    resource_key: Optional[str] = Field(
        default=None,
        description="Key of a registered SQL resource (e.g. postgres_resource) to use for the destination connection instead of database_url/database_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do.",
    )
    table_name: str = Field(description="Destination table name")
    schema_name: Optional[str] = Field(default=None, description="Destination schema name")
    if_exists: str = Field(default="append", description="fail, replace, or append")
    replace_partition: bool = Field(
        default=False,
        description=(
            "When true (and this asset is partitioned), delete the current partition's own rows "
            "(WHERE _partition_key = the run's partition key) before writing -- in the SAME "
            "transaction as the write, so a crash between the two can't leave the partition "
            "half-deleted. Fixes the real footgun with if_exists='append' on a partitioned asset: "
            "without this, a rerun/backfill of an already-landed partition duplicates its rows "
            "instead of replacing them. Only takes effect with if_exists='append' (the whole table "
            "is already replaced when if_exists='replace', and 'fail' semantics are about table "
            "existence, not row replacement, so both are left unchanged). Raises instead of "
            "silently doing nothing when the asset isn't partitioned, since there's no partition "
            "key to scope the delete by."
        ),
    )
    asset_checks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Blocking (or non-blocking) SQL checks run against the just-landed partition: "
            "[{name: str, sql: str, blocking: bool}, ...]. Each `sql`'s first row's first column "
            "is a violation count (0 passes, any other value fails) -- same convention as "
            "sql_transform's own `checks:` field. `{partition_key}` in `sql` is substituted with "
            "the run's partition key (same token substitution table_name already uses), so a check "
            "can scope itself to the partition just written, e.g. "
            "\"SELECT COUNT(*) FROM orders WHERE _partition_key = '{partition_key}' AND amount < 0\"."
        ),
    )
    value_format: Literal["json", "avro", "text"] = Field(
        default="json",
        description="What the messages are: 'json', 'avro' (read with the schema registry of the Kafka connection, so it needs kafka_resource_key) or 'text' (one column, value)",
    )
    include_message_info: bool = Field(
        default=False,
        description="Add where each row came from: _topic, _partition, _offset, _key and _message_time. With if_exists append, messages read a second time then replace their own rows instead of adding them twice.",
    )
    unreadable_table: Optional[str] = Field(
        default=None,
        description="Table for messages that can't be read (not valid JSON or Avro): their text, place in the topic and the reason. Unset: they are left out, and counted in messages_skipped.",
    )
    max_messages: int = Field(default=10000, description="Max messages to consume per run")
    poll_timeout_seconds: float = Field(default=5.0, description="Seconds to wait for the next message. A run stops at the end of the topic, or after three waits without a message.")
    security_protocol: str = Field(default="PLAINTEXT", description="PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL")
    sasl_mechanism: Optional[str] = Field(default=None, description="PLAIN, SCRAM-SHA-256, SCRAM-SHA-512")
    sasl_username_env_var: Optional[str] = Field(default=None, description="Env var with SASL username", json_schema_extra={"ui:widget": "env_var"})
    sasl_password_env_var: Optional[str] = Field(default=None, description="Env var with SASL password", json_schema_extra={"ui:widget": "env_var"})
    column_mapping: Optional[dict] = Field(default=None, description="Rename columns: {old: new}")
    group_name: Optional[str] = Field(default="ingestion", description="Asset group name")
    description: Optional[str] = Field(default=None)
    partition_type: str = Field(default="none", description="none, daily, weekly, monthly, hourly, static, multi, or dynamic")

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
    partition_start_date: Optional[str] = Field(default=None, description="Partition start date YYYY-MM-DD (required if partition_type != none)")
    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

    )

    retry_policy_delay_seconds: Optional[int] = Field(

        default=None,

        description="Seconds between retries (default 1).",

    )

    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )



    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — team names ('team:analytics') or email addresses.",
    )

    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags applied to the asset in the Dagster catalog.",
    )

    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the catalog (e.g. ['snowflake', 'python']). Auto-inferred from component name when unset.",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set.",
    )

    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am).",
    )

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current date partition key.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )

    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer'.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current static partition value.",
    )

    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a markdown preview of the written rows in the materialization metadata.",
    )

    preview_rows: int = Field(
        default=25,
        description="Max rows to include in the preview when include_preview_metadata is True.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Kafka To Database Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # freshness_max_lag_minutes / freshness_cron -> FreshnessPolicy (applied to the asset(s) below)
        _column_lineage_md = _column_lineage_metadata(self)
        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )
        _self = self

        partitions_def = _build_partitions_def(
            _self.partition_type if _self.partition_type != "none" else None,
            _self.partition_start or _self.partition_start_date,
            _self.partition_values,
            _self.dynamic_partition_name,
            _self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        class KafkaRunConfig(Config):
            topic: Optional[str] = None          # override topic at runtime
            max_messages: Optional[int] = None   # override max_messages at runtime
            partition: Optional[int] = None      # consume specific partition (from sensor)
            offset: Optional[int] = None         # start from specific offset (from sensor)

        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).

        _retry_policy = None

        if self.retry_policy_max_retries is not None:

            from dagster import Backoff, RetryPolicy

            _retry_policy = RetryPolicy(

                max_retries=self.retry_policy_max_retries,

                delay=self.retry_policy_delay_seconds or 1,

                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),

            )


        @dg.asset(freshness_policy=_freshness_policy_obj, retry_policy=_retry_policy,
            key=dg.AssetKey.from_user_string(_self.asset_name),
            description=_self.description or f"Kafka:{_self.topic} → {_self.table_name}",
            group_name=_self.group_name,
            owners=_self.owners or None,
            tags=_self.asset_tags or None,
            kinds=set(_self.kinds) if _self.kinds else {"kafka", "sql"},
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
            partitions_def=partitions_def,
            required_resource_keys={k for k in (_self.resource_key, _self.kafka_resource_key) if k},
        )
        def kafka_to_database_asset(context: AssetExecutionContext, config: KafkaRunConfig):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            import os, json, time
            import pandas as pd
            from confluent_kafka import Consumer, KafkaError, TopicPartition
            from sqlalchemy import create_engine

            def _resolve(literal, env_var, name):
                if literal:
                    return literal
                if env_var:
                    if env_var not in os.environ:
                        raise KeyError(f"Env var '{env_var}' (for {name}) is not set")
                    return _require_env(env_var)
                raise ValueError(f"Set either '{name}' or '{name}_env_var'")
            db_url = _resolve_db_url(context, _self.resource_key, _self.database_url, _self.database_url_env_var)
            topic = config.topic or _self.topic
            max_msgs = config.max_messages or _self.max_messages

            if _self.value_format == "avro" and not _self.kafka_resource_key:
                raise ValueError("value_format 'avro' needs kafka_resource_key: a Kafka connection with a schema_registry_url.")
            decode = _reader(_self.value_format, getattr(context.resources, _self.kafka_resource_key) if _self.kafka_resource_key else None)

            def _write(records, consumed, unreadable):
                if unreadable and _self.unreadable_table:
                    engine = create_engine(db_url)
                    try:
                        bad = pd.DataFrame(unreadable)
                        with engine.begin() as conn:
                            _remove_same_messages(conn, _self.schema_name, _self.unreadable_table, bad)
                            bad.to_sql(_self.unreadable_table, con=conn, schema=_self.schema_name, if_exists="append", index=False, **_table_write_options(engine, bad))
                    finally:
                        engine.dispose()
                skipped = len(unreadable)
                if not records:
                    context.log.info("No messages to store.")
                    return dg.MaterializeResult(metadata={"dagster/row_count": 0, "num_rows": 0, "topic": topic, "messages_consumed": consumed, "messages_skipped": skipped})
                df = pd.DataFrame(records)
                # Kafka messages are often nested; a table cell takes text.
                for col in df.columns:
                    if df[col].map(lambda v: isinstance(v, (dict, list))).any():
                        df[col] = df[col].map(lambda v: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v)
                context.log.info(f"Consumed {consumed} messages → {len(df)} rows, {len(df.columns)} columns")

                if _self.column_mapping:
                    df = df.rename(columns=_self.column_mapping)

                if context.has_partition_key:
                    df["_partition_key"] = context.partition_key

                table_name = _self.table_name
                if context.has_partition_key:
                    table_name = table_name.replace("{partition_key}", context.partition_key)

                if _self.replace_partition and not context.has_partition_key:
                    raise ValueError(
                        "replace_partition=True requires a partitioned asset (set partition_type) -- "
                        "there's no partition key to scope the delete by."
                    )

                engine = create_engine(db_url)
                try:
                    qualified_table = f"{_self.schema_name}.{table_name}" if _self.schema_name else table_name
                    import sqlalchemy as _sqlalchemy
                    _table_exists = _sqlalchemy.inspect(engine).has_table(table_name, schema=_self.schema_name)
                    if _self.replace_partition and context.has_partition_key and _self.if_exists == "append" and _table_exists:
                        # Same connection/transaction as the write below, so a crash between the
                        # DELETE and the INSERT can't leave the partition half-deleted. Guarded by
                        # _table_exists -- the table may not exist yet on the very first-ever write
                        # for this asset, and DELETE FROM a nonexistent table is a real error, not a
                        # harmless no-op, in every SQL dialect this writes to.
                        with engine.begin() as conn:
                            from sqlalchemy import text as _sql_text
                            conn.execute(
                                _sql_text(f"DELETE FROM {qualified_table} WHERE _partition_key = :pk"),
                                {"pk": context.partition_key},
                            )
                            df.to_sql(table_name, con=conn, schema=_self.schema_name,
                                      if_exists="append", index=False, **_table_write_options(engine, df))
                    elif _self.include_message_info and _self.if_exists == "append" and _table_exists:
                        with engine.begin() as conn:
                            _remove_same_messages(conn, _self.schema_name, table_name, df)
                            df.to_sql(table_name, con=conn, schema=_self.schema_name,
                                      if_exists="append", index=False, **_table_write_options(engine, df))
                    else:
                        df.to_sql(table_name, con=engine, schema=_self.schema_name,
                                  if_exists=_self.if_exists, index=False, **_table_write_options(engine, df))
                finally:
                    engine.dispose()

                _preview_metadata = {}
                if _self.include_preview_metadata:
                    _prev_df = df.sample(min(_self.preview_rows, len(df))) if len(df) > _self.preview_rows * 10 else df.head(_self.preview_rows)
                    _cols = list(_prev_df.columns)
                    _preview_metadata["preview"] = dg.MetadataValue.md(
                        "| " + " | ".join(_cols) + " |\n"
                        "| " + " | ".join(["---"] * len(_cols)) + " |\n" +
                        "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in _prev_df.itertuples(index=False))
                    )


                context.log.info(f"Wrote {len(df)} rows to {_self.schema_name + '.' if _self.schema_name else ''}{table_name}")
                return dg.MaterializeResult(metadata={**_preview_metadata, 
                    "dagster/row_count": len(df),
                    "num_rows": len(df),
                    "num_columns": len(df.columns),
                    "columns": list(df.columns),
                    "topic": topic,
                    "messages_consumed": consumed,
                    "messages_skipped": skipped,
                    "table": f"{_self.schema_name + '.' if _self.schema_name else ''}{table_name}",
                })

            if _self.kafka_resource_key:
                connection = getattr(context.resources, _self.kafka_resource_key)
                if not hasattr(connection, "confluent_settings"):
                    raise ValueError(f"Resource {_self.kafka_resource_key!r} ({type(connection).__name__}) is not a Kafka connection (KafkaResourceComponent).")
                consumer_config = dict(connection.confluent_settings())
            else:
                consumer_config = {
                    "bootstrap.servers": _resolve(_self.bootstrap_servers, _self.bootstrap_servers_env_var, "bootstrap_servers"),
                    "security.protocol": _self.security_protocol,
                }
            consumer_config.update({
                "group.id": _self.consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
            })
            if _self.sasl_mechanism and not _self.kafka_resource_key:
                consumer_config["sasl.mechanisms"] = _self.sasl_mechanism
                consumer_config["sasl.username"] = os.environ.get(_self.sasl_username_env_var or "", "")
                consumer_config["sasl.password"] = os.environ.get(_self.sasl_password_env_var or "", "")

            said: list = []
            consumer = Consumer({**consumer_config, "error_cb": lambda e: said.append(str(e.str()))})
            try:
                _reach_kafka(consumer, topic, said)

                parts = {"assigned": None, "at_end": set()}

                def _on_assign(_consumer, partitions):
                    parts["assigned"] = {p.partition for p in partitions}
                    parts["at_end"] = set()

                if config.partition is not None and config.offset is not None:
                    consumer.assign([TopicPartition(topic, config.partition, config.offset)])
                    parts["assigned"] = {config.partition}
                else:
                    consumer.subscribe([topic], on_assign=_on_assign)

                context.log.info(f"Consuming up to {max_msgs} messages from {topic}")

                records = []
                unreadable = []
                consumed = 0
                empty_polls = 0
                assign_by = time.monotonic() + 60

                while consumed < max_msgs and empty_polls < 3:
                    msg = consumer.poll(timeout=_self.poll_timeout_seconds)
                    if parts["assigned"] is not None and parts["assigned"] <= parts["at_end"]:
                        break  # read to the end of every partition
                    if msg is None:
                        if parts["assigned"] is not None:
                            empty_polls += 1
                        elif time.monotonic() > assign_by:
                            raise RuntimeError(f"Kafka gave consumer group {_self.consumer_group!r} no part of {topic!r} to read within 60 seconds.")
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            parts["at_end"].add(msg.partition())
                            if parts["assigned"] is not None and parts["assigned"] <= parts["at_end"]:
                                break
                            continue
                        raise Exception(f"Kafka error: {msg.error()}")
                    empty_polls = 0
                    parts["at_end"].discard(msg.partition())
                    value = msg.value()
                    if value is not None:  # without one, the message only says its key was deleted
                        try:
                            found = decode(value, topic)
                            found = found if isinstance(found, list) else [found]
                            if not all(isinstance(r, dict) for r in found):
                                raise ValueError("not an object with named fields")
                            records.extend({**r, **_origin(msg, topic)} for r in found) if _self.include_message_info else records.extend(found)
                        except Exception as e:
                            if _registry_trouble(e):  # the message may be fine, so it must not be skipped
                                raise
                            context.log.warning(f"Skipping unreadable message: {e}")
                            unreadable.append({**_origin(msg, topic), "value": value.decode("utf-8", errors="replace"), "reason": str(e)[:1000]})
                    consumed += 1

                result = _write(records, consumed, unreadable)
                # Only now: if the write fails, the next run reads the same messages again instead of losing them.
                if consumed:
                    consumer.commit(asynchronous=False)
                return result
            finally:
                consumer.close()

        check_defs = _build_kafka_landing_checks(
            asset_key=dg.AssetKey.from_user_string(_self.asset_name),
            asset_checks_cfg=_self.asset_checks,
            resource_key=_self.resource_key,
            database_url=_self.database_url,
            database_url_env_var=_self.database_url_env_var,
        )

        return dg.Definitions(assets=[kafka_to_database_asset], asset_checks=check_defs or None)


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper
