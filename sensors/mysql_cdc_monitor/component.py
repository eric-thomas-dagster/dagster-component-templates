"""MySQL CDC (binlog) Monitor Sensor Component.

Micro-batch change-data-capture source: reads MySQL's binary log from a stored
position, classifies each row change as insert/update/delete, batches them up,
and stops once it has caught up to the server's current binlog position --
this is NOT a long-running streaming process, it's a poll-catch-up-stop
sensor like s3_monitor/kafka_monitor.
"""

import fnmatch
import hashlib
import json
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Dict, List, Optional

from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetObservation,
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


def _jsonable(value):
    """MySQL column values can be datetime/date/Decimal/bytes -- none of
    those round-trip through Dagster's run_config JSON serialization, so
    coerce them to plain str. Downstream assets that need the original
    type back must re-parse the specific columns they care about -- this
    is a real, documented limitation, not a cosmetic one.

    JSON columns decode to native dict/list in pymysqlreplication -- those
    are already fully JSON-native (MySQL's JSON type can only ever contain
    JSON-native scalars/objects/arrays, never a datetime/Decimal/bytes), so
    they pass through untouched rather than falling into the str(value)
    fallback below, which would otherwise produce a Python repr (single
    quotes) that isn't valid JSON for a downstream asset to re-parse."""
    if value is None or isinstance(value, (str, int, float, bool, dict, list)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value.hex()
    return str(value)


def _jsonable_row(row: Optional[dict]) -> Optional[dict]:
    if row is None:
        return None
    return {k: _jsonable(v) for k, v in row.items()}


def _normalize_pattern(pattern: str) -> str:
    """StreamSets / SQL LIKE patterns use '%' as the any-string wildcard;
    fnmatch uses '*'. Accept both. ('_' is NOT translated: it is far more
    common as a literal character in table names than as a wildcard.)"""
    return pattern.replace("%", "*")


def _table_matches(schema: str, table: str, patterns: List[str]) -> bool:
    """A pattern containing a dot is schema-qualified and matched against
    'schema.table'; a bare pattern is matched against the table name alone."""
    for p in patterns:
        if "." in p:
            if fnmatch.fnmatch(f"{schema}.{table}", p):
                return True
        elif fnmatch.fnmatch(table, p):
            return True
    return False


_GTID_SOURCE_RE = re.compile(
    r"^\s*[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}(:|\s*$)"
)


def _parse_binlog_offset(value: str):
    """'mysql-bin.000042:1543' -> ('mysql-bin.000042', 1543). Raises ValueError."""
    if _GTID_SOURCE_RE.match(value):
        raise ValueError(
            f"initial_offset {value!r} is a GTID set; set position_mode: gtid to start from a GTID set"
        )
    file_part, sep, pos_part = value.strip().rpartition(":")
    if not sep or not file_part or not pos_part.isdigit():
        raise ValueError(
            f"initial_offset {value!r} must be a binlog 'file:position' (e.g. 'mysql-bin.000042:1543') "
            f"when position_mode is 'binlog'"
        )
    return file_part, int(pos_part)


def _parquet_value(value):
    """Normalise one MySQL value for Arrow: keep Decimal / datetime / date /
    time / bytes / numbers native (that is the point of the parquet
    transport); JSON columns become JSON text (their shape varies row to
    row, which an Arrow struct column cannot hold); SET columns become
    MySQL's own comma-joined text."""
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str, sort_keys=True)
    if isinstance(value, (set, frozenset)):
        return ",".join(sorted(str(v) for v in value))
    if isinstance(value, bytearray):
        return bytes(value)
    return value


def _write_parquet_batch(events: List[dict], batch_dir: str) -> List[str]:
    """Write the batch as one Parquet file per table under batch_dir. Each
    row carries `_seq` (the event's place in the batch), `_cdc_op`, `table`,
    the event's other scalar keys (schema, log_file, log_pos), and the row
    images as `before.<col>` / `after.<col>` columns. One file per table
    because two tables' same-named columns can have different types. A
    column whose values Arrow cannot put in one type falls back to text.
    Returns the written file locations."""
    import os

    import pyarrow as pa
    import pyarrow.parquet as pq

    by_table: Dict[str, List[dict]] = {}
    for seq, ev in enumerate(events):
        flat = {"_seq": seq}
        for k, v in ev.items():
            if k in ("before", "after"):
                for col, val in (v or {}).items():
                    flat[f"{k}.{col}"] = _parquet_value(val)
            else:
                flat[k] = v
        by_table.setdefault(ev["table"], []).append(flat)

    is_url = "://" in batch_dir
    if not is_url:
        os.makedirs(batch_dir, exist_ok=True)

    written = []
    for i, (table, rows) in enumerate(sorted(by_table.items())):
        columns: List[str] = []
        for r in rows:
            for k in r:
                if k not in columns:
                    columns.append(k)
        arrays = []
        for col in columns:
            values = [r.get(col) for r in rows]
            try:
                arrays.append(pa.array(values))
            except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
                arrays.append(pa.array([None if v is None else str(_jsonable(v)) for v in values], type=pa.string()))
        arrow_table = pa.Table.from_arrays(arrays, names=columns)
        safe = "".join(c if c.isalnum() or c in "._-" else "_" for c in table)
        name = f"part-{i:04d}-{safe}.parquet"
        if is_url:
            import fsspec

            uri = f"{batch_dir.rstrip('/')}/{name}"
            with fsspec.open(uri, "wb") as fh:
                pq.write_table(arrow_table, fh)
        else:
            uri = os.path.join(batch_dir, name)
            pq.write_table(arrow_table, uri)
        written.append(uri)
    return written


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


class MySQLCDCMonitorSensorComponent(Component, Model, Resolvable):
    """Component for micro-batch MySQL CDC via the binary log (binlog).

    Reads MySQL's replication stream from a stored file+position (or GTID
    set), classifies each row change as insert/update/delete, batches
    everything from one tick into a single RunRequest, and stops once the
    reader reports it has caught up to the server's current binlog
    position -- it never blocks waiting for new events. One sensor can
    track a single schema (`database`) or several at once (`databases`) --
    MySQL's own replication-protocol table/schema filters match bare names
    independently, so in multi-schema mode every event is tagged with its
    real schema (read from the wire protocol, not guessed) to keep two
    schemas' same-named tables from ever being conflated. One global binlog
    position covers the whole server either way -- no per-schema cursor is
    needed.

    Example:
        ```yaml
        type: dagster_community_components.MySQLCDCMonitorSensorComponent
        attributes:
          sensor_name: orders_cdc_sensor
          host: db.internal
          username: repl_user
          password_env_var: MYSQL_REPL_PASSWORD
          server_id: 1001
          database: sales
          table_patterns:
            - orders
            - order_items_*
          job_name: apply_sales_cdc_job
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    host: Optional[str] = Field(default=None, description="MySQL host")
    port: int = Field(default=3306, description="MySQL port")
    username: Optional[str] = Field(default=None, description="MySQL username with REPLICATION SLAVE and REPLICATION CLIENT privileges")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a MySQL connection in this project (a mysql_resource component). It fills in whichever of these are left empty: host, port, username, password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable holding the MySQL password",
        json_schema_extra={"ui:widget": "env_var"},
    )
    ssl_disabled: bool = Field(default=False, description="Disable TLS for the binlog connection. Default False (TLS required); set True only for trusted local networks.")

    server_id: int = Field(
        description=(
            "Unique integer (1 to 2^32-1) this sensor presents to the MySQL "
            "server as a replication client id. Must not collide with any "
            "other replica or binlog consumer connected to this server -- "
            "including another instance of this same sensor, if you ever "
            "run more than one against the same database."
        ),
    )

    database: Optional[str] = Field(
        default=None,
        description=(
            "Which MySQL schema/database to track. Deprecated in favor of "
            "`databases` (which accepts a list) -- exactly one of the two "
            "must be set. Kept for back-compat: an existing single-schema "
            "YAML config and its persisted binlog/GTID cursor both keep "
            "working unchanged, with the exact same event/run_config shape "
            "as before (a bare `database` string, bare table names)."
        ),
    )
    databases: Optional[List[str]] = Field(
        default=None,
        description=(
            "MySQL schemas/databases to track from one sensor instance "
            "(e.g. ['sales', 'marketing']) -- one sensor watching several "
            "schemas, instead of one sensor per schema. MySQL's own "
            "binlog-protocol `only_tables` filter matches bare table names "
            "independent of `only_schemas` (a table named 'orders' in TWO "
            "tracked schemas both pass the same filter), so every event "
            "this sensor emits in this mode is tagged with its real "
            "`schema` (read from the row event itself, not guessed from "
            "the filter) alongside `table` -- the two schemas' same-named "
            "tables are never conflated. The binlog position is one global "
            "stream for the whole server regardless of how many schemas "
            "are tracked, so no per-schema cursor bookkeeping is needed "
            "(unlike slack_agent_request_sensor's per-channel cursor). "
            "Exactly one of database/databases must be set. When this is "
            "set, run_config/asset-metadata carries `databases` (the "
            "sorted list) instead of a single `database` string, and each "
            "event's `table` is schema-qualified ('schema.table')."
        ),
    )

    @model_validator(mode="after")
    def _check_exactly_one_database_field(self):
        if bool(self.database) == bool(self.databases):
            raise ValueError(
                f"MySQLCDCMonitorSensorComponent {self.sensor_name!r}: exactly one of "
                f"database (single, deprecated) or databases (list) must be set; "
                f"got database={self.database!r}, databases={self.databases!r}."
            )
        return self

    table_patterns: List[str] = Field(
        description=(
            "fnmatch-style glob patterns (e.g. 'orders', 'order_items_*') "
            "matched against bare table names within `database`. Resolved "
            "against INFORMATION_SCHEMA.TABLES at the start of every tick "
            "(not cached), so a new table matching a wildcard is picked up "
            "automatically on its next tick -- no restart required. A "
            "pattern with a dot ('sales.orders', 'sales.order_%') is "
            "matched against 'schema.table' instead, so it only picks "
            "tables in that schema. SQL '%' is accepted as a wildcard "
            "alongside '*'."
        ),
    )

    ignore_table_patterns: List[str] = Field(
        default_factory=list,
        description=(
            "Patterns of tables to leave out, in the same syntax as "
            "table_patterns (bare 'audit_*' or schema-qualified "
            "'sales.tmp_%'; '%' and '*' are wildcards). A table matching "
            "both lists is ignored. StreamSets' Ignore Tables. Default: "
            "none."
        ),
    )

    initial_offset: Optional[str] = Field(
        default=None,
        description=(
            "Where to start on the first tick (no stored cursor yet), in "
            "place of on_first_run. position_mode 'binlog': a binlog "
            "'file:position' such as 'mysql-bin.000042:1543'. "
            "position_mode 'gtid': a GTID set such as "
            "'3E11FA47-71CA-11E1-9E33-C80AA9429562:1-77'. Use it at "
            "cutover to resume exactly where the previous CDC tool "
            "(e.g. a StreamSets Data Collector's last committed offset) "
            "stopped. Ignored once the sensor has a cursor. Default: unset "
            "(on_first_run decides)."
        ),
    )

    batch_transport: str = Field(
        default="run_config",
        description=(
            "How a tick's batch reaches the run. 'run_config' (default): "
            "the events go inline in run_config, with datetime / Decimal / "
            "bytes values coerced to strings. 'parquet': the sensor writes "
            "the batch as Parquet files under batch_path and passes only "
            "their location (batch_uri) in run_config, so Decimal, "
            "datetime, date and bytes keep their types; read it with "
            "CdcEventsToDataframeComponent. Needs pyarrow (and fsspec for "
            "a URL) in the sensor's environment."
        ),
    )

    batch_path: Optional[str] = Field(
        default=None,
        description=(
            "Directory the 'parquet' transport writes batches under: a "
            "local path or an fsspec URL (s3://bucket/cdc, gs://..., "
            "abfs://...) that both the sensor and the run can read. Each "
            "batch goes to <batch_path>/<sensor_name>/<batch id>/. "
            "Required when batch_transport is 'parquet'. Credentials come "
            "from the filesystem's usual environment (AWS_*, "
            "GOOGLE_APPLICATION_CREDENTIALS, ...)."
        ),
    )

    job_name: str = Field(description="Name of the job to trigger when changes are detected")

    minimum_interval_seconds: int = Field(default=30, description="Minimum time (in seconds) between sensor evaluations")

    max_events_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many row-change events this sensor processes in one "
            "tick, even if more remain before it would otherwise report "
            "'caught up'. Protects a single run from an enormous backlog "
            "(e.g. first run against a server with days of retained "
            "binlog). Unset (default): no cap, processes everything "
            "available until caught up. When the cap is hit, position is "
            "persisted only through the last event actually processed -- "
            "the remainder is picked up on the next tick."
        ),
    )

    position_mode: str = Field(
        default="binlog",
        description=(
            "'binlog' (default) -- resume from a stored binlog file+position. "
            "'gtid' -- resume from a stored GTID set via the server's "
            "auto-position mechanism. Requires gtid_mode=ON and "
            "enforce_gtid_consistency=ON on the MySQL server -- this "
            "sensor does NOT auto-detect whether GTID mode is enabled; "
            "selecting 'gtid' against a server without it fails loudly "
            "via skip_reason instead of silently falling back."
        ),
    )

    on_first_run: str = Field(
        default="start_now",
        description=(
            "'start_now' (default) -- skip all historical binlog and start "
            "capturing changes from the server's CURRENT position on the "
            "very first tick. Pair with a separate one-time snapshot/full-"
            "load of existing rows (e.g. this registry's own full-table "
            "ingestion components) -- this sensor is the ongoing-changes "
            "half of a CDC pipeline, not an initial-load mechanism. "
            "'from_beginning' -- start from the EARLIEST binlog file the "
            "server still retains. Fails loudly if that file has already "
            "aged out under the server's binlog retention settings -- "
            "rarely useful outside small/test servers with long retention."
        ),
    )

    op_name: Optional[str] = Field(
        default="config",
        description="Name of the op to give what happened to, as `{'ops': {op_name: {'config': {...}}}}`. Leave it as 'config' and the run gets it as JSON in its tag sensor/event instead, which works for any job.",
    )

    source_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional asset key to receive an AssetObservation on every "
            "tick that yields changes. Metadata includes database, "
            "tables, event_count, inserts, updates, deletes, log_file, "
            "log_pos."
        ),
    )

    default_status: str = Field(default="running", description="Default status of the sensor (running or stopped)")

    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster "
            "UI and downstream AutomationCondition.eager() fires naturally "
            "on parent updates. When False, emit AssetObservation -- free "
            "of Dagster+ credit charges, but downstream conditions that "
            "gate on ~any_deps_missing() (including eager()) will not fire."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="MySQL CDC Monitor Sensor", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"host": "host", "port": "port", "username": "username", "password_env_var": "password_env_var"}, required=["host", "username"])
        sensor_name = self.sensor_name
        host = self.host
        port = self.port
        username = self.username
        password_env_var = self.password_env_var
        ssl_disabled = self.ssl_disabled
        server_id = self.server_id
        databases_list: List[str] = list(self.databases) if self.databases else [self.database]
        multi_schema_mode = bool(self.databases)
        table_patterns = [_normalize_pattern(p) for p in (self.table_patterns or [])]
        ignore_table_patterns = [_normalize_pattern(p) for p in (self.ignore_table_patterns or [])]
        initial_offset = (self.initial_offset or "").strip() or None
        batch_transport = (self.batch_transport or "run_config").lower()
        batch_path = self.batch_path
        job_name = self.job_name
        minimum_interval_seconds = self.minimum_interval_seconds
        max_events_per_tick = self.max_events_per_tick
        position_mode = (self.position_mode or "binlog").lower()
        on_first_run = (self.on_first_run or "start_now").lower()
        op_name = self.op_name or "config"
        source_asset_key = self.source_asset_key
        default_status_str = self.default_status

        if position_mode not in ("binlog", "gtid"):
            raise ValueError(f"position_mode must be 'binlog' | 'gtid', got {position_mode!r}")
        if on_first_run not in ("start_now", "from_beginning"):
            raise ValueError(f"on_first_run must be 'start_now' | 'from_beginning', got {on_first_run!r}")
        if not table_patterns:
            raise ValueError("table_patterns must list at least one pattern")
        initial_binlog_offset = None
        if initial_offset and position_mode == "binlog":
            initial_binlog_offset = _parse_binlog_offset(initial_offset)
        if batch_transport not in ("run_config", "parquet"):
            raise ValueError(f"batch_transport must be 'run_config' | 'parquet', got {batch_transport!r}")
        if batch_transport == "parquet" and not batch_path:
            raise ValueError("batch_path is required when batch_transport is 'parquet'")

        default_status = (
            DefaultSensorStatus.RUNNING if default_status_str == "running" else DefaultSensorStatus.STOPPED
        )

        _event_cls = AssetMaterialization if self.emit_materialization else AssetObservation

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            job_name=job_name,
        )
        def mysql_cdc_sensor(context: SensorEvaluationContext):
            import os

            try:
                import pymysql
                from pymysqlreplication import BinLogStreamReader
                from pymysqlreplication.event import GtidEvent
                from pymysqlreplication.gtid import Gtid, GtidSet
                from pymysqlreplication.row_event import (
                    DeleteRowsEvent,
                    PartialUpdateRowsEvent,
                    UpdateRowsEvent,
                    WriteRowsEvent,
                )
            except ImportError:
                return SensorResult(
                    skip_reason="mysql-replication is not installed. Run: pip install mysql-replication"
                )

            password = os.environ.get(password_env_var, "") if password_env_var else ""

            connection_settings = {
                "host": host,
                "port": port,
                "user": username,
                "password": password,
                "ssl_disabled": ssl_disabled,
            }

            # Resolve table_patterns -> a concrete, exact-name list every tick (not
            # cached) by querying INFORMATION_SCHEMA directly -- the replication
            # protocol's own only_tables/only_schemas filters are exact-match only,
            # they don't understand globs. Resolved per configured schema (not just
            # once) so a pattern like 'orders' independently matches each tracked
            # schema's own 'orders' table -- the union is what gets passed to
            # only_tables below, with only_schemas scoping which schema(s) the
            # library actually watches; row_event.schema (read per-event further
            # down) is what disambiguates two schemas' same-named tables, not this
            # resolution step.
            resolved_by_schema: Dict[str, List[str]] = {}
            try:
                info_conn = pymysql.connect(
                    host=host, port=port, user=username, password=password,
                    database="information_schema", ssl_disabled=ssl_disabled,
                )
                try:
                    with info_conn.cursor() as cur:
                        for db in databases_list:
                            cur.execute(
                                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = %s",
                                (db,),
                            )
                            all_tables = [row[0] for row in cur.fetchall()]
                            resolved_by_schema[db] = sorted({
                                t for t in all_tables
                                if _table_matches(db, t, table_patterns)
                                and not _table_matches(db, t, ignore_table_patterns)
                            })
                finally:
                    info_conn.close()
            except Exception as e:
                return SensorResult(skip_reason=f"Failed to resolve tables in schema(s) {databases_list}: {e}")

            resolved_tables = sorted({t for tables in resolved_by_schema.values() for t in tables})
            if not resolved_tables:
                return SensorResult(
                    skip_reason=f"No tables in schema(s) {databases_list} matched table_patterns {table_patterns}"
                )

            # ── Stored position ──────────────────────────────────────────
            cursor_data = {}
            if context.cursor:
                try:
                    cursor_data = json.loads(context.cursor)
                except json.JSONDecodeError:
                    context.log.warning("Could not parse cursor, treating as first run")

            # GtidEvent precedes every transaction and is only needed in gtid
            # mode, to let us advance the stored GTID set ourselves -- the
            # reader's own `auto_position` attribute is write-once (the value
            # it was constructed with) and is NEVER updated as transactions are
            # consumed, unlike log_file/log_pos. Tracking GtidEvents and
            # merging them via GtidSet.merge_gtid (pymysqlreplication's own
            # range-merging logic, not hand-rolled) is what makes gtid mode
            # correct instead of silently reprocessing the same transactions
            # forever.
            # PartialUpdateRowsEvent is a DISTINCT wire event type (MySQL
            # 8.0.18+'s binlog_row_value_options=PARTIAL_JSON optimization for
            # JSON-column updates) dispatched to its own class -- the
            # reader's only_events filter matches by exact __class__, not
            # isinstance/subclass, so omitting it here would silently DROP
            # every partial-JSON update on a server with that option enabled,
            # even though our classification below (which checks
            # isinstance(..., UpdateRowsEvent)) already handles it correctly
            # once it's actually let through.
            only_events = [WriteRowsEvent, UpdateRowsEvent, PartialUpdateRowsEvent, DeleteRowsEvent]
            if position_mode == "gtid":
                only_events.append(GtidEvent)

            reader_kwargs = dict(
                connection_settings=connection_settings,
                server_id=server_id,
                only_schemas=databases_list,
                only_tables=resolved_tables,
                only_events=only_events,
                blocking=False,  # catch-up-and-stop, not a long-running stream
                resume_stream=True,
            )

            gtid_set = None
            if position_mode == "gtid":
                stored_gtid = cursor_data.get("gtid")
                if not stored_gtid and initial_offset:
                    # First tick with an explicit starting GTID set (cutover): start
                    # from it and merge new transactions into it, exactly as if it
                    # had been the stored cursor.
                    stored_gtid = initial_offset
                if not stored_gtid:
                    # Remember where this sensor starts. Without a position every look would start "now"
                    # again and never see a change made in between.
                    which = "gtid_purged" if on_first_run == "from_beginning" else "gtid_executed"
                    try:
                        ctl_conn = pymysql.connect(host=host, port=port, user=username, password=password, ssl_disabled=ssl_disabled)
                        try:
                            with ctl_conn.cursor() as cur:
                                cur.execute(f"SELECT @@GLOBAL.{which}")
                                stored_gtid = (cur.fetchone()[0] or "").replace("\n", "")
                        finally:
                            ctl_conn.close()
                    except Exception as e:
                        return SensorResult(skip_reason=f"Failed to read the server's GTID position: {e}")
                gtid_set = GtidSet(stored_gtid) if stored_gtid else GtidSet(None)
                if stored_gtid:
                    reader_kwargs["auto_position"] = stored_gtid
                # else: first run -- pymysqlreplication/the server resolve the
                # starting GTID set itself when auto_position is omitted.
            else:
                stored_log_file = cursor_data.get("log_file")
                stored_log_pos = cursor_data.get("log_pos")
                if stored_log_file and stored_log_pos:
                    reader_kwargs["log_file"] = stored_log_file
                    reader_kwargs["log_pos"] = stored_log_pos
                elif initial_binlog_offset:
                    # First tick with an explicit binlog file:position (cutover) --
                    # takes precedence over on_first_run.
                    reader_kwargs["log_file"], reader_kwargs["log_pos"] = initial_binlog_offset
                elif on_first_run == "from_beginning":
                    try:
                        ctl_conn = pymysql.connect(
                            host=host, port=port, user=username, password=password,
                            ssl_disabled=ssl_disabled,
                        )
                        try:
                            with ctl_conn.cursor() as cur:
                                cur.execute("SHOW BINARY LOGS")
                                logs = cur.fetchall()
                        finally:
                            ctl_conn.close()
                    except Exception as e:
                        return SensorResult(skip_reason=f"Failed to list binary logs: {e}")
                    if not logs:
                        return SensorResult(skip_reason="Server reports no binary logs available")
                    reader_kwargs["log_file"] = logs[0][0]
                    reader_kwargs["log_pos"] = 4  # first event in any binlog file follows the 4-byte magic number
                # else: on_first_run == "start_now" (default) -- leave log_file/
                # log_pos unset; the reader resolves to the server's CURRENT
                # position itself (SHOW BINARY LOG STATUS / SHOW MASTER STATUS).

            # Constructing BinLogStreamReader never actually connects --
            # pymysqlreplication connects lazily on the first fetchone() call
            # (inside the iteration below), so the purged-position error
            # (MySQL 1236, "Could not find first log file name in binary log
            # index file") can only ever surface from the loop, never from
            # this constructor call. It has no dedicated exception class --
            # it's a generic pymysql.OperationalError -- so we inspect the
            # structured error code ourselves (same idiom
            # pymysqlreplication's own __show_binary_log_status uses for its
            # ER_PARSE_ERROR check) rather than string-matching the message.
            try:
                stream = BinLogStreamReader(**reader_kwargs)
            except Exception as e:
                return SensorResult(skip_reason=f"Failed to construct MySQL binlog stream reader: {e}")

            events = []
            inserts = updates = deletes = 0
            tables_seen = set()
            starting_log_file = reader_kwargs.get("log_file")
            starting_log_pos = reader_kwargs.get("log_pos")
            new_log_file = starting_log_file
            new_log_pos = starting_log_pos

            try:
                for row_event in stream:
                    if isinstance(row_event, GtidEvent):
                        gtid_set.merge_gtid(Gtid(row_event.gtid))
                        continue

                    # The wire filters (only_schemas / only_tables) match schema and
                    # table names independently, so 'sales.orders' + 'marketing.leads'
                    # would also let marketing.orders through, and an ignore pattern
                    # for one schema's table would not stop another schema's table of
                    # the same name. Re-check each event's real (schema, table) against
                    # the patterns themselves (not the resolved list, so a table
                    # created mid-tick that matches is still kept).
                    if not _table_matches(row_event.schema, row_event.table, table_patterns) or _table_matches(
                        row_event.schema, row_event.table, ignore_table_patterns
                    ):
                        new_log_file = stream.log_file
                        new_log_pos = stream.log_pos
                        continue

                    for row in row_event.rows:
                        if isinstance(row_event, WriteRowsEvent):
                            op, before, after = "insert", None, row.get("values")
                            inserts += 1
                        elif isinstance(row_event, UpdateRowsEvent):
                            op, before, after = "update", row.get("before_values"), row.get("after_values")
                            updates += 1
                        else:  # DeleteRowsEvent
                            op, before, after = "delete", row.get("values"), None
                            deletes += 1

                        # Back-compat: single-schema mode keeps the exact bare "table" shape
                        # this sensor has always emitted. Multi-schema mode qualifies it with
                        # the event's OWN real schema (row_event.schema, read from the wire
                        # protocol's table_map, never guessed from the filter list) so two
                        # tracked schemas' same-named tables can never be conflated -- the real
                        # risk only_tables/only_schemas' independent bare-name matching allows.
                        table_label = f"{row_event.schema}.{row_event.table}" if multi_schema_mode else row_event.table
                        # Raw values are kept here; the run_config transport coerces
                        # them to JSON-safe strings below, the parquet transport keeps
                        # their types.
                        event = {
                            "table": table_label,
                            "_cdc_op": op,
                            "before": before,
                            "after": after,
                            "log_file": stream.log_file,
                            "log_pos": stream.log_pos,
                        }
                        if multi_schema_mode:
                            event["schema"] = row_event.schema
                        events.append(event)
                        tables_seen.add(table_label)

                    new_log_file = stream.log_file
                    new_log_pos = stream.log_pos

                    if max_events_per_tick and len(events) >= max_events_per_tick:
                        break
            except pymysql.err.OperationalError as e:
                stream.close()
                if e.args and e.args[0] == 1236:
                    return SensorResult(
                        skip_reason=(
                            f"Stored binlog position has been purged from the server "
                            f"(MySQL error 1236: {e}). This sensor's stored position is "
                            f"too old -- re-snapshot the tracked tables and reset this "
                            f"sensor's cursor to resume cleanly; it will NOT silently "
                            f"skip the gap."
                        )
                    )
                return SensorResult(skip_reason=f"Error reading MySQL binlog stream: {e}")
            except Exception as e:
                stream.close()
                return SensorResult(skip_reason=f"Error reading MySQL binlog stream: {e}")

            stream.close()

            new_cursor_data = dict(cursor_data)
            if position_mode == "gtid":
                # Every GtidEvent seen this tick was merged into gtid_set above
                # via GtidSet.merge_gtid (pymysqlreplication's own range-merging
                # logic) -- this is the advancing position, unlike the
                # reader's own `auto_position` attribute, which never changes
                # from what it was constructed with.
                new_cursor_data["gtid"] = str(gtid_set) if gtid_set and gtid_set.gtids else cursor_data.get("gtid")
            else:
                if not (max_events_per_tick and len(events) >= max_events_per_tick):
                    # Read to the end: go on from there, also when nothing matched. On the first look this is
                    # the position the server gave as "now"; without it the next look would start "now" again
                    # and never see a change made in between.
                    new_log_file = stream.log_file or new_log_file
                    new_log_pos = stream.log_pos or new_log_pos
                new_cursor_data["log_file"] = new_log_file
                new_cursor_data["log_pos"] = new_log_pos

            if not events:
                return SensorResult(cursor=json.dumps(new_cursor_data), skip_reason="No new MySQL CDC events found")

            context.log.info(
                f"MySQL CDC: {len(events)} change(s) across {len(tables_seen)} table(s) "
                f"in {databases_list!r} (insert={inserts} update={updates} delete={deletes})"
            )

            # Back-compat: single-schema mode emits the exact "database": <str> shape this
            # sensor has always produced. Multi-schema mode emits "databases": <sorted list>
            # instead, so an existing downstream consumer's schema never silently changes type.
            database_field = {"databases": sorted(databases_list)} if multi_schema_mode else {"database": databases_list[0]}

            # Deterministic on the tick's START->END position range (not wall
            # time) so a sensor-evaluation retry of the SAME tick -- before its
            # cursor commit lands -- dedupes against the original instead of
            # double-launching a run for changes already queued.
            start_marker = reader_kwargs.get("auto_position") or f"{starting_log_file}:{starting_log_pos}"
            end_marker = new_cursor_data.get("gtid") or f"{new_log_file}:{new_log_pos}"
            run_key = f"{sensor_name}-{start_marker}->{end_marker}"

            if batch_transport == "parquet":
                # Same position range -> same directory, so a retried tick overwrites
                # its own files instead of leaving a second copy.
                batch_id = hashlib.sha256(run_key.encode("utf-8")).hexdigest()[:16]
                sep = "/" if "://" in batch_path else os.sep
                batch_dir = sep.join([batch_path.rstrip("/\\"), sensor_name, batch_id])
                try:
                    batch_files = _write_parquet_batch(events, batch_dir)
                except ImportError as e:
                    return SensorResult(
                        skip_reason=f"batch_transport 'parquet' needs pyarrow (and fsspec for a URL): {e}"
                    )
                except Exception as e:
                    # Cursor NOT advanced: the next tick re-reads the same changes.
                    return SensorResult(skip_reason=f"Failed to write the CDC batch to {batch_dir}: {e}")
                batch_payload = {
                    "batch_transport": "parquet",
                    "batch_uri": batch_dir,
                    "batch_files": batch_files,
                }
            else:
                batch_payload = {
                    "events": [
                        {**e, "before": _jsonable_row(e["before"]), "after": _jsonable_row(e["after"])}
                        for e in events
                    ],
                }

            run_config = {
                "ops": {
                    op_name: {
                        "config": {
                            **database_field,
                            "tables": sorted(tables_seen),
                            **batch_payload,
                            "event_count": len(events),
                        }
                    }
                }
            }

            asset_events = []
            if source_asset_key:
                asset_events = [
                    _event_cls(
                        asset_key=AssetKey.from_user_string(source_asset_key),
                        metadata={
                            **database_field,
                            "tables": sorted(tables_seen),
                            "event_count": len(events),
                            "inserts": inserts,
                            "updates": updates,
                            "deletes": deletes,
                            "log_file": new_log_file or "",
                            "log_pos": new_log_pos or 0,
                        },
                    )
                ]

            return SensorResult(
                run_requests=[
                    _for_any_job(RunRequest(
                        run_key=run_key,
                        run_config=run_config,
                    ))
                ],
                cursor=json.dumps(new_cursor_data),
                asset_events=asset_events,
            )

        return Definitions(sensors=[mysql_cdc_sensor])
