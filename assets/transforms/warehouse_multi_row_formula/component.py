"""WarehouseMultiRowFormulaComponent — row-relative formulas via window functions.

the Multi-Row Formula transform. Adds columns whose values depend
on OTHER ROWS in the same window — running totals, LAG/LEAD, ranks,
moving averages, percentiles. Compiles to SQL window functions.

Sibling: `warehouse_formula` (general inline expressions — can include
window functions verbatim if you write the OVER clause yourself). This
component gives you a declarative DSL for the common window-function
patterns so you don't write OVER (...) on every line.
"""
import re
import contextlib
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from dagster import (
    AssetExecutionContext,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


_SUPPORTED_DIALECTS = {"duckdb", "postgres", "postgresql", "snowflake", "bigquery",
                        "redshift", "databricks", "mssql", "mysql"}


def _quote(ident: str, dialect: str) -> str:
    if ident.lstrip().startswith("("):  # an inline sliced-source subquery
        return ident
    parts = ident.split(".")
    if dialect == "mssql":
        return ".".join(f"[{p}]" for p in parts)
    if dialect == "mysql":
        return ".".join(f"`{p}`" for p in parts)
    return ".".join(f'"{p}"' for p in parts)


def _build_over(partition_by: Optional[List[str]], order_by: Optional[List[str]],
                  order_descending: Optional[List[bool]], dialect: str) -> str:
    parts = []
    if partition_by:
        parts.append("PARTITION BY " + ", ".join(_quote(c, dialect) for c in partition_by))
    if order_by:
        order_descending = order_descending or [False] * len(order_by)
        cols = []
        for c, d in zip(order_by, order_descending):
            cols.append(f"{_quote(c, dialect)} {'DESC' if d else 'ASC'}")
        parts.append("ORDER BY " + ", ".join(cols))
    return "OVER (" + " ".join(parts) + ")"


def _build_window_expr(out_col: str, spec: Dict[str, Any], over_clause: str,
                        dialect: str) -> str:
    """Build a SQL expression string for one window-function output column."""
    kind = spec.get("kind", "expression")
    if kind == "running_total" or kind == "running_sum":
        col = spec["col"]
        return f"(SUM({_quote(col, dialect)}) {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "running_avg" or kind == "running_mean":
        col = spec["col"]
        return f"(AVG({_quote(col, dialect)}) {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "lag":
        col = spec["col"]
        n = int(spec.get("offset", 1))
        default = spec.get("default", "NULL")
        return f"(LAG({_quote(col, dialect)}, {n}, {default}) {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "lead":
        col = spec["col"]
        n = int(spec.get("offset", 1))
        default = spec.get("default", "NULL")
        return f"(LEAD({_quote(col, dialect)}, {n}, {default}) {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "row_number":
        return f"(ROW_NUMBER() {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "rank":
        return f"(RANK() {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "dense_rank":
        return f"(DENSE_RANK() {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "percent_rank":
        return f"(PERCENT_RANK() {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "first_value":
        col = spec["col"]
        return f"(FIRST_VALUE({_quote(col, dialect)}) {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "last_value":
        col = spec["col"]
        return f"(LAST_VALUE({_quote(col, dialect)}) {over_clause}) AS {_quote(out_col, dialect)}"
    if kind == "expression":
        # Raw SQL with optional {col} placeholder
        expr = spec["expression"]
        if "{col}" in expr and "col" in spec:
            expr = expr.replace("{col}", _quote(spec["col"], dialect))
        return f"({expr} {over_clause}) AS {_quote(out_col, dialect)}"
    raise ValueError(
        f"warehouse_multi_row_formula: kind={kind!r} not supported. "
        f"Use one of: running_total, running_avg, lag, lead, row_number, rank, "
        f"dense_rank, percent_rank, first_value, last_value, expression"
    )


def _ctas_multi_row(output_table: str, upstream_table: str,
                     expressions: Dict[str, Dict[str, Any]],
                     partition_by: Optional[List[str]], order_by: Optional[List[str]],
                     order_descending: Optional[List[bool]],
                     mode: str, dialect: str) -> Optional[str]:
    if not expressions:
        raise ValueError("warehouse_multi_row_formula: expressions cannot be empty.")
    over_clause = _build_over(partition_by, order_by, order_descending, dialect)
    new_cols = [_build_window_expr(out_col, spec, over_clause, dialect)
                for out_col, spec in expressions.items()]
    select_clause = "*, " + ", ".join(new_cols)
    select_sql = f"SELECT {select_clause} FROM {_quote(upstream_table, dialect)}"
    out_quoted = _quote(output_table, dialect)
    if mode == "replace":
        if dialect in ("duckdb", "snowflake", "bigquery", "databricks"):
            return f"CREATE OR REPLACE TABLE {out_quoted} AS {select_sql}"
        return None
    if mode == "create_if_not_exists":
        return f"CREATE TABLE IF NOT EXISTS {out_quoted} AS {select_sql}"
    raise ValueError(f"mode must be 'replace' or 'create_if_not_exists', got {mode!r}")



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


# BEGIN duckdb open and close (inlined per component; keep copies identical, see tests/test_sql_connections.py)
import contextlib  # noqa: E402,F811
import threading  # noqa: E402,F811


class _ConnectionDoor:
    """Closing the last connection to a DuckDB file shuts that database down, and DuckDB 1.5 can't open the file again in
    another thread until that is done ("Unique file handle conflict"). So a DuckDB connection closes only while none is
    being opened, and none opens meanwhile. Queries, and opening connections, still run side by side."""

    def __init__(self):
        self._changed, self._opening = threading.Condition(), 0

    @contextlib.contextmanager
    def opening(self):
        with self._changed:
            self._opening += 1
        try:
            yield
        finally:
            with self._changed:
                self._opening -= 1
                self._changed.notify_all()

    @contextlib.contextmanager
    def closing(self, connection):
        if "duckdb" not in type(connection).__module__:
            yield
            return
        with self._changed:
            self._changed.wait_for(lambda: not self._opening)
            yield


_CONNECTION_DOOR = _ConnectionDoor()
# END duckdb open and close


# BEGIN sql engine helper (inlined per component; keep copies identical, see tests/test_sql_connections.py)
_SQL_PARAM = re.compile(r"(?<!:):([A-Za-z_]\w*)")


class _PlainRow(tuple):
    """A row that also knows its column names, like SQLAlchemy's."""

    columns = ()

    @property
    def _mapping(self):
        return dict(zip(self.columns, self))


class _PlainResult:
    def __init__(self, cursor):
        self._columns = [c[0] for c in cursor.description or []]
        named = type("_Row", (_PlainRow,), {"columns": self._columns})
        self._rows = [named(row) for row in cursor.fetchall()] if cursor.description else []

    def keys(self):
        return self._columns

    def fetchall(self):
        return self._rows

    def fetchmany(self, size):
        return self._rows[:size]

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def scalar(self):
        return self._rows[0][0] if self._rows else None

    def __iter__(self):
        return iter(self._rows)


class _PlainConnection:
    def __init__(self, connection):
        self._cursor = connection.cursor()

    def exec_driver_sql(self, statement):
        self._cursor.execute(statement)
        return _PlainResult(self._cursor)

    def execute(self, statement, params=None):
        def literal(match):
            if match.group(1) not in (params or {}):
                return match.group(0)
            value = params[match.group(1)]
            if value is None:
                return "NULL"
            if isinstance(value, (int, float)):
                return str(value)
            if "\\" in str(value):  # some databases read a backslash as an escape
                raise ValueError(f"Can't use {value!r} in a query: it contains a backslash.")
            return "'" + str(value).replace("'", "''") + "'"

        return self.exec_driver_sql(_SQL_PARAM.sub(literal, getattr(statement, "text", statement)))


class _PlainEngine:
    """The part of a SQLAlchemy engine this component uses, over a connection that only has get_connection(): Snowflake, DuckDB,
    MySQL, Redshift, Databricks, Trino and so on."""

    def __init__(self, resource, autocommit=False):
        self._resource, self._autocommit = resource, autocommit

    @contextlib.contextmanager
    def _open(self):
        with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
            with _CONNECTION_DOOR.opening():
                opened = self._resource.get_connection()
                if hasattr(opened, "cursor"):
                    stack.callback(opened.close)
                else:  # get_connection() is a context manager
                    opened = stack.enter_context(opened)
            stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(opened)))  # runs first, then the close
            yield opened

    @contextlib.contextmanager
    def connect(self):
        with self._open() as opened:
            if self._autocommit and callable(getattr(opened, "autocommit", None)):
                opened.autocommit(True)
            elif self._autocommit and hasattr(opened, "autocommit"):
                opened.autocommit = True
            yield _PlainConnection(opened)

    @contextlib.contextmanager
    def begin(self):
        with self._open() as opened:
            connection = _PlainConnection(opened)
            commit, rollback = getattr(opened, "commit", None), getattr(opened, "rollback", None)
            if "duckdb" in type(opened).__module__:  # its cursors have transactions of their own, and none is open yet
                connection.exec_driver_sql("BEGIN")
                commit, rollback = (lambda end=end: connection.exec_driver_sql(end) for end in ("COMMIT", "ROLLBACK"))
            try:
                yield connection
            except BaseException:
                with contextlib.suppress(Exception):
                    rollback()
                raise
            if commit:
                commit()

    def dispose(self):
        pass


def _sql_engine(context, resource_key, autocommit=False):
    """What runs SQL with the database connection chosen in resource_key."""
    resource = getattr(context.resources, resource_key)
    if hasattr(resource, "get_engine"):
        engine = resource.get_engine()
    elif isinstance(getattr(resource, "connection_string", None), str):
        from sqlalchemy import create_engine

        engine = create_engine(resource.connection_string)
    elif hasattr(resource, "get_connection"):
        return _PlainEngine(resource, autocommit)
    else:
        raise TypeError(f"{resource_key!r} ({type(resource).__name__}) isn't a database connection.")
    return engine.execution_options(isolation_level="AUTOCOMMIT") if autocommit else engine


def _read_sql(statement, source, params=None, parse_dates=None):
    """pandas.read_sql, which also reads from the connections above."""
    import pandas

    if isinstance(source, _PlainEngine):
        with source.connect() as connection:
            return _read_sql(statement, connection, params, parse_dates)
    if not isinstance(source, _PlainConnection):
        return pandas.read_sql(statement, source, params=params, parse_dates=parse_dates)
    result = source.execute(statement, params)
    frame = pandas.DataFrame([tuple(row) for row in result], columns=result.keys())
    for column in parse_dates or []:
        frame[column] = pandas.to_datetime(frame[column])
    return frame
# END sql engine helper


class WarehouseMultiRowFormulaComponent(Component, Model, Resolvable):
    """Row-relative formulas (running totals, LAG/LEAD, ranks) via SQL window functions.

    Each entry in `expressions:` declares an output column with a `kind:` (built-in
    window pattern like running_total / lag / rank / ...) or a raw `expression:`
    string. All entries share the same OVER(...) clause defined by partition_by
    and order_by at the top level.

    Example:
        type: dagster_community_components.WarehouseMultiRowFormulaComponent
        attributes:
          asset_name: orders_with_running
          database_url: snowflake://...
          dialect: snowflake
          upstream_table: raw.orders
          output_table: analytics.orders_with_running
          partition_by: [customer_id]
          order_by: [order_date]
          order_descending: [false]
          expressions:
            running_total:   {kind: running_total, col: amount}
            running_avg:     {kind: running_avg,   col: amount}
            prev_amount:     {kind: lag, col: amount, offset: 1, default: 0}
            order_rank:      {kind: row_number}
            pct_within_customer:
              kind: expression
              expression: "100.0 * amount / SUM(amount)"
              col: amount
          mode: replace
          deps: [raw_orders_in_warehouse]
    """

    asset_name: str = Field(description="Output Dagster asset name")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of database_url and database_url_env_var.")
    database_url: Optional[str] = Field(default=None)
    database_url_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    dialect: str = Field(description=f"SQL dialect: one of {sorted(_SUPPORTED_DIALECTS)}.")
    upstream_table: str = Field(description="Source table name")
    output_table: str = Field(description="Destination table name")
    expressions: Dict[str, Dict[str, Any]] = Field(
        description=(
            "Map of output_column → {kind: <window_pattern>, col: <source>, ...}. "
            "Supported kinds: running_total, running_avg, lag, lead, row_number, "
            "rank, dense_rank, percent_rank, first_value, last_value, expression."
        ),
    )
    partition_by: Optional[List[str]] = Field(
        default=None,
        description="PARTITION BY columns. Omit for unpartitioned (whole table) window.",
    )
    order_by: Optional[List[str]] = Field(
        default=None,
        description="ORDER BY columns. Required for ordered window functions (lag/lead/rank/running_*).",
    )
    order_descending: Optional[List[bool]] = Field(
        default=None,
        description="Per-order_by descending flags. Defaults to all ascending.",
    )
    mode: str = Field(default="replace", description="'replace' or 'create_if_not_exists'")
    group_name: Optional[str] = Field(default=None)
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'dynamic', or None for unpartitioned. A partitioned run reads only its slice of the source and replaces only that slice of the output (delete the slice, insert the new rows).",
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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the row-filter "
            "logic below already handles a multi-partition range correctly). "
            "'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time partitions.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated keys for static partitions, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').",
    )
    partition_date_column: Optional[str] = Field(
        default=None,
        description="Column holding each row's date. A time-partitioned run reads only the source rows in its window and replaces only those rows of the output, so the output must keep this column.",
    )
    partition_static_column: Optional[str] = Field(
        default=None,
        description="Column holding each row's partition key (static/dynamic partitions).",
    )
    partition_column_type: str = Field(
        default="timestamp",
        description="'timestamp' (default) or 'date': the type of partition_date_column, which decides how the window is compared (UTC).",
    )
    partition_output_column: Optional[str] = Field(
        default=None,
        description="Column of the output table that identifies a row's partition (default: the date/static column). Set it when the transform renames or derives that column.",
    )
    deps: Optional[List[str]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    description: Optional[str] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    include_preview_metadata: bool = Field(default=False)
    preview_rows: int = Field(default=25, ge=1, le=200)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_description(cls) -> str:
        return "Row-relative formulas (running totals / LAG/LEAD / ranks) via SQL window functions. the Multi-Row Formula transform."

    def _resolve_url(self) -> str:
        import os
        if self.database_url:
            return self.database_url
        if self.database_url_env_var:
            v = os.environ.get(self.database_url_env_var)
            if not v:
                raise EnvironmentError(f"Env var {self.database_url_env_var!r} is not set")
            return v
        raise ValueError("Set 'resource_key', 'database_url' or 'database_url_env_var'")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Warehouse Multi Row Formula', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        dialect = self.dialect.lower()
        if dialect not in _SUPPORTED_DIALECTS:
            raise ValueError(f"dialect={self.dialect!r} not supported. Use one of {sorted(_SUPPORTED_DIALECTS)}.")
        asset_name = self.asset_name
        upstream_table = self.upstream_table
        output_table = self.output_table
        expressions = dict(self.expressions)
        partition_by = list(self.partition_by) if self.partition_by else None
        order_by = list(self.order_by) if self.order_by else None
        order_descending = list(self.order_descending) if self.order_descending else None
        mode = self.mode.lower()
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        kinds = list(self.kinds or []) or [dialect, "sql"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""
        resolve_url = self._resolve_url
        resource_key = self.resource_key

        _validate_partition_config(self.partition_type, self.partition_date_column, self.partition_static_column)
        partitions_def = _build_partitions_def(self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, None,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_column_type = self.partition_column_type
        partition_output_column = self.partition_output_column

        @asset(partitions_def=partitions_def,
            required_resource_keys={resource_key} if resource_key else None,
            backfill_policy=backfill_policy,
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or self.get_description(),
            owners=self.owners or [],
            tags=all_tags,
            group_name=self.group_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            kinds=set(kinds),
        )
        def _warehouse_multi_row_asset(context: AssetExecutionContext):
            import sqlalchemy
            engine = _sql_engine(context, resource_key) if resource_key else sqlalchemy.create_engine(resolve_url())
            _part = _PartitionScope(context, dialect, output_table, [upstream_table], partition_date_column, partition_column_type,
                                    partition_static_column, partition_output_column, _quote)
            _ins, _out = _part.names()
            sql = _ctas_multi_row(_out, _ins[0], expressions,
                                    partition_by, order_by, order_descending, mode, dialect)
            with engine.begin() as conn:
                if sql is None:
                    conn.exec_driver_sql(f"DROP TABLE IF EXISTS {_quote(_out, dialect)}")
                    sql = _ctas_multi_row(_out, _ins[0], expressions,
                                            partition_by, order_by, order_descending,
                                            "create_if_not_exists", dialect)
                context.log.info(f"CTAS MULTI-ROW ({len(expressions)} window cols): {sql}")
                conn.exec_driver_sql(sql)
                _part.swap(conn)
                row_count = int(conn.exec_driver_sql(
                    f"SELECT COUNT(*) FROM {_quote(output_table, dialect)}"
                ).scalar() or 0)
                metadata = {
                    "dagster/row_count": MetadataValue.int(row_count),
                    "warehouse/output_table": MetadataValue.text(output_table),
                    "warehouse/dialect": MetadataValue.text(dialect),
                    "warehouse/sql": MetadataValue.md(f"```sql\n{sql}\n```"),
                    "warehouse/window_cols": MetadataValue.text(", ".join(expressions.keys())),
                }
                if include_preview and row_count > 0:
                    try:
                        prev_rows = conn.exec_driver_sql(
                            f"SELECT * FROM {_quote(output_table, dialect)} LIMIT {preview_rows}"
                        ).fetchall()
                        if prev_rows:
                            cols = list(prev_rows[0]._mapping.keys())
                            metadata["preview"] = MetadataValue.md(
                                "| " + " | ".join(cols) + " |\n"
                                "| " + " | ".join(["---"] * len(cols)) + " |\n" +
                                "\n".join("| " + " | ".join(str(v) for v in r) + " |" for r in prev_rows)
                            )
                    except Exception as e:
                        context.log.warning(f"preview emission failed: {e}")
            return dg.MaterializeResult(metadata=metadata)

        return Definitions(assets=[_warehouse_multi_row_asset])


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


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
# END scaffold partitions-def builder


# BEGIN warehouse partition helpers (inlined per component; keep copies identical, see tests/test_partition_warehouse.py)
def _validate_partition_config(partition_type, date_column, static_column):
    """A partitioned warehouse transform must know which column carries the partition, or it would append full copies."""
    if not partition_type:
        return
    if partition_type == "multi":
        raise ValueError("partition_type='multi' is not supported by warehouse transforms; use a time or static partition.")
    if partition_type in ("daily", "weekly", "monthly", "hourly"):
        if not date_column:
            raise ValueError(f"partition_type={partition_type!r} needs partition_date_column (the column holding each row's date).")
    elif not static_column:
        raise ValueError(f"partition_type={partition_type!r} needs partition_static_column (the column holding each row's partition key).")


class _PartitionScope:
    """Partitioned CTAS: read only the run's slice of the source, build the result in a scratch table, then replace only
    that slice of the output table (delete the slice, insert the new rows) inside the caller's transaction.

    An unpartitioned run is untouched: `names()` returns the configured tables and `swap()` does nothing."""

    def __init__(self, context, dialect, output_table, input_tables, date_column, column_type, static_column, output_column, quote):
        self.dialect, self.output_table, self.input_tables, self.quote = dialect, output_table, list(input_tables), quote
        self.active = bool(context.has_partition_key or context.has_partition_key_range)
        self.date_column, self.static_column = date_column, static_column
        self.column_type = column_type or "timestamp"
        self.output_column = output_column or date_column or static_column
        self.run_id = getattr(context, "run_id", "run")[:8]
        self.keys = [str(k) for k in context.partition_keys] if self.active else []
        self.window = None
        if self.active and date_column:
            try:
                self.window = context.partition_time_window
            except Exception:
                self.window = None
        parts = output_table.split(".")
        self.scratch = ".".join(parts[:-1] + [f"_dagster_part_{self.run_id}_{parts[-1]}"])

    def _slice(self, column):
        from datetime import timezone

        conds = []
        if self.window is not None:
            kind = "DATE" if self.column_type == "date" else {"mysql": "DATETIME", "mssql": "DATETIME2"}.get(self.dialect, "TIMESTAMP")
            fmt = "%Y-%m-%d" if self.column_type == "date" else "%Y-%m-%d %H:%M:%S"
            lo, hi = (t.astimezone(timezone.utc).strftime(fmt) for t in (self.window.start, self.window.end))
            conds.append(f"{column} >= CAST('{lo}' AS {kind}) AND {column} < CAST('{hi}' AS {kind})")
        elif self.static_column:
            values = ", ".join("'" + k.replace("'", "''") + "'" for k in self.keys)
            conds.append(f"{self.static_column} IN ({values})")
        else:
            raise ValueError("partitioned run, but no partition column applies (a time partition needs partition_date_column)")
        return " AND ".join(conds)

    def names(self, alias=True):
        """(source refs, output table) to build the CTAS from: the sliced sources and a scratch output when partitioned."""
        if not self.active:
            return self.input_tables, self.output_table
        pred = self._slice(self.date_column if self.window is not None else self.static_column)
        tail = " AS _dagster_src" if alias else ""
        refs = [f"(SELECT * FROM {self.quote(t, self.dialect)} WHERE {pred}){tail}" for t in self.input_tables]
        return refs, self.scratch

    def swap(self, conn):
        """Replace the output's slice with the scratch rows, then drop the scratch table."""
        if not self.active:
            return
        out, scratch = self.quote(self.output_table, self.dialect), self.quote(self.scratch, self.dialect)
        # a SQLAlchemy connection or a session wrapper exposing execute()/rows_and_columns()
        wrapped = hasattr(conn, "rows_and_columns")
        run = conn.execute if wrapped else conn.exec_driver_sql
        try:
            if wrapped:
                cols = list(conn.rows_and_columns(f"SELECT * FROM {scratch} WHERE 1=0")[1])
            else:
                cols = list(conn.exec_driver_sql(f"SELECT * FROM {scratch} WHERE 1=0").keys())
            column = self.output_column
            if not any(c.lower() == str(column).strip('"`[]').lower() for c in cols):
                raise ValueError(
                    f"the transform's output has no column {column!r}, so the partition's rows cannot be replaced. "
                    "Keep that column in the output (for a summarize, add it to group_by) or set partition_output_column.")
            run(f"CREATE TABLE IF NOT EXISTS {out} AS SELECT * FROM {scratch} WHERE 1=0")
            run(f"DELETE FROM {out} WHERE {self._slice(column)}")
            names = ", ".join(self.quote(c, self.dialect) for c in cols)
            run(f"INSERT INTO {out} ({names}) SELECT {names} FROM {scratch}")
        finally:
            run(f"DROP TABLE IF EXISTS {scratch}")
# END warehouse partition helpers
