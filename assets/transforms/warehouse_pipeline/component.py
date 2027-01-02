"""WarehousePipelineComponent — single-asset multi-step CTE pipeline.

Compiles a YAML-defined DAG of steps into ONE SQL plan per sink using
WITH-clauses (CTE chain). The warehouse engine plans the whole graph
together — predicate pushdown across steps, projection pruning, join
reordering — and writes one or more output tables.

Two YAML shapes are supported, both compile to the same CTE-CTAS engine:

  (a) Flat shape — one source, one ops chain, one sink:

      source:
        upstream_table: raw.orders
      operations:
        - {op: filter, predicate: "status = 'paid'"}
        - {op: group_by, group_by: [category], aggregations: {revenue: {col: amount, agg: sum}}}
      output_table: analytics.top_categories
      mode: replace

  (b) Multi-step pipeline (multiple sources / inter-step refs / multi-sink):

      steps:
        - id: paid_orders
          source: {kind: table, table: raw.orders}
          operations:
            - {op: filter, predicate: "status = 'paid'"}

        - id: gold_customers
          source: {kind: table, table: raw.customers}
          operations:
            - {op: filter, predicate: "tier = 'gold'"}

        - id: enriched
          source: {kind: ref, ref: paid_orders}
          operations:
            - {op: join, right: {ref: gold_customers}, on_columns: [customer_id]}
            - {op: sql, sql: "SELECT *, amount * 0.15 AS commission FROM <<self>>"}
            - {op: group_by, group_by: [region],
               aggregations: {revenue: {col: amount, agg: sum}}}

      sinks:
        - {from: enriched, table: analytics.regional_top_paid, mode: overwrite}

Both forms produce a single Dagster asset. Multi-sink emits one CTAS per
sink; each sink's CTAS includes the full WITH clause so the optimizer
sees the whole graph.
"""
import contextlib
import base64
import base64 as _b64
import json
import json as _json
import os
import re
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import (
    AssetExecutionContext,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    DailyPartitionsDefinition,
    Definitions,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MetadataValue,
    Model,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    Resolvable,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
    asset,
)
from pydantic import Field


def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Build a PartitionsDefinition matching the canonical dataframe_to_snowflake
    factory. Supports daily/weekly/monthly/hourly/static/dynamic/multi."""
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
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
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_values + partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _substitute_partition_key(obj, partition_key: Optional[str]):
    """Walk a nested dict/list/str structure and replace `<<partition_key>>`
    chevron placeholders with the runtime partition key. Used so the user
    can reference the current partition in op:filter predicates / op:sql /
    sink table names without needing their own templating."""
    if partition_key is None:
        return obj
    if isinstance(obj, str):
        return obj.replace("<<partition_key>>", str(partition_key))
    if isinstance(obj, list):
        return [_substitute_partition_key(x, partition_key) for x in obj]
    if isinstance(obj, dict):
        return {k: _substitute_partition_key(v, partition_key) for k, v in obj.items()}
    return obj


_SUPPORTED_DIALECTS = {"duckdb", "postgres", "postgresql", "snowflake", "bigquery",
                        "redshift", "databricks", "mssql", "mysql"}

# How each dialect reads a quoted string (see _sql_literal): a backslash is ordinary in "standard" ones and an escape in
# "backslash" ones; "safe" quoting cannot be escaped out of in either (Snowflake, MySQL and Redshift read it exactly).
_DIALECT_STRING_STYLE = {"duckdb": "standard", "postgres": "standard", "postgresql": "standard", "mssql": "standard",
                         "databricks": "backslash", "bigquery": "backslash"}

_VALID_OPS = {"filter", "with_columns", "select", "drop", "rename",
              "group_by", "sort", "limit", "sample", "text_case", "top_n", "top_n_per_group",
              "dedup", "distinct", "union", "join", "sql",
              "pivot", "lookup", "window_calculation", "unpivot", "rank",
              "surrogate_key", "window", "alter_row", "assert", "flatten", "parse", "stringify"}

# SQL-native window-function ranking (op='rank'): RANK/DENSE_RANK/ROW_NUMBER are standard
# across every dialect this component targets. The pandas-style tie-breaking vocabulary
# ('average'/'min'/'max'/'first' from pandas_pipeline/polars_pipeline's own `rank` op) has no
# direct SQL window-function equivalent -- forcing it would mean compiling a non-portable
# secondary aggregation per dialect, so this op intentionally uses SQL's own vocabulary
# instead of pandas'. 'ntile'/'cume_dist' are shared with window_calculation -- 'rank' is the
# more complete superset (adds rank/dense_rank/row_number), kept as a separate op rather than
# folded into window_calculation to avoid changing that op's already-tested behavior.
_RANK_METHOD_SQL = {
    "rank": "RANK()", "dense_rank": "DENSE_RANK()", "row_number": "ROW_NUMBER()",
}

_SUPPORTED_AGGS = {"sum", "mean", "avg", "min", "max", "count",
                    "nunique", "n_unique", "median", "stddev", "variance"}

# Dialects with native `ORDER BY col NULLS FIRST|LAST` support (used by op=sort's
# nulls_last). mssql/mysql have no such syntax and need a portable CASE-based
# workaround (see _build_op_sql's 'sort' branch).
_NATIVE_NULLS_ORDER_DIALECTS = {"duckdb", "postgres", "postgresql", "snowflake",
                                 "bigquery", "redshift", "databricks"}

# Dialects supporting a `SELECT * <kw> (col, ...)` column-exclusion wildcard, and the
# exact keyword each one needs -- NOT the same keyword everywhere: BigQuery and
# Databricks use `EXCEPT` (confirmed in both products' own SQL reference docs), while
# DuckDB and Snowflake use `EXCLUDE` (`EXCEPT` is reserved for the set operator on both --
# confirmed empirically against a real DuckDB connection; Snowflake's own docs show only
# `SELECT * EXCLUDE col_name`). Used by op=drop and the row-ranking cleanup in
# op=top_n_per_group / op=lookup's match_sort_by.
_EXCLUDE_COLUMNS_KEYWORD = {
    "duckdb": "EXCLUDE",
    "snowflake": "EXCLUDE",
    "bigquery": "EXCEPT",
    "databricks": "EXCEPT",
}


def _quote(ident: str, dialect: str) -> str:
    parts = ident.split(".")
    if dialect == "mssql":
        return ".".join(f"[{p}]" for p in parts)
    if dialect == "mysql":
        return ".".join(f"`{p}`" for p in parts)
    return ".".join(f'"{p}"' for p in parts)


def _quote_alias(name: str, dialect: str) -> str:
    """Quote a single identifier segment, never splitting on '.' -- used for column
    aliases *built from data values* (op=pivot's pivot_values, op=lookup/window_calculation's
    output_column), which may legitimately contain a literal dot or other character that
    `_quote`'s dotted-identifier splitting would mishandle."""
    if dialect == "mssql":
        return f"[{name}]"
    if dialect == "mysql":
        return f"`{name}`"
    return f'"{name}"'


def _literal(value: Any, dialect: str) -> str:
    """Render a Python value as a safe SQL literal (e.g. op=pivot's pivot_values inside a
    CASE WHEN). Strings are single-quoted with embedded quotes doubled -- the same
    IN-list literal-escaping convention already used by the sibling warehouse_* components
    (warehouse_join/warehouse_dedup/warehouse_filter/etc: `"'" + k.replace("'", "''") + "'"`)."""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def _agg_func_sql(func: str, expr: str) -> str:
    """Wrap an arbitrary SQL expression (a quoted column OR a CASE WHEN, for op=pivot's
    conditional aggregation) in the aggregate function named by `func`."""
    f = func.lower()
    if f == "sum":      return f"SUM({expr})"
    if f in ("mean", "avg"): return f"AVG({expr})"
    if f == "min":      return f"MIN({expr})"
    if f == "max":      return f"MAX({expr})"
    if f == "count":    return f"COUNT({expr})"
    if f in ("nunique", "n_unique"): return f"COUNT(DISTINCT {expr})"
    if f == "median":   return f"MEDIAN({expr})"
    if f == "stddev":   return f"STDDEV({expr})"
    if f == "variance": return f"VARIANCE({expr})"
    raise ValueError(f"agg func {func!r} not supported. Use one of {sorted(_SUPPORTED_AGGS)}")


def _agg_expr(func: str, col: str, dialect: str) -> str:
    return _agg_func_sql(func, _quote(col, dialect))


def _resolve_right_ref(right: Any, step_refs: Dict[str, str], dialect: str) -> str:
    """Resolve a `right:`/`other:` operand (join/lookup/union) to a quoted SQL source --
    either a table name string, or a {ref: <step_id>} pointing at an earlier step's CTE."""
    if isinstance(right, dict) and "ref" in right:
        right_ref = step_refs.get(right["ref"])
        if right_ref is None:
            raise ValueError(f"right.ref={right['ref']!r} doesn't match any earlier step id")
        return _quote(right_ref, dialect)
    if isinstance(right, str):
        return _quote(right, dialect)
    raise ValueError("'right' must be a table string or {ref: <step_id>}")


def _build_on_clause(op: Dict[str, Any], dialect: str,
                      left_alias: str = "_l", right_alias: str = "_r") -> Optional[str]:
    """Build the `<left> = <right>` condition list (no leading 'ON') shared by join's
    ON clause and semi/anti's correlated EXISTS predicate, from on_columns/on, or
    left_on + right_on. Returns None if neither was provided."""
    on_columns = op.get("on_columns") or op.get("on")
    left_on = op.get("left_on")
    right_on = op.get("right_on")
    if on_columns:
        return " AND ".join(
            f"{left_alias}.{_quote(c, dialect)} = {right_alias}.{_quote(c, dialect)}" for c in on_columns
        )
    if left_on and right_on:
        return " AND ".join(
            f"{left_alias}.{_quote(lo, dialect)} = {right_alias}.{_quote(ro, dialect)}"
            for lo, ro in zip(left_on, right_on)
        )
    return None


def _resolve_sql_template(sql: str, prev_ref: str, step_refs: Dict[str, str], dialect: str,
                          this_table: Optional[str] = None) -> str:
    """Replace SQL placeholders with quoted CTE / table names.

    Two syntaxes supported, both resolving to the same CTE name:

    1. Native (`<<name>>` / `<<self>>`) — angle-bracket chevrons; chosen
       so they never collide with Dagster's component-YAML Jinja renderer.

    2. **dbt-friendly** — `$ref('step_id')` / `$self` / `$this`. dbt uses
       `{{ ref(...) }}` / `{{ this }}` in Jinja, but Dagster's YAML layer
       eats those before this component sees them, so we use the `$` sigil
       (never Jinja-processed) to give dbt users a familiar look.

       - `$ref('step_id')` → the referenced step's output CTE.
       - `$self` → the previous CTE in this step (same as `<<self>>`).
       - `$this` → the CURRENT SINK's target table. Handy for
         incremental predicates: `WHERE updated_at > (SELECT MAX(updated_at) FROM $this)`.
    """
    import re as _re
    out = sql
    # Native <<...>> syntax.
    out = out.replace("<<self>>", _quote(prev_ref, dialect))
    out = out.replace("<< self >>", _quote(prev_ref, dialect))
    for sid, ref in step_refs.items():
        out = out.replace(f"<<{sid}>>", _quote(ref, dialect))
        out = out.replace(f"<< {sid} >>", _quote(ref, dialect))

    # dbt-style $ref('step_id') / $self / $this.
    out = out.replace("$self", _quote(prev_ref, dialect))
    if this_table is not None:
        out = out.replace("$this", _quote(this_table, dialect))

    def _ref_sub(m):
        sid = m.group(1)
        if sid not in step_refs:
            raise ValueError(
                f"$ref({sid!r}) — no step with that id. Available: {sorted(step_refs.keys())}"
            )
        return _quote(step_refs[sid], dialect)

    out = _re.sub(r"\$ref\(\s*['\"]([^'\"]+)['\"]\s*\)", _ref_sub, out)
    return out


def _text_case_settings(op: Dict[str, Any]) -> Tuple[List[str], str, str]:
    """(columns, case, suffix) for a `text_case` op. case: upper | lower | title | sentence. Empty suffix = in place."""
    cols = op.get("columns")
    if isinstance(cols, str):
        cols = [cols]
    if not cols:
        raise ValueError("text_case op: 'columns' must list at least one column")
    case = str(op.get("case", "")).lower()
    if case not in ("upper", "lower", "title", "sentence"):
        raise ValueError(f"text_case op: case must be upper, lower, title or sentence, got {op.get('case')!r}")
    return list(cols), case, str(op.get("suffix") or "")


# Dialects with a native INITCAP (title case). DuckDB has none, so it gets a list-function equivalent below.
_INITCAP_DIALECTS = {"postgres", "postgresql", "redshift", "snowflake", "bigquery", "databricks"}
# Dialects whose `* REPLACE (expr AS col)` swaps a column in place, keeping the column order.
_REPLACE_COLUMNS_DIALECTS = {"duckdb", "snowflake", "bigquery"}


def _text_case_expr(col_sql: str, case: str, dialect: str) -> str:
    if case == "upper":
        return f"UPPER({col_sql})"
    if case == "lower":
        return f"LOWER({col_sql})"
    if case == "title":
        if dialect in _INITCAP_DIALECTS:
            return f"INITCAP({col_sql})"
        if dialect == "duckdb":
            return (f"array_to_string(list_transform(string_split(lower({col_sql}), ' '), "
                    f"lambda w: upper(w[1:1]) || w[2:]), ' ')")
        raise ValueError(f"text_case op: title case isn't available in {dialect} SQL; use upper, lower or sentence")
    # sentence: first character upper, the rest lower; a NULL stays NULL
    if dialect == "mssql":
        return f"UPPER(LEFT({col_sql}, 1)) + LOWER(SUBSTRING({col_sql}, 2, LEN({col_sql})))"
    if dialect == "mysql":
        return f"CONCAT(UPPER(SUBSTR({col_sql}, 1, 1)), LOWER(SUBSTR({col_sql}, 2)))"
    return f"UPPER(SUBSTR({col_sql}, 1, 1)) || LOWER(SUBSTR({col_sql}, 2))"


def _text_case_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    """`text_case`: with a suffix, new columns on every dialect; in place where the dialect can swap a column
    (REPLACE keeps the order; EXCEPT on Databricks moves the changed columns to the end)."""
    cols, case, suffix = _text_case_settings(op)
    exprs = {c + suffix: _text_case_expr(_quote(c, dialect), case, dialect) for c in cols}
    if suffix:
        new = ", ".join(f"{e} AS {_quote(name, dialect)}" for name, e in exprs.items())
        return f"SELECT *, {new} FROM {prev}"
    if dialect in _REPLACE_COLUMNS_DIALECTS:
        rep = ", ".join(f"{e} AS {_quote(name, dialect)}" for name, e in exprs.items())
        return f"SELECT * REPLACE ({rep}) FROM {prev}"
    if dialect in _EXCLUDE_COLUMNS_KEYWORD:
        drop = ", ".join(_quote(c, dialect) for c in cols)
        new = ", ".join(f"{e} AS {_quote(name, dialect)}" for name, e in exprs.items())
        return f"SELECT * {_EXCLUDE_COLUMNS_KEYWORD[dialect]} ({drop}), {new} FROM {prev}"
    raise ValueError(f"text_case op: changing a column in place needs SELECT * REPLACE/EXCEPT, which {dialect} lacks; "
                     "set 'suffix' to write new columns instead")


def _sample_settings(op: Dict[str, Any]) -> Tuple[Optional[int], Optional[float], bool]:
    """(n, fraction, random) for a `sample` op: exactly one of n / fraction, fraction in 0..1."""
    n, fraction = op.get("n"), op.get("fraction")
    if (n is None) == (fraction is None):
        raise ValueError("sample op: set exactly one of 'n' (a row count) or 'fraction' (0 to 1)")
    if n is not None and int(n) < 0:
        raise ValueError(f"sample op: n must be 0 or more, got {n!r}")
    if fraction is not None and not 0 <= float(fraction) <= 1:
        raise ValueError(f"sample op: fraction must be between 0 and 1, got {fraction!r}")
    return (None if n is None else int(n)), (None if fraction is None else float(fraction)), bool(op.get("random", True))


# Random-number function per dialect, for ORDER BY in the `sample` op. mssql's NEWID() is the usual shuffle there.
_RANDOM_ORDER_FN = {"bigquery": "RAND()", "databricks": "RAND()", "mysql": "RAND()", "mssql": "NEWID()"}


def _sample_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    """`sample`: N rows or a fraction of rows, random (ORDER BY the dialect's random function) or the first rows.
    A fraction is an exact count (a window count, or a scalar subquery where LIMIT allows one). SQL has no portable seeded random, so `seed` is
    ignored here."""
    n, fraction, rand = _sample_settings(op)
    order = f" ORDER BY {_RANDOM_ORDER_FN.get(dialect, 'RANDOM()')}" if rand else ""
    if n is not None:
        count = str(n)
    else:
        if dialect in _EXCLUDE_COLUMNS_KEYWORD:
            # LIMIT must be a constant on these, so number the rows (in random order if asked) and keep the first
            # fraction of them; the helper columns are dropped with the dialect's column-exclusion wildcard.
            # The random key is computed in an inner query: DuckDB rejects a volatile ORDER BY inside a window.
            rn, cnt, key = (_quote(c, dialect) for c in ("_sample_rn", "_sample_cnt", "_sample_key"))
            rand_fn = _RANDOM_ORDER_FN.get(dialect, "RANDOM()") if rand else "0"
            return (
                f"SELECT * {_EXCLUDE_COLUMNS_KEYWORD[dialect]} ({rn}, {cnt}, {key}) FROM "
                f"(SELECT *, ROW_NUMBER() OVER ({'ORDER BY ' + key if rand else ''}) AS {rn}, COUNT(*) OVER () AS {cnt} "
                f"FROM (SELECT *, {rand_fn} AS {key} FROM {prev}) AS _s) AS _t "
                f"WHERE {rn} <= CAST({cnt} * {fraction!r} AS INTEGER)"
            )
        if dialect in ("mysql", "redshift"):
            raise ValueError(f"sample op: {dialect} can't LIMIT by a computed row count; use 'n' instead of 'fraction'")
        count = f"(SELECT CAST(COUNT(*) * {fraction!r} AS INTEGER) FROM {prev})"
    if dialect == "mssql":
        return f"SELECT TOP ({count}) * FROM {prev}{order}"
    return f"SELECT * FROM {prev}{order} LIMIT {count}"


# ---- ADF Mapping Data Flow ops -------------------------------------------------------------------------------------
# surrogate_key, window, alter_row, assert, flatten, parse, stringify. The SQL form of the pandas_pipeline /
# polars_pipeline ops of the same names and fields. Semantics follow the data flow reference (Microsoft's
# documented examples): an alter_row row that matches no policy is inserted; a window aggregate covers the whole
# partition unless `rows_between` narrows it; flatten keeps a row with a null item for a null or empty array; parse
# turns text that is not JSON into null.

_ROW_ACTIONS = ("insert", "update", "delete", "upsert")
_WINDOW_FUNCS = ("row_number", "rank", "dense_rank", "lag", "lead", "first", "last", "sum", "mean", "min", "max", "count")
_WINDOW_NEEDS_ORDER = ("row_number", "rank", "dense_rank", "lag", "lead", "first", "last")


def _df_list(v) -> List[Any]:
    if v is None:
        return []
    return list(v) if isinstance(v, (list, tuple)) else [v]


def _df_order(op: Dict[str, Any], where: str) -> Tuple[List[str], List[bool], bool]:
    """(order_by columns, ascending per column, nulls_first) for ops that take an ordering."""
    order_by = _df_list(op.get("order_by"))
    asc = op.get("ascending", True)
    asc = [bool(a) for a in asc] if isinstance(asc, list) else [bool(asc)] * len(order_by)
    if len(asc) != len(order_by):
        raise ValueError(f"{where}: 'ascending' has {len(asc)} values for {len(order_by)} order_by columns")
    return order_by, asc, bool(op.get("nulls_first", False))


def _window_frame(rows_between) -> Optional[Tuple[str, Optional[int]]]:
    """None = the whole partition; ('rows', None) = running (unbounded preceding to the current row);
    ('rows', k) = the k rows before the current one plus the current row."""
    if rows_between is None:
        return None
    if not isinstance(rows_between, (list, tuple)) or len(rows_between) != 2:
        raise ValueError("window op: rows_between must be [start, end], e.g. [null, 0] (running) or [-2, 0] (the last 3 rows)")
    start, end = rows_between
    if start is None and end is None:
        return None
    if end is None or int(end) != 0:
        raise ValueError("window op: rows_between must end at 0 (the current row), or be [null, null] (the whole partition)")
    if start is None:
        return ("rows", None)
    if int(start) > 0:
        raise ValueError("window op: rows_between start must be 0 or negative (rows before the current one)")
    return ("rows", -int(start))


def _window_spec(op: Dict[str, Any]):
    """Validate a `window` op: (group_by, order_by, ascending, nulls_first, [(out, function, column, offset, default, frame)])."""
    group_by = _df_list(op.get("group_by"))
    order_by, asc, nulls_first = _df_order(op, "window op")
    columns = op.get("columns") or {}
    if not isinstance(columns, dict) or not columns:
        raise ValueError("window op: 'columns' must map each output column to {function, column, ...}")
    specs = []
    for out, spec in columns.items():
        if isinstance(spec, str):
            spec = {"function": spec}
        fn = str(spec.get("function") or "").lower()
        fn = {"avg": "mean", "rownumber": "row_number", "denserank": "dense_rank"}.get(fn, fn)
        if fn not in _WINDOW_FUNCS:
            raise ValueError(f"window op: columns.{out}.function must be one of {list(_WINDOW_FUNCS)}, got {spec.get('function')!r}")
        col = spec.get("column")
        if not col and fn not in ("row_number", "rank", "dense_rank", "count"):
            raise ValueError(f"window op: columns.{out} ({fn}) needs 'column'")
        if fn in _WINDOW_NEEDS_ORDER and not order_by:
            raise ValueError(f"window op: {fn} needs 'order_by'")
        frame = _window_frame(spec.get("rows_between", op.get("rows_between")))
        specs.append((out, fn, col, int(spec.get("offset", 1)), spec.get("default"), frame))
    return group_by, order_by, asc, nulls_first, specs


def _alter_row_spec(op: Dict[str, Any]) -> Tuple[List[Tuple[str, str]], str, str]:
    """([(action, condition)], output column, default action) for an `alter_row` op."""
    policies = op.get("policies")
    if isinstance(policies, dict):
        policies = [{"action": a, "condition": c} for a, c in policies.items()]
    if not policies:
        raise ValueError("alter_row op: 'policies' must list {action: insert|update|delete|upsert, condition: <predicate>}")
    out = []
    for p in policies:
        action = str(p.get("action") or "").lower()
        if action not in _ROW_ACTIONS:
            raise ValueError(f"alter_row op: action must be one of {list(_ROW_ACTIONS)}, got {p.get('action')!r}")
        cond = p.get("condition")
        out.append((action, "TRUE" if cond in (None, "", True) else str(cond)))
    default = str(op.get("default_action") or "insert").lower()
    if default not in _ROW_ACTIONS:
        raise ValueError(f"alter_row op: default_action must be one of {list(_ROW_ACTIONS)}, got {op.get('default_action')!r}")
    return out, str(op.get("column") or "_row_action"), default


def _alter_row_case_sql(policies: List[Tuple[str, str]], default: str) -> str:
    whens = " ".join(f"WHEN ({cond}) THEN '{action}'" for action, cond in policies)
    return f"CASE {whens} ELSE '{default}' END"


def _assert_spec(op: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], str, str, str]:
    """(checks, on_failure, error column, per-check column prefix) for an `assert` op."""
    checks = op.get("checks")
    if not checks:
        raise ValueError("assert op: 'checks' must list {id, expect: true|unique|exists, ...}")
    out, seen = [], set()
    for c in checks:
        cid = str(c.get("id") or "")
        if not cid or cid in seen:
            raise ValueError(f"assert op: every check needs a unique 'id', got {c.get('id')!r}")
        seen.add(cid)
        expect = str(c.get("expect") or "true").lower()
        if expect not in ("true", "unique", "exists"):
            raise ValueError(f"assert op: check {cid!r} expect must be true, unique or exists, got {c.get('expect')!r}")
        if expect == "true" and not c.get("condition"):
            raise ValueError(f"assert op: check {cid!r} (expect: true) needs 'condition'")
        if expect == "unique" and not _df_list(c.get("columns")):
            raise ValueError(f"assert op: check {cid!r} (expect: unique) needs 'columns'")
        if expect == "exists" and not (isinstance(c.get("right"), dict) and (c.get("on_columns") or (c.get("left_on") and c.get("right_on")))):
            raise ValueError(f"assert op: check {cid!r} (expect: exists) needs right: {{ref: <step>}} and on_columns (or left_on + right_on)")
        out.append(dict(c, id=cid, expect=expect))
    on_failure = str(op.get("on_failure") or "fail").lower()
    if on_failure not in ("fail", "record"):
        raise ValueError(f"assert op: on_failure must be fail or record, got {op.get('on_failure')!r}")
    return out, on_failure, str(op.get("error_column") or "_is_error"), str(op.get("check_column_prefix") or "_assert_")


def _assert_true_fail_sql(c: Dict[str, Any]) -> str:
    """A SQL expression that is TRUE when an `expect: true` check fails on a row. NOT (cond) is NULL for a NULL
    condition, so the ELSE branch is where ignore_nulls decides."""
    null_fails = "FALSE" if c.get("ignore_nulls") else "TRUE"
    inner = f"CASE WHEN ({c['condition']}) THEN FALSE WHEN NOT ({c['condition']}) THEN TRUE ELSE {null_fails} END"
    return f"CASE WHEN ({c['filter']}) THEN {inner} ELSE FALSE END" if c.get("filter") else inner


def _assert_message(c: Dict[str, Any], failed: int, first_row: int) -> str:
    desc = f": {c['description']}" if c.get("description") else ""
    return f"assert op: check {c['id']!r} failed on {failed} row(s), first at row {first_row}{desc}"


def _json_path(obj, path: str):
    """Read a dotted path from parsed JSON; keys match case-insensitively when there is no exact match."""
    for part in str(path).split("."):
        if isinstance(obj, dict):
            obj = obj[part] if part in obj else next((v for k, v in obj.items() if str(k).lower() == part.lower()), None)
        else:
            return None
    return obj


def _json_loads_or_none(v):
    if v is None or (isinstance(v, float) and v != v):
        return None
    if isinstance(v, (dict, list)):
        return v
    try:
        return _json.loads(v)
    except (TypeError, ValueError):
        return None


def _parse_spec(op: Dict[str, Any]) -> Tuple[str, Optional[str], Dict[str, str]]:
    """(column, output column or None, {field column: path}) for a `parse` op."""
    col = op.get("column")
    if not col:
        raise ValueError("parse op: 'column' (the JSON text column) is required")
    fields = op.get("fields") or {}
    if not isinstance(fields, dict):
        raise ValueError("parse op: 'fields' must map output columns to JSON paths, e.g. {city: address.city}")
    out = op.get("output_column") or (None if fields else col)
    return col, out, {str(k): str(v) for k, v in fields.items()}


def _stringify_spec(op: Dict[str, Any]) -> Tuple[Optional[List[str]], Optional[str], str]:
    """(columns for a JSON object, or None; single column, or None; output column) for a `stringify` op."""
    cols, col = _df_list(op.get("columns")), op.get("column")
    if bool(cols) == bool(col):
        raise ValueError("stringify op: set exactly one of 'columns' (a JSON object of those columns) or 'column' (one value)")
    out = op.get("output_column") or col
    if not out:
        raise ValueError("stringify op: 'output_column' is required with 'columns'")
    return (cols or None), col, str(out)


def _flatten_spec(op: Dict[str, Any]) -> Tuple[str, str, bool, Dict[str, str]]:
    col = op.get("column")
    if not col:
        raise ValueError("flatten op: 'column' (the array column to unroll) is required")
    fields = op.get("fields") or {}
    if not isinstance(fields, dict):
        raise ValueError("flatten op: 'fields' must map output columns to paths inside each item, e.g. {sku: product.sku}")
    return col, str(op.get("output_column") or col), bool(op.get("keep_empty", True)), {str(k): str(v) for k, v in fields.items()}


def _surrogate_key_spec(op: Dict[str, Any]) -> Tuple[str, int, int]:
    col = op.get("column")
    if not col:
        raise ValueError("surrogate_key op: 'column' is required")
    step = int(op.get("step", 1))
    if step == 0:
        raise ValueError("surrogate_key op: step must not be 0")
    return str(col), int(op.get("start", 1)), step


class _AssertGatedSQL(str):
    """A CTE body (a plain pass-through SELECT) that also carries an `assert` op's checks. `_execute_sink` runs the
    checks before writing and fails the run when one does not hold (on_failure: fail)."""
    gate: Tuple[str, List[Dict[str, Any]], str]
    checked: bool = False


def _wh_bool_literals(dialect: str) -> Tuple[str, str]:
    return ("1", "0") if dialect == "mssql" else ("TRUE", "FALSE")


def _wh_order_sql(order_by: List[str], asc: List[bool], nulls_first: bool, dialect: str) -> str:
    parts = []
    for c, a in zip(order_by, asc):
        qc = _quote(c, dialect)
        if dialect in _NATIVE_NULLS_ORDER_DIALECTS:
            parts.append(f"{qc} {'ASC' if a else 'DESC'} NULLS {'FIRST' if nulls_first else 'LAST'}")
        else:
            parts.append(f"(CASE WHEN {qc} IS NULL THEN {0 if nulls_first else 1} ELSE {1 if nulls_first else 0} END) ASC")
            parts.append(f"{qc} {'ASC' if a else 'DESC'}")
    return ", ".join(parts)


def _wh_surrogate_key_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    col, start, step = _surrogate_key_spec(op)
    order_by, asc, nulls_first = _df_order(op, "surrogate_key op")
    if order_by:
        over = "ORDER BY " + _wh_order_sql(order_by, asc, nulls_first, dialect)
    elif dialect == "mssql":
        over = "ORDER BY (SELECT NULL)"
    elif dialect == "redshift":
        raise ValueError("surrogate_key op: Redshift's ROW_NUMBER() needs an ORDER BY; set 'order_by'")
    else:
        over = ""
    return f"SELECT *, ({start} + (ROW_NUMBER() OVER ({over}) - 1) * {step}) AS {_quote_alias(col, dialect)} FROM {prev}"


_WH_RANKING = {"row_number": "ROW_NUMBER()", "rank": "RANK()", "dense_rank": "DENSE_RANK()"}


def _wh_window_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    group_by, order_by, asc, nulls_first, specs = _window_spec(op)
    partition = ("PARTITION BY " + ", ".join(_quote(c, dialect) for c in group_by)) if group_by else ""
    order = ("ORDER BY " + _wh_order_sql(order_by, asc, nulls_first, dialect)) if order_by else ""
    cols = []
    for name, fn, col, offset, default, frame in specs:
        qc = _quote(col, dialect) if col else None
        frame_sql = ""
        if fn in _WH_RANKING:
            expr = _WH_RANKING[fn]
        elif fn in ("lag", "lead"):
            dflt = f", {_literal(default, dialect)}" if default is not None else ""
            expr = f"{fn.upper()}({qc}, {offset}{dflt})"
        else:
            avg_arg = f"CAST({qc} AS FLOAT)" if dialect == "mssql" else qc   # SQL Server's AVG of an int column is an int
            expr = {"sum": f"SUM({qc})", "mean": f"AVG({avg_arg})", "min": f"MIN({qc})", "max": f"MAX({qc})",
                    "count": f"COUNT({qc})" if qc else "COUNT(*)", "first": f"FIRST_VALUE({qc})",
                    "last": f"LAST_VALUE({qc})"}[fn]
            if frame is not None and not order_by:
                raise ValueError("window op: rows_between needs 'order_by' in SQL")
            if order_by:
                frame_sql = ("ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING" if frame is None
                             else "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" if frame[1] is None
                             else f"ROWS BETWEEN {frame[1]} PRECEDING AND CURRENT ROW")
        over = " ".join(x for x in (partition, order, frame_sql) if x)
        cols.append(f"{expr} OVER ({over}) AS {_quote_alias(name, dialect)}")
    return f"SELECT *, {', '.join(cols)} FROM {prev}"


def _wh_alter_row_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    policies, col, default = _alter_row_spec(op)
    return f"SELECT *, {_alter_row_case_sql(policies, default)} AS {_quote_alias(col, dialect)} FROM {prev}"


def _wh_assert_flags_sql(prev: str, checks: List[Dict[str, Any]], prefix: str, dialect: str,
                         step_refs: Dict[str, str]) -> str:
    """SELECT _l.*, plus one flag column per check that is true where the check fails."""
    t, f = _wh_bool_literals(dialect)
    flags = []
    for c in checks:
        keep = f"({c['filter']})" if c.get("filter") else "1=1"
        if c["expect"] == "true":
            cond = c["condition"]
            null_fails = f if c.get("ignore_nulls") else t
            expr = f"CASE WHEN ({cond}) THEN {f} WHEN NOT ({cond}) THEN {t} ELSE {null_fails} END"
            if c.get("filter"):
                expr = f"CASE WHEN {keep} THEN {expr} ELSE {f} END"
        elif c["expect"] == "unique":
            qcols = [f"_l.{_quote(x, dialect)}" for x in _df_list(c["columns"])]
            elig = keep + (f" AND NOT ({' OR '.join(q + ' IS NULL' for q in qcols)})" if c.get("ignore_nulls") else "")
            cols_sql = ", ".join(qcols)
            expr = (f"CASE WHEN {elig} THEN CASE WHEN ROW_NUMBER() OVER (PARTITION BY (CASE WHEN {elig} THEN 1 ELSE 0 END), "
                    f"{cols_sql} ORDER BY {cols_sql}) > 1 THEN {t} ELSE {f} END ELSE {f} END")
        else:
            right = _resolve_right_ref(c["right"], step_refs, dialect)
            expr = f"CASE WHEN {keep} AND NOT EXISTS (SELECT 1 FROM {right} AS _r WHERE {_build_on_clause(c, dialect)}) THEN {t} ELSE {f} END"
        flags.append(f"{expr} AS {_quote_alias(prefix + c['id'], dialect)}")
    return f"SELECT _l.*, {', '.join(flags)} FROM {prev} AS _l"


def _wh_assert_sql(prev: str, op: Dict[str, Any], dialect: str, step_refs: Dict[str, str]) -> str:
    checks, on_failure, error_col, prefix = _assert_spec(op)
    flags_sql = _wh_assert_flags_sql(prev, checks, prefix, dialect, step_refs)
    if on_failure == "fail":
        body = _AssertGatedSQL(f"SELECT * FROM {prev}")
        body.gate = (flags_sql, checks, prefix)
        return body
    t, f = _wh_bool_literals(dialect)
    any_failed = " OR ".join(f"{_quote_alias(prefix + c['id'], dialect)} = {t}" for c in checks)
    return f"SELECT *, CASE WHEN {any_failed} THEN {t} ELSE {f} END AS {_quote_alias(error_col, dialect)} FROM ({flags_sql}) AS _a"


def _run_assert_gates(conn, all_ctes: List[Tuple[str, str]], dialect: str) -> None:
    """Run the checks of every `assert` op with on_failure: fail before a sink writes; raise on the first that fails."""
    gated = [body for _, body in all_ctes if isinstance(body, _AssertGatedSQL) and not body.checked]
    if not gated:
        return
    with_clause = "WITH " + ",\n  ".join(f"{_quote(name, dialect)} AS (\n    {body}\n  )" for name, body in all_ctes)
    t, _ = _wh_bool_literals(dialect)
    for body in gated:
        flags_sql, checks, prefix = body.gate
        sums = ", ".join(f"SUM(CASE WHEN {_quote_alias(prefix + c['id'], dialect)} = {t} THEN 1 ELSE 0 END)" for c in checks)
        row = conn.exec_driver_sql(f"{with_clause}\nSELECT {sums} FROM ({flags_sql}) AS _g").fetchone()
        for c, n in zip(checks, row or []):
            if n:
                desc = f": {c['description']}" if c.get("description") else ""
                raise ValueError(f"assert op: check {c['id']!r} failed on {int(n)} row(s){desc}")
        body.checked = True


def _wh_exclude(dialect: str, cols: List[str], alias: str = "_l") -> str:
    """`_l.* EXCLUDE (...)` (or EXCEPT), to replace columns in place; only where the dialect has the wildcard."""
    kw = _EXCLUDE_COLUMNS_KEYWORD.get(dialect)
    if not kw:
        raise ValueError(f"{dialect} can't drop a column from `*`; write the result to a new column (output_column)")
    return f"{alias}.* {kw} ({', '.join(_quote(c, dialect) for c in cols)})"


def _wh_flatten_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    col, out_col, keep_empty, fields = _flatten_spec(op)
    qc = f"_l.{_quote(col, dialect)}"
    if dialect == "duckdb":
        item = "_u.item"
        join = f"{'LEFT JOIN' if keep_empty else 'JOIN'} LATERAL (SELECT UNNEST({qc}) AS item) AS _u ON TRUE"
        field = lambda p: "".join(f"[{_literal(x, dialect)}]" for x in p.split("."))
        fields_sql = {n: f"{item}{field(p)}" for n, p in fields.items()}
    elif dialect in ("postgres", "postgresql"):
        if fields:
            raise ValueError("flatten op: 'fields' isn't supported on postgres; unroll, then read the item's fields with with_columns")
        item = "_u.item"
        join = f"{'LEFT JOIN' if keep_empty else 'JOIN'} LATERAL unnest({qc}) AS _u(item) ON TRUE"
        fields_sql = {}
    elif dialect == "snowflake":
        item = "_u.value"
        join = f", LATERAL FLATTEN(input => {qc}, outer => {'TRUE' if keep_empty else 'FALSE'}) AS _u"
        fields_sql = {n: f"GET_PATH(_u.value, {_literal(p, dialect)})" for n, p in fields.items()}
    elif dialect == "bigquery":
        item = "_u"
        join = f"{'LEFT JOIN' if keep_empty else 'CROSS JOIN'} UNNEST({qc}) AS _u"
        fields_sql = {n: "_u." + ".".join(_quote(x, dialect) for x in p.split(".")) for n, p in fields.items()}
    elif dialect == "databricks":
        item = "_u.item"
        join = f"LATERAL VIEW {'OUTER ' if keep_empty else ''}explode({qc}) _u AS item"
        fields_sql = {n: "_u.item." + ".".join(_quote(x, dialect) for x in p.split(".")) for n, p in fields.items()}
    else:
        raise ValueError(f"flatten op: {dialect} keeps arrays as JSON text; unroll with op: sql (OPENJSON / JSON_TABLE) instead")
    head = _wh_exclude(dialect, [col]) if out_col == col else "_l.*"
    extra = [f"{item} AS {_quote_alias(out_col, dialect)}"] + [f"{e} AS {_quote_alias(n, dialect)}" for n, e in fields_sql.items()]
    return f"SELECT {head}, {', '.join(extra)} FROM {prev} AS _l {join}"


def _wh_json_text(dialect: str, qc: str, path: str) -> str:
    """The text at a dotted path inside a JSON text column; NULL for text that is not JSON where the dialect can tell."""
    dollar = _literal("$." + path, dialect)
    if dialect == "duckdb":
        return f"CASE WHEN json_valid({qc}) THEN json_extract_string({qc}, {dollar}) END"
    if dialect in ("postgres", "postgresql"):
        return f"(({qc})::jsonb #>> {_literal('{' + ','.join(path.split('.')) + '}', dialect)})"
    if dialect == "snowflake":
        return f"GET_PATH(TRY_PARSE_JSON({qc}), {_literal(path, dialect)})::VARCHAR"
    if dialect == "bigquery":
        return f"JSON_VALUE(SAFE.PARSE_JSON({qc}), {dollar})"
    if dialect == "databricks":
        return f"get_json_object({qc}, {dollar})"
    if dialect == "mssql":
        return f"CASE WHEN ISJSON({qc}) = 1 THEN JSON_VALUE({qc}, {dollar}) END"
    if dialect == "mysql":
        return f"CASE WHEN JSON_VALID({qc}) THEN JSON_UNQUOTE(JSON_EXTRACT({qc}, {dollar})) END"
    if dialect == "redshift":
        keys = ", ".join(_literal(p, dialect) for p in path.split("."))
        return f"JSON_EXTRACT_PATH_TEXT({qc}, {keys}, TRUE)"
    raise ValueError(f"parse op: no JSON functions known for {dialect}")


_WH_JSON_PARSE = {
    "duckdb": "TRY_CAST({c} AS JSON)", "postgres": "({c})::jsonb", "postgresql": "({c})::jsonb",
    "snowflake": "TRY_PARSE_JSON({c})", "bigquery": "SAFE.PARSE_JSON({c})",
    "mysql": "CASE WHEN JSON_VALID({c}) THEN CAST({c} AS JSON) END",
}


def _wh_parse_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    col, out_col, fields = _parse_spec(op)
    qc = f"_l.{_quote(col, dialect)}"
    extra = []
    if out_col:
        if dialect not in _WH_JSON_PARSE:
            raise ValueError(f"parse op: {dialect} has no JSON value type to parse into; list the values you need under 'fields'")
        extra.append(f"{_WH_JSON_PARSE[dialect].format(c=qc)} AS {_quote_alias(out_col, dialect)}")
    extra += [f"{_wh_json_text(dialect, qc, p)} AS {_quote_alias(n, dialect)}" for n, p in fields.items()]
    head = _wh_exclude(dialect, [col]) if out_col == col else "_l.*"
    return f"SELECT {head}, {', '.join(extra)} FROM {prev} AS _l"


def _wh_stringify_sql(prev: str, op: Dict[str, Any], dialect: str) -> str:
    cols, col, out_col = _stringify_spec(op)
    if cols:
        q = [f"_l.{_quote(c, dialect)}" for c in cols]
        pairs = ", ".join(f"{_literal(c, dialect)}, {qc}" for c, qc in zip(cols, q))
        if dialect == "duckdb":
            expr = f"CAST(json_object({pairs}) AS VARCHAR)"
        elif dialect in ("postgres", "postgresql"):
            expr = f"CAST(json_build_object({pairs}) AS TEXT)"
        elif dialect == "snowflake":
            expr = f"TO_JSON(OBJECT_CONSTRUCT_KEEP_NULL({pairs}))"
        elif dialect == "bigquery":
            expr = "TO_JSON_STRING(STRUCT(" + ", ".join(f"{qc} AS {_quote(c, dialect)}" for c, qc in zip(cols, q)) + "))"
        elif dialect == "databricks":
            expr = f"to_json(named_struct({pairs}))"
        elif dialect == "mysql":
            expr = f"CAST(JSON_OBJECT({pairs}) AS CHAR)"
        elif dialect == "mssql":
            expr = "(SELECT " + ", ".join(f"{qc} AS {_quote_alias(c, dialect)}" for c, qc in zip(cols, q)) + \
                   " FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)"
        else:
            raise ValueError(f"stringify op: no JSON object builder known for {dialect}")
    else:
        qc = f"_l.{_quote(col, dialect)}"
        single = {"duckdb": "CAST(to_json({c}) AS VARCHAR)", "postgres": "CAST(to_json({c}) AS TEXT)",
                  "postgresql": "CAST(to_json({c}) AS TEXT)", "snowflake": "TO_JSON({c})", "bigquery": "TO_JSON_STRING({c})",
                  "databricks": "to_json({c})"}
        if dialect not in single:
            raise ValueError(f"stringify op: {dialect} can't write one value as JSON; use 'columns' to build an object")
        expr = f"CASE WHEN {qc} IS NULL THEN NULL ELSE {single[dialect].format(c=qc)} END"
    head = _wh_exclude(dialect, [out_col]) if out_col == col else "_l.*"
    return f"SELECT {head}, {expr} AS {_quote_alias(out_col, dialect)} FROM {prev} AS _l"


def _merge_row_actions_sql(out_quoted: str, select_sql: str, columns: List[str], merge_keys: List[str],
                           action_col: str, dialect: str, table: str) -> str:
    """mode=merge with row_action_column (an alter_row op's tag): delete / update / upsert / insert per row. A row
    whose action cannot apply (update or delete of a missing key, insert of a key already there) is skipped."""
    if action_col not in columns:
        raise ValueError(f"sink {table!r}: row_action_column {action_col!r} is not an output column; add an alter_row op")
    q = lambda c: _quote(c, dialect)  # noqa: E731
    data_cols = [c for c in columns if c != action_col]
    non_key = [c for c in data_cols if c not in merge_keys]
    act = f"s.{q(action_col)}"
    col_list = ", ".join(q(c) for c in data_cols)
    src_cols = ", ".join(f"s.{q(c)}" for c in data_cols)
    create_sql = (f"CREATE TABLE IF NOT EXISTS {out_quoted} AS\nSELECT {', '.join(f'_schema.{q(c)}' for c in data_cols)} "
                  f"FROM (\n{select_sql}\n) AS _schema WHERE 1=0")
    if dialect in _MERGE_INTO_DIALECTS and dialect != "redshift":
        on = " AND ".join(f"t.{q(k)} = s.{q(k)}" for k in merge_keys)
        clauses = [f"WHEN MATCHED AND {act} = 'delete' THEN DELETE"]
        if non_key:
            clauses.append(f"WHEN MATCHED AND {act} IN ('update', 'upsert') THEN UPDATE SET "
                           + ", ".join(f"{q(c)} = s.{q(c)}" for c in non_key))
        clauses.append(f"WHEN NOT MATCHED AND {act} IN ('insert', 'upsert') THEN INSERT ({col_list}) VALUES ({src_cols})")
        return f"{create_sql};\nMERGE INTO {out_quoted} AS t USING (\n{select_sql}\n) AS s ON {on} " + " ".join(clauses)
    if dialect not in ("postgres", "postgresql", "sqlite", "mysql", "redshift"):
        raise ValueError(f"sink {table!r} mode=merge with row_action_column has no known syntax for dialect {dialect!r}.")
    src = f"(\n{select_sql}\n) AS s"
    match = " AND ".join(f"{out_quoted}.{q(k)} = s.{q(k)}" for k in merge_keys)
    statements = [create_sql, f"DELETE FROM {out_quoted} WHERE EXISTS (SELECT 1 FROM {src} WHERE {act} = 'delete' AND {match})"]
    if non_key:
        if dialect == "mysql":
            sets = ", ".join(f"{out_quoted}.{q(c)} = s.{q(c)}" for c in non_key)
            statements.append(f"UPDATE {out_quoted} JOIN {src} ON {match} SET {sets} WHERE {act} IN ('update', 'upsert')")
        else:
            sets = ", ".join(f"{q(c)} = s.{q(c)}" for c in non_key)
            statements.append(f"UPDATE {out_quoted} SET {sets} FROM {src} WHERE {match} AND {act} IN ('update', 'upsert')")
    absent = " AND ".join(f"_t.{q(k)} = s.{q(k)}" for k in merge_keys)
    statements.append(f"INSERT INTO {out_quoted} ({col_list}) SELECT {src_cols} FROM {src} "
                      f"WHERE {act} IN ('insert', 'upsert') AND NOT EXISTS (SELECT 1 FROM {out_quoted} AS _t WHERE {absent})")
    return ";\n".join(statements)


_CASE_SENSITIVE_COLUMNS = ("snowflake", "postgres", "postgresql")       # a quoted name must match exactly


def _with_columns_sql(prev: str, expressions: Dict[str, str], dialect: str, columns: Optional[List[str]]) -> str:
    """New columns go last. A name that `columns` (the ones already there) has takes that column's place: next to `*` it
    would be there twice, and the reader would get the old one or an error."""
    def key(c):
        return str(c) if dialect in _CASE_SENSITIVE_COLUMNS else str(c).lower()

    made = {key(c): f"({expr}) AS {_quote(c, dialect)}" for c, expr in expressions.items()}
    kept = [key(c) for c in columns or []]
    if not any(c in kept for c in made):
        return f"SELECT *, {', '.join(made.values())} FROM {prev}"
    parts = [made[k] if k in made else _quote_alias(c, dialect) for k, c in zip(kept, columns)]
    return f"SELECT {', '.join(parts + [v for k, v in made.items() if k not in kept])} FROM {prev}"


def _build_op_sql(prev_ref: str, op: Dict[str, Any], dialect: str,
                  step_refs: Dict[str, str], columns: Optional[List[str]] = None) -> str:
    """Build the SELECT body for ONE op, given the name of the previous CTE. `columns`: that CTE's, for with_columns."""
    kind = op["op"].lower()
    prev = _quote(prev_ref, dialect)

    if kind == "sql":
        # Escape hatch. The user provides a raw SQL fragment using <<self>>
        # (this step's previous CTE) and/or <<step_id>> (other step refs).
        # Chevron syntax is used (not `{{ }}`) because Dagster pre-renders YAML
        # through Jinja and would consume `{{ ... }}` before this code runs.
        # The SQL must be a single SELECT — it becomes the body of a CTE.
        sql = op.get("sql")
        if not sql or not isinstance(sql, str):
            raise ValueError("op='sql' requires a non-empty 'sql' string")
        return _resolve_sql_template(sql, prev_ref, step_refs, dialect).strip()

    if kind == "filter":
        predicate = op["predicate"]
        return f"SELECT * FROM {prev} WHERE {predicate}"
    if kind == "select":
        cols = ", ".join(_quote(c, dialect) for c in op["columns"])
        return f"SELECT {cols} FROM {prev}"
    if kind == "drop":
        if dialect in _EXCLUDE_COLUMNS_KEYWORD:
            cols = ", ".join(_quote(c, dialect) for c in op["columns"])
            kw = _EXCLUDE_COLUMNS_KEYWORD[dialect]
            return f"SELECT * {kw} ({cols}) FROM {prev}"
        raise ValueError(f"warehouse_pipeline op='drop' needs SELECT * EXCEPT()/EXCLUDE(); not supported on {dialect}. Use 'select' to enumerate the kept cols.")
    if kind == "rename":
        raise ValueError("warehouse_pipeline op='rename' requires explicit projection — use 'select' with aliases instead, e.g. `columns: ['order_id AS id', 'total']`.")
    if kind == "with_columns":
        return _with_columns_sql(prev, op["expressions"], dialect, columns)
    if kind == "group_by":
        group_by = op["group_by"]
        aggregations = op["aggregations"]
        select_parts = [_quote(c, dialect) for c in group_by]
        for out_col, spec in aggregations.items():
            if isinstance(spec, dict) and "col" in spec and "agg" in spec:
                src_col, func = spec["col"], spec["agg"]
            else:
                src_col, func = out_col, spec
            select_parts.append(f"{_agg_expr(func, src_col, dialect)} AS {_quote(out_col, dialect)}")
        group_list = ", ".join(_quote(c, dialect) for c in group_by)
        return f"SELECT {', '.join(select_parts)} FROM {prev} GROUP BY {group_list}"
    if kind == "sort":
        by = op["by"] if isinstance(op["by"], list) else [op["by"]]
        descending = op.get("descending", False)
        descending = descending if isinstance(descending, list) else [descending] * len(by)
        # ADF's own Sort transform defaults to nulls FIRST -- nulls_last=False matches that.
        nulls_last = op.get("nulls_last", False)
        nulls_last = nulls_last if isinstance(nulls_last, list) else [nulls_last] * len(by)
        if dialect in _NATIVE_NULLS_ORDER_DIALECTS:
            order_clause = ", ".join(
                f"{_quote(c, dialect)} {'DESC' if d else 'ASC'} {'NULLS LAST' if nl else 'NULLS FIRST'}"
                for c, d, nl in zip(by, descending, nulls_last)
            )
        else:
            # mssql / mysql have no NULLS FIRST/LAST syntax -- portable workaround: a
            # leading CASE-based tiebreaker groups NULLs to the requested end before the
            # real per-column direction is applied as a secondary sort key.
            parts = []
            for c, d, nl in zip(by, descending, nulls_last):
                qc = _quote(c, dialect)
                null_rank = "1" if nl else "0"
                not_null_rank = "0" if nl else "1"
                parts.append(f"(CASE WHEN {qc} IS NULL THEN {null_rank} ELSE {not_null_rank} END) ASC")
                parts.append(f"{qc} {'DESC' if d else 'ASC'}")
            order_clause = ", ".join(parts)
        return f"SELECT * FROM {prev} ORDER BY {order_clause}"
    if kind == "limit":
        return f"SELECT * FROM {prev} LIMIT {int(op['n'])}"
    if kind == "sample":
        return _sample_sql(prev, op, dialect)
    if kind == "text_case":
        return _text_case_sql(prev, op, dialect)
    if kind == "top_n":
        sort_by = op["sort_by"]
        ascending = op.get("ascending", False)
        n = int(op["n"])
        return f"SELECT * FROM {prev} ORDER BY {_quote(sort_by, dialect)} {'ASC' if ascending else 'DESC'} LIMIT {n}"
    if kind == "top_n_per_group":
        group_by = op["group_by"]
        sort_by = op["sort_by"]
        ascending = op.get("ascending", False)
        n = int(op["n"])
        partition_clause = ", ".join(_quote(c, dialect) for c in group_by)
        return (
            f"SELECT * {_EXCLUDE_COLUMNS_KEYWORD[dialect]} (\"_rn\") FROM "
            f"(SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition_clause} ORDER BY "
            f"{_quote(sort_by, dialect)} {'ASC' if ascending else 'DESC'}) AS \"_rn\" "
            f"FROM {prev}) WHERE \"_rn\" <= {n}"
        ) if dialect in _EXCLUDE_COLUMNS_KEYWORD else (
            f"SELECT * FROM "
            f"(SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition_clause} ORDER BY "
            f"{_quote(sort_by, dialect)} {'ASC' if ascending else 'DESC'}) AS \"_rn\" "
            f"FROM {prev}) AS _t WHERE \"_rn\" <= {n}"
        )
    if kind == "dedup":
        subset = op.get("subset")
        if subset:
            partition_clause = ", ".join(_quote(c, dialect) for c in subset)
            order_by = op.get("order_by") or subset
            descending = op.get("descending", False)
            order_clause = ", ".join(
                f"{_quote(c, dialect)} {'DESC' if descending else 'ASC'}" for c in order_by
            )
            if dialect in ("postgres", "postgresql"):
                # DISTINCT ON keeps the first row per subset in ORDER BY order -- no helper column at all.
                return f"SELECT DISTINCT ON ({partition_clause}) * FROM {prev} ORDER BY {partition_clause}, {order_clause}"
            ranked = (
                f"(SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition_clause} "
                f"ORDER BY {order_clause}) AS \"_dedup_rn\" FROM {prev}) AS _t "
                f"WHERE \"_dedup_rn\" = 1"
            )
            # Drop the row-number helper where the dialect can exclude a column from `*`. Redshift, MySQL and SQL
            # Server can't without knowing every column, so `_dedup_rn` (always 1) stays in their output.
            if dialect in _EXCLUDE_COLUMNS_KEYWORD:
                return f"SELECT * {_EXCLUDE_COLUMNS_KEYWORD[dialect]} (\"_dedup_rn\") FROM {ranked}"
            return f"SELECT * FROM {ranked}"
        return f"SELECT DISTINCT * FROM {prev}"
    if kind == "distinct":
        return f"SELECT DISTINCT * FROM {prev}"
    if kind == "union":
        # `other` may be a table name  OR a {ref: <step_id>}.
        other = op["other"]
        if isinstance(other, dict) and "ref" in other:
            other_ref = step_refs.get(other["ref"])
            if other_ref is None:
                raise ValueError(f"union.other.ref={other['ref']!r} doesn't match any earlier step id")
            other_quoted = _quote(other_ref, dialect)
        elif isinstance(other, str):
            other_quoted = _quote(other, dialect)
        else:
            raise ValueError("union.other must be a table string or {ref: <step_id>}")
        op_kw = "UNION" if op.get("distinct", False) else "UNION ALL"
        select_cols = op.get("select_cols")
        cols = ", ".join(select_cols) if select_cols else "*"
        return f"SELECT {cols} FROM {prev} {op_kw} SELECT {cols} FROM {other_quoted}"
    if kind == "join":
        # `right` may be a table name  OR a {ref: <step_id>}.
        right = op["right"]
        right_quoted = _resolve_right_ref(right, step_refs, dialect)
        how = op.get("how", "inner").upper()
        if how == "OUTER":
            how = "FULL OUTER"
        if how in ("SEMI", "ANTI"):
            # Portable semi/anti join: NOT a `SEMI JOIN`/`ANTI JOIN` keyword (not standard
            # across this component's target dialects) -- a correlated
            # WHERE [NOT] EXISTS (...) subquery, which every supported dialect understands.
            # Output is left-side columns only (semi/anti never pull right-side columns).
            cond = _build_on_clause(op, dialect)
            if cond is None:
                raise ValueError("join op: how='semi'/'anti' requires 'on_columns' OR 'left_on' + 'right_on'")
            select_cols = op.get("select_cols")
            select_clause = ", ".join(select_cols) if select_cols else "_l.*"
            exists_kw = "EXISTS" if how == "SEMI" else "NOT EXISTS"
            return (
                f"SELECT {select_clause} FROM {prev} AS _l "
                f"WHERE {exists_kw} (SELECT 1 FROM {right_quoted} AS _r WHERE {cond})"
            )
        on_clause_inner = _build_on_clause(op, dialect)
        if on_clause_inner is not None:
            on_clause = "ON " + on_clause_inner
        elif how == "CROSS":
            on_clause = ""
        else:
            raise ValueError("join op: provide 'on_columns' OR 'left_on' + 'right_on'")
        select_cols = op.get("select_cols")
        select_clause = ", ".join(select_cols) if select_cols else "_l.*, _r.*"
        return f"SELECT {select_clause} FROM {prev} AS _l {how} JOIN {right_quoted} AS _r {on_clause}".strip()
    if kind == "pivot":
        index_cols = op.get("index")
        if not index_cols:
            raise ValueError("op='pivot' requires 'index': [col, ...] -- the column(s) kept as row identity")
        if isinstance(index_cols, str):
            index_cols = [index_cols]
        pivot_column = op.get("pivot_column")
        if not pivot_column:
            raise ValueError("op='pivot' requires 'pivot_column': <col> -- whose distinct values become new output columns")
        value_columns = op.get("value_columns")
        if not value_columns:
            raise ValueError("op='pivot' requires 'value_columns': [col, ...] -- the column(s) aggregated into each pivoted cell")
        if isinstance(value_columns, str):
            value_columns = [value_columns]
        agg_func = op.get("agg_func", "sum")
        pivot_values = op.get("pivot_values")
        if not pivot_values:
            raise ValueError(
                "op='pivot' requires 'pivot_values': [v1, v2, ...] -- the exact distinct values "
                "of pivot_column to materialize as output columns. Unlike pandas_pipeline/"
                "polars_pipeline's pivot (which discovers distinct values at RUNTIME, in-process), "
                "this component compiles portable conditional-aggregation SQL "
                "(SUM(CASE WHEN pivot_column = 'v' THEN value_column END) AS v, ...) at QUERY-BUILD "
                "TIME, before execution -- there's no universal unbounded PIVOT keyword across "
                "every dialect this component targets, so the value list must be known upfront. "
                "If you don't know the values ahead of time, run a `SELECT DISTINCT <pivot_column>` "
                "query first and feed the result in here, or use the pandas_pipeline/polars_pipeline "
                "sibling instead, which can discover pivot values at runtime."
            )
        fill_value = op.get("fill_value")
        multi_value = len(value_columns) > 1
        select_parts = [_quote(c, dialect) for c in index_cols]
        for value_col in value_columns:
            for pv in pivot_values:
                case_expr = (
                    f"CASE WHEN {_quote(pivot_column, dialect)} = {_literal(pv, dialect)} "
                    f"THEN {_quote(value_col, dialect)} END"
                )
                agg_sql = _agg_func_sql(agg_func, case_expr)
                if fill_value is not None:
                    agg_sql = f"COALESCE({agg_sql}, {_literal(fill_value, dialect)})"
                alias = f"{value_col}_{pv}" if multi_value else str(pv)
                select_parts.append(f"{agg_sql} AS {_quote_alias(alias, dialect)}")
        group_list = ", ".join(_quote(c, dialect) for c in index_cols)
        return f"SELECT {', '.join(select_parts)} FROM {prev} GROUP BY {group_list}"
    if kind == "lookup":
        right = op["right"]
        right_quoted = _resolve_right_ref(right, step_refs, dialect)
        on_clause_inner = _build_on_clause(op, dialect)
        if on_clause_inner is None:
            raise ValueError("lookup op: provide 'on_columns' OR 'left_on' + 'right_on'")
        output_mode = (op.get("output_mode") or "columns").lower()

        if output_mode == "is_match":
            # Existence doesn't depend on match_sort_by's one-row-per-key narrowing --
            # EXISTS is true/false the same either way -- so this ignores it and probes
            # the raw right side directly.
            output_column = op.get("output_column", "is_match")
            return (
                f"SELECT _l.*, CASE WHEN EXISTS "
                f"(SELECT 1 FROM {right_quoted} AS _r WHERE {on_clause_inner}) "
                f"THEN TRUE ELSE FALSE END AS {_quote_alias(output_column, dialect)} "
                f"FROM {prev} AS _l"
            )
        if output_mode != "columns":
            raise ValueError(f"lookup op: output_mode must be 'columns' or 'is_match', got {output_mode!r}")

        right_source = right_quoted
        match_sort_by = op.get("match_sort_by")
        if match_sort_by:
            if isinstance(match_sort_by, str):
                match_sort_by = [match_sort_by]
            match_sort_ascending = op.get("match_sort_ascending", False)
            match_sort_ascending = (
                match_sort_ascending if isinstance(match_sort_ascending, list)
                else [match_sort_ascending] * len(match_sort_by)
            )
            right_key_cols = op.get("right_on") or op.get("on_columns") or op.get("on")
            if not right_key_cols:
                raise ValueError("lookup op: match_sort_by requires 'on_columns' or 'right_on' to define the partition key")
            partition_clause = ", ".join(_quote(c, dialect) for c in right_key_cols)
            order_clause = ", ".join(
                f"{_quote(c, dialect)} {'ASC' if a else 'DESC'}"
                for c, a in zip(match_sort_by, match_sort_ascending)
            )
            # Same ROW_NUMBER()-over-PARTITION pattern as op=top_n_per_group above --
            # deterministically picks exactly one right-side row per key.
            ranked = (
                f"(SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition_clause} ORDER BY "
                f"{order_clause}) AS \"_lookup_rn\" FROM {right_quoted}) AS _ranked"
            )
            if dialect in _EXCLUDE_COLUMNS_KEYWORD:
                kw = _EXCLUDE_COLUMNS_KEYWORD[dialect]
                right_source = f"(SELECT * {kw} (\"_lookup_rn\") FROM {ranked} WHERE \"_lookup_rn\" = 1)"
            else:
                # Same limitation as op=top_n_per_group's own fallback: the ranking column
                # leaks into the result on dialects with no column-exclusion wildcard.
                right_source = f"(SELECT * FROM {ranked} WHERE \"_lookup_rn\" = 1)"

        select_cols = op.get("select_cols")
        select_clause = ", ".join(select_cols) if select_cols else "_l.*, _r.*"
        return (
            f"SELECT {select_clause} FROM {prev} AS _l "
            f"LEFT JOIN {right_source} AS _r ON {on_clause_inner}"
        )
    if kind == "window_calculation":
        function = (op.get("function") or "").lower()
        if function not in ("ntile", "cume_dist"):
            raise ValueError(f"window_calculation op: 'function' must be 'ntile' or 'cume_dist', got {op.get('function')!r}")
        order_by = op.get("order_by")
        if not order_by:
            raise ValueError("window_calculation op requires 'order_by': [col, ...]")
        if isinstance(order_by, str):
            order_by = [order_by]
        ascending = op.get("ascending", True)
        ascending = ascending if isinstance(ascending, list) else [ascending] * len(order_by)
        order_clause = ", ".join(
            f"{_quote(c, dialect)} {'ASC' if a else 'DESC'}" for c, a in zip(order_by, ascending)
        )
        group_by = op.get("group_by")
        partition_clause = ""
        if group_by:
            if isinstance(group_by, str):
                group_by = [group_by]
            partition_clause = "PARTITION BY " + ", ".join(_quote(c, dialect) for c in group_by) + " "
        if function == "ntile":
            n = op.get("n")
            if not n:
                raise ValueError("window_calculation op: function='ntile' requires 'n': <int>")
            func_sql = f"NTILE({int(n)})"
        else:
            func_sql = "CUME_DIST()"
        output_column = op.get("output_column") or function
        return (
            f"SELECT *, {func_sql} OVER ({partition_clause}ORDER BY {order_clause}) "
            f"AS {_quote_alias(output_column, dialect)} FROM {prev}"
        )
    if kind == "unpivot":
        # ADF's Unpivot transform, compiled as a portable UNION ALL (one branch per value
        # column) rather than a native UNPIVOT keyword -- UNPIVOT syntax/support is
        # inconsistent across this component's target dialects (e.g. postgres/redshift/mysql
        # have no native UNPIVOT at all), while UNION ALL of per-column SELECTs works
        # identically on every one of them.
        id_columns = op.get("id_columns")
        if not id_columns:
            raise ValueError("unpivot op requires 'id_columns': [col, ...]")
        if isinstance(id_columns, str):
            id_columns = [id_columns]
        value_columns = op.get("value_columns")
        if not value_columns:
            raise ValueError("unpivot op requires 'value_columns': [col, ...]")
        if isinstance(value_columns, str):
            value_columns = [value_columns]
        var_column = op.get("var_column") or op.get("variable_name") or "variable"
        value_column = op.get("value_column") or op.get("value_name") or "value"
        id_select = ", ".join(_quote(c, dialect) for c in id_columns)
        drop_nulls = op.get("drop_null_values", False)
        branches = []
        for vc in value_columns:
            where = f" WHERE {_quote(vc, dialect)} IS NOT NULL" if drop_nulls else ""
            branches.append(
                f"SELECT {id_select}, {_literal(vc, dialect)} AS {_quote_alias(var_column, dialect)}, "
                f"{_quote(vc, dialect)} AS {_quote_alias(value_column, dialect)} FROM {prev}{where}"
            )
        return " UNION ALL ".join(branches)
    if kind == "rank":
        order_by = op.get("order_by")
        if not order_by:
            raise ValueError("rank op requires 'order_by': [col, ...]")
        if isinstance(order_by, str):
            order_by = [order_by]
        ascending = op.get("ascending", True)
        ascending = ascending if isinstance(ascending, list) else [ascending] * len(order_by)
        method = str(op.get("method") or "rank").lower()
        _valid = set(_RANK_METHOD_SQL) | {"ntile", "cume_dist"}
        if method not in _valid:
            raise ValueError(
                f"rank op: method must be one of {sorted(_valid)}, got {op.get('method')!r}. "
                "Pandas-style tie-breaking ('average'/'min'/'max'/'first', 'dense') isn't a "
                "portable SQL window function -- use pandas_pipeline/polars_pipeline's own "
                "`rank` op for that instead."
            )
        order_clause = ", ".join(
            f"{_quote(c, dialect)} {'ASC' if a else 'DESC'}" for c, a in zip(order_by, ascending)
        )
        group_by = op.get("group_by")
        partition_clause = ""
        if group_by:
            if isinstance(group_by, str):
                group_by = [group_by]
            partition_clause = "PARTITION BY " + ", ".join(_quote(c, dialect) for c in group_by) + " "
        output_column = op.get("output_column") or method
        if method == "ntile":
            n = op.get("ntile_buckets") or op.get("n")
            if not n:
                raise ValueError("rank op: method='ntile' requires 'ntile_buckets': <int>")
            func_sql = f"NTILE({int(n)})"
        elif method == "cume_dist":
            func_sql = "CUME_DIST()"
        else:
            func_sql = _RANK_METHOD_SQL[method]
        return (
            f"SELECT *, {func_sql} OVER ({partition_clause}ORDER BY {order_clause}) "
            f"AS {_quote_alias(output_column, dialect)} FROM {prev}"
        )
    if kind == "surrogate_key":
        return _wh_surrogate_key_sql(prev, op, dialect)
    if kind == "window":
        return _wh_window_sql(prev, op, dialect)
    if kind == "alter_row":
        return _wh_alter_row_sql(prev, op, dialect)
    if kind == "assert":
        return _wh_assert_sql(prev, op, dialect, step_refs)
    if kind == "flatten":
        return _wh_flatten_sql(prev, op, dialect)
    if kind == "parse":
        return _wh_parse_sql(prev, op, dialect)
    if kind == "stringify":
        return _wh_stringify_sql(prev, op, dialect)
    raise ValueError(f"warehouse_pipeline: op={kind!r} not supported. Valid: {sorted(_VALID_OPS)}")


def _resolve_step_source(source_spec: Dict[str, Any], step_refs: Dict[str, str]
                          ) -> Tuple[str, Optional[Tuple[str, str]]]:
    """Resolve a step's source to (initial_ref, optional_seed_cte).

    Returns:
      initial_ref — the CTE/table name the first op should select from.
      optional_seed_cte — for kind=sql sources, a (cte_name, body) pair that
        wraps the inline SQL into a CTE; None for table/ref sources.
    """
    # Flat shape: source: {upstream_table: ...}
    if "upstream_table" in source_spec and "kind" not in source_spec:
        return source_spec["upstream_table"], None

    kind = source_spec.get("kind", "table")
    if kind == "table":
        table = source_spec.get("table") or source_spec.get("upstream_table")
        if not table:
            raise ValueError("source kind=table requires a 'table' field")
        return table, None
    if kind == "ref":
        ref = source_spec.get("ref")
        if ref not in step_refs:
            raise ValueError(f"source kind=ref: ref={ref!r} doesn't match any earlier step id")
        return step_refs[ref], None
    if kind == "sql":
        sql = source_spec.get("sql")
        if not sql:
            raise ValueError("source kind=sql requires a 'sql' field (a SELECT statement)")
        # Caller assigns the CTE name; we return a sentinel that the caller
        # converts into a seed CTE before applying ops.
        return "__INLINE_SQL__", (sql.strip(),)  # type: ignore[return-value]
    raise ValueError(f"source.kind={kind!r} not supported. Use 'table', 'ref', or 'sql'.")


def _compile_step(step_id: str, source_spec: Dict[str, Any],
                   operations: List[Dict[str, Any]], step_refs: Dict[str, str],
                   dialect: str, columns_of=None) -> Tuple[List[Tuple[str, str]], str]:
    """Compile one step into a list of (cte_name, cte_body) pairs.
    `columns_of(ctes, ref)` asks the warehouse for a dataset's columns, for with_columns.

    Returns (cte_list, last_cte_name). The last_cte_name is what later
    steps will reference via {kind: ref, ref: <step_id>}.
    """
    resolved = _resolve_step_source(source_spec, step_refs)
    initial_ref, seed = resolved

    ctes: List[Tuple[str, str]] = []
    if seed is not None:
        seed_name = f"{step_id}__src"
        ctes.append((seed_name, seed[0]))
        initial_ref = seed_name

    if not operations:
        # Always produce at least one named CTE for this step so later steps
        # can ref it cleanly. Passthrough.
        out_name = f"{step_id}__output"
        ctes.append((out_name, f"SELECT * FROM {_quote(initial_ref, dialect)}"))
        return ctes, out_name

    prev_ref = initial_ref
    for i, op in enumerate(operations):
        kind = op.get("op", "").lower()
        if kind not in _VALID_OPS:
            raise ValueError(f"step {step_id!r} op #{i + 1}: op={kind!r} not supported. Valid: {sorted(_VALID_OPS)}")
        cte_name = f"{step_id}__step_{i + 1}"
        columns = columns_of(ctes, prev_ref) if columns_of and kind == "with_columns" else None
        body = _build_op_sql(prev_ref, op, dialect, step_refs, columns)
        ctes.append((cte_name, body))
        prev_ref = cte_name
    return ctes, prev_ref


def _column_reader(sa_engine, dialect: str):
    """columns_of for _compile_step: a query's column names, from a SELECT that returns no rows."""
    def columns_of(ctes, ref):
        select = _compile_select({"from": "_r"}, {"_r": ref}, ctes, dialect)
        with sa_engine.connect() as conn:
            return [str(c) for c in conn.exec_driver_sql(f"SELECT * FROM (\n{select}\n) AS _probe WHERE 1=0").keys()]
    return columns_of


def _compile_pipeline(steps: List[Dict[str, Any]], dialect: str, sa_engine=None
                      ) -> Tuple[List[Tuple[str, str]], Dict[str, str]]:
    """Compile all steps. Returns (all_ctes, step_refs)."""
    step_refs: Dict[str, str] = {}
    all_ctes: List[Tuple[str, str]] = []
    seen_ids = set()
    for step in steps:
        sid = step.get("id")
        if not sid:
            raise ValueError("each step requires an 'id' field")
        if sid in seen_ids:
            raise ValueError(f"duplicate step id {sid!r}")
        seen_ids.add(sid)
        source = step.get("source")
        if not source:
            raise ValueError(f"step {sid!r}: 'source' is required")
        ops = step.get("operations") or []
        columns_of = _column_reader(sa_engine, dialect) if sa_engine is not None else None
        ctes, last_ref = _compile_step(sid, source, ops, step_refs, dialect,
                                       columns_of and (lambda own, ref: columns_of(all_ctes + own, ref)))
        all_ctes.extend(ctes)
        step_refs[sid] = last_ref
    return all_ctes, step_refs


def _compile_dry_run_sql(sink: Dict[str, Any], step_refs: Dict[str, str],
                          all_ctes: List[Tuple[str, str]], dialect: str) -> str:
    """The SQL for ONE sink, without opening a real database connection. mode='merge'
    needs a live connection to probe the SELECT's real output columns (no portable
    'UPDATE SET *' wildcard exists -- confirmed Databricks-only, Snowflake explicitly
    rejects it), so only its compiled SELECT is returned, with a note that the full
    MERGE/UPSERT statement isn't rendered in dry-run mode."""
    mode = (sink.get("mode") or "replace").lower()
    if mode == "merge":
        select_sql = _compile_select(sink, step_refs, all_ctes, dialect)
        return f"-- mode=merge: real column probe needed for the full statement; SELECT only:\n{select_sql}"
    sql = _emit_sink_sql(sink, step_refs, all_ctes, dialect)
    if sql is None:  # replace on a dialect without CREATE OR REPLACE -> DROP + CREATE
        sink_for_create = dict(sink, mode="create_if_not_exists")
        sql = f"DROP TABLE IF EXISTS {_quote(sink['table'], dialect)};\n{_emit_sink_sql(sink_for_create, step_refs, all_ctes, dialect)}"
    return sql


def _dry_run_sink_sql(sinks: List[Dict[str, Any]], step_refs: Dict[str, str],
                       all_ctes: List[Tuple[str, str]], dialect: str, context) -> Dict[str, Any]:
    """Aggregate dry-run metadata for the single-sink (@asset) path -- logs each sink's
    compiled SQL. See _compile_dry_run_sql for the per-sink rendering."""
    rendered = []
    for sink in sinks:
        sql = _compile_dry_run_sql(sink, step_refs, all_ctes, dialect)
        context.log.info(f"[DRY RUN] sink {sink['table']!r} (mode={(sink.get('mode') or 'replace').lower()}):\n{sql}")
        rendered.append(f"-- → {sink['table']}\n{sql}")
    return {
        "warehouse/dialect": MetadataValue.text(dialect),
        "warehouse/sink_count": MetadataValue.int(len(sinks)),
        "sql": MetadataValue.md(f"```sql\n{chr(10).join(rendered)}\n```"),
        "status": MetadataValue.text("dry_run — not executed"),
    }


def _sanitize_sink_asset_name(table: str) -> str:
    """Turn a fully-qualified table like `mart.gold_orders` into a valid
    Dagster asset name — `mart_gold_orders`. Consumers can override with
    `sink.asset_name` if the auto-derivation isn't right."""
    import re as _re
    s = _re.sub(r"[^0-9a-zA-Z_]+", "_", table).strip("_")
    return s or "warehouse_output"


_MERGE_INTO_DIALECTS = {"duckdb", "snowflake", "bigquery", "databricks", "redshift", "mssql", "oracle"}


def _compile_select(sink: Dict[str, Any], step_refs: Dict[str, str],
                     all_ctes: List[Tuple[str, str]], dialect: str) -> str:
    """The compiled `SELECT` (with any CTEs) a sink's `from` step resolves to -- split out
    from `_emit_sink_sql` so the caller can also run it as a probe query (`mode='merge'`
    needs the SELECT's real output columns, which this pure/no-DB-access function can't
    know on its own)."""
    from_step = sink.get("from")
    if not from_step:
        raise ValueError("each sink requires a 'from' field (matching a step id)")
    if from_step not in step_refs:
        raise ValueError(f"sink.from={from_step!r} doesn't match any step id")
    src_ref = step_refs[from_step]
    if all_ctes:
        with_clause = "WITH " + ",\n  ".join(
            f"{_quote(name, dialect)} AS (\n    {body}\n  )" for name, body in all_ctes
        )
        return f"{with_clause}\nSELECT * FROM {_quote(src_ref, dialect)}"
    return f"SELECT * FROM {_quote(src_ref, dialect)}"


def _emit_sink_sql(sink: Dict[str, Any], step_refs: Dict[str, str],
                    all_ctes: List[Tuple[str, str]], dialect: str,
                    columns: Optional[List[str]] = None) -> Optional[str]:
    """Emit the SQL for one sink. Returns None when the caller must issue
    a DROP + CREATE fallback (mode=replace on dialects without OR REPLACE).

    Supported modes (dbt-analog):
      - `replace` / `overwrite` — CREATE OR REPLACE TABLE (default).
      - `create_if_not_exists` — CREATE TABLE IF NOT EXISTS.
      - `append` — plain INSERT INTO target SELECT ... (creating the table
        first if it doesn't exist yet). No truncation, no incremental
        watermark filter, no dedup — every materialization adds the full
        SELECT's rows on top of whatever is already there. The
        unconditional-insert counterpart to `incremental` (which filters by
        a watermark column) and `truncate_insert` (which wipes first).
      - `view` — CREATE OR REPLACE VIEW. Cheap; the query re-runs on read.
      - `incremental` — INSERT INTO target SELECT ... WHERE
        <incremental_key> > (SELECT COALESCE(MAX(<incremental_key>), <bootstrap>)
        FROM target). On first materialization when the target doesn't
        exist, falls through to a full CTAS. Requires `incremental_key`
        column in the SELECT output.
      - `truncate_insert` — keep the existing table (schema, grants, indexes)
        and replace its rows: TRUNCATE (DELETE on sqlite) then INSERT.
      - `merge` — a true UPDATE-by-key upsert: INSERT...ON CONFLICT
        (postgresql/sqlite), INSERT...ON DUPLICATE KEY UPDATE (mysql), or a
        real MERGE INTO everywhere else (duckdb/snowflake/bigquery/databricks/
        redshift/mssql/oracle -- confirmed per-platform, not assumed).
        Requires `merge_keys: [<column>, ...]`, and `columns` (the caller
        must probe the select's real output columns first -- see
        `_compile_select`, since a portable `UPDATE SET *` wildcard doesn't
        exist: confirmed Databricks-only, Snowflake explicitly rejects it).
    """
    table = sink.get("table")
    if not table:
        raise ValueError("each sink requires a 'table' field")
    mode = (sink.get("mode") or "replace").lower()
    if mode == "overwrite":
        mode = "replace"

    select_sql = _compile_select(sink, step_refs, all_ctes, dialect)
    out_quoted = _quote(table, dialect)
    if mode == "replace":
        if dialect in ("duckdb", "snowflake", "bigquery", "databricks"):
            return f"CREATE OR REPLACE TABLE {out_quoted} AS\n{select_sql}"
        # postgres / redshift / mssql / mysql: caller will issue DROP + CREATE
        return None
    if mode == "create_if_not_exists":
        return f"CREATE TABLE IF NOT EXISTS {out_quoted} AS\n{select_sql}"
    if mode == "append":
        # Unconditional INSERT — bootstrap the table (schema only, no rows)
        # the first time it doesn't exist yet, same as truncate_insert's own
        # bootstrap, then insert every time with no truncate/filter/dedup.
        create_sql = (
            f"CREATE TABLE IF NOT EXISTS {out_quoted} AS\n"
            f"WITH _schema AS (\n{select_sql}\n)\n"
            f"SELECT * FROM _schema WHERE 1=0"
        )
        return f"{create_sql};\nINSERT INTO {out_quoted}\n{select_sql}"
    if mode == "view":
        return f"CREATE OR REPLACE VIEW {out_quoted} AS\n{select_sql}"
    if mode == "incremental":
        key = sink.get("incremental_key")
        if not key:
            raise ValueError(
                f"sink {table!r} mode=incremental requires `incremental_key: <column>`"
            )
        # Two-statement plan: create if missing, then INSERT ... WHERE > watermark.
        # Emitted as one string joined by `;` — the caller uses exec_driver_sql
        # which handles multi-statement scripts on supported dialects.
        bootstrap = sink.get("incremental_bootstrap", "NULL")
        merge_key = sink.get("incremental_merge_key")  # optional dedup on merge

        # Build the watermark subquery — use a scalar subquery on the target.
        # When target has no rows, MAX returns NULL → the > filter is falsy for
        # everything → 0 new rows, which is correct on empty tables.
        watermark = (
            f"(SELECT COALESCE(MAX({_quote(key, dialect)}), {bootstrap}) FROM {out_quoted})"
        )
        # Wrap select_sql in a subquery so we can filter on the incremental key.
        insert_sql = (
            f"INSERT INTO {out_quoted}\n"
            f"WITH _incoming AS (\n{select_sql}\n)\n"
            f"SELECT * FROM _incoming WHERE {_quote(key, dialect)} > {watermark}"
        )
        if merge_key:
            # Anti-join dedup on the merge key — keeps incremental idempotent
            # if you re-run the same window twice.
            insert_sql = (
                f"INSERT INTO {out_quoted}\n"
                f"WITH _incoming AS (\n{select_sql}\n)\n"
                f"SELECT i.* FROM _incoming i "
                f"WHERE i.{_quote(key, dialect)} > {watermark} "
                f"AND NOT EXISTS ("
                f"SELECT 1 FROM {out_quoted} t "
                f"WHERE t.{_quote(merge_key, dialect)} = i.{_quote(merge_key, dialect)})"
            )
        # Bootstrap: create the target on first run. Uses CREATE TABLE IF NOT
        # EXISTS with a WHERE FALSE to get the schema without any rows, then
        # the INSERT populates it.
        create_sql = (
            f"CREATE TABLE IF NOT EXISTS {out_quoted} AS\n"
            f"WITH _schema AS (\n{select_sql}\n)\n"
            f"SELECT * FROM _schema WHERE 1=0"
        )
        return f"{create_sql};\n{insert_sql}"
    if mode == "truncate_insert":
        # Keeps the existing table (schema, grants, indexes) rather than dropping and
        # recreating it, unlike `replace` -- a Mapping Data Flow SQL sink that truncates
        # then inserts, not a full CTAS.
        truncate_stmt = "DELETE FROM" if dialect == "sqlite" else f"TRUNCATE TABLE"
        create_sql = (
            f"CREATE TABLE IF NOT EXISTS {out_quoted} AS\n"
            f"WITH _schema AS (\n{select_sql}\n)\n"
            f"SELECT * FROM _schema WHERE 1=0"
        )
        return f"{create_sql};\n{truncate_stmt} {out_quoted};\nINSERT INTO {out_quoted}\n{select_sql}"
    if mode == "merge":
        merge_keys = sink.get("merge_keys")
        if isinstance(merge_keys, str):
            merge_keys = [merge_keys]
        if not merge_keys:
            raise ValueError(f"sink {table!r} mode=merge requires `merge_keys: [<column>, ...]`")
        if not columns:
            raise ValueError(f"sink {table!r} mode=merge needs its output columns resolved first (internal: pass columns=)")
        if sink.get("row_action_column"):
            return _merge_row_actions_sql(out_quoted, select_sql, list(columns), merge_keys, sink["row_action_column"], dialect, table)
        non_key_cols = [c for c in columns if c not in merge_keys]
        create_sql = (
            f"CREATE TABLE IF NOT EXISTS {out_quoted} AS\n"
            f"WITH _schema AS (\n{select_sql}\n)\n"
            f"SELECT * FROM _schema WHERE 1=0"
        )
        statements = [create_sql]
        insert_cols = ", ".join(_quote(c, dialect) for c in columns)

        if dialect in ("postgresql", "sqlite", "mysql"):
            # ON CONFLICT / ON DUPLICATE KEY UPDATE both require a UNIQUE index on the
            # merge keys to even parse -- CREATE TABLE AS never declares one.
            key_cols_sql = ", ".join(_quote(c, dialect) for c in merge_keys)
            idx_name = _sanitize_sink_asset_name(table) + "_merge_key"
            if dialect == "mysql":
                # No CREATE INDEX IF NOT EXISTS in MySQL -- this only needs to run
                # once; a real repeat run errors clearly ("duplicate key name")
                # rather than silently doing the wrong thing.
                statements.append(f"CREATE UNIQUE INDEX {_quote(idx_name, dialect)} ON {out_quoted} ({key_cols_sql})")
            else:
                statements.append(f"CREATE UNIQUE INDEX IF NOT EXISTS {_quote(idx_name, dialect)} ON {out_quoted} ({key_cols_sql})")

        if dialect in ("postgresql", "sqlite"):
            conflict_cols = ", ".join(_quote(c, dialect) for c in merge_keys)
            if non_key_cols:
                set_clause = ", ".join(f"{_quote(c, dialect)} = EXCLUDED.{_quote(c, dialect)}" for c in non_key_cols)
                action = f"DO UPDATE SET {set_clause}"
            else:
                action = "DO NOTHING"
            # WHERE 1=1 before ON CONFLICT is load-bearing on SQLite -- see
            # sql_to_database_asset's build_dialect_upsert_sql, same empirically
            # confirmed parser quirk ("near 'DO': syntax error" without it).
            statements.append(
                f"INSERT INTO {out_quoted} ({insert_cols})\n{select_sql} WHERE 1=1\n"
                f"ON CONFLICT ({conflict_cols}) {action}"
            )
        elif dialect == "mysql":
            if non_key_cols:
                set_clause = ", ".join(f"{_quote(c, dialect)} = VALUES({_quote(c, dialect)})" for c in non_key_cols)
                statements.append(f"INSERT INTO {out_quoted} ({insert_cols})\n{select_sql}\nON DUPLICATE KEY UPDATE {set_clause}")
            else:
                statements.append(f"INSERT IGNORE INTO {out_quoted} ({insert_cols})\n{select_sql}")
        elif dialect in _MERGE_INTO_DIALECTS:
            on_clause = " AND ".join(f"t.{_quote(c, dialect)} = s.{_quote(c, dialect)}" for c in merge_keys)
            insert_vals = ", ".join(f"s.{_quote(c, dialect)}" for c in columns)
            update_clause = ""
            if non_key_cols:
                set_clause = ", ".join(f"{_quote(c, dialect)} = s.{_quote(c, dialect)}" for c in non_key_cols)
                update_clause = f"WHEN MATCHED THEN UPDATE SET {set_clause} "
            statements.append(
                f"MERGE INTO {out_quoted} AS t USING (\n{select_sql}\n) AS s ON {on_clause} "
                f"{update_clause}"
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
            )
        else:
            raise ValueError(f"sink {table!r} mode=merge has no known syntax for dialect {dialect!r}.")
        return ";\n".join(statements)
    raise ValueError(
        f"sink.mode must be 'replace' | 'overwrite' | 'create_if_not_exists' | "
        f"'append' | 'view' | 'incremental' | 'truncate_insert' | 'merge', got {mode!r}"
    )


def _execute_sink(conn, sink: Dict[str, Any], step_refs: Dict[str, str], all_ctes: List[Tuple[str, str]],
                  dialect: str) -> Tuple[str, float]:
    """Run one sink's SQL on an open connection; return (sql, execution seconds)."""
    import time as _time
    _run_assert_gates(conn, all_ctes, dialect)
    merge_columns = None
    if (sink.get("mode") or "").lower() == "merge":
        # No portable "UPDATE SET *" wildcard exists (Databricks-only; Snowflake explicitly
        # rejects it) -- probe the select's real output columns before building the MERGE/ON CONFLICT SQL.
        probe_select = _compile_select(sink, step_refs, all_ctes, dialect)
        merge_columns = list(conn.exec_driver_sql(f"SELECT * FROM (\n{probe_select}\n) AS _probe WHERE 1=0").keys())
    sql = _emit_sink_sql(sink, step_refs, all_ctes, dialect, columns=merge_columns)
    if sql is None:
        # Dialect without CREATE OR REPLACE — DROP + CREATE.
        conn.exec_driver_sql(f"DROP TABLE IF EXISTS {_quote(sink['table'], dialect)}")
        sql = _emit_sink_sql(dict(sink, mode="create_if_not_exists"), step_refs, all_ctes, dialect)
    assert sql is not None, "emit_sink_sql returned None post-fallback"
    t0 = _time.time()
    # Split multi-statement SQL (incremental, append, merge, ...) -- many drivers only accept one
    # statement per exec_driver_sql call.
    for stmt in [s.strip() for s in sql.split(";\n") if s.strip()]:
        conn.exec_driver_sql(stmt)  # type: ignore[arg-type]
    return sql, round(_time.time() - t0, 4)



# BEGIN pipeline-engine interpreter (engine-neutral; keep identical across the *_pipeline components that carry it)

class PipelineExprError(Exception):
    """A pipeline expression could not be parsed or evaluated."""


class PipelineFail(Exception):
    """A fail step (or a loop that ran out of time/iterations)."""

    def __init__(self, message: str, error_code: str = ""):
        super().__init__(f"{error_code}: {message}" if error_code else message)
        self.error_code = error_code


# ---- pipeline (@) expressions -----------------------------------------------------------------------------------

_PX_TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)|(?P<id>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<op>\?\.|\?\[|[(),.\[\]]))"
)


def _px_lex(src: str):
    toks, pos, src = [], 0, src.rstrip()
    while pos < len(src):
        m = _PX_TOKEN.match(src, pos)
        if not m or m.end() == pos:
            raise PipelineExprError(f"cannot read expression {src!r} at position {pos}")
        toks.append((m.lastgroup, m.group(m.lastgroup)))
        pos = m.end()
    return toks


class _PxParser:
    def __init__(self, src: str):
        self.src, self.toks, self.i = src, _px_lex(src), 0

    def _peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else (None, None)

    def _take(self, text=None):
        k, v = self._peek()
        if k is None or (text is not None and v != text):
            raise PipelineExprError(f"expected {text or 'more'} in expression {self.src!r}")
        self.i += 1
        return k, v

    def parse(self):
        node = self._expr()
        if self.i != len(self.toks):
            raise PipelineExprError(f"unexpected {self._peek()[1]!r} in expression {self.src!r}")
        return node

    def _expr(self):
        k, v = self._take()
        if k == "str":
            node = ("lit", v[1:-1].replace("''", "'"))
        elif k == "num":
            node = ("lit", float(v) if any(c in v for c in ".eE") else int(v))
        elif k == "id" and self._peek()[1] == "(":
            self._take("(")
            args = []
            if self._peek()[1] != ")":
                args.append(self._expr())
                while self._peek()[1] == ",":
                    self._take(",")
                    args.append(self._expr())
            self._take(")")
            node = ("call", v.lower(), args)
        elif k == "id" and v.lower() in ("true", "false", "null"):
            node = ("lit", {"true": True, "false": False, "null": None}[v.lower()])
        else:
            raise PipelineExprError(f"{v!r} is not a literal or function call in expression {self.src!r}")
        while True:
            k, v = self._peek()
            if v in (".", "?."):
                self._take()
                nk, name = self._take()
                if nk != "id":
                    raise PipelineExprError(f"expected a property name after {v!r} in expression {self.src!r}")
                node = ("get", node, ("lit", name), v == "?.")
            elif v in ("[", "?["):
                self._take()
                key = self._expr()
                self._take("]")
                node = ("get", node, key, v == "?[")
            else:
                return node


_PX_CACHE: Dict[str, Any] = {}


def _px_compile(src: str):
    node = _PX_CACHE.get(src)
    if node is None:
        node = _PX_CACHE[src] = _PxParser(src).parse()
    return node


def _split_interp(s: str):
    """'a @{x} b' -> [('text','a '), ('expr','x'), ('text',' b')]; quotes inside @{...} may hold '}'."""
    parts, buf, i = [], [], 0
    while i < len(s):
        if s.startswith("@{", i):
            j, quoted = i + 2, False
            while j < len(s) and (quoted or s[j] != "}"):
                if s[j] == "'":
                    quoted = not quoted
                j += 1
            if j >= len(s):
                raise PipelineExprError(f"unclosed '@{{' in {s!r}")
            parts.append(("text", "".join(buf)))
            parts.append(("expr", s[i + 2:j]))
            buf, i = [], j + 1
        else:
            buf.append(s[i])
            i += 1
    parts.append(("text", "".join(buf)))
    return parts


def _px_string(v) -> str:
    """Text of a value as Data Factory writes it: True / False, 1.0 as 1, arrays and objects as compact JSON, null as nothing."""
    if isinstance(v, bool):
        return "True" if v else "False"
    if v is None:
        return ""
    if isinstance(v, dict) and "$content" in v and "$content-type" in v:
        try:
            return _b64.b64decode(v["$content"]).decode("utf-8")
        except ValueError:
            pass
    if isinstance(v, (dict, list)):
        return _json.dumps(v, default=str, ensure_ascii=False, separators=(",", ":"))
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() and abs(v) < 1e15 else str(float(v)).upper().replace("NAN", "NaN")
    return str(v)


def _truthy(v) -> bool:
    if isinstance(v, str):
        return v.strip().lower() == "true"
    return bool(v)


def _ci_key(d: dict, name):
    if name in d:
        return name
    low = str(name).lower()
    return next((k for k in d if str(k).lower() == low), name)


def _px_get(obj, key, optional: bool):
    if isinstance(obj, dict):
        k = _ci_key(obj, key)
        if k in obj:
            return obj[k]
        if optional:
            return None
        raise PipelineExprError(f"no property {key!r} (has: {', '.join(map(str, list(obj)[:20]))})")
    if isinstance(obj, (list, tuple)) and isinstance(key, int):
        if -len(obj) <= key < len(obj):
            return obj[key]
        if optional:
            return None
        raise PipelineExprError(f"index {key} is out of range for an array of {len(obj)}")
    if obj is None and optional:
        return None
    raise PipelineExprError(f"cannot read {key!r} of {type(obj).__name__}")


_DT_INPUTS = ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M", "%m/%d/%Y", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%d %B %Y %H:%M", "%d %B %Y",
              "%d %b %Y", "%b %d, %Y")
_NET_TOKEN = re.compile(r"%.|y{1,5}|M{1,4}|d{1,4}|H{1,2}|h{1,2}|m{1,2}|s{1,2}|\.F{1,7}|F{1,7}|f{1,7}|t{1,2}|z{1,3}|g{1,2}|K|'[^']*'|\"[^\"]*\"|\\.|.", re.S)
# One letter on its own is a .NET standard format, not a part of the date: 'd' is 3/5/2026, 'dd' is 05.
_NET_STANDARD = {
    "d": "M/d/yyyy", "D": "dddd, MMMM d, yyyy", "f": "dddd, MMMM d, yyyy h:mm tt", "F": "dddd, MMMM d, yyyy h:mm:ss tt",
    "g": "M/d/yyyy h:mm tt", "G": "M/d/yyyy h:mm:ss tt", "M": "MMMM d", "m": "MMMM d", "o": "yyyy-MM-ddTHH:mm:ss.fffffffK",
    "O": "yyyy-MM-ddTHH:mm:ss.fffffffK", "R": "ddd, dd MMM yyyy HH:mm:ss 'GMT'", "r": "ddd, dd MMM yyyy HH:mm:ss 'GMT'",
    "s": "yyyy-MM-ddTHH:mm:ss", "t": "h:mm tt", "T": "h:mm:ss tt", "u": "yyyy-MM-dd HH:mm:ss'Z'",
    "U": "dddd, MMMM d, yyyy h:mm:ss tt", "Y": "MMMM yyyy", "y": "MMMM yyyy",
}
_MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")
_WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
_WINDOWS_ZONES = (                                     # Windows time zone name -> IANA name; '*' is ' Standard Time'
    'AUS Central*=Australia/Darwin;AUS Eastern*=Australia/Sydney;Afghanistan*=Asia/Kabul;Alaskan*=America/Anchorage;'
    'Alberta*=America/Edmonton;Aleutian*=America/Adak;Altai*=Asia/Barnaul;Arab*=Asia/Riyadh;Arabian*=Asia/Dubai;'
    'Arabic*=Asia/Baghdad;Argentina*=America/Buenos_Aires;Astrakhan*=Europe/Astrakhan;Atlantic*=America/Halifax;'
    'Aus Central W.*=Australia/Eucla;Azerbaijan*=Asia/Baku;Azores*=Atlantic/Azores;Bahia*=America/Bahia;'
    'Bangladesh*=Asia/Dhaka;Belarus*=Europe/Minsk;Bougainville*=Pacific/Bougainville;'
    'British Columbia*=America/Vancouver;Canada Central*=America/Regina;Cape Verde*=Atlantic/Cape_Verde;'
    'Caucasus*=Asia/Yerevan;Cen. Australia*=Australia/Adelaide;Central America*=America/Guatemala;'
    'Central Asia*=Asia/Bishkek;Central Brazilian*=America/Cuiaba;Central Europe*=Europe/Budapest;'
    'Central European*=Europe/Warsaw;Central Pacific*=Pacific/Guadalcanal;Central*=America/Chicago;'
    'Central* (Mexico)=America/Mexico_City;Chatham Islands*=Pacific/Chatham;China*=Asia/Shanghai;Cuba*=America/Havana;'
    'Dateline*=Etc/GMT+12;E. Africa*=Africa/Nairobi;E. Australia*=Australia/Brisbane;E. Europe*=Europe/Chisinau;'
    'E. South America*=America/Sao_Paulo;Easter Island*=Pacific/Easter;Eastern*=America/New_York;'
    'Eastern* (Mexico)=America/Cancun;Egypt*=Africa/Cairo;Ekaterinburg*=Asia/Yekaterinburg;FLE*=Europe/Kiev;'
    'Fiji*=Pacific/Fiji;GMT*=Europe/London;GTB*=Europe/Bucharest;Georgian*=Asia/Tbilisi;Greenland*=America/Godthab;'
    'Greenwich*=Atlantic/Reykjavik;Haiti*=America/Port-au-Prince;Hawaiian*=Pacific/Honolulu;India*=Asia/Calcutta;'
    'Iran*=Asia/Tehran;Israel*=Asia/Jerusalem;Jordan*=Asia/Amman;Kaliningrad*=Europe/Kaliningrad;Korea*=Asia/Seoul;'
    'Libya*=Africa/Tripoli;Line Islands*=Pacific/Kiritimati;Lord Howe*=Australia/Lord_Howe;Magadan*=Asia/Magadan;'
    'Magallanes*=America/Punta_Arenas;Manitoba*=America/Winnipeg;Marquesas*=Pacific/Marquesas;'
    'Mauritius*=Indian/Mauritius;Middle East*=Asia/Beirut;Montevideo*=America/Montevideo;Morocco*=Africa/Casablanca;'
    'Mountain*=America/Denver;Mountain* (Mexico)=America/Mazatlan;Myanmar*=Asia/Rangoon;'
    'N. Central Asia*=Asia/Novosibirsk;Namibia*=Africa/Windhoek;Nepal*=Asia/Katmandu;New Zealand*=Pacific/Auckland;'
    'Newfoundland*=America/St_Johns;Norfolk*=Pacific/Norfolk;North Asia East*=Asia/Irkutsk;'
    'North Asia*=Asia/Krasnoyarsk;North Korea*=Asia/Pyongyang;Omsk*=Asia/Omsk;Pacific SA*=America/Santiago;'
    'Pacific*=America/Los_Angeles;Pacific* (Mexico)=America/Tijuana;Pakistan*=Asia/Karachi;Paraguay*=America/Asuncion;'
    'Qyzylorda*=Asia/Qyzylorda;Romance*=Europe/Paris;Russia Time Zone 10=Asia/Srednekolymsk;'
    'Russia Time Zone 11=Asia/Kamchatka;Russia Time Zone 3=Europe/Samara;Russian*=Europe/Moscow;'
    'SA Eastern*=America/Cayenne;SA Pacific*=America/Bogota;SA Western*=America/La_Paz;SE Asia*=Asia/Bangkok;'
    'Saint Pierre*=America/Miquelon;Sakhalin*=Asia/Sakhalin;Samoa*=Pacific/Apia;Sao Tome*=Africa/Sao_Tome;'
    'Saratov*=Europe/Saratov;Singapore*=Asia/Singapore;South Africa*=Africa/Johannesburg;South Sudan*=Africa/Juba;'
    'Sri Lanka*=Asia/Colombo;Sudan*=Africa/Khartoum;Syria*=Asia/Damascus;Taipei*=Asia/Taipei;'
    'Tasmania*=Australia/Hobart;Tocantins*=America/Araguaina;Tokyo*=Asia/Tokyo;Tomsk*=Asia/Tomsk;'
    'Tonga*=Pacific/Tongatapu;Transbaikal*=Asia/Chita;Turkey*=Europe/Istanbul;Turks And Caicos*=America/Grand_Turk;'
    'US Eastern*=America/Indianapolis;US Mountain*=America/Phoenix;UTC=Etc/UTC;UTC+12=Etc/GMT-12;UTC+13=Etc/GMT-13;'
    'UTC-02=Etc/GMT+2;UTC-08=Etc/GMT+8;UTC-09=Etc/GMT+9;UTC-11=Etc/GMT+11;Ulaanbaatar*=Asia/Ulaanbaatar;'
    'Venezuela*=America/Caracas;Vladivostok*=Asia/Vladivostok;Volgograd*=Europe/Volgograd;'
    'W. Australia*=Australia/Perth;W. Central Africa*=Africa/Lagos;W. Europe*=Europe/Berlin;W. Mongolia*=Asia/Hovd;'
    'West Asia*=Asia/Tashkent;West Bank*=Asia/Hebron;West Pacific*=Pacific/Port_Moresby;Yakutsk*=Asia/Yakutsk;'
    'Yukon*=America/Whitehorse'
)


class _Moment:
    """A timestamp as Data Factory holds it: `d` (a datetime without a zone), the seventh digit of its second, and the zone
    text it writes back: 'Z', '+00:00' (the input had an offset, and was moved to UTC) or '' (the input had none)."""

    def __init__(self, d: datetime, digit: int = 0, zone: str = "Z"):
        self.d, self.digit, self.zone = d, digit, zone

    def at(self, d: datetime) -> "_Moment":
        return _Moment(d, self.digit, self.zone)

    def start(self, **parts) -> "_Moment":
        return _Moment(self.d.replace(minute=0, second=0, microsecond=0, **parts), 0, self.zone)


def _parse_dt(s) -> _Moment:
    if isinstance(s, _Moment):
        return s
    digit, zone = 0, "Z"
    if isinstance(s, datetime):
        d = s
    else:
        t = str(s).strip()
        fraction = re.search(r":\d\d\.(\d+)", t)
        if fraction:
            digits = (fraction[1] + "0000000")[:7]
            digit = int(digits[6])
            t = t[:fraction.start(1)] + digits[:6] + t[fraction.end(1):]
        if t[-1:] in ("Z", "z"):
            t = t[:-1] + "+00:00"
        else:
            zone = "+00:00" if re.search(r":\d\d(\.\d+)?\s*[+-]\d\d:?\d\d$", t) else ""
        try:
            d = datetime.fromisoformat(t)
        except ValueError:
            for f in _DT_INPUTS:
                try:
                    d = datetime.strptime(str(s).strip(), f)
                    break
                except ValueError:
                    continue
            else:
                raise PipelineExprError(f"cannot read {s!r} as a timestamp")
    if d.tzinfo:
        d = d.astimezone(timezone.utc).replace(tzinfo=None)
    return _Moment(d, digit, zone)


def _net_format(v, fmt: Optional[str]) -> str:
    """.NET date formats, as formatDateTime uses them: the custom ones (yyyy, MM, dd, HH, mm, ss, fff, tt, K, %d ...) and the
    one-letter standard ones (d, D, g, s, u ...); the default is 'o', ISO 8601 with seven digits."""
    m = _parse_dt(v)
    d, fmt = m.d, fmt or "o"
    if len(fmt) == 1:
        if fmt not in _NET_STANDARD:
            raise PipelineExprError(f"{fmt!r} on its own is not a date format; write '%{fmt}' for that part of the date alone")
        fmt = _NET_STANDARD[fmt]
    fraction = f"{d.microsecond:06d}{m.digit}"
    out = []
    for found in _NET_TOKEN.finditer(fmt):
        t = found.group(0)
        if t[0] == "%" and len(t) == 2:
            t = t[1]
        c = t[0]
        if c in "'\"" and len(t) > 1:
            out.append(t[1:-1])
        elif c == "\\" and len(t) == 2:
            out.append(t[1])
        elif c == "y":
            out.append(str(d.year % 100) if len(t) == 1 else f"{d.year % 100:02d}" if len(t) == 2 else str(d.year).zfill(len(t)))
        elif c == "M":
            out.append({1: str(d.month), 2: f"{d.month:02d}", 3: _MONTHS[d.month - 1][:3], 4: _MONTHS[d.month - 1]}[len(t)])
        elif c == "d":
            out.append({1: str(d.day), 2: f"{d.day:02d}", 3: _WEEKDAYS[d.weekday()][:3], 4: _WEEKDAYS[d.weekday()]}[len(t)])
        elif c in "Hh":
            h = d.hour if c == "H" else (d.hour % 12 or 12)
            out.append(f"{h:02d}" if len(t) == 2 else str(h))
        elif c == "m":
            out.append(f"{d.minute:02d}" if len(t) == 2 else str(d.minute))
        elif c == "s":
            out.append(f"{d.second:02d}" if len(t) == 2 else str(d.second))
        elif c == "f":
            out.append(fraction[:len(t)])
        elif c == "F" or t.startswith(".F"):              # like f, without the zeros at the end; the point goes with them
            shown = fraction[:len(t.lstrip("."))].rstrip("0")
            out.append(("." if c == "." and shown else "") + shown)
        elif c == "t":
            out.append(("AM" if d.hour < 12 else "PM")[:len(t)])
        elif c == "z":
            out.append({1: "+0", 2: "+00", 3: "+00:00"}[len(t)])
        elif c == "g":
            out.append("AD")
        elif c == "K":
            out.append(m.zone)
        else:
            out.append(t)
    return "".join(out)


def _shift_dt(v, delta: timedelta, fmt=None) -> str:
    m = _parse_dt(v)
    return _net_format(m.at(m.d + delta), fmt)


def _add_months(d: datetime, n: int) -> datetime:
    import calendar
    m0 = d.month - 1 + n
    y, m = d.year + m0 // 12, m0 % 12 + 1
    return d.replace(year=y, month=m, day=min(d.day, calendar.monthrange(y, m)[1]))


def _shift_unit(v, n, unit) -> _Moment:
    m, u = _parse_dt(v), str(unit).lower().rstrip("s")
    if u in ("second", "minute", "hour", "day", "week"):
        return m.at(m.d + timedelta(**{u + "s": n}))
    if u in ("month", "year"):
        return m.at(_add_months(m.d, int(n) * (12 if u == "year" else 1)))
    raise PipelineExprError(f"time unit {unit!r} is not supported")


def _ticks(v) -> int:
    m = _parse_dt(v)
    delta = m.d - datetime(1, 1, 1)
    return (delta.days * 86400 + delta.seconds) * 10_000_000 + delta.microseconds * 10 + m.digit


def _zone(name):
    """A Windows time zone name ('Eastern Standard Time') or an IANA one ('America/New_York')."""
    from zoneinfo import ZoneInfo
    known = dict(pair.split("=", 1) for pair in _WINDOWS_ZONES.replace("*", " Standard Time").split(";"))
    try:
        return ZoneInfo({k.lower(): z for k, z in known.items()}.get(str(name).lower(), str(name)))
    except Exception:                                     # noqa: BLE001 - zoneinfo raises several kinds for a bad name
        raise PipelineExprError(f"{name!r} is not a time zone") from None


def _from_utc(v, zone, fmt=None) -> str:
    m, z = _parse_dt(v), _zone(zone)
    there = m.d.replace(tzinfo=timezone.utc).astimezone(z).replace(tzinfo=None)
    return _net_format(_Moment(there, m.digit, "Z" if str(z) in ("UTC", "Etc/UTC") else ""), fmt)


def _to_utc(v, zone, fmt=None) -> str:
    m, z = _parse_dt(v), _zone(zone)
    if m.zone and str(z) not in ("UTC", "Etc/UTC"):
        raise PipelineExprError(f"{v!r} says its own time zone, so it can't be read as a time in {zone!r}")
    here = [m.d.replace(tzinfo=z, fold=fold).astimezone(timezone.utc).replace(tzinfo=None) for fold in (0, 1)]
    if here[0] != here[1]:
        raise PipelineExprError(f"{v!r} happens twice or not at all in {zone!r}, on the day its clocks change")
    return _net_format(_Moment(here[0], m.digit), fmt)


def _px_union(*a):
    if all(isinstance(x, dict) for x in a):
        out: dict = {}
        for x in a:
            out.update(x)
        return out
    out_l: list = []
    for x in a:
        for i in x:
            if i not in out_l:
                out_l.append(i)
    return out_l


def _px_numbers(name, *values):
    import numbers
    for v in values:
        if isinstance(v, bool) or not isinstance(v, numbers.Number):
            raise PipelineExprError(f"{name}() works on numbers, not on {v!r}; use int() or float() first")


def _px_math(name, a, b):
    import numbers
    _px_numbers(name, a, b)
    if name == "add":
        return a + b
    if name == "sub":
        return a - b
    if name == "mul":
        return a * b
    if isinstance(a, numbers.Integral) and isinstance(b, numbers.Integral):   # cut off towards zero: div(-7, 2) is -3
        whole = abs(a) // abs(b) * (1 if (a < 0) == (b < 0) else -1)
        return whole if name == "div" else a - b * whole
    if name == "div":
        return a / b
    import math
    return math.fmod(a, b)


def _px_int(v):
    if isinstance(v, str):
        try:
            return int(v)
        except ValueError:
            v = float(v)
    if v != int(v):
        raise PipelineExprError(f"int() can't make a whole number of {v!r}")
    return int(v)


def _px_bool(v):
    if isinstance(v, str) and v.strip().lower() in ("true", "false"):
        return v.strip().lower() == "true"
    if v is None or isinstance(v, str):
        raise PipelineExprError(f"bool() can't read {v!r}; text must be 'true' or 'false'")
    return bool(v)


def _px_order(v):
    """What greater() and less() compare: text goes by letter first, then accent, then lower case before upper case."""
    if not isinstance(v, str):
        return v
    import unicodedata
    plain = unicodedata.normalize("NFKD", v).lower()
    return ("".join(c for c in plain if not unicodedata.combining(c)), plain, v.swapcase())


def _px_case(s, upper: bool) -> str:
    """Letter by letter, as .NET does: a letter with no one-letter counterpart stays ('\u00df')."""
    made = ((c, c.upper() if upper else c.lower()) for c in str(s))
    return "".join(new if len(new) == 1 and c not in "\u0131\u0130" else c for c, new in made)


def _px_substring(s, start, n=None) -> str:
    s = str(s)
    end = len(s) if n is None else start + n
    if start < 0 or start >= len(s) or end < start or end > len(s):
        raise PipelineExprError(f"substring() from {start} to {end} is outside a text of {len(s)} characters")
    return s[start:end]


def _px_binary(data, kind: str = "application/octet-stream") -> dict:
    return {"$content-type": kind, "$content": _b64.b64encode(data if isinstance(data, bytes) else str(data).encode()).decode()}


_XML_TYPE = "application/xml;charset=utf-8"


def _px_xml(v) -> dict:
    import xml.etree.ElementTree as ET
    if isinstance(v, dict) and "$content" not in v:       # json -> xml: {"r": {"@id": 1, "n": [1, 2]}}
        if len(v) != 1:
            raise PipelineExprError("xml() needs an object with exactly one property, the root element")

        def build(name, value):
            el = ET.Element(name)
            for k, x in (value.items() if isinstance(value, dict) else [("#text", value)]):
                if k.startswith("@"):
                    el.set(k[1:], _px_string(x))
                elif k == "#text":
                    el.text = _px_string(x) or None
                else:
                    el.extend(build(k, one) for one in (x if isinstance(x, list) else [x]))
            return el
        (root, value), = v.items()
        return _px_binary(ET.tostring(build(root, value), encoding="unicode"), _XML_TYPE)
    text = _px_string(v)
    ET.fromstring(text)                                   # raises when it isn't XML
    return _px_binary(text, _XML_TYPE)


def _px_json(v):
    if isinstance(v, dict) and str(v.get("$content-type", "")).startswith("application/xml"):
        import xml.etree.ElementTree as ET

        def read(el):
            out: dict = {"@" + k: x for k, x in el.attrib.items()}
            for child in el:
                value = read(child)
                if child.tag in out:
                    out[child.tag] = (out[child.tag] if isinstance(out[child.tag], list) else [out[child.tag]]) + [value]
                else:
                    out[child.tag] = value
            text = (el.text or "").strip()
            if not out:
                return text or None
            return {**out, "#text": text} if text else out
        root = ET.fromstring(_px_string(v))
        return {root.tag: read(root)}
    return _json.loads(v) if isinstance(v, str) else v


def _px_xpath(v, path):
    try:
        from lxml import etree
    except ImportError:
        raise PipelineExprError("xpath() needs the lxml package (pip install lxml)") from None
    if not isinstance(v, dict):
        raise PipelineExprError("xpath() reads the result of xml(), e.g. xpath(xml(...), '/a/b')")
    found = etree.fromstring(_px_string(v).encode(), etree.XMLParser(resolve_entities=False, no_network=True)).getroottree().xpath(path)
    if not isinstance(found, list):
        return str(found) if isinstance(found, str) else found
    return [str(x) if isinstance(x, str) else _px_binary(etree.tostring(x, with_tail=False, encoding="unicode"), _XML_TYPE) for x in found]


# ADF function names (lower-cased) -> implementation. pipeline(), activity(), variables(), item() and env() are
# handled by the evaluator because they read run state.
_PX_FUNCS = {
    "equals": lambda a, b: a == b, "not": lambda a: not _truthy(a), "and": lambda *a: all(_truthy(x) for x in a),
    "or": lambda *a: any(_truthy(x) for x in a), "greater": lambda a, b: _px_order(a) > _px_order(b), "greaterorequals": lambda a, b: _px_order(a) >= _px_order(b),
    "less": lambda a, b: _px_order(a) < _px_order(b), "lessorequals": lambda a, b: _px_order(a) <= _px_order(b),
    **{n: (lambda a, b, n=n: _px_math(n, a, b)) for n in ("add", "sub", "mul", "div", "mod")},
    "concat": lambda *a: "".join(_px_string(x) for x in a),   # always text; union() joins arrays
    "string": _px_string, "int": _px_int, "float": float, "bool": _px_bool,
    "json": _px_json, "xml": _px_xml, "xpath": _px_xpath,
    "length": len, "empty": lambda c: c is None or len(c) == 0, "first": lambda c: c[0] if len(c) else None,
    "last": lambda c: c[-1] if len(c) else None, "contains": lambda c, v: (str(v) in c) if isinstance(c, str) else (_ci_key(c, v) in c) if isinstance(c, dict) else (v in c),
    "startswith": lambda s, p: str(s).lower().startswith(str(p).lower()), "endswith": lambda s, p: str(s).lower().endswith(str(p).lower()),
    "tolower": lambda s: _px_case(s, False), "toupper": lambda s: _px_case(s, True), "trim": lambda s: str(s).strip(),
    "substring": _px_substring,
    "replace": lambda s, a, b: str(s).replace(a, b), "split": lambda s, sep: str(s).split(sep) if sep else [str(s)],
    "join": lambda a, sep: sep.join(_px_string(x) for x in a), "indexof": lambda s, v: str(s).lower().find(str(v).lower()),
    "lastindexof": lambda s, v: str(s).lower().rfind(str(v).lower()), "coalesce": lambda *a: next((x for x in a if x is not None), None),
    "createarray": lambda *a: list(a), "array": lambda v: [v], "union": _px_union,
    "intersection": lambda first, *rest: [x for x in first if all(x in o for o in rest)],
    "take": lambda c, n: c[:n], "skip": lambda c, n: c[n:], "range": lambda start, n: list(range(start, start + n)),
    "min": lambda *a: min(a[0]) if len(a) == 1 and isinstance(a[0], list) else min(a),
    "max": lambda *a: max(a[0]) if len(a) == 1 and isinstance(a[0], list) else max(a),
    "utcnow": lambda fmt=None: _net_format(datetime.now(timezone.utc), fmt),
    "formatdatetime": lambda v, fmt=None: _net_format(_parse_dt(v), fmt),
    "adddays": lambda v, n, fmt=None: _shift_dt(v, timedelta(days=n), fmt),
    "addhours": lambda v, n, fmt=None: _shift_dt(v, timedelta(hours=n), fmt),
    "addminutes": lambda v, n, fmt=None: _shift_dt(v, timedelta(minutes=n), fmt),
    "addseconds": lambda v, n, fmt=None: _shift_dt(v, timedelta(seconds=n), fmt),
    "startofday": lambda v, fmt=None: _net_format(_parse_dt(v).start(hour=0), fmt),
    "addtotime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(v, n, unit), fmt),
    "subtractfromtime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(v, -n, unit), fmt),
    "getfuturetime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), n, unit), fmt),
    "getpasttime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), -n, unit), fmt),
    "startofhour": lambda v, fmt=None: _net_format(_parse_dt(v).start(), fmt),
    "startofmonth": lambda v, fmt=None: _net_format(_parse_dt(v).start(day=1, hour=0), fmt),
    "dayofyear": lambda v: _parse_dt(v).d.timetuple().tm_yday, "ticks": _ticks,
    "rand": lambda lo, hi: __import__("random").randrange(int(lo), int(hi)),
    "datauri": lambda s: "data:text/plain;charset=utf-8;base64," + _b64.b64encode(str(s).encode()).decode(),
    "datauritostring": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "dayofmonth": lambda v: _parse_dt(v).d.day, "dayofweek": lambda v: (_parse_dt(v).d.weekday() + 1) % 7,
    "guid": lambda fmt="D": uuid.uuid4().hex if str(fmt).upper() == "N" else str(uuid.uuid4()),
    "base64": lambda s: _b64.b64encode(str(s).encode()).decode(), "base64tostring": lambda s: _b64.b64decode(s).decode(),
    **dict.fromkeys(("uricomponent", "encodeuricomponent"), lambda s: urllib.parse.quote(str(s), safe="")),
    **dict.fromkeys(("uricomponenttostring", "decodeuricomponent"), lambda s: urllib.parse.unquote(str(s))),
    "decodebase64": lambda s: _b64.b64decode(s).decode(), "decodedatauri": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "binary": _px_binary, "base64tobinary": lambda s: _px_binary(_b64.b64decode(s)),
    "datauritobinary": lambda s: _px_binary(_b64.b64decode(str(s).split(",", 1)[1]), str(s)[5:].split(";", 1)[0]),
    "uricomponenttobinary": lambda s: _px_binary(urllib.parse.unquote(str(s))),
    "convertfromutc": _from_utc, "converttoutc": _to_utc, "converttimezone": lambda v, a, b, fmt=None: _from_utc(v if _parse_dt(v).zone else _to_utc(v, a), b, fmt),
}
_PX_STATEFUL = {"pipeline", "trigger", "activity", "variables", "item", "env", "if"}


def _px_eval(node, run, scope):
    kind = node[0]
    if kind == "lit":
        return node[1]
    if kind == "get":
        return _px_get(_px_eval(node[1], run, scope), _px_eval(node[2], run, scope), node[3])
    name, args = node[1], node[2]
    if name == "if":                                      # lazy, so the untaken branch may reference what does not exist
        if len(args) != 3:
            raise PipelineExprError("if() takes 3 arguments")
        return _px_eval(args[1] if _truthy(_px_eval(args[0], run, scope)) else args[2], run, scope)
    vals = [_px_eval(a, run, scope) for a in args]
    if name == "pipeline":
        return run.pipeline_object()
    if name == "trigger":                                 # a Dagster run is the trigger: its start time, no trigger outputs
        return {"startTime": run.trigger_time, "scheduledTime": run.trigger_time, "name": "Manual", "outputs": {}}
    if name == "activity":
        return scope.activity(vals[0])
    if name == "variables":
        return run.var(vals[0])
    if name == "item":
        return scope.item()
    if name == "env":
        if len(vals) > 1:                                 # env('NAME', default): the default when unset or empty
            return os.environ.get(vals[0]) or vals[1]
        if vals[0] not in os.environ:
            raise PipelineExprError(f"environment variable {vals[0]!r} is not set")
        return os.environ[vals[0]]
    fn = _PX_FUNCS.get(name)
    if fn is None:
        raise PipelineExprError(f"unknown function {name}()")
    try:
        return fn(*vals)
    except PipelineExprError:
        raise
    except Exception as e:                                # noqa: BLE001 - re-raised with the function named
        raise PipelineExprError(f"{name}() failed: {e}") from e


def _resolve(value, run, scope):
    """Evaluate the pipeline expressions in a step field: '@expr' -> its value, 'a @{x} b' -> a string, '@@x' -> '@x'."""
    if isinstance(value, str):
        if value.startswith("@@"):
            return value[1:]
        if value.startswith("@") and not value.startswith("@{"):
            return _px_eval(_px_compile(value[1:]), run, scope)
        if "@{" in value:
            return "".join(t if k == "text" else _px_string(_px_eval(_px_compile(t), run, scope)) for k, t in _split_interp(value))
        return value
    if isinstance(value, list):
        return [_resolve(v, run, scope) for v in value]
    if isinstance(value, dict):
        return {k: _resolve(v, run, scope) for k, v in value.items()}
    return value


def _check_px(value, where: str):
    """Parse (not evaluate) every pipeline expression in a field, so a typo fails at load time (dg check defs)."""
    try:
        if isinstance(value, str):
            if value.startswith("@") and not value.startswith(("@@", "@{")):
                _px_compile(value[1:])
            elif "@{" in value:
                for k, t in _split_interp(value):
                    if k == "expr":
                        _px_compile(t)
        elif isinstance(value, list):
            for v in value:
                _check_px(v, where)
        elif isinstance(value, dict):
            for v in value.values():
                _check_px(v, where)
    except PipelineExprError as e:
        raise ValueError(f"{where}: {e}") from None


# ---- SQL text --------------------------------------------------------------------------------------------------

def _sql_literal(v, style: str = "safe") -> str:
    """A value as a SQL literal. Strings are quoted for the engine's SQL dialect (`style`):
    - "standard": '' for a quote (DuckDB, Postgres, SQL Server: a backslash is an ordinary character).
    - "backslash": \\ and \' (Spark / Databricks SQL, BigQuery: a backslash escapes the next character).
    - "safe" (the default, also for a database the engine cannot see): \\ and ''. It cannot be escaped out of in either
      kind of dialect (Snowflake and MySQL read it exactly); a backslash in the value is doubled on a standard one.
    Doubling quotes alone is not enough where a backslash escapes: \' would end the string early."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return ", ".join(_sql_literal(x, style) for x in v)   # for IN (@{...})
    s = str(v)
    if style == "standard":
        return "'" + s.replace("'", "''") + "'"
    s = s.replace("\\", "\\\\")
    return "'" + (s.replace("'", "\\'") if style == "backslash" else s.replace("'", "''")) + "'"


def _in_sql_string(text: str) -> bool:
    """True when SQL text ends inside a '...' string literal, so a value spliced in there needs escaping but no quotes of
    its own. Comments and "..." / [...] / `...` names are skipped. False when unsure (a backslash before a quote is an
    escape in some dialects only): the value is then quoted, which can fail to parse but cannot inject."""
    i, n, inside = 0, len(text), False
    while i < n:
        ch = text[i]
        if inside:
            if ch == "\\" and text[i + 1:i + 2] == "'":
                return False
            if ch == "'":
                inside = False
        elif ch == "'":
            inside = True
        elif text.startswith("--", i):
            j = text.find("\n", i)
            if j < 0:
                return False
            i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i)
            if j < 0:
                return False
            i = j + 1
        elif ch in '"[`':
            j = text.find("]" if ch == "[" else ch, i + 1)
            if j < 0:
                return False
            i = j
        i += 1
    return inside


def _splice_sql(value: str, run, scope, style: str) -> str:
    out, seen = [], ""                                    # seen: the text written so far, without the values
    for k, t in _split_interp(value):
        if k == "text":
            out.append(t)
            seen += t
            continue
        v = _px_eval(_px_compile(t), run, scope)
        if _in_sql_string(seen):                          # ADF's own spelling: '@{x}' or '%@{x}%'
            out.append(_sql_literal(_px_string(v), style)[1:-1] if v is not None else "")
        else:
            out.append(_sql_literal(v, style))
            seen += "0"
    return "".join(out)


def _resolve_sql(value, run, scope, style=None):
    """Like _resolve, for fields that hold SQL text (a predicate, an expression, a query): each '@{...}' becomes a SQL
    literal ('O''Brien', 42, NULL, a list for IN (...)), so a parameter cannot inject SQL; already inside quotes
    ('@{x}', '%@{x}%') it is escaped and keeps those quotes. A whole-field '@expr' is
    evaluated as usual: that is SQL text you chose to compute. Strings are quoted in the engine's style
    (engine.sql_string_style, default "safe"; see _sql_literal)."""
    style = style or getattr(run.engine, "sql_string_style", "safe")
    if isinstance(value, str) and "@{" in value and not value.startswith("@@"):
        return _splice_sql(value, run, scope, style)
    if isinstance(value, list):
        return [_resolve_sql(v, run, scope, style) for v in value]
    if isinstance(value, dict):
        return {k: _resolve_sql(v, run, scope, style) for k, v in value.items()}
    return _resolve(value, run, scope)


# ---- steps ------------------------------------------------------------------------------------------------------

CONDITIONS = {"succeeded": "Succeeded", "failed": "Failed", "completed": "Completed", "skipped": "Skipped"}
CONTROL_OPS = {"filter", "foreach", "if", "switch", "until", "set_variable", "append_variable", "fail", "wait", "execute_pipeline"}
DATA_OPS = {"data", "copy", "write", "lookup", "get_metadata", "invoke_component", "call_resource", "call_python"}
ASSET_KEY_OPS = {"copy", "write", "invoke_component", "call_resource", "call_python"}      # steps whose asset_key becomes an asset
MARKS = {"succeeded": "Succeeded", "failed": "Failed", "skipped": "Skipped"}
_REQUIRED = {
    "filter": ("items", "condition"), "foreach": ("items", "steps"), "if": ("condition",), "switch": ("expression",),
    "until": ("condition", "steps"), "set_variable": ("variable", "value"), "append_variable": ("variable", "value"),
    "fail": ("message",), "wait": ("seconds",), "data": (), "copy": ("source", "sink"), "write": ("input",), "lookup": (), "get_metadata": ("path",), "execute_pipeline": ("pipeline",),
    "invoke_component": ("component_type",), "call_resource": ("resource_key", "method"), "call_python": ("function",),
}
_NESTED = {"foreach": ("steps",), "until": ("steps",), "if": ("if_true", "if_false"), "switch": ("default",)}

# Keys of a data source spec that hold SQL text ('@{...}' in them becomes a SQL literal).
_SQL_SOURCE_KEYS = ("query", "sql")


def _resolve_source(src, run, scope):
    """Resolve a data source spec: SQL text in it ('query' / 'sql') gets SQL literals, everything else resolves as usual."""
    if not isinstance(src, dict):
        return _resolve(src, run, scope)
    style = "safe" if src.get("resource_key") or src.get("url_env_var") else None    # SQL for another database: its dialect is unknown here
    return {k: (_resolve_sql(v, run, scope, style) if k in _SQL_SOURCE_KEYS else _resolve(v, run, scope)) for k, v in src.items()}


def _norm_deps(raw, where: str):
    """depends_on: 'A' | ['A', {step: B, conditions: [Failed]}] | {A: Succeeded, B: [Failed, Skipped]} -> [(name, [conds])]."""
    if raw is None:
        return []
    items = list(raw.items()) if isinstance(raw, dict) else ([raw] if isinstance(raw, str) else list(raw))
    out = []
    for it in items:
        if isinstance(it, tuple):
            name, conds = it
        elif isinstance(it, str):
            name, conds = it, ["Succeeded"]
        elif isinstance(it, dict):
            name = it.get("step") or it.get("activity")
            conds = it.get("conditions", it.get("condition", ["Succeeded"]))
        else:
            raise ValueError(f"{where}: cannot read depends_on entry {it!r}")
        conds = [conds] if isinstance(conds, str) else list(conds)
        try:
            conds = [CONDITIONS[str(c).lower()] for c in conds]
        except KeyError:
            raise ValueError(f"{where}: depends_on conditions must be Succeeded, Failed, Completed or Skipped, got {conds!r}") from None
        out.append((str(name), conds))
    return out


def _switch_cases(step) -> list:
    cases = step.get("cases") or []
    if isinstance(cases, dict):
        return [(str(k), v or []) for k, v in cases.items()]
    return [(_px_string(c.get("value")), c.get("steps") or []) for c in cases]


def normalize_steps(steps, variables: dict, seen: Optional[set] = None, path: str = "steps") -> list:
    """Validate a step list (recursively) and return a copy with '_deps' parsed. Raises ValueError with the step's path."""
    seen = set() if seen is None else seen
    out, earlier = [], []
    for i, raw in enumerate(steps or []):
        where = f"{path}[{i}]"
        if not isinstance(raw, dict):
            raise ValueError(f"{where}: a step is a mapping: a data step (id, source, operations) or a step with name and op")
        st = dict(raw)
        if True in st and "expression" not in st:          # YAML 1.1 reads an unquoted `on:` key as True
            st["expression"] = st.pop(True)
        if "op" not in st and st.get("id"):                 # the component's own data step: {id, source, operations}
            st["op"] = "data"
            st.setdefault("name", st["id"])
        if "from" in st and "input" not in st:              # write: `from:` (the sinks: spelling) names the dataset too
            st["input"] = st.pop("from")
        name, op = st.get("name"), str(st.get("op", "")).lower()
        if not name:
            raise ValueError(f"{where}: every step needs a name")
        where = f"{path}[{i}] ({name})"
        if op not in _REQUIRED:
            raise ValueError(f"{where}: unknown op {st.get('op')!r}; ops are {sorted(CONTROL_OPS)} and {sorted(DATA_OPS)}")
        if str(name).lower() in seen:
            raise ValueError(f"{where}: step names must be unique across the whole pipeline")
        seen.add(str(name).lower())
        missing = [f for f in _REQUIRED[op] if st.get(f) in (None, "", [])]
        if missing:
            raise ValueError(f"{where}: op {op} needs {', '.join(missing)}")
        st["op"] = op
        st["_deps"] = _norm_deps(st.get("depends_on"), where)
        state = str(st.get("state") or ("inactive" if _truthy(st.get("inactive", False)) else "active")).lower()
        if state not in ("active", "inactive"):
            raise ValueError(f"{where}: state must be active or inactive, got {st.get('state')!r}")
        mark = str(st.get("on_inactive_mark_as") or "Succeeded").lower()
        if mark not in MARKS:
            raise ValueError(f"{where}: on_inactive_mark_as must be Succeeded, Failed or Skipped")
        st["_inactive"] = MARKS[mark] if state == "inactive" else None
        for dep, _ in st["_deps"]:
            if dep.lower() not in earlier:
                raise ValueError(f"{where}: depends_on {dep!r} is not an earlier step in the same step list")
        if op in ("set_variable", "append_variable") and _ci_key(variables, st["variable"]) not in variables:
            raise ValueError(f"{where}: variable {st['variable']!r} is not declared under variables:")
        if op == "lookup" and not (st.get("input") or st.get("source") or st.get("query")):
            raise ValueError(f"{where}: lookup needs input (a dataset), source (a file or URL) or query (with resource_key)")
        if op == "copy":
            sink = st["sink"]
            if not globals().get("_COPY_STEPS"):
                raise ValueError(f"{where}: copy steps are for pandas_pipeline and polars_pipeline; here use a data step and a write")
            if not isinstance(st["source"], dict) or not isinstance(sink, dict) or not (sink.get("path") or sink.get("table")):
                raise ValueError(f"{where}: copy needs source (as on a data step) and sink with path (a file) or table (a database)")
            if st.get("pre_copy_script") and not sink.get("resource_key"):
                raise ValueError(f"{where}: pre_copy_script runs on the sink's database, so the sink needs table and resource_key")
        if op == "write" and not (st.get("path") or st.get("table")):
            raise ValueError(f"{where}: write needs path (a file) or table (a database)")
        nested = {f: st.get(f) for f in _NESTED.get(op, ())}
        if op == "switch":
            cases = _switch_cases(st)
            st["cases"] = [{"value": v, "steps": normalize_steps(s, variables, seen, f"{where}.cases[{v}]")} for v, s in cases]
        for f, sub in nested.items():
            st[f] = normalize_steps(sub or [], variables, seen, f"{where}.{f}")
        for f, v in st.items():
            if f in nested or (isinstance(f, str) and f.startswith("_")) or f in ("cases", "name", "op", "depends_on", "id"):
                continue
            _check_px(v, f"{where}.{f}")
        earlier.append(str(name).lower())
        out.append(st)
    return out


def _met(statuses: dict, deps) -> bool:
    for name, conds in deps:
        s = statuses.get(_ci_key(statuses, name))
        if not any(c == s or (c == "Completed" and s in ("Succeeded", "Failed")) for c in conds):
            return False
    return True


def _scope_failure(steps, statuses) -> Optional[str]:
    """ADF's rule for whether a step list failed: judge every leaf (a step nothing depends on); a skipped leaf is judged
    by its parents instead. So a lone 'Failed' handler makes the list succeed (try/catch), while a failed step whose
    'Succeeded' follower was skipped fails it. Returns the name of the failed step that decides it, or None."""
    parents = {st["name"]: [d for d, _ in st["_deps"]] for st in steps}
    depended = {d.lower() for ps in parents.values() for d in ps}

    def verdict(n, seen):
        if n in seen:
            return None
        seen.add(n)
        s = statuses.get(_ci_key(statuses, n))
        if s == "Failed":
            return _ci_key(statuses, n)
        if s == "Skipped":
            for p in parents.get(_ci_key(parents, n), []):
                r = verdict(p, seen)
                if r:
                    return r
        return None

    for st in steps:
        if st["name"].lower() not in depended:
            r = verdict(st["name"], set())
            if r:
                return r
    return None


_NO_ITEM = object()


class Scope:
    """One step list's outputs/statuses. A foreach/until iteration and an if/switch branch get a child scope, so
    activity() resolves inside it first (ADF's per-iteration outputs). Datasets made in an iteration stay in it;
    datasets made in an if/switch branch or an until loop are published to the parent."""

    def __init__(self, parent: "Optional[Scope]" = None, item=_NO_ITEM, path: str = "", share_datasets: bool = False):
        self.parent, self._item, self.path = parent, item, path
        self.outputs: Dict[str, Any] = {}
        self.statuses: Dict[str, str] = {}
        self.errors: Dict[str, str] = {}
        self.datasets: Dict[str, Any] = parent.datasets if (share_datasets and parent is not None) else {}

    def activity(self, name):
        s = self
        while s is not None:
            k = _ci_key(s.statuses, name)
            if k in s.statuses:
                err = s.errors.get(k, "")
                return {"output": s.outputs.get(k, {}), "status": s.statuses[k], "error": {"message": err, "errorCode": "StepFailed" if err else ""}}
            s = s.parent
        raise PipelineExprError(f"step {name!r} has not run in this scope (steps inside a foreach/if are only visible within it)")

    def item(self):
        s = self
        while s is not None:
            if s._item is not _NO_ITEM:
                return s._item
            s = s.parent
        raise PipelineExprError("item() is only defined inside filter and foreach")

    def dataset(self, name):
        s = self
        while s is not None:
            k = _ci_key(s.datasets, name)
            if k in s.datasets:
                return s.datasets[k]
            s = s.parent
        raise PipelineExprError(f"no dataset named {name!r} (a data step's dataset is named after its id, or its 'as:')")

    def visible_datasets(self) -> Dict[str, Any]:
        """Every dataset this scope can see, inner names winning: what a data step's ref / join / sql can name."""
        chain, s = [], self
        while s is not None:
            chain.append(s.datasets)
            s = s.parent
        out: Dict[str, Any] = {}
        for d in reversed(chain):
            out.update(d)
        return out


class Run:
    """State of one pipeline run: parameters, variables, the step log and the writes."""

    def __init__(self, name: str, params: dict, variables: dict, engine, log, run_id: str, resources=None):
        self.name, self.params, self.vars, self.engine, self.log, self.run_id = name, params, dict(variables), engine, log, run_id
        self.resources = resources
        self.trigger_time = _net_format(datetime.now(timezone.utc), None)
        self.lock = threading.RLock()
        self.records: List[dict] = []
        self.writes: List[dict] = []
        self.pipelines: Dict[str, dict] = {}                # name -> normalized child pipeline, for execute_pipeline
        self.global_params: Dict[str, Any] = {}
        self.parent: Optional[tuple] = None                 # (pipeline name, run id) of the execute_pipeline caller
        self.depth = 0
        self.extra: Dict[str, Any] = {}                     # engine additions to pipeline(), e.g. partitionKey

    def pipeline_object(self):
        return {"parameters": self.params, "RunId": self.run_id, "Pipeline": self.name, "TriggerTime": self.trigger_time,
                "TriggerType": "PipelineActivity" if self.parent else "Manual", "TriggerName": "Manual", "DataFactory": "dagster",
                "GroupId": self.run_id, "globalParameters": self.global_params,
                "TriggeredByPipelineName": self.parent[0] if self.parent else None,
                "TriggeredByPipelineRunId": self.parent[1] if self.parent else None, **self.extra}

    def child(self, name: str, params: dict, variables: dict) -> "Run":
        c = Run(name, params, variables, self.engine, self.log, str(uuid.uuid4()), resources=self.resources)
        c.lock, c.records, c.writes = self.lock, self.records, self.writes        # one step log and write list per Dagster run
        c.pipelines, c.global_params, c.parent, c.depth = self.pipelines, self.global_params, (self.name, self.run_id), self.depth + 1
        c.extra = self.extra
        return c

    def var(self, name):
        k = _ci_key(self.vars, name)
        if k not in self.vars:
            raise PipelineExprError(f"no variable {name!r}")
        return self.vars[k]

    def set_var(self, name, value):
        with self.lock:
            self.vars[_ci_key(self.vars, name)] = value

    def append_var(self, name, value):
        with self.lock:
            k = _ci_key(self.vars, name)
            cur = self.vars.get(k)
            self.vars[k] = (cur if isinstance(cur, list) else ([] if cur in (None, "") else [cur])) + [value]

    def record(self, **row):
        with self.lock:
            self.records.append(row)


def _with_timeout(fn, seconds, *args):
    """ADF's activity policy timeout. The step fails at the deadline; Python cannot kill the thread, so the work
    itself may finish in the background."""
    pool = ThreadPoolExecutor(max_workers=1)
    fut = pool.submit(fn, *args)
    try:
        return fut.result(timeout=seconds)
    except TimeoutError:
        raise PipelineFail(f"step timed out after {seconds:g}s", "ActivityTimeout") from None
    except Exception as e:                                  # concurrent.futures.TimeoutError is TimeoutError on 3.11+
        if type(e).__name__ == "TimeoutError":
            raise PipelineFail(f"step timed out after {seconds:g}s", "ActivityTimeout") from None
        raise
    finally:
        pool.shutdown(wait=False)


def run_steps(run: Run, scope: Scope, steps: list) -> None:
    """Run a step list in order, honouring depends_on conditions and per-step retry, then decide by ADF's leaf rule
    whether the list failed (raising the deciding step's error)."""
    failures: Dict[str, BaseException] = {}
    for st in steps:
        name, op = st["name"], st["op"]
        label = scope.path + name
        if st.get("_inactive"):                             # ADF "state": "Inactive": not run, marked as onInactiveMarkAs
            mark = st["_inactive"]
            scope.statuses[name] = mark
            scope.outputs[name] = {}
            if mark == "Failed":
                scope.errors[name] = f"inactive step {name} is marked Failed"
                failures[name] = PipelineFail(scope.errors[name], "InactiveMarkedFailed")
            run.record(step=label, op=op, status=f"{mark} (inactive)", ms=0, rows=None, error="")
            run.log(f"{label}: inactive, marked {mark}")
            continue
        if not _met(scope.statuses, st["_deps"]):
            scope.statuses[name] = "Skipped"
            run.record(step=label, op=op, status="Skipped", ms=0, rows=None, error="")
            run.log(f"{label}: Skipped")
            continue
        retries = int(st.get("retry") or 0)
        interval = float(st.get("retry_interval_seconds", 30) or 0)
        for attempt in range(retries + 1):
            t0 = time.monotonic()
            try:
                timeout = st.get("timeout_seconds") if op != "until" else None
                out = _with_timeout(OPS[op], float(_resolve(timeout, run, scope)), run, scope, st) if timeout else OPS[op](run, scope, st)
                out = out if out is not None else {}
                scope.outputs[name] = out
                scope.statuses[name] = "Succeeded"
                run.record(step=label, op=op, status="Succeeded", ms=int((time.monotonic() - t0) * 1000),
                           rows=out.get("rowCount", out.get("rowsWritten")) if isinstance(out, dict) else None, error="")
                run.log(f"{label}: Succeeded")
                break
            except Exception as e:                          # noqa: BLE001 - recorded; the leaf rule decides below
                if attempt < retries and not isinstance(e, PipelineFail):
                    run.log(f"{label}: failed ({e}); retry {attempt + 1}/{retries} in {interval:g}s")
                    time.sleep(interval)
                    continue
                scope.statuses[name] = "Failed"
                scope.errors[name] = str(e)
                failures[name] = e
                run.record(step=label, op=op, status="Failed", ms=int((time.monotonic() - t0) * 1000), rows=None, error=str(e)[:500])
                run.log(f"{label}: Failed: {e}")
                break
    decided = _scope_failure(steps, scope.statuses)
    if decided:
        raise failures[decided]


def _as_list(v) -> list:
    if v is None:
        return []
    if isinstance(v, list):
        return v
    if isinstance(v, str) and v.strip().startswith("["):
        return _json.loads(v)
    raise PipelineExprError(f"items must be an array, got {type(v).__name__}")


def _op_filter(run, scope, st):
    items = _as_list(_resolve(st["items"], run, scope))
    kept = [it for it in items if _truthy(_resolve(st["condition"], run, Scope(scope, item=it)))]
    return {"ItemsCount": len(items), "FilteredItemsCount": len(kept), "Value": kept}


def _op_foreach(run, scope, st):
    items = _as_list(_resolve(st["items"], run, scope))
    sequential = _truthy(st.get("sequential", False))
    batch = max(1, min(int(st.get("batch_count") or 20), 50))
    errors: List[BaseException] = []

    def one(i, it):
        run_steps(run, Scope(scope, item=it, path=f"{scope.path}{st['name']}[{i}]/"), st["steps"])

    if sequential or batch == 1 or len(items) <= 1:
        for i, it in enumerate(items):
            try:
                one(i, it)
            except Exception as e:                          # noqa: BLE001 - every iteration runs, as in ADF
                errors.append(e)
    else:
        with ThreadPoolExecutor(max_workers=batch) as pool:
            for f in [pool.submit(one, i, it) for i, it in enumerate(items)]:
                try:
                    f.result()
                except Exception as e:                      # noqa: BLE001
                    errors.append(e)
    if errors:
        raise PipelineExprError(f"{len(errors)} of {len(items)} iterations failed; first: {errors[0]}") if len(errors) > 1 else errors[0]
    return {"ItemsCount": len(items)}


def _op_if(run, scope, st):
    branch = "if_true" if _truthy(_resolve(st["condition"], run, scope)) else "if_false"
    run_steps(run, Scope(scope, path=f"{scope.path}{st['name']}.{branch}/", share_datasets=True), st.get(branch) or [])
    return {"branch": branch}


def _op_switch(run, scope, st):
    value = _resolve(st["expression"], run, scope)
    key = _px_string(value)
    same = (lambda text: text.lower() == key.lower()) if isinstance(value, bool) else key.__eq__   # a case for true may be written 'true'
    case = next((c for c in st["cases"] if same(c["value"])), None)
    steps, label = (case["steps"], case["value"]) if case else (st.get("default") or [], "default")
    run_steps(run, Scope(scope, path=f"{scope.path}{st['name']}[{label}]/", share_datasets=True), steps)
    return {"case": label}


def _op_until(run, scope, st):
    timeout = float(st.get("timeout_seconds") or 3600)
    max_iter = int(st.get("max_iterations") or 1000)
    start, n = time.monotonic(), 0
    while True:
        n += 1
        child = Scope(scope, path=f"{scope.path}{st['name']}[{n - 1}]/", share_datasets=True)
        try:
            run_steps(run, child, st["steps"])
        except PipelineFail:
            raise
        except Exception as e:                              # noqa: BLE001 - ADF's Until evaluates its condition and goes on
            if _truthy(st.get("fail_on_error", False)):
                raise
            run.log(f"{scope.path}{st['name']}: iteration {n} failed ({e}); the loop continues")
        if _truthy(_resolve(st["condition"], run, child)):
            return {"Iterations": n}
        if n >= max_iter:
            raise PipelineFail(f"until {st['name']}: condition still false after {max_iter} iterations", "UntilMaxIterations")
        if time.monotonic() - start > timeout:
            raise PipelineFail(f"until {st['name']}: timed out after {timeout:g}s", "UntilTimeout")
        if st.get("interval_seconds"):
            time.sleep(float(_resolve(st["interval_seconds"], run, scope)))


def _op_set_variable(run, scope, st):
    value = _resolve(st["value"], run, scope)
    run.set_var(st["variable"], value)
    return {"value": value}


def _op_append_variable(run, scope, st):
    value = _resolve(st["value"], run, scope)
    run.append_var(st["variable"], value)
    return {"value": value}


def _op_fail(run, scope, st):
    raise PipelineFail(_px_string(_resolve(st["message"], run, scope)), _px_string(_resolve(st.get("error_code", ""), run, scope)))


def _op_wait(run, scope, st):
    seconds = float(_resolve(st["seconds"], run, scope))
    time.sleep(seconds)
    return {"seconds": seconds}


def _frame_out(run, scope, st, frame):
    frame = run.engine.as_frame(frame)                  # e.g. a pandas result on the polars engine
    scope.datasets[st.get("as") or st["name"]] = frame
    return {"rowCount": run.engine.count(frame), "columns": run.engine.columns(frame)}


def _op_data(run, scope, st):
    """The component's own data step ({id, source, operations}), run by the engine on the datasets this scope sees."""
    return _frame_out(run, scope, st, run.engine.data_step(run, scope, st))


def _op_write(run, scope, st):
    spec = _resolve({k: v for k, v in st.items() if not k.startswith("_") and k not in ("depends_on", "input")}, run, scope)
    frame = scope.dataset(_resolve(st["input"], run, scope))
    info = dict(run.engine.write(frame, spec, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return info


def _op_get_metadata(run, scope, st):
    """ADF GetMetadata on a file or folder (a local path or an fsspec URL; cloud credentials come from the environment, as
    for file sources). Output: exists, itemName, itemType (File | Folder), size, lastModified and childItems ([{name, type}],
    sorted by name). A missing path gives {exists: false}, and fails when `field_list` is set without 'exists'."""
    path = _px_string(_resolve(st["path"], run, scope))
    fields = _resolve(st.get("field_list") or [], run, scope)
    fields = [str(f).lower() for f in ([fields] if isinstance(fields, str) else fields)]

    def item(name, folder):
        return {"name": name, "type": "Folder" if folder else "File"}

    def stamp(v):
        if v is None:
            return None
        if isinstance(v, (int, float)):
            v = datetime.fromtimestamp(v, timezone.utc)
        return v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(v, datetime) else str(v)

    if "://" in path:
        import fsspec
        fs, root = fsspec.core.url_to_fs(path)
        found = fs.exists(root)
        folder = found and fs.isdir(root)
        info = fs.info(root) if found and not folder else {}
        size, changed = info.get("size"), next((info[k] for k in ("last_modified", "LastModified", "updated", "mtime") if info.get(k)), None)
        base = root.rstrip("/")
        kids = [item(str(k["name"]).rstrip("/").rsplit("/", 1)[-1], k["type"] == "directory")
                for k in fs.ls(root, detail=True) if str(k["name"]).rstrip("/") != base] if folder else None
    else:
        found, folder = os.path.exists(path), os.path.isdir(path)
        size = os.path.getsize(path) if found and not folder else None
        changed = os.path.getmtime(path) if found else None
        base = path.rstrip("/\\")
        kids = [item(e.name, e.is_dir()) for e in os.scandir(path)] if folder else None
    if not found:
        if fields and "exists" not in fields:
            raise PipelineFail(f"get_metadata: {path} does not exist (add 'exists' to field_list to test for it)", "PathNotFound")
        return {"exists": False}
    if "childitems" in fields and not folder:
        raise PipelineFail(f"get_metadata: childItems needs a folder, and {path} is a file", "NotAFolder")
    out = {"exists": True, "itemName": base.replace("\\", "/").rsplit("/", 1)[-1], "itemType": "Folder" if folder else "File",
           "size": size, "lastModified": stamp(changed), "childItems": sorted(kids, key=lambda k: k["name"]) if kids is not None else None}
    return {k: v for k, v in out.items() if (k.lower() in fields if fields else v is not None)}


def _run_sql_on(resource, key: str, sql: str):
    """Run one SQL text on a database resource (.get_engine(), or .get_connection(): DuckDB or DB-API) and commit."""
    if hasattr(resource, "get_engine"):
        with resource.get_engine().begin() as conn:
            conn.exec_driver_sql(sql)
        return
    if not hasattr(resource, "get_connection"):
        raise PipelineExprError(f"resource {key!r} must expose .get_connection() or .get_engine()")
    with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
        with _CONNECTION_DOOR.opening():
            got = resource.get_connection()
            conn = got.__enter__() if hasattr(got, "__enter__") else got
        if hasattr(got, "__exit__"):
            stack.callback(got.__exit__, None, None, None)
        elif hasattr(got, "close"):
            stack.callback(got.close)
        stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(conn)))  # runs first, then the close
        if hasattr(conn, "exec_driver_sql"):
            conn.exec_driver_sql(sql)
        elif hasattr(conn, "cursor") and not hasattr(conn, "register"):
            conn.cursor().execute(sql)
        else:
            conn.execute(sql)
        if hasattr(conn, "commit") and not hasattr(conn, "register"):
            conn.commit()


def _op_copy(run, scope, st):
    """ADF Copy as one step with one status: read `source`, apply `operations`, run `pre_copy_script` on the sink's
    database, write `sink`. The source is read first, so a failed read leaves the target alone."""
    frame = run.engine.data_step(run, scope, {**st, "id": st["name"]})
    sink = _resolve(st["sink"], run, scope)
    if st.get("pre_copy_script"):
        key = sink["resource_key"]
        _run_sql_on(getattr(run.resources, key), key, _resolve_sql(st["pre_copy_script"], run, scope, "safe"))
    info = dict(run.engine.write(frame, {**sink, "name": st["name"]}, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return {**info, "rowsRead": run.engine.count(frame), "rowsCopied": info["rowsWritten"]}


def _op_lookup(run, scope, st):
    if st.get("input"):
        frame = scope.dataset(_resolve(st["input"], run, scope))
    else:
        style = "safe" if st.get("resource_key") else None   # a query for another database: its dialect is unknown here
        spec = {k: (_resolve_sql(v, run, scope, style) if k == "query" else _resolve_source(v, run, scope) if k == "source" else _resolve(v, run, scope))
                for k, v in st.items() if not k.startswith("_") and k not in ("depends_on",)}
        frame = run.engine.read(spec, run)
    first_only = _truthy(st.get("first_row_only", True))
    rows = run.engine.to_records(frame, 1 if first_only else int(st.get("max_rows") or 5000))
    if first_only:
        if not rows:
            return {"count": 0}                           # ADF: firstRow is absent when nothing came back
        return {"count": 1, "firstRow": rows[0]}
    return {"count": len(rows), "value": rows}


def _op_execute_pipeline(run, scope, st):
    """ADF ExecutePipeline: run a pipeline from `pipelines:` with its own parameters, variables and step scope. It
    always waits (wait_on_completion: false runs it inline too). Output: {pipelineName, pipelineRunId, pipelineReturnValue}."""
    name = _px_string(_resolve(st["pipeline"], run, scope))
    key = _ci_key(run.pipelines, name)
    if key not in run.pipelines:
        raise PipelineExprError(f"no pipeline named {name!r} under pipelines:")
    if run.depth >= 20:
        raise PipelineFail("execute_pipeline nested more than 20 deep", "PipelineDepthExceeded")
    spec = run.pipelines[key]
    given = _resolve(st.get("parameters") or {}, run, scope)
    unknown = [g for g in given if _ci_key(spec["parameters"], g) not in spec["parameters"]]
    if unknown:
        raise PipelineExprError(f"pipeline {key!r} has no parameter(s) {unknown}")
    params = {}
    for p, d in spec["parameters"].items():
        g = _ci_key(given, p)
        if g in given:
            params[p] = coerce_param(given[g], d["type"])
        elif d["default"] is not None or not d["required"]:
            params[p] = d["default"]
        else:
            raise PipelineExprError(f"pipeline {key!r}: parameter {p!r} is required")
    child = run.child(key, params, {v: d["default"] for v, d in spec["variables"].items()})
    top = Scope(path=f"{scope.path}{st['name']}>")
    try:
        run_steps(child, top, spec["steps"])
        ret = {k: _resolve(v, child, top) for k, v in (spec.get("outputs") or {}).items()}
    except Exception as e:                                  # noqa: BLE001
        raise PipelineFail(f"pipeline {key} failed: {e}", getattr(e, "error_code", "") or "ChildPipelineFailed") from e
    return {"pipelineName": key, "pipelineRunId": child.run_id, "pipelineReturnValue": ret}


def _jsonable(v):
    try:
        return _json.loads(_json.dumps(v, default=str))
    except (TypeError, ValueError):
        return str(v)


def _record_asset(run, scope, st):
    """A call with an asset_key (a stored procedure that fills a table) materializes that asset."""
    if st.get("asset_key"):
        run.writes.append({"step": scope.path + st["name"], "asset_key": st["asset_key"]})


def _op_call_resource(run, scope, st):
    """Call a method of a Dagster resource (a registry *_resource component, a warehouse client...). A DataFrame result
    becomes a dataset; anything else is the output's `value`."""
    res = getattr(run.resources, st["resource_key"], None)
    if res is None:
        raise PipelineExprError(f"resource {st['resource_key']!r} is not available to this asset")
    fn = getattr(res, st["method"], None)
    if not callable(fn):
        raise PipelineExprError(f"resource {st['resource_key']!r} has no method {st['method']!r}")
    v = fn(*(_resolve(st.get("args") or [], run, scope)), **(_resolve(st.get("kwargs") or {}, run, scope)))
    _record_asset(run, scope, st)
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    return {"value": _jsonable(v)}


def _op_call_python(run, scope, st):
    """Call a Python function in the user's project (`function: pkg.module:name` or `pkg.module.name`) with resolved `args`
    / `kwargs`, plus `context` ({parameters, variables, run_id, pipeline, log, resources}) when `pass_context: true`.
    `input: <step>` passes that step's rows as the first argument, `inputs: {arg: <step>}` by name, as pandas DataFrames.
    For activities with no step of their own (a converter's generated helper): a DataFrame result becomes a dataset,
    anything else is output.value, and a dict result is also merged into the output (so activity('x').output.<k> works)."""
    import importlib
    ref = _px_string(_resolve(st["function"], run, scope))
    mod_name, _, fn_name = ref.partition(":") if ":" in ref else ref.rpartition(".")
    if not mod_name or not fn_name:
        raise PipelineExprError(f"function must be 'module:name' or 'module.name', got {ref!r}")
    fn = getattr(importlib.import_module(mod_name), fn_name, None)
    if not callable(fn):
        raise PipelineExprError(f"{ref!r} is not a callable")
    kwargs = dict(_resolve(st.get("kwargs") or {}, run, scope))
    frames = [run.engine.to_pandas(scope.dataset(_resolve(st["input"], run, scope)))] if st.get("input") else []
    kwargs.update({k: run.engine.to_pandas(scope.dataset(v)) for k, v in _resolve(st.get("inputs") or {}, run, scope).items()})
    if _truthy(st.get("pass_context", False)):
        kwargs["context"] = {"parameters": run.params, "variables": dict(run.vars), "run_id": run.run_id, "pipeline": run.name,
                             "log": run.log, "resources": run.resources}
    v = fn(*frames, *(_resolve(st.get("args") or [], run, scope)), **kwargs)
    _record_asset(run, scope, st)
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    out = {"value": _jsonable(v)}
    if isinstance(v, dict):
        out.update({k: x for k, x in out["value"].items() if k != "value"})
    return out


def _resolve_component_class(component_type: str):
    """dagster_community_components.<Class> via the installed package's registry (as agentic_pipeline's
    invoke_component does), or any importable module.Class."""
    import importlib
    import importlib.util
    from pathlib import Path
    if component_type.startswith("dagster_community_components."):
        class_name = component_type.rsplit(".", 1)[1]
        import dagster_community_components as dcc
        rel = dcc._CLASS_PATHS.get(class_name)
        if not rel:
            raise PipelineExprError(f"{class_name!r} is not a registered dagster_community_components component")
        pkg = Path(dcc.__file__).resolve().parent
        for root in (pkg, pkg.parent):
            if (root / rel).exists():
                spec = importlib.util.spec_from_file_location(f"_pe_{class_name}", root / rel)
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                return getattr(mod, class_name)
        raise PipelineExprError(f"cannot find {class_name}'s component.py under {pkg}")
    module_path, _, class_name = component_type.rpartition(".")
    if not module_path:
        raise PipelineExprError(f"component_type must be a dotted path, got {component_type!r}")
    cls = getattr(importlib.import_module(module_path), class_name, None)
    if cls is None:
        raise PipelineExprError(f"{class_name!r} not found in {module_path!r}")
    return cls


def _op_invoke_component(run, scope, st):
    """Run an existing registry component's asset function in-process on this pipeline's datasets (no asset is
    registered): component_type, attributes (its own YAML attributes, @expressions allowed), input (one dataset) or
    inputs ({asset input name: dataset}), resources ({its resource key: this asset's resource key}), asset_name
    (when it builds several assets). A DataFrame result becomes this step's dataset."""
    ctype = _px_string(_resolve(st["component_type"], run, scope))
    cls = _resolve_component_class(ctype)
    attrs = dict(_resolve(st.get("attributes") or {}, run, scope))
    fields = getattr(cls, "model_fields", None) or {}
    if "asset_name" in fields:
        attrs.setdefault("asset_name", f"pipeline_step_{st['name']}")
    if "upstream_asset_key" in fields and "upstream_asset_key" not in attrs and not attrs.get("source"):
        attrs["upstream_asset_key"] = "pipeline_engine/unused_upstream"
    assets = [a for a in (cls(**attrs).build_defs(None).assets or []) if hasattr(a, "op")]
    pick = st.get("asset_name")
    if pick:
        assets = [a for a in assets if pick in [k.to_user_string() for k in a.keys]]
    if len(assets) != 1:
        raise PipelineExprError(f"{ctype} built {len(assets)} matching assets; set asset_name to pick one")
    asset = assets[0]
    ins = list(asset.op.ins.keys())
    if st.get("inputs"):
        kwargs = {k: run.engine.to_pandas(scope.dataset(v)) for k, v in _resolve(st["inputs"], run, scope).items()}
    elif st.get("input"):
        if len(ins) != 1:
            raise PipelineExprError(f"{ctype}'s asset takes inputs {ins}: use inputs: {{name: dataset}}")
        kwargs = {ins[0]: run.engine.to_pandas(scope.dataset(_resolve(st["input"], run, scope)))}
    else:
        kwargs = {}
    resources = {k: getattr(run.resources, v) for k, v in (st.get("resources") or {}).items()}
    result = asset(dg.build_asset_context(resources=resources or None), **kwargs)
    metadata = {}
    if hasattr(result, "metadata") and (hasattr(result, "value") or type(result).__name__ == "MaterializeResult"):
        metadata = {k: getattr(v, "value", v) for k, v in (result.metadata or {}).items()}
        result = getattr(result, "value", None)
    if result is not None and run.engine.is_frame(result):
        out = {**_frame_out(run, scope, st, result), "metadata": _jsonable(metadata)}
    else:
        out = {"value": _jsonable(result), "metadata": _jsonable(metadata)}
    if st.get("asset_key"):                               # like write: the invoked component's result is its own asset
        run.writes.append({"step": scope.path + st["name"], "asset_key": st["asset_key"], "component_type": ctype,
                           "rowsWritten": out.get("rowCount", 0)})
    return out


OPS = {
    "execute_pipeline": _op_execute_pipeline, "call_resource": _op_call_resource, "invoke_component": _op_invoke_component,
    "call_python": _op_call_python,
    "filter": _op_filter, "foreach": _op_foreach, "if": _op_if, "switch": _op_switch, "until": _op_until,
    "set_variable": _op_set_variable, "append_variable": _op_append_variable, "fail": _op_fail, "wait": _op_wait,
    "data": _op_data, "copy": _op_copy, "write": _op_write, "lookup": _op_lookup, "get_metadata": _op_get_metadata,
}

_PARAM_TYPES = {"string": "string", "str": "string", "securestring": "string", "int": "int", "integer": "int",
                "float": "float", "number": "float", "double": "float", "bool": "bool", "boolean": "bool",
                "array": "array", "list": "array", "object": "object", "dict": "object", "any": "any"}


def normalize_decls(decls, kind: str) -> Dict[str, dict]:
    """parameters/variables: name -> {type, default, description} or name -> bare default (type inferred)."""
    out = {}
    for name, d in (decls or {}).items():
        if not (isinstance(d, dict) and ({"type", "default", "description"} & set(d))):
            d = {"default": d}
        t = d.get("type")
        if t is None:
            v = d.get("default")
            t = ("bool" if isinstance(v, bool) else "int" if isinstance(v, int) else "float" if isinstance(v, float)
                 else "array" if isinstance(v, list) else "object" if isinstance(v, dict) else "string")
        if str(t).lower() not in _PARAM_TYPES:
            raise ValueError(f"{kind} {name!r}: type must be one of {sorted(set(_PARAM_TYPES.values()))}, got {t!r}")
        out[str(name)] = {"type": _PARAM_TYPES[str(t).lower()], "default": d.get("default"), "description": d.get("description"),
                          "required": d.get("required", "default" not in d)}
    return out


def coerce_param(value, ptype: str):
    if isinstance(value, str) and ptype in ("array", "object"):
        return _json.loads(value) if value.strip() else ([] if ptype == "array" else {})
    return value

def compile_pipeline(component: str, asset_name: str, steps, parameters, variables, pipelines, outputs):
    """Validate a component's pipeline-mode config at load: (parameters, variables, steps, child pipelines). Checks every
    step list, the outputs' expressions, that write asset keys differ from the asset, and that execute_pipeline targets
    exist without a call cycle."""
    variables = normalize_decls(variables, "variable")
    steps = normalize_steps(steps, {k: v["default"] for k, v in variables.items()})
    children = {}
    for name, spec in (pipelines or {}).items():
        if not isinstance(spec, dict) or not spec.get("steps"):
            raise ValueError(f"pipelines.{name}: a child pipeline needs steps")
        cvars = normalize_decls(spec.get("variables"), f"pipelines.{name} variable")
        for k, v in (spec.get("outputs") or {}).items():
            _check_px(v, f"pipelines.{name}.outputs.{k}")
        children[str(name)] = {"parameters": normalize_decls(spec.get("parameters"), f"pipelines.{name} parameter"), "variables": cvars,
                               "steps": normalize_steps(spec["steps"], {k: v["default"] for k, v in cvars.items()}, path=f"pipelines.{name}.steps"),
                               "outputs": spec.get("outputs") or {}}
    for k, v in (outputs or {}).items():
        _check_px(v, f"outputs.{k}")
    every = steps + [s for c in children.values() for s in c["steps"]]
    if asset_name in [st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS]:
        raise ValueError(f"{component}: a write step's asset_key must differ from asset_name")
    calls = {"<main>": steps, **{k: c["steps"] for k, c in children.items()}}
    graph: Dict[str, set] = {}
    for caller, sts in calls.items():
        graph[caller] = set()
        for st in _collect(sts, "pipeline"):
            if st["op"] != "execute_pipeline" or not isinstance(st["pipeline"], str) or st["pipeline"].startswith("@"):
                continue
            target = _ci_key(children, st["pipeline"])
            if target not in children:
                raise ValueError(f"{component}: step {st['name']!r} executes pipeline {st['pipeline']!r}, which is not under pipelines:")
            graph[caller].add(target)

    def visit(n, stack):
        for m in graph.get(n, ()):
            if m in stack:
                raise ValueError(f"{component}: execute_pipeline cycle {' -> '.join([*stack, m])}")
            visit(m, [*stack, m])
    visit("<main>", ["<main>"])
    return normalize_decls(parameters, "parameter"), variables, steps, children


def _config_field(decl: dict):
    t = {"string": dg.String, "int": dg.Int, "float": dg.Float, "bool": dg.Bool, "array": dg.Array(dg.Any),
         "object": dg.Permissive(), "any": dg.Any}[decl["type"]]
    if decl["default"] is not None:
        return dg.Field(t, default_value=decl["default"], description=decl.get("description"))
    return dg.Field(t, is_required=bool(decl["required"]), description=decl.get("description"))


def _steps_markdown(records: List[dict], cap: int = 200) -> str:
    lines = ["| step | op | status | ms | rows | error |", "|---|---|---|---|---|---|"]
    for r in records[:cap]:
        err = (r.get("error") or "").replace("|", "\\|").replace("\n", " ")[:160]
        lines.append(f"| {r['step']} | {r['op']} | {r['status']} | {r['ms']} | {'' if r.get('rows') is None else r['rows']} | {err} |")
    if len(records) > cap:
        lines.append(f"| ... {len(records) - cap} more | | | | | |")
    return "\n".join(lines)


def _collect(steps, key: str) -> List[Any]:
    """Every step (nested ones too) that has `key` set."""
    found = []
    for st in steps:
        if st.get(key):
            found.append(st)
        for f in ("steps", "if_true", "if_false", "default"):
            found += _collect(st.get(f) or [], key)
        for c in st.get("cases") or []:
            found += _collect(c.get("steps") or [], key)
    return found


def _yaml_on_keys(steps):
    """YAML 1.1 reads an unquoted `on:` key (a switch's expression, ADF's name for it) as True; rename it before validation."""
    out = []
    for st in steps:
        if isinstance(st, dict):
            st = {("expression" if k is True else k): v for k, v in st.items()}
            for f in ("steps", "if_true", "if_false", "default"):
                if isinstance(st.get(f), list):
                    st[f] = _yaml_on_keys(st[f])
            cases = st.get("cases")
            if isinstance(cases, list):
                st["cases"] = [{**c, "steps": _yaml_on_keys(c["steps"])} if isinstance(c, dict) and isinstance(c.get("steps"), list) else c for c in cases]
            elif isinstance(cases, dict):
                st["cases"] = {k: _yaml_on_keys(v) if isinstance(v, list) else v for k, v in cases.items()}
        out.append(st)
    return out

# END pipeline-engine interpreter


def _json_value(v):
    """json.dumps default for looked-up rows: a datetime as ISO 8601 with every digit it has and no trailing zeros, which
    SQL Server's DATETIME accepts back; anything else as text."""
    if isinstance(v, datetime):
        head, dot, rest = v.isoformat().partition(".")
        digits = re.match(r"\d*", rest).group(0)
        return head + ("." + digits.rstrip("0") if digits.rstrip("0") else "") + rest[len(digits):]
    return v.isoformat() if isinstance(v, date) else str(v)




# ---- control-flow mode: the warehouse engine behind the interpreter ---------------------------------------------

# Fields of an operation that hold SQL text: '@{...}' in them becomes a SQL literal (see _resolve_sql).
_SQL_OP_FIELDS = {"filter": ("predicate",), "with_columns": ("expressions",), "sql": ("sql",)}
# Top-level fields and step keys that switch the component into control-flow mode.
_ENGINE_FIELDS = ("parameters", "variables", "outputs", "pipelines", "global_parameters")
_ENVELOPE_KEYS = ("op", "depends_on", "retry", "retry_interval_seconds", "timeout_seconds", "state", "inactive", "on_inactive_mark_as")


# BEGIN step previews (engine-neutral; keep identical in every *_pipeline component that carries it)

_PREVIEW_STEPS, _PREVIEW_COLUMNS, _PREVIEW_CELL = 60, 12, 60          # limits, so the metadata stays readable


class StepPreviews:
    """What each step did to the data: rows and columns after its source and after every operation, and sample rows."""

    def __init__(self, engine, rows: int, log=None):
        self.engine, self.rows, self.log = engine, rows, log
        self.stages: Dict[str, List[tuple]] = {}
        self.taken: Dict[str, tuple] = {}

    def _shape(self, frame) -> tuple:
        try:
            return self.engine.count(frame), self.engine.columns(frame)
        except Exception:                                   # noqa: BLE001 - a preview never fails the run
            return None, []

    def stage(self, step: str, label: str, frame, first: bool = False) -> None:
        if first:                                           # a step in a loop runs again: show its last time
            self.stages[step] = []
        self.stages.setdefault(step, []).append((label, *self._shape(frame)))

    def record(self, run, scope, st, stages: List[tuple], frame) -> None:
        """For an engine whose dataset is a query: preview it when the step runs, because a later step can change the
        tables it reads. Only for a dataset the pipeline's top level keeps."""
        while scope.parent is not None and scope.datasets is scope.parent.datasets:
            scope = scope.parent
        if run.depth or scope.parent is not None:
            return
        step = st.get("as") or st["name"]
        for i, (label, f) in enumerate(stages):
            self.stage(step, label, f, first=i == 0)
        self.taken[step] = (frame, self.entry(step, frame))

    def entry(self, step: str, frame) -> dict:
        if step in self.taken and self.taken[step][0] is frame:
            return self.taken[step][1]
        try:
            sample = self.engine.to_records(frame, self.rows) if self.rows else []
        except Exception as e:                              # noqa: BLE001 - a preview never fails the run
            sample = [{"preview": f"not available: {e}"}]
        stages = self.stages.get(step, [])
        rows, columns = stages[-1][1:] if stages and stages[-1][1] is not None else self._shape(frame)
        e = {"step": step, "rows": rows, "columns": columns, "stages": stages, "sample": sample}
        if self.log:
            before = f", from {stages[0][1]}" if len(stages) > 1 else ""
            self.log(f"{step}: {rows} rows{before}, {len(columns)} columns")
        return e


def _md_cell(v) -> str:
    text = "" if v is None else str(v)
    text = text.replace("|", "\\|").replace("\r", " ").replace("\n", " ")
    return text if len(text) <= _PREVIEW_CELL else text[:_PREVIEW_CELL - 3] + "..."


def _md_table(header: list, rows: list) -> List[str]:
    return ["| " + " | ".join(_md_cell(h) for h in header) + " |", "|" + "---|" * len(header),
            *["| " + " | ".join(_md_cell(v) for v in r) + " |" for r in rows]]


def step_previews_markdown(entries: List[dict]) -> str:
    out: List[str] = []
    for e in entries[:_PREVIEW_STEPS]:
        if "note" in e:                                     # a result that isn't a table, such as a trained model
            out += [f"**{e['step']}**: {e['note']}", ""]
            continue
        out += [f"**{e['step']}**: {'unknown' if e['rows'] is None else e['rows']} rows, {len(e['columns'])} columns", ""]
        if len(e["stages"]) > 1:
            rows, before = [], None
            for label, count, columns in e["stages"]:
                if before is None:
                    change = ""
                else:
                    added, gone = [c for c in columns if c not in before], [c for c in before if c not in columns]
                    change = "; ".join(x for x in ("added " + ", ".join(added) if added else "", "removed " + ", ".join(gone) if gone else "") if x)
                rows.append([label, "unknown" if count is None else count, change])
                before = columns
            out += [*_md_table(["operation", "rows", "columns changed"], rows), ""]
        if e["sample"]:
            shown = list(e["sample"][0])[:_PREVIEW_COLUMNS]
            out += _md_table(shown, [[r.get(c) for c in shown] for r in e["sample"]])
            if len(e["sample"][0]) > len(shown):
                out.append(f"\n{len(e['sample'][0]) - len(shown)} more columns")
            out.append("")
    if len(entries) > _PREVIEW_STEPS:
        out.append(f"{len(entries) - _PREVIEW_STEPS} more steps")
    return "\n".join(out)


# END step previews


# BEGIN op per step (one op or one asset per step; engine-neutral; keep identical in every *_pipeline component that carries it)

def _texts(v):
    """Every string in a step's settings, nested ones too."""
    if isinstance(v, str):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from _texts(x)
    elif isinstance(v, (list, tuple)):
        for x in v:
            yield from _texts(x)


def _nested(steps) -> list:
    return _collect(steps, "op")


_OUTSIDE_READS = ("lookup", "get_metadata")
_NO_OUTSIDE = ("data", "check", "set_variable", "append_variable", "filter", "fail", "foreach", "if", "switch", "until")


def _touches_outside(st, lazy: bool = False) -> str:
    """'write', 'read' or '': what a step does to files, tables and services outside the pipeline. The step's order among
    the others that do is kept. `lazy`: datasets are queries, so every data step reads its tables again."""
    kinds = set()
    for s in _nested([st]):
        if s["op"] == "data":
            if lazy or str((s.get("source") or {}).get("kind", "upstream")) not in ("ref", "inline", "upstream", "upstream_asset"):
                kinds.add("read")
        elif s["op"] in _OUTSIDE_READS:
            kinds.add("write" if s["op"] != "get_metadata" and not (s.get("input") or s.get("source")) else "read")
        elif s["op"] not in _NO_OUTSIDE:
            kinds.add("write")
    return "write" if "write" in kinds else "read" if "read" in kinds else ""


def step_links(steps: list, lazy: bool = False) -> List[Dict[int, bool]]:
    """For every step, the earlier steps it needs: {index: needs its data too}. A step needs one that it names anywhere (a
    ref, a join, SQL, activity('x')), one in its depends_on, the ones that set a variable it can read, and, when it
    touches something outside the pipeline, the ones that did so before it."""
    names, setters, readers, last_write = [], [], [], None
    links: List[Dict[int, bool]] = []
    for i, st in enumerate(steps):
        need: Dict[int, bool] = {}
        texts = [t for k, v in st.items() if k not in ("name", "id", "as", "op", "depends_on") and not str(k).startswith("_") for t in _texts(v)]
        dynamic = any(isinstance(s.get(f), str) and s[f].startswith("@") for s in _nested([st]) for f in ("input", "ref"))
        for j, words in enumerate(names):
            if dynamic or any(w.search(t) for w in words for t in texts):
                need[j] = True
        by_name = {steps[j]["name"].lower(): j for j in range(i)}
        for dep, _ in st["_deps"]:
            need.setdefault(by_name[dep.lower()], False)
        ops = {s["op"] for s in _nested([st])}
        sets = bool(ops & {"set_variable", "append_variable"})
        if sets or any(s.get("pass_context") for s in _nested([st])) or any("variables(" in t.replace(" ", "").lower() for t in texts):
            for j in setters:
                need.setdefault(j, False)
        if sets:
            setters.append(i)
        outside = _touches_outside(st, lazy)
        if outside:
            for j in ([last_write] if last_write is not None else []) + (readers if outside == "write" else []):
                need.setdefault(j, False)
            if outside == "write":
                last_write, readers = i, []
            else:
                readers.append(i)
        made = {str(s.get("as") or s["name"]) for s in _nested([st])} | {str(s["name"]) for s in _nested([st])}
        names.append([re.compile(r"(?<!\w)" + re.escape(n) + r"(?!\w)", re.IGNORECASE) for n in sorted(made)])
        links.append(need)
    return links


def step_resource_keys(steps: list, sinks: list = ()) -> set:
    """The Dagster resources a step list uses."""
    keys = {st["resource_key"] for st in _collect(steps, "resource_key")}
    keys |= {v for st in _collect(steps, "resources") if st["op"] == "invoke_component" for v in st["resources"].values()}
    keys |= {s["resource_key"] for s in sinks if s.get("resource_key")}
    keys |= {st["sink"]["resource_key"] for st in _collect(steps, "sink") if st["op"] == "copy" and st["sink"].get("resource_key")}
    return keys | {st["source"]["resource_key"] for st in _collect(steps, "source")
                   if isinstance(st["source"], dict) and st["source"].get("resource_key")}


def check_steps_apart(component: str, steps: list, execution: str) -> None:
    for st in steps:
        for dep, conds in st["_deps"]:
            if "Succeeded" not in conds:
                raise ValueError(
                    f"{component}: step {st['name']!r} runs when {dep!r} is {' or '.join(conds)}. With step_execution: {execution} a "
                    "failed step stops the steps after it, so such a step can't run. Use step_execution: single_op, or put both "
                    "steps inside one `if` or `foreach` step.")


class ReplayedDatasets:
    """For an engine whose dataset is a session's DataFrame, which can't leave its process: a step hands on what the dataset
    was made from (its source and operations, with their values filled in), and the next step builds the same DataFrame
    from it. Rows only travel when a step made them in Python. The engine gives _source, _apply and from_pandas."""
    hands_on = False                                        # set when steps run apart (step_execution)

    def remember(self, frame, recipe: dict):
        if self.hands_on:
            self.__dict__.setdefault("_recipes", {})[id(frame)] = (frame, recipe)
        return frame

    def remember_step(self, frame, st, source: dict, operations: list, datasets: dict):
        if not self.hands_on:
            return frame
        texts = list(_texts([source, operations]))
        named = {k: v for k, v in datasets.items() if any(re.search(r"(?<!\w)" + re.escape(k) + r"(?!\w)", t, re.IGNORECASE) for t in texts)}
        return self.remember(frame, {"step": st["name"], "source": source, "operations": operations,
                                     "datasets": {k: self.pack(v) for k, v in named.items()}})

    def pack(self, frame):
        kept = self.__dict__.get("_recipes", {}).get(id(frame))
        if kept is None:
            raise PipelineExprError("a step returned this engine's own DataFrame, which can't go to the next op: return a pandas or "
                                    "polars DataFrame, or write a table and read it with a data step, or use step_execution: single_op")
        return kept[1]

    def unpack(self, recipe: dict):
        built = self.__dict__.setdefault("_built", {})
        if id(recipe) not in built:
            if "frame" in recipe:
                frame = self.from_pandas(recipe["frame"])
            else:
                datasets = {k: self.unpack(r) for k, r in recipe["datasets"].items()}
                frame = self._source(recipe["step"], recipe["source"], datasets)
                for op in recipe["operations"]:
                    frame = self._apply(frame, op, datasets)
            built[id(recipe)] = (recipe, self.remember(frame, recipe))
        return built[id(recipe)][1]


def _plain_json(value):
    """A step's state as JSON, for its materialization."""
    return json.loads(json.dumps(value, default=lambda v: v.item() if hasattr(v, "item") else str(v)))


def pipeline_by_step(plan: dict, execution: str = "op_per_step") -> list:
    """The pipeline with every top-level step on its own, and a last part that makes the pipeline's asset.
    op_per_step: one graph-backed asset with an op per step. A step hands on its state (status, output, variables, log) and
    its datasets, each through the IO manager, so a failed run can be re-executed from the step that failed.
    asset_per_step: an asset per step, named <asset>_steps/<step> (a write step with an asset_key is that asset). The IO manager
    stores the step's data, and its materialization the state, so one step can be materialized from what the others stored.
    An engine with pack / unpack hands on a dataset in its own form (a query, not its rows); one with close() is closed at the
    end of each step. `plan` has the component's own parts:
      start(context, upstreams) -> (engine, run); write_sinks(context, engine, run, top)
      finish(context, engine, run, outputs, primary, previews, counts, ms) -> (value, metadata)
    and optionally lazy (datasets are queries), returns_data (False: finish takes no dataset), prepare(context, step),
    write_metadata(writes, engine), carried (engine lists / dicts that every op adds to), resource_keys (every op needs
    them), retry_policy (for steps without retry:), check_specs + check_results, automation_condition, frame_type (the
    DataFrame class of a data step, for IO managers that store tables)."""
    as_assets = execution == "asset_per_step"
    if as_assets and plan["backfill_policy"] is not None and plan["backfill_policy"].max_partitions_per_run != 1:
        raise ValueError(f"{plan['asset_name']}: step_execution: asset_per_step stores every step's data per partition, so a run takes one "
                         "partition: leave out backfill_policy: single_run (or set backfill_policy_max_partitions_per_run: 1)")
    steps, children, lazy = plan["steps"], plan["children"], plan.get("lazy", False)
    links = step_links(steps, lazy)
    asset_op, io_key, previews_on = plan["name"], plan["io_manager_key"], plan["preview_rows"] is not None
    config, sinks, upstream_args = plan["config_schema"], plan["sinks"], plan.get("upstream_args") or {}
    carried = plan.get("carried", ("sink_metadata", "incremental_offsets"))
    always, policy = set(plan.get("resource_keys") or ()), plan.get("retry_policy")
    prepare = plan.get("prepare") or (lambda context, x: x)

    def with_children(st):
        return [st] + ([s for c in children.values() for s in c["steps"]] if any(s["op"] == "execute_pipeline" for s in _nested([st])) else [])

    alias: List[str] = []
    for st in steps:
        base = re.sub(r"\W", "_", str(st["name"])).strip("_") or "step"
        n, k = base, 2
        while n.lower() in [a.lower() for a in alias] or n == "result":
            n, k = f"{base}_{k}", k + 1
        alias.append(n)

    owners: Dict[str, List[int]] = {}                       # write asset key -> the top-level steps that write it
    for i, st in enumerate(steps):
        for s in _collect(with_children(st), "asset_key"):
            if s["op"] in ASSET_KEY_OPS and i not in owners.setdefault(s["asset_key"], []):
                owners[s["asset_key"]].append(i)

    main_key = dg.AssetKey.from_user_string(plan["asset_name"])
    own_key = [st["asset_key"] if st["op"] in ASSET_KEY_OPS and owners.get(st.get("asset_key")) == [i] else None for i, st in enumerate(steps)]
    step_key = [dg.AssetKey.from_user_string(k) if k else dg.AssetKey([*main_key.path[:-1], f"{main_key.path[-1]}_steps", alias[i]]) for i, k in enumerate(own_key)]

    checks: Dict[int, list] = {i: [] for i in range(-1, len(steps))}        # top-level step (-1: the last op) -> its checks
    for check in plan.get("check_specs") or []:
        having = [i for i, st in enumerate(steps) if any(s is check[0] for s in _nested(with_children(st)))]
        here = len(having) == 1 and (not as_assets or check[1].asset_key in [dg.AssetKey.from_user_string(k) for k, own in owners.items() if own == having])
        if as_assets and not here and check[1].asset_key != main_key:       # on an asset that another step makes: Dagster has no place for it there
            check = (check[0], dg.AssetCheckSpec(re.sub(r"\W", "_", f"{check[1].asset_key.to_user_string()}__{check[1].name}"), asset=main_key,
                                                 blocking=check[1].blocking, description=check[1].description))
        checks[having[0] if here else -1].append(check)

    def check_outs(i):
        return {spec.get_python_identifier(): dg.Out(is_required=False) for _, spec in checks[i]}

    def write_output(key, engine, writes, output_name):
        done = [w for w in writes if w.get("asset_key") == key]
        metadata = plan["write_metadata"](done, engine) if done and plan.get("write_metadata") else write_asset_metadata(done)
        return dg.Output(None, output_name=output_name, metadata=metadata) if done else None

    above: List[set] = []                                   # the steps whose sources a step reads when it runs
    for i in range(len(steps)):
        above.append({i}.union(*(above[j] for j, data in links[i].items() if data)) if lazy else {i})

    def upstream_inputs(indexes):
        used = {(s["source"] or {}).get("upstream_asset_key") for i in indexes for s in _collect(with_children(steps[i]), "source") if isinstance(s["source"], dict)}
        return {arg: dg.In() for key, arg in upstream_args.items() if key in used}

    def close(engine):
        if hasattr(engine, "close"):
            engine.close()

    def load(engine, run, top, inputs, indexes):
        for j in sorted(indexes):
            state = inputs[f"state_{j}"]
            name = steps[j]["name"]
            top.statuses[name], top.outputs[name] = state["status"], state["output"]
            if state["error"]:
                top.errors[name] = state["error"]
            for k, v in state["variables"].items():
                run.vars[_ci_key(run.vars, k)] = v
            data = inputs.get(f"data_{j}") or {}
            top.datasets.update({k: engine.unpack(v) for k, v in data.items()} if hasattr(engine, "unpack") else data)

    # -- one asset per step --
    makes_data = [any(s["op"] in ("data", "invoke_component", "call_resource", "call_python") for s in _nested([st])) for st in steps]

    def step_ins(need):
        """The inputs from other steps. Data comes through the IO manager; the rest is order only, without what follows from it."""
        before = {j: set().union(*({k} | reach[k] for k in links[j])) for j in need}
        ins = {f"step_{j}": dg.AssetIn(key=step_key[j], **frame_type(j)) for j, data in need.items() if data and makes_data[j]}
        ins.update({f"step_{j}": dg.AssetIn(key=step_key[j], dagster_type=dg.Nothing) for j in need
                    if f"step_{j}" not in ins and not any(j in before[k] for k in need if k != j)})
        return ins

    def frame_type(i):
        return {"dagster_type": plan["frame_type"]} if plan.get("frame_type") and steps[i]["op"] == "data" and not steps[i]["_inactive"] else {}

    reach: List[set] = []                                   # for every step, all steps before it
    for need in links:
        reach.append(set().union(*({j} | reach[j] for j in need)))

    def stored(context, inputs, indexes):
        """The inputs as an op gets them: every step's state from its last materialization, and its data under its names."""
        found = {k: v for k, v in inputs.items() if not k.startswith("step_")}
        partition = [context.partition_key] if context.has_partition_key else None
        for j in indexes:
            events = context.instance.fetch_materializations(dg.AssetRecordsFilter(asset_key=step_key[j], asset_partitions=partition), limit=1).records
            kept = events[0].asset_materialization.metadata.get("step_state") if events else None
            if kept is None:
                raise dg.Failure(description=f"step {steps[j]['name']} has no result yet{' for partition ' + str(partition[0]) if partition else ''}: "
                                             f"materialize {step_key[j].to_user_string()} first", allow_retries=False)
            state = found[f"state_{j}"] = kept.value
            value, names = inputs.get(f"step_{j}"), state["datasets"]
            found[f"data_{j}"] = {} if value is None else {names[0]: value} if len(names) == 1 else value
        return found

    def step_asset(i, compute, ins, outs, retry_policy):
        st = steps[i] if i >= 0 else {}
        shown = {"group_name": plan["group_name"], "owners": list(plan["owners"] or []) or None, "automation_condition": plan.get("automation_condition")}
        kinds = {t: v for t, v in plan["tags"].items() if t.startswith("dagster/kind/")}
        asset_outs = {}
        if i >= 0:
            asset_outs["step"] = dg.AssetOut(key=step_key[i], io_manager_key=io_key, tags=kinds, **shown, **(frame_type(i) if makes_data[i] else {"dagster_type": dg.Nothing}),
                                             description=str(st.get("description") or f"{st['op']} step {st['name']} of pipeline {plan['asset_name']}"))
        else:
            asset_outs["result"] = dg.AssetOut(key=main_key, tags=plan["tags"], description=plan["description"], metadata=plan.get("metadata") or None, **shown,
                                               **(frame_type(candidates[0]) if len({str(frame_type(j)) for j in candidates}) == 1 else {}))
        for k, name in plan["write_outputs"].items():
            if name in outs:
                asset_outs[name] = dg.AssetOut(key=dg.AssetKey.from_user_string(k), is_required=False, tags=kinds, description=f"Written by pipeline {plan['asset_name']}", **shown)
        keys = {**{arg: k for k, arg in upstream_args.items()}, **{f"dep_{d}": k for d, k in enumerate(plan["deps"])}}
        ins = {n: v if isinstance(v, dg.AssetIn) else dg.AssetIn(key=dg.AssetKey.from_user_string(keys[n]), **({"dagster_type": dg.Nothing} if n.startswith("dep_") else {}))
               for n, v in ins.items()}

        @dg.multi_asset(
            name=f"{asset_op}__{alias[i] if i >= 0 else 'result'}", outs=asset_outs, ins=ins, check_specs=[spec for _, spec in checks[i]] or None,
            config_schema=config or None, required_resource_keys=((step_resource_keys(with_children(st)) if i >= 0 else step_resource_keys([], sinks)) | always) or None,
            partitions_def=plan["partitions_def"], backfill_policy=plan["backfill_policy"], pool=plan.get("pool"), retry_policy=retry_policy)
        def _step(context: dg.AssetExecutionContext, **inputs):
            context = context.op_execution_context
            yield from compute(context, stored(context, inputs, links[i] if i >= 0 else range(len(steps))))

        return _step

    def begin(context, inputs):
        engine, run = plan["start"](context, {k: v for k, v in inputs.items() if k.startswith("upstream_")})
        engine.hands_on = True
        try:                                                # one trigger time for the whole run, as in a single op
            run.trigger_time = _net_format(context.instance.get_run_record_by_id(context.run_id).create_timestamp, None)
        except Exception:                                   # noqa: BLE001 - this op's own start time will do
            pass
        return engine, run

    def step_op(i, st):
        need, mine = links[i], [k for k, own in owners.items() if own == [i] and not (as_assets and k == own_key[i])]
        retries = int(st.get("retry") or 0)
        retry_policy = dg.RetryPolicy(max_retries=retries, delay=float(st.get("retry_interval_seconds", 30) or 0)) if retries else policy
        ins = step_ins(need) if as_assets else {f"state_{j}": dg.In() for j in need}
        ins.update({} if as_assets else {f"data_{j}": dg.In() for j, data in need.items() if data})
        ins.update(upstream_inputs(above[i]))
        if not need:
            ins.update({f"dep_{d}": dg.In(dg.Nothing) for d in range(len(plan["deps"]))})
        outs = {"state": dg.Out(io_manager_key=io_key), "data": dg.Out(io_manager_key=io_key, is_required=False)}
        outs.update({plan["write_outputs"][k]: dg.Out(is_required=False) for k in mine})
        outs.update(check_outs(i))

        def compute(context, inputs):
            engine, run = begin(context, inputs)
            try:
                top = Scope()
                load(engine, run, top, inputs, need)
                before_vars, before_data = dict(run.vars), dict(top.datasets)
                if previews_on:
                    engine.previews = StepPreviews(engine, plan["preview_rows"], context.log.info)
                error = None
                try:
                    run_steps(run, top, [{**prepare(context, st), "retry": 0}])    # Dagster's retry policy does the retries, so they show in the run
                except Exception as e:                          # noqa: BLE001 - raised below, after what was written is reported
                    error = e
                for k in mine:
                    out = write_output(k, engine, run.writes, plan["write_outputs"][k])
                    if out:
                        yield out
                if checks[i]:
                    yield from plan["check_results"](checks[i], run)
                if error is not None:
                    last = context.retry_number >= (retry_policy.max_retries if retry_policy else 0)
                    raise dg.Failure(description=f"step {st['name']} failed: {error}", allow_retries=not isinstance(error, PipelineFail) and not last,
                                     metadata={"step_log": MetadataValue.md(_steps_markdown(run.records))}) from error
                data = {k: v for k, v in top.datasets.items() if k not in before_data or before_data[k] is not v}
                entries = [engine.previews.entry(k, v) for k, v in data.items()] if previews_on else []
                output = top.outputs.get(st["name"], {})
                known = output.get("rowCount") if len(data) == 1 and isinstance(output, dict) else None      # counting again could cost a query
                state = {"status": top.statuses[st["name"]], "output": output, "error": top.errors.get(st["name"], ""),
                         "variables": {k: v for k, v in run.vars.items() if k not in before_vars or before_vars[k] != v},
                         "records": run.records, "writes": run.writes, "previews": entries, "counts": {k: engine.count(v) if known is None else known for k, v in data.items()},
                         "checks": run.__dict__.get("checks", {}), "engine": {a: getattr(engine, a) for a in carried if hasattr(engine, a)}}
                md: Dict[str, Any] = {"status": MetadataValue.text(state["status"])}
                if data:
                    md["rows"] = MetadataValue.json(state["counts"])
                if entries:
                    md["step_preview"] = MetadataValue.md(step_previews_markdown(entries))
                if len(run.records) > 1:
                    md["step_log"] = MetadataValue.md(_steps_markdown(run.records))
                if as_assets:
                    if len(data) == 1 and isinstance(next(iter(state["counts"].values())), int):
                        md["dagster/row_count"] = MetadataValue.int(next(iter(state["counts"].values())))
                    written = write_output(own_key[i], engine, run.writes, "step") if own_key[i] else None
                    md.update({**(written.metadata if written else {}), **state["engine"].pop("sink_metadata", {})})
                    kept = {k: v for k, v in state.items() if k != "previews"}
                    md["step_state"] = MetadataValue.json(_plain_json({**kept, "datasets": list(data)}))
                    packed = {k: engine.pack(v) for k, v in data.items()} if hasattr(engine, "pack") else data
                    value = next(iter(packed.values())) if len(packed) == 1 else packed or None
                    yield dg.Output(value if makes_data[i] else None, output_name="step", metadata=md)
                    return
                yield dg.Output(state, output_name="state", metadata=md)
                if "data" in context.selected_output_names:     # Dagster leaves out an output that no later step takes
                    yield dg.Output({k: engine.pack(v) for k, v in data.items()} if hasattr(engine, "pack") else data, output_name="data")
            finally:
                close(engine)

        if as_assets:
            return step_asset(i, compute, ins, outs, retry_policy)
        return dg.OpDefinition(
            compute_fn=compute, name=f"{asset_op}__{alias[i]}", ins=ins, outs=outs, config_schema=config or None,
            description=str(st.get("description") or f"{st['op']} step {st['name']}"),
            required_resource_keys=(step_resource_keys(with_children(st)) | always) or None, pool=plan.get("pool"), retry_policy=retry_policy)

    makers = [i for i, st in enumerate(steps) if st["op"] in ("data", "invoke_component", "call_resource", "call_python")]
    dataset_of = {i: str(steps[i].get("as") or steps[i]["name"]) for i in makers}
    if not plan.get("returns_data", True):
        candidates = []
    elif plan.get("primary_step"):
        candidates = [i for i in makers if dataset_of[i] == plan["primary_step"]]
    else:                                                   # the last step that made a dataset, known only at run time
        candidates = []
        for i in reversed(makers):
            candidates.append(i)
            if steps[i]["op"] == "data" and not steps[i]["_deps"] and not steps[i]["_inactive"]:
                break
    needed = {dataset_of[i].lower() for i in candidates} | {str(s.get("from")).lower() for s in sinks}
    # every step that can make a needed dataset: a loop or branch may replace one that an earlier step made
    wanted = {i for i, st in enumerate(steps) for s in _nested([st])
              if any(n == made or n.startswith(made + ".") for made in [str(s.get("as") or s["name"]).lower()] for n in needed)}
    shared = [k for k, own in owners.items() if len(own) > 1]

    def result(context, inputs):
        engine, run = begin(context, inputs)
        try:
            top = Scope()
            load(engine, run, top, inputs, range(len(steps)))
            states = [inputs[f"state_{j}"] for j in range(len(steps))]
            counts: Dict[str, int] = {}
            for s in states:
                run.records += s["records"]
                run.writes += s["writes"]
                counts.update(s["counts"])
                for a, v in s["engine"].items():
                    (getattr(engine, a).extend if isinstance(v, list) else getattr(engine, a).update)(v)
                for name, evaluations in s["checks"].items():
                    run.__dict__.setdefault("checks", {}).setdefault(name, []).extend(evaluations)
            outputs = {k: _resolve(v, run, top) for k, v in (plan["outputs"] or {}).items()}
            plan["write_sinks"](context, engine, run, top)
            primary = next((dataset_of[i] for i in candidates if _ci_key(top.datasets, dataset_of[i]) in top.datasets), None)
            value, metadata = plan["finish"](context, engine, run, outputs, top.dataset(primary) if primary else None,
                                             [e for s in states for e in s.get("previews", [])], counts, sum(r["ms"] for r in run.records))
            for k in shared:
                out = write_output(k, engine, run.writes, plan["write_outputs"][k])
                if out:
                    yield out
            if checks[-1]:
                yield from plan["check_results"](checks[-1], run)
            yield dg.Output(value, output_name="result", metadata=metadata)
        finally:
            close(engine)

    if as_assets:
        ins = step_ins({j: j in wanted for j in range(len(steps))})
    else:
        ins = {**{f"state_{j}": dg.In() for j in range(len(steps))}, **{f"data_{j}": dg.In() for j in sorted(wanted)}}
    ins.update(upstream_inputs(set().union(*(above[j] for j in wanted))) if lazy else {})
    outs = {"result": dg.Out(), **{plan["write_outputs"][k]: dg.Out(is_required=False) for k in shared}, **check_outs(-1)}
    ops = [step_op(i, st) for i, st in enumerate(steps)]
    if as_assets:
        return [*ops, step_asset(-1, result, ins, outs, policy)]
    last = dg.OpDefinition(compute_fn=result, name=f"{asset_op}__result", ins=ins, outs=outs, config_schema=config or None,
                           description="Makes the asset from the steps' results", required_resource_keys=(step_resource_keys([], sinks) | always) or None, pool=plan.get("pool"), retry_policy=policy)

    def node_links(need):
        return {f"{part}_{j}": dg.DependencyDefinition(alias[j], part) for j, data in need.items() for part in (("state", "data") if data else ("state",))}

    dependencies = {dg.NodeInvocation(op.name, alias=alias[i]): node_links(links[i]) for i, op in enumerate(ops)}
    dependencies[dg.NodeInvocation(last.name, alias="result")] = node_links({j: j in wanted for j in range(len(steps))})
    input_mappings = [dg.InputMapping(graph_input_name=n, mapped_node_name=alias[i], mapped_node_input_name=n)
                      for i, op in enumerate(ops) for n in op.ins if n.startswith(("upstream_", "dep_"))]
    input_mappings += [dg.InputMapping(graph_input_name=n, mapped_node_name="result", mapped_node_input_name=n) for n in ins if n.startswith("upstream_")]
    output_mappings = [dg.OutputMapping(graph_output_name="result", mapped_node_name="result", mapped_node_output_name="result")]
    output_mappings += [dg.OutputMapping(graph_output_name=plan["write_outputs"][k], mapped_node_output_name=plan["write_outputs"][k],
                                         mapped_node_name=alias[own[0]] if len(own) == 1 else "result") for k, own in owners.items()]
    output_mappings += [dg.OutputMapping(graph_output_name=n, mapped_node_name="result" if i < 0 else alias[i], mapped_node_output_name=n)
                        for i in checks for n in check_outs(i)]
    graph = dg.GraphDefinition(
        name=asset_op, node_defs=[*ops, last], dependencies=dependencies, input_mappings=input_mappings, output_mappings=output_mappings,
        config=dg.ConfigMapping(config_schema=config, config_fn=lambda cfg: {n: {"config": dict(cfg)} for n in [*alias, "result"]}) if config else None)
    keys = {"result": dg.AssetKey.from_user_string(plan["asset_name"]), **{plan["write_outputs"][k]: dg.AssetKey.from_user_string(k) for k in owners}}
    mapped = {m.graph_input_name for m in input_mappings}
    upstream = {**{arg: k for k, arg in upstream_args.items()}, **{f"dep_{d}": k for d, k in enumerate(plan["deps"])}}
    return [dg.AssetsDefinition.from_graph(
        graph, keys_by_input_name={n: dg.AssetKey.from_user_string(k) for n, k in upstream.items() if n in mapped}, keys_by_output_name=keys,
        partitions_def=plan["partitions_def"], backfill_policy=plan["backfill_policy"], group_name=plan["group_name"], can_subset=False,
        descriptions_by_output_name={"result": plan["description"], **{plan["write_outputs"][k]: f"Written by pipeline {plan['asset_name']}" for k in owners}},
        metadata_by_output_name={"result": plan.get("metadata") or {}}, check_specs=[spec for _, spec in plan.get("check_specs") or []] or None,
        automation_conditions_by_output_name={"result": plan["automation_condition"]} if plan.get("automation_condition") is not None else None,
        tags_by_output_name={"result": plan["tags"], **{plan["write_outputs"][k]: {t: v for t, v in plan["tags"].items() if t.startswith("dagster/kind/")} for k in owners}},
        owners_by_output_name={n: list(plan["owners"] or []) for n in keys})]


def write_asset_metadata(done: list) -> dict:
    return {**({"rows_written": MetadataValue.int(sum(int(w.get("rowsWritten") or 0) for w in done))} if any("rowsWritten" in w for w in done) else {}),
            "writes": MetadataValue.int(len(done)), "targets": MetadataValue.json([w.get("path") or w.get("table") for w in done][:100])}

# END op per step


# BEGIN one op run (keep identical in every *_pipeline component that carries it)

def run_in_one_op(plan: dict, context, upstreams: dict):
    """step_execution: single_op. Every step in this op, from the same plan that pipeline_by_step takes."""
    engine, run = plan["start"](context, upstreams)
    prepare = plan.get("prepare") or (lambda context, x: x)
    if plan["preview_rows"] is not None:
        engine.previews = StepPreviews(engine, plan["preview_rows"], context.log.info)
    top, error, outputs = Scope(), None, {}
    t0 = time.monotonic()
    try:
        try:
            run_steps(run, top, [prepare(context, st) for st in plan["steps"]])
            outputs = {k: _resolve(v, run, top) for k, v in (plan["outputs"] or {}).items()}
            plan["write_sinks"](context, engine, run, top)
        except Exception as e:                              # noqa: BLE001 - reported with the step log below
            error = e
        previews = [engine.previews.entry(k, v) for k, v in top.datasets.items()] if engine.previews else []
    finally:
        if hasattr(engine, "close"):
            engine.close()
    value, metadata = plan["finish"](context, engine, run, outputs, None, previews, dict.fromkeys(top.datasets), (time.monotonic() - t0) * 1000)
    for key, name in plan["write_outputs"].items():         # every write target that was written materializes, even on failure
        done = [w for w in run.writes if w.get("asset_key") == key]
        if done:
            yield dg.Output(None, output_name=name, metadata=plan["write_metadata"](done, engine) if plan.get("write_metadata") else write_asset_metadata(done))
    if plan.get("check_specs"):
        yield from plan["check_results"](plan["check_specs"], run)
    if error is not None:
        raise dg.Failure(description=f"pipeline {plan['asset_name']} failed: {error}", metadata=metadata)
    yield dg.Output(value, output_name="result", metadata=metadata)

# END one op run


class _SqlRel:
    """A dataset on the warehouse engine: a SELECT kept as CTEs. Nothing runs until something counts, reads or writes
    it, so data stays in the warehouse and every write compiles to one plan."""
    __slots__ = ("ctes", "ref")

    def __init__(self, ctes: List[Tuple[str, str]], ref: str):
        self.ctes, self.ref = ctes, ref


class _WarehouseStepEngine:
    """What the interpreter calls for data, on one SQLAlchemy engine (a connection per call, so a parallel foreach is
    safe). A frame returned by call_resource / call_python / invoke_component is uploaded to a scratch table, dropped
    when the run ends."""

    def __init__(self, context, sa_engine, dialect: str, partition_key: Optional[str]):
        self.context, self.sa, self.dialect, self.partition_key = context, sa_engine, dialect, partition_key
        self.sql_string_style = _DIALECT_STRING_STYLE.get(str(dialect).lower(), "safe")   # see _sql_literal
        self.sink_metadata: Dict[str, Any] = {}
        self.sql_log: List[str] = []
        self.scratch: List[str] = []
        self._lock = threading.Lock()
        self._schemas: set = set()
        self.previews: Optional["StepPreviews"] = None
        self.result = None                                  # return_dataframe: the DataFrame the asset returns
        self.hands_on = False                               # set when steps run apart (step_execution)
        self.uploads: Dict[str, Any] = {}                   # scratch table -> its DataFrame, to upload it again in a later op
        self._again: Dict[str, str] = {}

    # -- one op per step: a dataset goes to the next op as its query --
    def pack(self, rel):
        ctes = [(name, str(body), getattr(body, "gate", None)) for name, body in rel.ctes]      # gate: an assert op's checks
        text = "\n".join([rel.ref, *(body + (gate[0] if gate else "") for _, body, gate in ctes)])
        return {"ctes": ctes, "ref": rel.ref, "uploads": {n: df for n, df in self.uploads.items() if n in text}}

    def unpack(self, kept):
        for name, df in kept["uploads"].items():            # the scratch table went with the op that made it
            if name not in self._again:
                self._again[name] = self.as_frame(df).ref

        def renamed(text):
            for name in kept["uploads"]:
                text = text.replace(name, self._again[name])
            return text

        ctes: List[Tuple[str, str]] = []
        for name, body, gate in kept["ctes"]:
            body = renamed(body)
            if gate:
                body = _AssertGatedSQL(body)
                body.gate = (renamed(gate[0]), *gate[1:])
            ctes.append((name, body))
        return _SqlRel(ctes, renamed(kept["ref"]))

    def close(self):
        self.cleanup()
        self.sa.dispose()

    def _select(self, rel: "_SqlRel") -> str:
        return _compile_select({"from": "_r"}, {"_r": rel.ref}, rel.ctes, self.dialect)

    def is_frame(self, v):
        return isinstance(v, _SqlRel) or type(v).__name__ in ("DataFrame", "LazyFrame")

    def as_frame(self, v):
        if isinstance(v, _SqlRel):
            return v
        if type(v).__name__ == "LazyFrame":
            v = v.collect()
        pdf = v if hasattr(v, "to_sql") else v.to_pandas()
        name = f"_dagster_pipeline_{uuid.uuid4().hex[:12]}"
        with self.sa.begin() as conn:
            pdf.to_sql(name, conn, index=False)
        with self._lock:
            self.scratch.append(name)
            if self.hands_on:
                self.uploads[name] = pdf
        return _SqlRel([], name)

    def from_pandas(self, df):
        return self.as_frame(df)

    def to_pandas(self, rel):
        import pandas as pd
        if not isinstance(rel, _SqlRel):
            return rel
        with self.sa.connect() as conn:
            res = conn.exec_driver_sql(self._select(rel))
            return pd.DataFrame(res.fetchall(), columns=list(res.keys()))

    def count(self, rel):
        with self.sa.connect() as conn:
            return int(conn.exec_driver_sql(f"SELECT COUNT(*) FROM (\n{self._select(rel)}\n) AS _count").scalar() or 0)

    def columns(self, rel):
        return _column_reader(self.sa, self.dialect)(rel.ctes, rel.ref)

    def to_records(self, f, n):
        if isinstance(f, _SqlRel):
            with self.sa.connect() as conn:
                rows = [dict(r._mapping) for r in conn.exec_driver_sql(self._select(f)).fetchmany(n)]
        else:                                                      # a lookup through another resource
            rows = f.head(n).to_dict("records")
        return json.loads(json.dumps(rows, default=_json_value))

    def _rel(self, name, source, ops, scope, labels=None, stages=None):
        datasets = {k: v for k, v in scope.visible_datasets().items() if isinstance(v, _SqlRel)} if scope else {}
        refs = {k: v.ref for k, v in datasets.items()}
        if self.partition_key is not None:
            source, ops = _substitute_partition_key([source, ops], self.partition_key)
        def before(own_names):                                     # earlier datasets' CTEs, for refs / joins / <<id>>
            found: Dict[str, Tuple[str, str]] = {}
            for rel in datasets.values():
                for cte in rel.ctes:
                    if cte[0] not in own_names:
                        found.setdefault(cte[0], cte)
            return list(found.values())

        own, last = _compile_step(name, source, ops, refs, self.dialect,
                                  lambda done, ref: self.columns(_SqlRel(before({n for n, _ in done}) + done, ref)))
        ctes = before({n for n, _ in own})
        if stages is not None:                              # the dataset after its source and after every operation
            first = len(own) - len(ops)
            stages.append(("source", _SqlRel(ctes + own[:first], own[first - 1][0] if first else _resolve_step_source(source, refs)[0])))
            stages += [(label, _SqlRel(ctes + own[:first + i + 1], own[first + i][0])) for i, label in enumerate(labels)]
        return _SqlRel(ctes + own, last)

    def data_step(self, run, scope, st):
        ops = []
        for op in st.get("operations") or []:
            sql_fields = _SQL_OP_FIELDS.get(str(op.get("op", "")).lower(), ())
            ops.append({k: (_resolve_sql(v, run, scope) if k in sql_fields else _resolve(v, run, scope)) for k, v in op.items()})
        stages = [] if self.previews else None
        rel = self._rel(st["id"], _resolve_source(st.get("source") or {}, run, scope), ops, scope,
                        [str(op.pop("label", None) or op.get("op")) for op in ops], stages)
        if self.previews:
            self.previews.record(run, scope, st, stages, rel)
        return rel

    def read(self, spec, run):
        name = re.sub(r"\W", "_", str(spec.get("name") or "lookup"))
        if spec.get("source"):
            return self._rel(name, spec["source"], [], None)
        if spec.get("resource_key"):                               # a query on another resource
            import pandas as pd
            with _acquire_connection(getattr(run.resources, spec["resource_key"]), spec["resource_key"]) as conn:
                if hasattr(conn, "execute") and hasattr(conn, "register"):
                    return conn.execute(spec["query"]).df()
                return pd.read_sql(spec["query"], conn)
        return self._rel(name, {"kind": "sql", "sql": spec["query"]}, [], None)   # on this pipeline's warehouse

    def write(self, rel, spec, run):
        table = spec.get("table")
        if not table:
            raise PipelineExprError("a write on warehouse_pipeline needs table: (it writes a warehouse table)")
        sink = dict(spec, **{"from": "_w"})
        if self.partition_key is not None:
            sink = _substitute_partition_key(sink, self.partition_key)
            table = sink["table"]
        if "." in table:
            self._ensure_schema(table.split(".", 1)[0])
        with self.sa.begin() as conn:
            sql, seconds = _execute_sink(conn, sink, {"_w": rel.ref}, rel.ctes, self.dialect)
            table_rows = int(conn.exec_driver_sql(f"SELECT COUNT(*) FROM {_quote(table, self.dialect)}").scalar() or 0)
        mode = (sink.get("mode") or "replace").lower()
        with self._lock:
            self.sql_log.append(f"-- → {table} ({mode})\n{sql}")
            self.sink_metadata[f"warehouse/{table}/row_count"] = MetadataValue.int(table_rows)
            self.sink_metadata[f"warehouse/{table}/execution_seconds"] = MetadataValue.float(seconds)
        return {"table": table, "mode": mode, "tableRowCount": table_rows}

    def _ensure_schema(self, schema: str):
        """Create a write target's schema once per run (dbt-parity), serialized: parallel foreach writes would race."""
        with self._lock:
            if schema in self._schemas:
                return
            try:
                with self.sa.begin() as conn:
                    conn.exec_driver_sql(f"CREATE SCHEMA IF NOT EXISTS {_quote(schema, self.dialect)}")
            except Exception as e:  # noqa: BLE001 - the write's own error is the useful one
                self.context.log.warning(f"schema {schema!r} auto-create failed: {e}")
            self._schemas.add(schema)

    def cleanup(self):
        for name in self.scratch:
            try:
                with self.sa.begin() as conn:
                    conn.exec_driver_sql(f"DROP TABLE IF EXISTS {_quote(name, self.dialect)}")
            except Exception as e:  # noqa: BLE001
                self.context.log.warning(f"could not drop scratch table {name}: {e}")


def _plain_step_previews(context, sa_engine, dialect: str, steps: List[Dict[str, Any]], rows: int) -> Dict[str, str]:
    """The step form's previews, read before the sinks change any table: step id -> the previews of it and the steps it uses."""
    engine, scope = _WarehouseStepEngine(context, sa_engine, dialect, None), Scope()
    previews, out, entries = StepPreviews(engine, rows, context.log.info), {}, {}
    try:
        for i, step in enumerate(steps):
            sid, ops = step["id"], [dict(op) for op in step.get("operations") or []]
            stages: List[tuple] = []
            labels = [str(op.pop("label", None) or op.get("op")) for op in ops]
            rel = scope.datasets[sid] = engine._rel(sid, step["source"], ops, scope, labels, stages)
            for j, (label, f) in enumerate(stages):
                previews.stage(sid, label, f, first=j == 0)
            texts = list(_texts([step["source"], ops]))
            uses = {sid}.union(*(entries[e["id"]][0] for e in steps[:i] if any(re.search(r"(?<!\w)" + re.escape(e["id"]) + r"(?!\w)", t) for t in texts)))
            entries[sid] = (uses, previews.entry(sid, rel))
            out[sid] = step_previews_markdown([entries[e["id"]][1] for e in steps[:i + 1] if e["id"] in uses])
    except Exception as e:                                  # noqa: BLE001 - a preview never fails the run
        context.log.warning(f"step previews stopped: {e}")
    return out


@contextlib.contextmanager
def _acquire_connection(resource, resource_key: str):
    if hasattr(resource, "get_connection"):
        with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
            with _CONNECTION_DOOR.opening():
                gc = resource.get_connection()
                conn = stack.enter_context(gc) if hasattr(gc, "__enter__") else gc
            stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(conn)))  # runs first, then the close
            with _CONNECTION_DOOR.closing(conn):
                pass  # wait for the other opens: the thread that opened the file may still be adding DuckDB's DataFrame functions
            yield conn
        return
    if hasattr(resource, "get_engine"):
        eng = resource.get_engine()
        with eng if hasattr(eng, "__enter__") else contextlib.nullcontext(eng) as conn:
            yield conn
        return
    raise ValueError(f"resource {resource_key!r} must expose .get_connection() or .get_engine()")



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


class WarehousePipelineComponent(Component, Model, Resolvable):
    """Multi-step warehouse-native pipeline compiled to ONE plan per sink.

    Two equivalent shapes are accepted:

    * **Flat shape (one source, one ops chain, one sink)** — top-level `source` + `operations` +
      `output_table` + `mode`. Compiles to one anonymous step + one anonymous
      sink. Use this for the common case of one input → one output.

    * **Multi-step `steps:` form** — list of named steps (each with its own
      `source` and `operations`) plus a `sinks:` list. Use this when you
      need multiple sources, inter-step joins/unions via `{ref: <id>}`, an
      `op: sql` escape hatch for ad-hoc SQL the DSL doesn't model, or
      multiple sink tables from one asset.

    Supported ops (in any step): filter / with_columns / select / drop /
    group_by / sort / limit / sample / text_case / top_n / top_n_per_group / dedup / distinct /
    union / join / sql / pivot / lookup / window_calculation / unpivot / rank /
    surrogate_key / window / alter_row / assert / flatten / parse / stringify.

    The `op: sql` body may reference `<<self>>` (previous CTE in this
    step) or `<<step_id>>` (any earlier step's output).
    """

    asset_name: str = Field(description="Output Dagster asset name")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of database_url and database_url_env_var.")
    database_url: Optional[str] = Field(default=None)
    database_url_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    dialect: str = Field(description=f"SQL dialect: one of {sorted(_SUPPORTED_DIALECTS)}.")

    # Flat-shape single-source shape ------------------------------------------
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Single-source sugar: {upstream_table: 'schema.table'} or {kind: table|sql, ...}",
    )
    operations: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Flat shape: ordered list of ops applied to 'source'. Compiles to one anonymous step.",
    )
    output_table: Optional[str] = Field(default=None, description="Flat shape: destination table for the single-source shape")
    mode: Optional[str] = Field(default=None, description="Sink mode (flat shape): 'replace', 'create_if_not_exists', 'append', 'view', or 'truncate_insert'. 'incremental'/'merge' need per-sink params only available via the multi-sink 'sinks' field.")

    # Multi-step shape -----------------------------------------------------
    steps: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Named steps. Each: {id, source: {kind: table|ref|sql, ...}, operations: [...]}. "
            "Required when using the multi-step form."
            " Pipeline mode (control flow): steps may also be {name, op} control steps (filter, foreach, "
            "if, switch, until, set_variable, append_variable, fail, wait, execute_pipeline, lookup, write, "
            "invoke_component, call_resource, call_python), and any step takes depends_on, retry, timeout_seconds "
            "and state: inactive. Fields take @expressions; @{...} inside SQL text becomes a SQL literal."
        ),
    )
    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Output sinks. Each: {from: <step_id>, table: 'schema.table', "
            "mode: replace|create_if_not_exists|append|view|incremental|truncate_insert|merge}. "
            "'append' is a plain unconditional INSERT (no truncate, no watermark filter, "
            "no dedup) -- for incremental/dedup'd inserts use 'incremental'/'merge' instead. "
            "'incremental' needs incremental_key (+ optional incremental_merge_key for "
            "insert-only dedup). 'truncate_insert' keeps the existing table (schema, "
            "grants, indexes) and replaces its rows. 'merge' needs merge_keys: "
            "[<column>, ...] -- a true UPDATE-by-key upsert (INSERT...ON CONFLICT / "
            "ON DUPLICATE KEY UPDATE / a real MERGE INTO, chosen by dialect). "
            "A merge sink with row_action_column (the column an alter_row op writes) applies each "
            "row's insert/update/delete/upsert tag instead (MERGE with per-action WHEN clauses, or "
            "DELETE / UPDATE / INSERT on postgres, sqlite, mysql and redshift); the tag column is not written. "
            "Required when using the multi-step form. Multiple sinks emit multiple CTAS statements."
        ),
    )

    # Asset metadata -------------------------------------------------------
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)

    # ── Partitions ──
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'dynamic', 'multi', or None for unpartitioned.",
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
            "materializes an entire backfill range in one run -- the partition_key "
            "token threaded through this pipeline's step templating becomes a "
            "comma-joined string spanning the whole range (not a single key) when "
            "the run covers a range. 'multi_run' launches one run per partition "
            "(optionally capped via backfill_policy_max_partitions_per_run). Leave "
            "unset for Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with partition_expr "
            "set) -- a generic filesystem/default IO manager cannot persist a "
            "single_run output spanning multiple partitions and will raise a clear "
            "error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'us,eu,apac'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').",
    )

    # ── Retry policy ──
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on materialization failure. Defines a RetryPolicy. Useful for transient warehouse failures, query timeouts, etc.",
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
    owners: Optional[List[str]] = Field(default=None)
    description: Optional[str] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    automation_condition: Optional[Any] = Field(
        default=None,
        description=(
            "AutomationCondition for this asset. In YAML, write as a Jinja "
            "template against the dg namespace, e.g. "
            "'{{ dg.AutomationCondition.eager() }}' — Dagster's component "
            "loader resolves it to the actual AutomationCondition object."
        ),
    )
    include_preview_metadata: bool = Field(default=False)
    preview_rows: int = Field(default=25, ge=1, le=200)
    dry_run: bool = Field(
        default=False,
        description=(
            "Log the compiled SQL each sink would run and skip the real database "
            "connection entirely -- same convention as sql_to_database_asset, "
            "adls_to_database_asset, fabric_workspace, and azure_synapse's own dry_run "
            "flag. A sink in mode='merge' needs a real connection to probe its SELECT's "
            "output columns (no portable 'UPDATE SET *' wildcard exists), so its compiled "
            "SELECT is logged but the full MERGE/UPSERT statement is not rendered."
        ),
    )
    # Control flow (ADF-style pipelines). Setting any of these, or giving a step `op:` / `depends_on:` / `retry:` /
    # `timeout_seconds:` / `state:`, runs `steps:` through the pipeline interpreter ----------------------------
    parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pipeline parameters: {name: {type, default, description}} or {name: default}. They become the asset's run "
            "config (the Launchpad shows the defaults); one with no default is required. Read them as "
            "@pipeline().parameters.<name>."
        ),
    )
    variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline variables: {name: {type, default}} or {name: default}. Changed by set_variable / append_variable steps; read as @variables('<name>').",
    )
    outputs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Values recorded when the pipeline finishes: {name: '@expression'}. Shown in metadata.",
    )
    pipelines: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Child pipelines for execute_pipeline steps: {name: {parameters, variables, steps, outputs}}.",
    )
    step_previews: bool = Field(
        default=False,
        description=(
            "Show what every step did to the data: rows and columns after its source and after each operation, and a few "
            "sample rows, as the `warehouse/step_previews` metadata and in the run's log. Each operation is counted with an extra query, so it costs warehouse time. The sample rows are stored in Dagster's "
            "event log, so leave it off for sensitive data or set step_preview_rows: 0. Give an operation a `label:` to name it in the preview."
        ),
    )
    step_preview_rows: int = Field(default=5, ge=0, le=50, description="Sample rows per step with step_previews. 0 shows only counts and columns.")
    step_execution: Literal["single_op", "op_per_step", "asset_per_step"] = Field(
        default="single_op",
        description=(
            "'single_op' (default) runs all steps in one op. 'op_per_step' runs every top-level step as its own op of the same "
            "asset: its own box, log, time and retries in the run, and re-execution from the step that failed. The data stays in the warehouse: a step hands on its query. "
            "Loops and branches stay one op. 'asset_per_step' makes every top-level step an asset of its own, <asset_name>_steps/<step>, so the "
            "asset graph shows the whole flow; the data still stays where it is, and a step's asset stands for its query, as a view does."
        ),
    )
    step_io_manager_key: str = Field(
        default="io_manager",
        description=(
            "With step_execution: op_per_step or asset_per_step, the IO manager that passes each step's status, variables and query to the next. It must store any "
            "Python object, as Dagster's default does: set another key when your `io_manager` only takes tables, or when steps run on different machines."
        ),
    )
    pipeline_name: Optional[str] = Field(
        default=None,
        description="The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column.",
    )
    global_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Factory-wide values, read as @pipeline().globalParameters.<name>.",
    )

    return_dataframe: bool = Field(
        default=False,
        description=(
            "When true, after running the CTAS the asset SELECTs from the "
            "primary sink table and returns the result as a pandas DataFrame "
            "so downstream pandas-consuming assets can read it via Dagster's "
            "IO manager. the "
            "boundary where data leaves the warehouse and lands in memory. "
            "Leave false (default) for pure SQL chains that end at a final "
            "warehouse table; flip on when this is the bridge step between "
            "warehouse-side SQL and downstream pandas work."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _yaml_on_keys_in_steps(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            if isinstance(data.get("steps"), list):
                data["steps"] = _yaml_on_keys(data["steps"])
            if isinstance(data.get("pipelines"), dict):
                data["pipelines"] = {k: ({**v, "steps": _yaml_on_keys(v["steps"])} if isinstance(v, dict) and isinstance(v.get("steps"), list) else v)
                                     for k, v in data["pipelines"].items()}
        return data

    @classmethod
    def get_description(cls) -> str:
        return "Multi-step warehouse-native pipeline compiled to one CTE-CTAS plan per sink. YAML-defined stored-procedure shape."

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

    def _normalize(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Return (steps, sinks) regardless of which YAML shape was used."""
        flat_present = bool(self.source or self.operations or self.output_table or self.mode)
        multi_present = bool(self.steps or self.sinks)
        if multi_present and flat_present:
            raise ValueError(
                "warehouse_pipeline: choose ONE shape — either top-level "
                "source/operations/output_table OR steps/sinks, not both."
            )
        if multi_present:
            if not self.steps:
                raise ValueError("warehouse_pipeline: 'sinks' provided without 'steps'.")
            if not self.sinks:
                raise ValueError("warehouse_pipeline: 'steps' provided without 'sinks'.")
            return list(self.steps), list(self.sinks)
        if not (self.source and self.operations is not None and self.output_table):
            raise ValueError(
                "warehouse_pipeline: provide either 'steps' + 'sinks' OR top-level "
                "'source' + 'operations' + 'output_table'."
            )
        flat_step = {
            "id": "_default",
            "source": dict(self.source),
            "operations": list(self.operations),
        }
        flat_sink = {
            "from": "_default",
            "table": self.output_table,
            "mode": (self.mode or "replace").lower(),
        }
        return [flat_step], [flat_sink]

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Warehouse Pipeline', editable=True)

    def _engine_mode(self) -> bool:
        if any(getattr(self, f) for f in _ENGINE_FIELDS):
            return True
        return any(isinstance(s, dict) and any(k in s for k in _ENVELOPE_KEYS) for s in (self.steps or []))

    def _compile(self, steps):
        """Validate the step lists for control-flow mode: (parameters, variables, steps, child pipelines)."""
        return compile_pipeline("warehouse_pipeline", self.asset_name, steps, self.parameters, self.variables,
                                self.pipelines, self.outputs)

    def _build_pipeline_defs(self, dialect: str) -> Definitions:
        """Control-flow mode: `steps:` run through the pipeline interpreter (ADF semantics). Data steps compile to SQL
        relations (CTEs) that run in the warehouse; write steps and `sinks:` materialize them as tables."""
        component = self
        if self.source or self.operations or self.output_table or self.mode:
            raise ValueError("warehouse_pipeline: " + (f"step_execution: {self.step_execution}" if self.step_execution != "single_op" else "pipeline mode")
                             + " uses steps: (and optional sinks:), not the flat source/operations/output_table shape")
        if not self.steps:
            raise ValueError("warehouse_pipeline: pipeline mode needs steps:")
        if self.dry_run:
            raise ValueError("warehouse_pipeline: dry_run is not supported in pipeline mode (control flow needs real results)")
        sinks = list(self.sinks or [])
        params, variables, steps, children = self._compile(list(self.steps))
        every = steps + [s for c in children.values() for s in c["steps"]]
        for st in _collect(every, "op"):
            if st["op"] != "data":
                continue
            if not st.get("source"):
                raise ValueError(f"step {st['name']!r}: 'source' is required")
            for i, op in enumerate(st.get("operations") or []):
                if not isinstance(op, dict) or "op" not in op:
                    raise ValueError(f"step {st['name']!r} op #{i + 1}: each op must be a dict with an 'op' key")
                if str(op["op"]).lower() not in _VALID_OPS:
                    raise ValueError(f"step {st['name']!r} op #{i + 1}: op={op['op']!r} not supported. Valid: {sorted(_VALID_OPS)}")
        for st in _collect(every, "op"):
            if st["op"] == "write" and not st.get("table"):
                raise ValueError(f"step {st['name']!r}: a write on warehouse_pipeline needs table: (it writes a warehouse table)")
        top_data = [st for st in steps if st["op"] in ("data", "invoke_component", "call_resource", "call_python")]
        for sink in sinks:
            if not sink.get("table"):
                raise ValueError("each sink requires a 'table' field")
            if not any((st.get("as") or st["name"]) == sink.get("from") for st in top_data):
                raise ValueError(f"sink.from={sink.get('from')!r} doesn't match any top-level data step id")

        write_keys = list(dict.fromkeys(st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS))
        resource_keys = {st["resource_key"] for st in _collect(every, "resource_key")}
        resource_keys |= {v for st in _collect(every, "resources") if st["op"] == "invoke_component" for v in st["resources"].values()}

        kinds = list(self.kinds or []) or [dialect, "sql"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            backoff_name = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = RetryPolicy(max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                                       backoff=None if backoff_name == "fixed" else Backoff[backoff_name.upper()])

        main_out = "result"
        outs = {main_out: dg.AssetOut(
            key=dg.AssetKey.from_user_string(self.asset_name), description=self.description or self.get_description(),
            group_name=self.group_name, owners=self.owners or None, tags=all_tags, kinds=set(kinds), is_required=True,
            automation_condition=self.automation_condition,
        )}
        out_names: Dict[str, str] = {}
        for i, k in enumerate(write_keys):
            out_names[k] = f"write_{i}"
            outs[out_names[k]] = dg.AssetOut(key=dg.AssetKey.from_user_string(k), description=f"Written by pipeline {self.asset_name}",
                                             group_name=self.group_name, owners=self.owners or None, kinds=set(kinds), is_required=False)
        config_schema = {name: _config_field(d) for name, d in params.items()}
        resolve_url, return_dataframe = self._resolve_url, self.return_dataframe
        resource_key = self.resource_key
        if resource_key:
            resource_keys = {*resource_keys, resource_key}

        def _start(context, upstreams):
            """The engine and the run state for one op."""
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            cfg = dict(getattr(context, "op_execution_context", context).op_config or {})
            run_params = {name: coerce_param(cfg.get(name, d["default"]), d["type"]) for name, d in params.items()}
            import sqlalchemy
            sa_engine = _sql_engine(context, resource_key) if resource_key else sqlalchemy.create_engine(resolve_url())
            engine = _WarehouseStepEngine(context, sa_engine, dialect, None if partition_key is None else str(partition_key))
            run = Run(component.pipeline_name or component.asset_name, run_params, {k: v["default"] for k, v in variables.items()}, engine,
                      context.log.info, context.run.run_id, resources=context.resources)
            run.pipelines, run.global_params = children, dict(component.global_parameters or {})
            if partition_key is not None:
                partition_map = dict(context.partition_key.keys_by_dimension) if context.has_partition_key and hasattr(context.partition_key, "keys_by_dimension") else {}
                run.extra = {"partitionKey": str(partition_key), "partition": partition_map}
            return engine, run

        def _write_sinks(context, engine, run, top):
            for sink in sinks:
                engine.write(top.dataset(sink["from"]), {k: v for k, v in sink.items() if k != "from"}, run)
            if return_dataframe:
                primary = next((st.get("as") or st["name"] for st in reversed(top_data)
                                if _ci_key(top.datasets, st.get("as") or st["name"]) in top.datasets), None)
                engine.result = engine.to_pandas(top.dataset(primary)) if primary else None

        def _finish(context, engine, run, outputs, _frame, previews, counts, duration_ms):
            """The asset's value and metadata, from the step log."""
            done = {s: sum(1 for r in run.records if r["status"].split(" ")[0] == s) for s in ("Succeeded", "Failed", "Skipped")}
            metadata: Dict[str, Any] = {
                "warehouse/mode": MetadataValue.text("pipeline"),
                "warehouse/dialect": MetadataValue.text(dialect),
                "warehouse/duration_ms": MetadataValue.int(int(duration_ms)),
                "warehouse/steps_succeeded": MetadataValue.int(done["Succeeded"]),
                "warehouse/steps_failed": MetadataValue.int(done["Failed"]),
                "warehouse/steps_skipped": MetadataValue.int(done["Skipped"]),
                "warehouse/step_log": MetadataValue.md(_steps_markdown(run.records)),
                "warehouse/parameters": MetadataValue.json(_jsonable(run.params)),
                "warehouse/variables": MetadataValue.json(_jsonable(run.vars)),
                "warehouse/outputs": MetadataValue.json(_jsonable(outputs)),
                "warehouse/writes": MetadataValue.json(_jsonable(run.writes[:200])),
                "warehouse/datasets": MetadataValue.json(sorted(counts)),
            }
            if previews:
                metadata["warehouse/step_previews"] = MetadataValue.md(step_previews_markdown(previews))
            if engine.sql_log:
                metadata["warehouse/sql"] = MetadataValue.md("```sql\n" + "\n\n".join(engine.sql_log[:50]) + "\n```")
            metadata.update(engine.sink_metadata)
            if engine.result is not None:
                metadata["dagster/row_count"] = MetadataValue.int(len(engine.result))
            return engine.result, metadata

        plan: Dict[str, Any] = {
            "name": re.sub(r"\W", "_", self.asset_name), "asset_name": self.asset_name, "steps": steps, "children": children, "sinks": sinks,
            "outputs": self.outputs, "write_outputs": out_names, "deps": list(self.deps or []), "config_schema": config_schema,
            "preview_rows": self.step_preview_rows if self.step_previews else None, "io_manager_key": self.step_io_manager_key,
            "start": _start, "write_sinks": _write_sinks, "finish": _finish, "lazy": True, "returns_data": return_dataframe,
            "carried": ("sink_metadata", "sql_log"), "resource_keys": [resource_key] if resource_key else [], "retry_policy": retry_policy,
            "automation_condition": self.automation_condition,
            "partitions_def": partitions_def, "backfill_policy": backfill_policy, "group_name": self.group_name,
            "description": self.description or self.get_description(), "tags": all_tags, "owners": self.owners,
        }
        if self.step_execution != "single_op":
            check_steps_apart("warehouse_pipeline", steps, self.step_execution)
            return Definitions(assets=pipeline_by_step(plan, self.step_execution))

        @dg.multi_asset(
            name=re.sub(r"\W", "_", self.asset_name),
            outs=outs, deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])], can_subset=False,
            config_schema=config_schema or None, required_resource_keys=resource_keys or None,
            partitions_def=partitions_def, backfill_policy=backfill_policy, retry_policy=retry_policy,
        )
        def _pipeline(context: AssetExecutionContext):
            yield from run_in_one_op(plan, context, {})

        return Definitions(assets=[_pipeline])

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        dialect = self.dialect.lower()
        if dialect not in _SUPPORTED_DIALECTS:
            raise ValueError(f"dialect={self.dialect!r} not supported. Use one of {sorted(_SUPPORTED_DIALECTS)}.")
        if self.step_execution != "single_op" and not self._engine_mode() and len(self.sinks or []) > 1:
            raise ValueError(f"warehouse_pipeline: step_execution: {self.step_execution} makes one asset of the pipeline, and here every sink is an asset of its own. "
                             "Replace sinks: with write steps ({name, op: write, input: <step id>, table, asset_key}), which keep those assets.")
        if self._engine_mode() or self.step_execution != "single_op":
            return self._build_pipeline_defs(dialect)
        steps, sinks = self._normalize()
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        step_previews_on, step_preview_rows = self.step_previews, self.step_preview_rows
        return_dataframe = self.return_dataframe
        dry_run = self.dry_run
        kinds = list(self.kinds or []) or [dialect, "sql"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""
        resolve_url = self._resolve_url
        resource_key = self.resource_key

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start,
            self.partition_values, self.dynamic_partition_name,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        # Decide the shape: single-sink → @asset (backward compat with the
        # flat shape). Multi-sink → @multi_asset(can_subset=True), one Dagster
        # asset per sink — the dbt-model equivalent.
        use_multi_asset = len(sinks) > 1

        # Derive per-sink Dagster asset names. Explicit `sink.asset_name`
        # wins; otherwise sanitize `sink.table` (replace `.` with `_`, etc.)
        for _sink in sinks:
            if "asset_name" not in _sink:
                _sink["asset_name"] = _sanitize_sink_asset_name(_sink["table"])

        if use_multi_asset:
            return self._build_multi_asset_defs(
                sinks=sinks, steps=steps, dialect=dialect,
                partitions_def=partitions_def, retry_policy=_retry_policy,
                backfill_policy=backfill_policy,
                all_tags=all_tags, kinds=kinds, resolve_url=resolve_url,
                include_preview=include_preview, preview_rows=preview_rows,
                dry_run=dry_run,
            )

        # Single-sink path — @asset, backward-compatible.
        asset_kwargs: Dict[str, Any] = dict(
            name=asset_name,
            description=self.description or self.get_description(),
            owners=self.owners or [],
            tags=all_tags,
            group_name=self.group_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            kinds=set(kinds),
        )
        if partitions_def is not None:
            asset_kwargs["partitions_def"] = partitions_def
        if backfill_policy is not None:
            asset_kwargs["backfill_policy"] = backfill_policy
        if self.automation_condition is not None:
            asset_kwargs["automation_condition"] = self.automation_condition
        if _retry_policy is not None:
            asset_kwargs["retry_policy"] = _retry_policy

        if resource_key and not dry_run:
            asset_kwargs["required_resource_keys"] = {resource_key}

        @asset(**asset_kwargs)
        def _warehouse_pipeline_asset(context: AssetExecutionContext):
            import sqlalchemy
            import time as _time
            # Substitute <<partition_key>> placeholders in steps/sinks so the
            # user can reference the current partition in op:filter predicates,
            # op:sql bodies, and sink table names without their own templating.
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                # single_run backfill: represent the whole range as one joined token.
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            local_steps: List[Dict[str, Any]] = (
                _substitute_partition_key(steps, partition_key) if partition_key else steps  # type: ignore[assignment]
            )
            local_sinks: List[Dict[str, Any]] = (
                _substitute_partition_key(sinks, partition_key) if partition_key else sinks  # type: ignore[assignment]
            )
            if partition_key:
                context.log.info(f"warehouse_pipeline: partition_key={partition_key!r}")
            engine = None
            if not dry_run:
                engine = _sql_engine(context, resource_key) if resource_key else sqlalchemy.create_engine(resolve_url())
            _compile_t0 = _time.time()
            all_ctes, step_refs = _compile_pipeline(local_steps, dialect, engine)  # type: ignore[arg-type]
            compile_seconds = round(_time.time() - _compile_t0, 4)
            context.log.info(
                f"warehouse_pipeline: compiled {len(steps)} step(s), "
                f"{len(all_ctes)} CTE(s), into {len(sinks)} sink(s) in {compile_seconds}s"
            )
            if dry_run:
                return dg.MaterializeResult(metadata=_dry_run_sink_sql(local_sinks, step_refs, all_ctes, dialect, context))
            step_previews = _plain_step_previews(context, engine, dialect, local_steps, step_preview_rows) if step_previews_on else {}

            sink_metadata: Dict[str, Any] = {}
            primary_row_count = 0
            sql_log: List[str] = []
            total_execution_seconds = 0.0
            with engine.begin() as conn:
                for sink in local_sinks:  # type: ignore[union-attr]
                    context.log.info(f"sink {sink['table']}: executing")
                    sql, exec_seconds = _execute_sink(conn, sink, step_refs, all_ctes, dialect)
                    sql_log.append(f"-- → {sink['table']}\n{sql}")
                    total_execution_seconds += exec_seconds
                    row_count = int(conn.exec_driver_sql(
                        f"SELECT COUNT(*) FROM {_quote(sink['table'], dialect)}"
                    ).scalar() or 0)
                    sink_metadata[f"warehouse/{sink['table']}/row_count"] = MetadataValue.int(row_count)
                    sink_metadata[f"warehouse/{sink['table']}/execution_seconds"] = MetadataValue.float(exec_seconds)
                    sink_metadata[f"warehouse/{sink['table']}/rows_per_second"] = MetadataValue.float(
                        round(row_count / max(exec_seconds, 1e-6), 1)
                    )
                    context.log.info(
                        f"sink {sink['table']}: {row_count} rows in {exec_seconds}s "
                        f"({round(row_count / max(exec_seconds, 1e-6), 1)} rows/s)"
                    )
                    if not primary_row_count:
                        primary_row_count = row_count

                # Column schema for the primary sink — pulled via INFORMATION_SCHEMA
                # equivalent through SQLAlchemy's inspector so it works across all
                # supported dialects.
                col_schema_meta = None
                try:
                    from dagster import TableSchema, TableColumn
                    primary_sink_table = sinks[0]["table"]
                    # Split "schema.table" if present.
                    schema_name = None
                    table_only = primary_sink_table
                    if "." in primary_sink_table:
                        schema_name, table_only = primary_sink_table.split(".", 1)
                    try:
                        cols = sqlalchemy.inspect(engine).get_columns(table_only, schema=schema_name)
                    except Exception:  # noqa: BLE001
                        # Some dialects' reflection breaks on some SQLAlchemy versions (duckdb-engine's pg_catalog
                        # query on SQLAlchemy 2.1). The column names still come from a zero-row SELECT.
                        # On this run's own connection: the sink's table isn't committed yet.
                        cols = [{"name": c, "type": "unknown"} for c in conn.exec_driver_sql(
                            f"SELECT * FROM {_quote(primary_sink_table, dialect)} WHERE 1=0").keys()]
                    if cols:
                        col_schema_meta = MetadataValue.table_schema(TableSchema(columns=[
                            TableColumn(name=c["name"], type=str(c.get("type", "unknown")))
                            for c in cols
                        ]))
                except Exception as _e:  # noqa: BLE001
                    context.log.warning(f"warehouse_pipeline: column schema probe failed: {_e}")

                metadata: Dict[str, Any] = {
                    "dagster/row_count": MetadataValue.int(primary_row_count),
                    "warehouse/dialect": MetadataValue.text(dialect),
                    "warehouse/step_count": MetadataValue.int(len(steps)),
                    "warehouse/sink_count": MetadataValue.int(len(sinks)),
                    "warehouse/compile_seconds": MetadataValue.float(compile_seconds),
                    "warehouse/execution_seconds": MetadataValue.float(round(total_execution_seconds, 4)),
                    "warehouse/rows_per_second": MetadataValue.float(
                        round(primary_row_count / max(total_execution_seconds, 1e-6), 1)
                    ),
                    "warehouse/cte_count": MetadataValue.int(len(all_ctes)),
                    "warehouse/sql": MetadataValue.md("```sql\n" + "\n\n".join(sql_log) + "\n```"),
                }
                if col_schema_meta is not None:
                    metadata["dagster/column_schema"] = col_schema_meta
                metadata.update(sink_metadata)
                if step_previews.get(local_sinks[0]["from"]):
                    metadata["warehouse/step_previews"] = MetadataValue.md(step_previews[local_sinks[0]["from"]])
                if include_preview and primary_row_count > 0:
                    primary = sinks[0]["table"]
                    try:
                        prev_rows = conn.exec_driver_sql(
                            f"SELECT * FROM {_quote(primary, dialect)} LIMIT {preview_rows}"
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

                if return_dataframe:
                    # Bridge: pull the primary sink back into pandas so
                    # downstream non-warehouse assets can consume it via the
                    # IO manager. Same connection, no extra round-trip.
                    import pandas as pd
                    primary_table = sinks[0]["table"]
                    df = pd.read_sql(
                        f"SELECT * FROM {_quote(primary_table, dialect)}", conn
                    )
                    metadata["dagster/row_count"] = MetadataValue.int(len(df))
                    context.add_output_metadata(metadata)
                    return df
            return dg.MaterializeResult(metadata=metadata)

        return Definitions(assets=[_warehouse_pipeline_asset])

    def _build_multi_asset_defs(
        self,
        *,
        sinks: List[Dict[str, Any]],
        steps: List[Dict[str, Any]],
        dialect: str,
        partitions_def,
        retry_policy,
        backfill_policy=None,
        all_tags: Dict[str, str],
        kinds: List[str],
        resolve_url,
        include_preview: bool,
        preview_rows: int,
        dry_run: bool = False,
    ) -> Definitions:
        """Multi-sink path — one Dagster asset per sink. `can_subset=True`
        so users can retry or backfill a single sink without rerunning
        the whole pipeline. dbt-analog: each sink is a "model"."""
        from dagster import AssetOut, multi_asset, MaterializeResult, AssetKey as _AssetKey
        outs: Dict[str, AssetOut] = {}
        # Cross-sink deps: if sink A's `from` step also feeds sink B, then
        # from Dagster's POV those sinks are peers (not upstream/downstream
        # of each other). Lineage between sinks would require a separate
        # design. Today all sinks share the same CTE preamble → they're
        # siblings under the same @multi_asset.
        for sink in sinks:
            out_kwargs: Dict[str, Any] = {
                "kinds": set(kinds),
                "group_name": self.group_name,
            }
            if sink.get("description"):
                out_kwargs["description"] = sink["description"]
            elif self.description:
                out_kwargs["description"] = self.description
            outs[sink["asset_name"]] = AssetOut(**out_kwargs)

        # multi_asset() accepts a subset of @asset kwargs — `owners` + `tags`
        # live on each AssetOut rather than on the decorator. `is_required=False`
        # is critical: with `can_subset=True`, Dagster still expects every
        # declared output to be yielded PER RUN unless the output is marked
        # optional. is_required=False lets the compute yield only the
        # selected sinks without triggering DagsterStepOutputNotFoundError.
        outs = {name: AssetOut(**{
            "is_required": False,
            **({"kinds": set(kinds)} if kinds else {}),
            **({"group_name": self.group_name} if self.group_name else {}),
            **({"owners": self.owners} if self.owners else {}),
            **({"tags": all_tags} if all_tags else {}),
            **({"description": _sink.get("description") or self.description}
               if (_sink.get("description") or self.description) else {}),
        }) for (name, _), _sink in zip(outs.items(), sinks)}

        ma_kwargs: Dict[str, Any] = dict(
            outs=outs,
            can_subset=True,
            name=self.asset_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        if partitions_def is not None:
            ma_kwargs["partitions_def"] = partitions_def
        if retry_policy is not None:
            ma_kwargs["retry_policy"] = retry_policy
        if backfill_policy is not None:
            ma_kwargs["backfill_policy"] = backfill_policy

        # Snapshot the closed-over refs for the compute fn.
        _sinks = list(sinks)
        _steps = list(steps)
        _dialect = dialect
        _include_preview = include_preview
        _preview_rows = preview_rows
        _dry_run = dry_run

        resource_key = self.resource_key
        if resource_key and not _dry_run:
            ma_kwargs["required_resource_keys"] = {resource_key}

        step_previews_on, step_preview_rows = self.step_previews, self.step_preview_rows

        @multi_asset(**ma_kwargs)
        def _warehouse_pipeline_multi_asset(context: AssetExecutionContext):
            import sqlalchemy
            import time as _time
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                # single_run backfill: represent the whole range as one joined token.
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            local_steps: List[Dict[str, Any]] = (
                _substitute_partition_key(_steps, partition_key) if partition_key else _steps  # type: ignore[assignment]
            )
            local_sinks: List[Dict[str, Any]] = (
                _substitute_partition_key(_sinks, partition_key) if partition_key else _sinks  # type: ignore[assignment]
            )
            if partition_key:
                context.log.info(f"warehouse_pipeline: partition_key={partition_key!r}")

            # Determine which sinks are selected for this run. can_subset=True
            # means a run may materialize a subset. If nothing is queried,
            # default to all (defensive — Dagster usually provides this).
            try:
                selected_names = set(context.op_execution_context.selected_output_names)  # type: ignore[union-attr]
            except Exception:  # noqa: BLE001
                selected_names = {s["asset_name"] for s in local_sinks}
            selected_sinks = [s for s in local_sinks if s["asset_name"] in selected_names]
            if not selected_sinks:
                # All were somehow deselected — nothing to do.
                context.log.info("warehouse_pipeline: no sinks selected; skipping.")
                return

            context.log.info(
                f"warehouse_pipeline: {len(selected_sinks)}/{len(local_sinks)} sink(s) selected: "
                f"{[s['asset_name'] for s in selected_sinks]}"
            )

            engine = None
            if not _dry_run:
                engine = _sql_engine(context, resource_key) if resource_key else sqlalchemy.create_engine(resolve_url())
            _compile_t0 = _time.time()
            # Compile the FULL CTE chain — selected sinks may reference any
            # earlier step's output. Compilation is cheap; execution is what
            # subsetting saves.
            all_ctes, step_refs = _compile_pipeline(local_steps, _dialect, engine)  # type: ignore[arg-type]
            compile_seconds = round(_time.time() - _compile_t0, 4)

            if _dry_run:
                for sink in selected_sinks:
                    sql = _compile_dry_run_sql(sink, step_refs, all_ctes, _dialect)
                    context.log.info(f"[DRY RUN] sink {sink['table']!r} (mode={(sink.get('mode') or 'replace').lower()}):\n{sql}")
                    yield MaterializeResult(
                        asset_key=_AssetKey([sink["asset_name"]]),
                        metadata={
                            "warehouse/dialect": MetadataValue.text(_dialect),
                            "warehouse/table": MetadataValue.text(sink["table"]),
                            "warehouse/mode": MetadataValue.text(sink.get("mode") or "replace"),
                            "sql": MetadataValue.md(f"```sql\n{sql}\n```"),
                            "status": MetadataValue.text("dry_run — not executed"),
                        },
                    )
                return

            step_previews = _plain_step_previews(context, engine, _dialect, local_steps, step_preview_rows) if step_previews_on else {}
            with engine.begin() as conn:
                # Auto-create any schema referenced in a sink `table:` (dbt-parity).
                _schemas_needed = {
                    t.split(".", 1)[0] for t in (s["table"] for s in selected_sinks) if "." in t
                }
                for _sch in sorted(_schemas_needed):
                    try:
                        conn.exec_driver_sql(f"CREATE SCHEMA IF NOT EXISTS {_quote(_sch, _dialect)}")
                    except Exception as _e:  # noqa: BLE001
                        context.log.warning(f"schema {_sch!r} auto-create failed: {_e}")
                for sink in selected_sinks:
                    context.log.info(f"sink {sink['table']}: executing")
                    sql, exec_seconds = _execute_sink(conn, sink, step_refs, all_ctes, _dialect)
                    # Views don't have a stable row count; COUNT(*) still works.
                    row_count = int(conn.exec_driver_sql(
                        f"SELECT COUNT(*) FROM {_quote(sink['table'], _dialect)}"
                    ).scalar() or 0)

                    # Column schema for THIS sink (per-asset metadata).
                    col_schema_meta = None
                    try:
                        from dagster import TableSchema, TableColumn
                        schema_name = None
                        table_only = sink["table"]
                        if "." in table_only:
                            schema_name, table_only = table_only.split(".", 1)
                        try:
                            cols = sqlalchemy.inspect(engine).get_columns(table_only, schema=schema_name)
                        except Exception:  # noqa: BLE001
                            # Reflection can break per dialect / SQLAlchemy version; names come from a zero-row SELECT.
                            cols = [{"name": c, "type": "unknown"} for c in conn.exec_driver_sql(
                                f"SELECT * FROM {_quote(sink['table'], _dialect)} WHERE 1=0").keys()]
                        if cols:
                            col_schema_meta = MetadataValue.table_schema(TableSchema(columns=[
                                TableColumn(name=c["name"], type=str(c.get("type", "unknown")))
                                for c in cols
                            ]))
                    except Exception:  # noqa: BLE001
                        pass

                    md: Dict[str, Any] = {
                        "dagster/row_count": MetadataValue.int(row_count),
                        "warehouse/dialect": MetadataValue.text(_dialect),
                        "warehouse/mode": MetadataValue.text(sink.get("mode") or "replace"),
                        "warehouse/table": MetadataValue.text(sink["table"]),
                        "warehouse/compile_seconds": MetadataValue.float(compile_seconds),
                        "warehouse/execution_seconds": MetadataValue.float(exec_seconds),
                        "warehouse/rows_per_second": MetadataValue.float(
                            round(row_count / max(exec_seconds, 1e-6), 1)
                        ),
                        "warehouse/cte_count": MetadataValue.int(len(all_ctes)),
                        "warehouse/sql": MetadataValue.md(f"```sql\n{sql}\n```"),
                    }
                    if col_schema_meta is not None:
                        md["dagster/column_schema"] = col_schema_meta
                    if step_previews.get(sink["from"]):
                        md["warehouse/step_previews"] = MetadataValue.md(step_previews[sink["from"]])
                    if _include_preview and row_count > 0:
                        try:
                            prev_rows = conn.exec_driver_sql(
                                f"SELECT * FROM {_quote(sink['table'], _dialect)} LIMIT {_preview_rows}"
                            ).fetchall()
                            if prev_rows:
                                cols_p = list(prev_rows[0]._mapping.keys())
                                md["preview"] = MetadataValue.md(
                                    "| " + " | ".join(cols_p) + " |\n"
                                    "| " + " | ".join(["---"] * len(cols_p)) + " |\n" +
                                    "\n".join("| " + " | ".join(str(v) for v in r) + " |" for r in prev_rows)
                                )
                        except Exception as e:  # noqa: BLE001
                            context.log.warning(f"preview emission failed: {e}")

                    context.log.info(
                        f"sink {sink['table']}: {row_count} rows in {exec_seconds}s "
                        f"({round(row_count / max(exec_seconds, 1e-6), 1)} rows/s)"
                    )
                    yield MaterializeResult(
                        asset_key=_AssetKey.from_user_string(sink["asset_name"]),
                        metadata=md,
                    )

        return Definitions(assets=[_warehouse_pipeline_multi_asset])
