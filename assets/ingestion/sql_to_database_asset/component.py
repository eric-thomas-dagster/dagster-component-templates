"""SQL to Database Asset Component.

Reads rows from a source database table/query and writes them to a destination
database table via SQLAlchemy. Designed to be triggered by sql_monitor or a schedule.

Supports any SQLAlchemy-compatible source and destination (Postgres, MySQL, MSSQL,
SQLite, Snowflake, BigQuery, Redshift, DuckDB, etc.).
"""
from typing import Any, Dict, List, Literal, Optional, Union
import dagster as dg
from dagster import AssetExecutionContext, BackfillPolicy, Config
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


# BEGIN CDC delete-flag coercion (inlined per component; keep copies identical — see tests/test_cdc_delete_semantics.py)
def _is_delete_flag(value) -> bool:
    """True when a delete_column's raw value marks a row for CDC delete. Accepts a real
    bool, a numeric truthy value, or a case-insensitive string marker -- CDC sources vary
    widely in how they encode "this row was deleted" (bool column, 0/1, 'D'/'DELETE', ...)."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() in ("true", "1", "yes", "y", "d", "delete", "deleted")


def _coerce_delete_column(df, delete_column):
    """Returns a copy of df with delete_column coerced to 0/1 ints -- a boolean literal
    that's portable across every SQL dialect this component supports, unlike `true`/`TRUE`
    (rejected by some engines in this comparison position)."""
    df = df.copy()
    df[delete_column] = df[delete_column].apply(_is_delete_flag).astype(int)
    return df
# END CDC delete-flag coercion


# BEGIN upsert-merge-sql (inlined per component; keep copies identical — see tests/test_upsert_merge_sql_drift.py)
def build_merge_sql(schema, table, staging_table, columns, key_columns, quote='"'):
    """Standard-SQL MERGE INTO statement moving staged rows into `table`, updating matched
    rows by `key_columns` and inserting the rest -- the upsert mechanism behind
    `if_exists='upsert'`. Supported natively (confirmed per-platform, not assumed) by
    Snowflake, Databricks SQL/Delta, and Amazon Redshift (AWS added real MERGE support --
    see docs.aws.amazon.com/redshift/latest/dg/r_MERGE.html)."""
    def q(name):
        return f"{quote}{name}{quote}"

    full_table = f"{q(schema)}.{q(table)}" if schema else q(table)
    full_staging = f"{q(schema)}.{q(staging_table)}" if schema else q(staging_table)
    on_clause = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key_columns)
    non_key_cols = [c for c in columns if c not in key_columns]
    insert_cols = ", ".join(q(c) for c in columns)
    insert_vals = ", ".join(f"s.{q(c)}" for c in columns)
    update_clause = ""
    if non_key_cols:
        set_clause = ", ".join(f"{q(c)} = s.{q(c)}" for c in non_key_cols)
        update_clause = f"WHEN MATCHED THEN UPDATE SET {set_clause} "
    return (
        f"MERGE INTO {full_table} AS t USING {full_staging} AS s ON {on_clause} "
        f"{update_clause}"
        f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
    )
# END upsert-merge-sql


_UPSERT_DIALECT_QUOTE = {"mysql": "`", "mariadb": "`"}


_NEEDS_UNIQUE_KEY = ("postgresql", "sqlite", "duckdb", "mysql", "mariadb")


def _has_unique_key(conn, table, schema, key_columns):
    """Whether the database itself keeps `key_columns` unique in `table`. ON CONFLICT fails without that, and
    ON DUPLICATE KEY UPDATE quietly adds the rows a second time."""
    import sqlalchemy

    inspector = sqlalchemy.inspect(conn)
    found = []
    for read in (
        lambda: [inspector.get_pk_constraint(table, schema=schema).get("constrained_columns")],
        lambda: [u.get("column_names") for u in inspector.get_unique_constraints(table, schema=schema)],
        lambda: [i.get("column_names") for i in inspector.get_indexes(table, schema=schema)
                 if i.get("unique") and not any(k.endswith("_where") and v is not None for k, v in (i.get("dialect_options") or {}).items())],
    ):
        try:
            found += read()
        except Exception:  # not every dialect can list all three
            pass
    return any(c and set(c) == set(key_columns) for c in found)


def build_update_then_insert_sql(dialect, schema, table, staging_table, columns, key_columns):
    """The same upsert in two statements, for a table without a unique key on `key_columns`."""
    quote = _UPSERT_DIALECT_QUOTE.get(dialect, '"')

    def q(name):
        return f"{quote}{name}{quote}"

    full_table = f"{q(schema)}.{q(table)}" if schema else q(table)
    full_staging = f"{q(schema)}.{q(staging_table)}" if schema else q(staging_table)
    same = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key_columns)
    others = [c for c in columns if c not in key_columns]
    statements = []
    if others and dialect in ("mysql", "mariadb"):
        statements.append(f"UPDATE {full_table} AS t JOIN {full_staging} AS s ON {same} SET " + ", ".join(f"t.{q(c)} = s.{q(c)}" for c in others))
    elif others:
        statements.append(f"UPDATE {full_table} AS t SET " + ", ".join(f"{q(c)} = s.{q(c)}" for c in others) + f" FROM {full_staging} AS s WHERE {same}")
    statements.append(
        f"INSERT INTO {full_table} ({', '.join(q(c) for c in columns)}) SELECT {', '.join('s.' + q(c) for c in columns)} "
        f"FROM {full_staging} AS s WHERE NOT EXISTS (SELECT 1 FROM {full_table} AS t WHERE {same})"
    )
    return statements


def build_dialect_upsert_sql(dialect, schema, table, staging_table, columns, key_columns):
    """Dialect-appropriate upsert SQL moving staged rows into `table`, keyed by
    `key_columns`. Postgres/SQLite/DuckDB use INSERT...ON CONFLICT; MySQL/MariaDB use
    INSERT...ON DUPLICATE KEY UPDATE (both require a UNIQUE/PRIMARY KEY constraint on
    key_columns at the database level -- this function only builds the SQL, it doesn't
    create one); mssql/oracle/snowflake use a standard MERGE INTO (build_merge_sql).
    Raises for a dialect with no known portable upsert syntax here -- including 'redshift'
    via a plain postgresql:// URL, which this dispatch can't see is actually Redshift (which
    does NOT support ON CONFLICT) -- use dataframe_to_redshift's own upsert for that."""
    quote = _UPSERT_DIALECT_QUOTE.get(dialect, '"')

    def q(name):
        return f"{quote}{name}{quote}"

    full_table = f"{q(schema)}.{q(table)}" if schema else q(table)
    full_staging = f"{q(schema)}.{q(staging_table)}" if schema else q(staging_table)
    non_key_cols = [c for c in columns if c not in key_columns]
    insert_cols = ", ".join(q(c) for c in columns)
    select_cols = ", ".join(q(c) for c in columns)

    if dialect in ("postgresql", "sqlite", "duckdb"):
        conflict_cols = ", ".join(q(c) for c in key_columns)
        if non_key_cols:
            set_clause = ", ".join(f"{q(c)} = EXCLUDED.{q(c)}" for c in non_key_cols)
            action = f"DO UPDATE SET {set_clause}"
        else:
            action = "DO NOTHING"
        return (
            f"INSERT INTO {full_table} ({insert_cols}) SELECT {select_cols} FROM {full_staging} "
            # WHERE 1=1 is load-bearing, not decorative: SQLite's parser reads a bare
            # "... FROM x ON CONFLICT" as a continuation of a FROM-join clause and fails
            # with "near 'DO': syntax error" -- confirmed empirically against sqlite3
            # 3.50.4. A trailing WHERE before ON CONFLICT disambiguates it on every
            # dialect in this bucket (Postgres/DuckDB accept it as a no-op filter).
            f"WHERE 1=1 ON CONFLICT ({conflict_cols}) {action}"
        )
    if dialect in ("mysql", "mariadb"):
        if non_key_cols:
            set_clause = ", ".join(f"{q(c)} = VALUES({q(c)})" for c in non_key_cols)
            return (
                f"INSERT INTO {full_table} ({insert_cols}) SELECT {select_cols} FROM {full_staging} "
                f"ON DUPLICATE KEY UPDATE {set_clause}"
            )
        return f"INSERT IGNORE INTO {full_table} ({insert_cols}) SELECT {select_cols} FROM {full_staging}"
    if dialect in ("mssql", "oracle", "snowflake"):
        merge = build_merge_sql(schema, table, staging_table, columns, key_columns, quote=quote)
        return merge + ";" if dialect == "mssql" else merge  # SQL Server refuses a MERGE without one
    raise ValueError(
        f"sql_to_database_asset: if_exists='upsert' has no known syntax for SQLAlchemy "
        f"dialect {dialect!r}. Supported: postgresql, sqlite, duckdb, mysql, mariadb, "
        f"mssql, oracle, snowflake."
    )


def _apply_column_mapping(df, column_mapping, mode):
    """rename_and_keep_all (default): rename matching columns, pass every other column
    through unchanged. mapped_only: rename, then drop every column NOT named in
    column_mapping -- an explicit allow-list some ADF Copy activity mappings rely on."""
    if not column_mapping:
        return df
    df = df.rename(columns=column_mapping)
    if mode == "mapped_only":
        keep = [c for c in column_mapping.values() if c in df.columns]
        df = df[keep]
    return df


_DESTINATION_OPTION_KEYS = ("keep_identity", "keep_nulls", "batch_size", "table_lock", "check_constraints")


# BEGIN run-template vars (inlined per component; keep copies identical, see tests/test_run_template_vars.py)
def _run_template_vars(context, partition_key=None):
    """Run-time values a `template_vars: true` component substitutes into its text as `{name}`.

    Written as single-brace `{name}` because Dagster renders every component string through Jinja
    when the YAML loads: Airflow's `{{ ds }}` would be rendered (to an empty string) at LOAD time,
    while `{ds}` survives to run time. Names (Airflow equivalent in brackets):
      partition_key            the run's partition key (comma-joined for a key range) [-]
      partition_date           YYYY-MM-DD start of the partition's time window
      partition_start/_end     ISO datetimes of the partition's time window
      partition_<dimension>    each dimension's key of a multi-partition
      ds / ds_nodash           YYYY-MM-DD / YYYYMMDD of the logical date [{{ ds }} / {{ ds_nodash }}]
      ts / ts_nodash           ISO logical datetime / YYYYMMDDTHHMMSS [{{ ts }} / {{ ts_nodash }}]
      logical_date             ISO logical datetime, same as ts [{{ logical_date }}]
      data_interval_start/_end ISO datetimes [{{ data_interval_start }} / {{ data_interval_end }}]
      prev_ds / next_ds (+ _nodash)  the calendar day before / after ds [{{ prev_ds }} / {{ next_ds }}]
      run_id                   the Dagster run id [{{ run_id }}]
      retry_number / try_number  0-based retry of this step / 1-based attempt [{{ ti.try_number }}]
    Any date/time name also takes a strftime format after a colon: `{ts:%H}`, `{logical_date:%Y/%m/%d}`,
    `{data_interval_end:%Y%m%d%H}` (Airflow's `{{ logical_date.strftime("%H") }}`), and/or an offset
    of days, hours or weeks: `{ds:-3d}`, `{ds_nodash:+1w}`, `{ts:-2h:%H}` (Airflow's `macros.ds_add`).
    `{ts@America/New_York:%Y-%m-%d}` reads the moment in that time zone first (daylight saving included).
    Logical date: the start of the partition's time window. A partition key that isn't time-based
    but reads as a date ('2026-01-03', '20260103', '2026-01-03-05:00') is used as one. An
    unpartitioned run uses, in order: the `template_vars/logical_date` run tag (ISO date or datetime,
    to pin the business date of a manual rerun), its schedule tick (the dagster/scheduled_execution_time
    tag), else the current UTC time, with data_interval_start == data_interval_end; it has no
    partition_* names. With the run tag `template_vars/interval_cron` (and optionally
    `template_vars/interval_timezone`, default UTC) an unpartitioned run reproduces Airflow 2's data
    interval: data_interval_end = that time, data_interval_start = the cron's previous tick, and
    ds / ts / logical_date = data_interval_start. Set it with cron_schedule's `tags`.

    `partition_key` renders the values of ONE key of a backfill range (backfill_policy single_run)."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz

    try:
        run_id = context.run.run_id
    except Exception:
        run_id = getattr(context, "run_id", "")
    tokens = {"run_id": str(run_id or "")}
    try:
        retry = int(getattr(context, "retry_number", 0) or 0)
    except Exception:
        retry = 0
    tokens["retry_number"] = str(retry)
    tokens["try_number"] = str(retry + 1)
    keys = []
    try:
        partitioned = bool(context.has_partition_key or context.has_partition_key_range)
    except Exception:
        partitioned = False
    if partition_key is not None:
        keys = [partition_key]
    elif partitioned:  # also true for an unpartitioned asset inside a partitioned run
        for read in (lambda: list(context.partition_keys), lambda: [context.partition_key],
                     lambda: [context.run.tags["dagster/partition"]]):
            try:
                keys = [k for k in read() if k is not None]
            except Exception:
                continue
            if keys:
                break
    start = end = None
    if keys:
        tokens["partition_key"] = ",".join(str(k) for k in keys)
        try:
            if partition_key is not None:
                window = context.assets_def.partitions_def.time_window_for_partition_key(partition_key)
            else:
                window = context.partition_time_window
            start, end = window.start, window.end
        except Exception:
            first = str(keys[0])
            for fmt, step in (("%Y-%m-%d-%H:%M", _td(hours=1)), ("%Y-%m-%d", _td(days=1)), ("%Y%m%d", _td(days=1))):
                try:
                    start = _dt.strptime(first, fmt).replace(tzinfo=_tz.utc)
                except ValueError:
                    continue
                end = start + step
                break
        if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
            for dimension, value in keys[0].keys_by_dimension.items():
                tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
        if start is not None:
            tokens["partition_start"] = start.strftime("%Y-%m-%dT%H:%M:%S")
            tokens["partition_end"] = end.strftime("%Y-%m-%dT%H:%M:%S")
            tokens["partition_date"] = start.strftime("%Y-%m-%d")
    if start is None:
        tags = {}
        try:
            tags = dict(context.run.tags or {})
        except Exception:
            pass
        for tag in ("template_vars/logical_date", "dagster/scheduled_execution_time"):
            raw = tags.get(tag)
            if not raw:
                continue
            try:
                start = _dt.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
            except ValueError:
                if tag == "template_vars/logical_date":
                    raise ValueError(f"template_vars: run tag {tag}={raw!r} is not an ISO date or datetime.") from None
                start = None
                continue
            if start.tzinfo is None:
                start = start.replace(tzinfo=_tz.utc)
            break
        if start is None:
            start = _dt.now(_tz.utc).replace(microsecond=0)
        end = start
        cron = tags.get("template_vars/interval_cron")
        if cron:
            zone = tags.get("template_vars/interval_timezone") or "UTC"
            try:
                from dagster._utils.schedules import reverse_cron_string_iterator as _rev
            except ImportError as exc:  # pragma: no cover - older/newer Dagster without the helper
                raise ValueError("template_vars/interval_cron needs dagster._utils.schedules.reverse_cron_string_iterator") from exc
            previous = next(_rev(end.timestamp() - 1, str(cron), str(zone)))
            start = previous.astimezone(end.tzinfo) if end.tzinfo else previous
    tokens.update({
        "ds": start.strftime("%Y-%m-%d"),
        "ds_nodash": start.strftime("%Y%m%d"),
        "ts": start.isoformat(),
        "ts_nodash": start.strftime("%Y%m%dT%H%M%S"),
        "logical_date": start.isoformat(),
        "data_interval_start": start.isoformat(),
        "data_interval_end": end.isoformat(),
        "prev_ds": (start - _td(days=1)).strftime("%Y-%m-%d"),
        "prev_ds_nodash": (start - _td(days=1)).strftime("%Y%m%d"),
        "next_ds": (start + _td(days=1)).strftime("%Y-%m-%d"),
        "next_ds_nodash": (start + _td(days=1)).strftime("%Y%m%d"),
    })
    return tokens


def _render_run_template(value, tokens):
    """Replace known `{name}` tokens in strings, recursively through dicts and lists. Only names in
    `tokens` are replaced, so other braces (JSON, awk '{print $1}', shell `${var}`) are left alone;
    `${name}` is never touched. A `{partition_...}` name the run doesn't have (an unpartitioned run,
    or a dimension the partition doesn't have) raises instead of silently running with it.
    `{name:FORMAT}` formats a date/time name with strftime, e.g. `{ts:%H}` or `{ds:%Y/%m/%d}`;
    `{name:+Nd}` / `{name:-Nh}` / `{name:+Nw}` shifts it by days, hours or weeks first, keeping the
    name's own layout (`{ds_nodash:-3d}` is YYYYMMDD) unless a format follows: `{ds:-3d:%Y%m%d}`.
    Using either on a name whose value isn't a date/time (run_id, a non-date partition key) raises.
    `{name@Area/City}` converts the moment to that time zone before the offset and format:
    `{ts@America/New_York:-1d:%Y%m%d}`. It needs a name with a time and a zone (ts, logical_date,
    data_interval_start/_end); on others, and for an unknown zone, it raises."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td

    def _parse(name, raw):
        text = str(raw).replace("Z", "+00:00")
        for layout in ("%Y%m%dT%H%M%S", "%Y%m%d"):
            try:
                return _dt.strptime(text, layout)
            except ValueError:
                pass
        try:
            return _dt.fromisoformat(text)
        except ValueError:
            return None

    def _layout(name, raw):
        text = str(raw)
        if _re.fullmatch(r"\d{8}T\d{6}", text):
            return "%Y%m%dT%H%M%S"
        if _re.fullmatch(r"\d{8}", text):
            return "%Y%m%d"
        if _re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            return "%Y-%m-%d"
        if _re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", text):
            return "%Y-%m-%dT%H:%M:%S"
        return None

    if isinstance(value, str):
        def _one(match):
            name, zone, fmt = match.group(1), match.group(2), match.group(3)
            if name in tokens:
                if zone is not None:
                    from zoneinfo import ZoneInfo as _Zone
                    when = _parse(name, tokens[name])
                    if when is None or when.tzinfo is None:
                        raise ValueError(
                            f"template_vars: {{{name}@{zone}}} -- {name} ({tokens[name]!r}) has no time zone to convert "
                            "from; use ts, logical_date, data_interval_start or data_interval_end."
                        )
                    try:
                        moved = when.astimezone(_Zone(zone)).isoformat()
                    except Exception as exc:
                        raise ValueError(f"template_vars: {{{name}@{zone}}} -- unknown time zone {zone!r}.") from exc
                    if fmt is None:
                        return moved
                    return _render_run_template("{" + name + ":" + fmt + "}", {**tokens, name: moved})
                if fmt is None:
                    return tokens[name]
                offset = _re.fullmatch(r"([+-]\d+)([dhw])(?::(.+))?", fmt)
                when = _parse(name, tokens[name])
                if when is None:
                    raise ValueError(
                        f"template_vars: {{{name}:{fmt}}} -- {name} is not a date/time in this run "
                        f"({tokens[name]!r}); a :format or :offset applies to ds, ts, logical_date, "
                        "data_interval_start/_end, prev_ds/next_ds (+ _nodash) and a time-based partition's "
                        "partition_date/_start/_end."
                    )
                if offset is None:
                    return when.strftime(fmt)
                amount, unit, out = int(offset.group(1)), offset.group(2), offset.group(3)
                when = when + {"d": _td(days=amount), "h": _td(hours=amount), "w": _td(weeks=amount)}[unit]
                if out:
                    return when.strftime(out)
                layout = _layout(name, tokens[name])
                return when.strftime(layout) if layout else when.isoformat()
            if name.startswith("partition_"):
                raise ValueError(
                    f"template_vars: {{{name}}} has no value in this run ("
                    + ("unpartitioned run" if "partition_key" not in tokens else "available: " + ", ".join(sorted(t for t in tokens if t.startswith("partition_"))))
                    + ")."
                )
            return match.group(0)

        return _re.sub(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)(?:@([A-Za-z][A-Za-z0-9_+/-]*))?(?::([^{}\n]+))?\}", _one, value)
    if isinstance(value, dict):
        return {k: _render_run_template(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_render_run_template(v, tokens) for v in value)
    return value
# END run-template vars


def _with_installed_driver(url):
    """SQLAlchemy 2.1 takes psycopg 3 for a bare `postgresql://`. Where only psycopg2 is installed, say so in the URL."""
    from importlib.util import find_spec

    text = str(url)
    for bare in ("postgresql://", "postgres://"):
        if text.startswith(bare) and find_spec("psycopg2"):
            if bare == "postgres://" or not find_spec("psycopg"):
                return "postgresql+psycopg2://" + text[len(bare):]
    return url


def _upstream_value(loaded, name, spec, partition_key=None, several=False):
    """One value out of what an upstream asset returned: the value itself, or a field of its (first) row."""
    if several and isinstance(loaded, dict) and partition_key in loaded:   # a range of partitions loads as {key: value}
        loaded = loaded[partition_key]
    field = spec.get("field")
    if field is not None:
        if hasattr(loaded, "to_dict") and hasattr(loaded, "iloc"):         # a DataFrame
            loaded = loaded.to_dict("records")
        if isinstance(loaded, (list, tuple)):
            loaded = loaded[0] if loaded else {}
        if not isinstance(loaded, dict) or field not in loaded:
            raise ValueError(
                f"sql_to_database_asset: source parameter {name!r} reads {field!r} from {spec['upstream']!r}, "
                f"which gave {sorted(map(str, loaded)) if isinstance(loaded, dict) else type(loaded).__name__}."
            )
        loaded = loaded[field]
    return loaded.item() if hasattr(loaded, "item") and callable(loaded.item) else loaded


def resolve_source_parameters(source_parameters, run_config_values=None, upstream=None):
    """Values bound to source_query's :name markers. Each value is a literal, {env: NAME}
    (read from that env var at run time), {run_config: KEY} (read from the run config's
    source_parameters[KEY] at launch; add `default:` to make it optional), or {upstream: ASSET,
    field: NAME}, whose values the caller passes in `upstream` by parameter name."""
    run_config_values = run_config_values or {}
    out = {}
    for name, value in (source_parameters or {}).items():
        if isinstance(value, dict) and "env" in value:
            out[name] = _require_env(value["env"])
        elif isinstance(value, dict) and "run_config" in value:
            key = value["run_config"]
            if key in run_config_values:
                out[name] = run_config_values[key]
            elif "default" in value:
                out[name] = value["default"]
            else:
                raise ValueError(
                    f"sql_to_database_asset: source parameter {name!r} reads run config key {key!r}, "
                    f"which this run's config does not set (set source_parameters.{key} in the "
                    f"asset's run config)."
                )
        elif isinstance(value, dict) and "upstream" in value:
            out[name] = (upstream or {})[name]
        else:
            out[name] = value
    return out


def mssql_tablock_insert_sql(qualified_table, quoted_columns):
    """INSERT ... WITH (TABLOCK) for SQL Server (the OLE DB fast-load table lock)."""
    marks = ", ".join(f":p{i}" for i in range(len(quoted_columns)))
    return f"INSERT INTO {qualified_table} WITH (TABLOCK) ({', '.join(quoted_columns)}) VALUES ({marks})"


def _mssql_tablock_method(pd_table, conn, keys, data_iter):
    from sqlalchemy import text

    prep = conn.dialect.identifier_preparer
    name = prep.quote(pd_table.name)
    if pd_table.schema:
        name = f"{prep.quote(pd_table.schema)}.{name}"
    sql = mssql_tablock_insert_sql(name, [prep.quote(k) for k in keys])
    rows = [{f"p{i}": v for i, v in enumerate(r)} for r in data_iter]
    if rows:
        conn.execute(text(sql), rows)


def _mssql_has_identity_column(conn, qualified_table):
    """Whether a SQL Server table has an identity column. SET IDENTITY_INSERT on a table
    without one is error 8106."""
    from sqlalchemy import text

    found = conn.execute(
        text("SELECT COUNT(*) FROM sys.identity_columns WHERE object_id = OBJECT_ID(:qualified_table)"),
        {"qualified_table": qualified_table},
    ).scalar()
    return bool(found)


def write_with_destination_options(df, dest_table, dst_engine, schema, if_exists, chunksize, options, log=None):
    """Plain (non-upsert) write honouring destination_options -- the OLE DB destination's
    fast-load options. Options a dialect has no equivalent for are logged as not applicable
    and returned in the second list."""
    import sqlalchemy

    opts = dict(options or {})
    unknown = sorted(set(opts) - set(_DESTINATION_OPTION_KEYS))
    if unknown:
        raise ValueError(f"sql_to_database_asset: unknown destination_options {unknown}; known: {list(_DESTINATION_OPTION_KEYS)}")
    dialect = dst_engine.dialect.name
    prep = dst_engine.dialect.identifier_preparer
    full = f"{prep.quote(schema)}.{prep.quote(dest_table)}" if schema else prep.quote(dest_table)
    batch = int(opts.get("batch_size") or chunksize)
    applied, not_applicable = [], []
    if opts.get("batch_size"):
        applied.append(f"batch_size={batch}")
    pre, post = [], []
    method = "multi"

    if opts.get("keep_identity"):
        if dialect != "mssql":
            not_applicable.append(f"keep_identity ({dialect} inserts explicit identity values as given)")
    if opts.get("check_constraints") is False:
        if dialect == "mssql":
            pre.append(f"ALTER TABLE {full} NOCHECK CONSTRAINT ALL")
            post.append(f"ALTER TABLE {full} CHECK CONSTRAINT ALL")
            applied.append("check_constraints=false")
        elif dialect == "sqlite":
            pre.append("PRAGMA ignore_check_constraints = ON")
            post.append("PRAGMA ignore_check_constraints = OFF")
            applied.append("check_constraints=false")
        else:
            not_applicable.append(f"check_constraints=false ({dialect} always checks constraints on INSERT)")
    elif opts.get("check_constraints") is True:
        applied.append("check_constraints=true (row INSERTs check constraints)")
    if opts.get("table_lock"):
        if dialect == "mssql":
            method = _mssql_tablock_method
            applied.append("table_lock (WITH (TABLOCK))")
        elif dialect == "postgresql":
            pre.append(f"LOCK TABLE {full} IN SHARE ROW EXCLUSIVE MODE")
            applied.append("table_lock (LOCK TABLE)")
        else:
            not_applicable.append(f"table_lock (no table lock hint on {dialect})")
    split_nulls = False
    if opts.get("keep_nulls") is False:
        if if_exists == "append":
            split_nulls = True
            applied.append("keep_nulls=false (NULL columns left out so column defaults apply)")
        else:
            not_applicable.append(f"keep_nulls=false (only with if_exists=append, got {if_exists})")
    elif opts.get("keep_nulls") is True:
        applied.append("keep_nulls=true (NULLs written as NULL)")

    with dst_engine.begin() as conn:
        exists = sqlalchemy.inspect(conn).has_table(dest_table, schema=schema)
        if not exists or if_exists in ("replace", "fail"):
            # Create (or replace / fail on) the table first, so lock / identity /
            # constraint statements have a table to act on; rows are then appended.
            df.head(0).to_sql(dest_table, con=conn, schema=schema, if_exists=if_exists, index=False, dtype=_table_write_options(dst_engine, df).get("dtype"))
        if opts.get("keep_identity") and dialect == "mssql":
            # Checked here, not earlier: the table may only just have been created, and
            # if_exists=replace recreates it without its identity column.
            if _mssql_has_identity_column(conn, full):
                pre.append(f"SET IDENTITY_INSERT {full} ON")
                post.append(f"SET IDENTITY_INSERT {full} OFF")
                applied.append("keep_identity")
            else:
                not_applicable.append(f"keep_identity ({full} has no identity column; values are inserted as given)")
        for stmt in pre:
            conn.execute(sqlalchemy.text(stmt))
        if split_nulls:
            mask = df.isna()
            for _, idx in mask.groupby(list(mask.columns), sort=False).groups.items():
                cols = [c for c in df.columns if not mask.loc[idx[0], c]] or list(df.columns)
                df.loc[idx, cols].to_sql(dest_table, con=conn, schema=schema, if_exists="append", index=False, method=method, chunksize=batch)
        else:
            df.to_sql(dest_table, con=conn, schema=schema, if_exists="append", index=False, method=method, chunksize=batch)
        for stmt in post:
            conn.execute(sqlalchemy.text(stmt))
    if log is not None:
        if applied:
            log.info(f"destination_options applied: {', '.join(applied)}")
        for item in not_applicable:
            log.warning(f"destination_options not applicable: {item}")
    return applied, not_applicable


def write_or_upsert(df, dest_table, dst_engine, schema, if_exists, upsert_key_columns, chunksize, run_id, delete_column=None, destination_options=None, log=None):
    """Write `df` to `dest_table`, or -- when if_exists='upsert' -- write it to a staging
    table and upsert from there by `upsert_key_columns`. Shared by every write call site in
    this component (a normal tick and a combined-range backfill both write once).

    delete_column (CDC apply): when set, rows flagged for delete are removed from the
    TARGET (by key, via a portable DELETE...WHERE EXISTS correlated subquery against
    staging -- plain ANSI SQL, not a dialect extension) and dropped from staging before the
    normal upsert runs, so they're never re-inserted -- including a delete for a key the
    target never had (it's simply absent from staging afterward, so the upsert below has
    nothing to insert for it)."""
    if if_exists != "upsert" and destination_options:
        write_with_destination_options(df, dest_table, dst_engine, schema, if_exists, chunksize, destination_options, log)
        return
    if if_exists != "upsert":
        df.to_sql(dest_table, con=dst_engine, schema=schema, if_exists=if_exists, index=False, **_table_write_options(dst_engine, df, chunksize))
        return
    if destination_options:
        if destination_options.get("batch_size"):
            chunksize = int(destination_options["batch_size"])
        rest = sorted(k for k in destination_options if k != "batch_size")
        if rest and log is not None:
            log.warning(f"destination_options not applicable with if_exists='upsert' (staged MERGE): {rest}")
    if not upsert_key_columns:
        raise ValueError("sql_to_database_asset: if_exists='upsert' requires upsert_key_columns.")
    import sqlalchemy

    if delete_column:
        if delete_column not in df.columns:
            raise ValueError(f"delete_column={delete_column!r} is not a column in the DataFrame.")
        df = _coerce_delete_column(df, delete_column)

    dialect = dst_engine.dialect.name
    quote = _UPSERT_DIALECT_QUOTE.get(dialect, '"')
    full_target = f"{quote}{schema}{quote}.{quote}{dest_table}{quote}" if schema else f"{quote}{dest_table}{quote}"
    target_exists = sqlalchemy.inspect(dst_engine).has_table(dest_table, schema=schema)

    stage_table = f"{dest_table}_stage_{run_id.replace('-', '')[:12]}"
    full_stage = f"{quote}{schema}{quote}.{quote}{stage_table}{quote}" if schema else f"{quote}{stage_table}{quote}"

    # Auto-create path (target doesn't exist yet): a delete-flagged row has nothing to
    # delete and must never be inserted -- strip it before it ever reaches the table
    # that becomes the target via rename below.
    stage_df = df[df[delete_column] == 0] if (delete_column and not target_exists) else df
    stage_df.to_sql(stage_table, con=dst_engine, schema=schema, if_exists="replace", index=False, **_table_write_options(dst_engine, stage_df, chunksize))

    with dst_engine.begin() as conn:
        if not target_exists:
            if dialect == "mssql":  # no ALTER TABLE ... RENAME there
                conn.execute(sqlalchemy.text("EXEC sp_rename :old, :new"), {"old": full_stage, "new": dest_table})
            else:
                conn.execute(sqlalchemy.text(f"ALTER TABLE {full_stage} RENAME TO {quote}{dest_table}{quote}"))
            if dialect in ("postgresql", "sqlite", "duckdb", "mysql", "mariadb"):
                # ON CONFLICT / ON DUPLICATE KEY UPDATE both require a UNIQUE index on the
                # key columns to even parse -- pandas' own auto-created table never has
                # one, so a freshly-created target needs one added before any later
                # upsert run can match rows by key. A unique INDEX (not ALTER TABLE ADD
                # CONSTRAINT) is the one mechanism all 5 of these dialects share --
                # SQLite in particular has no ALTER TABLE ADD CONSTRAINT at all.
                # No "IF NOT EXISTS": this only ever runs once, right after the table
                # itself was first created, so the index can't already exist -- and
                # skipping it sidesteps MySQL<8.0's lack of CREATE INDEX IF NOT EXISTS.
                key_cols_sql = ", ".join(f"{quote}{c}{quote}" for c in upsert_key_columns)
                conn.execute(sqlalchemy.text(
                    f"CREATE UNIQUE INDEX {quote}{dest_table}_upsert_key{quote} "
                    f"ON {full_target} ({key_cols_sql})"
                ))
        else:
            if delete_column:
                on_clause = " AND ".join(
                    f"{full_target}.{quote}{c}{quote} = {full_stage}.{quote}{c}{quote}"
                    for c in upsert_key_columns
                )
                conn.execute(sqlalchemy.text(
                    f"DELETE FROM {full_target} WHERE EXISTS (SELECT 1 FROM {full_stage} "
                    f"WHERE {on_clause} AND {full_stage}.{quote}{delete_column}{quote} = 1)"
                ))
                conn.execute(sqlalchemy.text(
                    f"DELETE FROM {full_stage} WHERE {quote}{delete_column}{quote} = 1"
                ))
            columns = list(stage_df.columns)
            if dialect in _NEEDS_UNIQUE_KEY and not _has_unique_key(conn, dest_table, schema, upsert_key_columns):
                statements = build_update_then_insert_sql(dialect, schema, dest_table, stage_table, columns, upsert_key_columns)
            else:
                statements = [build_dialect_upsert_sql(dialect, schema, dest_table, stage_table, columns, upsert_key_columns)]
            for statement in statements:
                conn.execute(sqlalchemy.text(statement))
            conn.execute(sqlalchemy.text(f"DROP TABLE IF EXISTS {full_stage}"))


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


def _raise_late_errors(engine):
    """SQL Server drivers report an error in a later statement of a procedure or batch only when the cursor is read past
    the results before it; otherwise a procedure that failed half-way looks like a success. Reads each call's cursor up to
    its first result set, so those errors raise. Does nothing on other databases."""
    if getattr(getattr(engine, "dialect", None), "name", "") == "mssql":
        from sqlalchemy import event

        @event.listens_for(engine, "after_cursor_execute")
        def _read_on(conn, cursor, statement, parameters, context, executemany):
            if executemany or cursor.description is not None or not hasattr(cursor, "nextset"):
                return
            if context is not None and getattr(context, "_rowcount", 0) is None:
                context._rowcount = cursor.rowcount        # keep the first statement's count
            while cursor.description is None and cursor.nextset():
                pass
    return engine


class SQLToDatabaseAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Read from a source database and write to a destination database table.

    Supports full-table copy, incremental watermark-based loads, and custom SQL.
    Triggered by sql_monitor or run on a schedule.

    Example:
        ```yaml
        type: dagster_community_components.SQLToDatabaseAssetComponent
        attributes:
          asset_name: crm_contacts_sync
          source_url_env_var: SOURCE_DB_URL
          destination_url_env_var: DESTINATION_DB_URL
          source_table: contacts
          destination_table: raw_contacts
          watermark_column: updated_at
          watermark_env_var: CONTACTS_WATERMARK
        ```
    """

    asset_name: str = Field(description="Dagster asset name")
    source_url_env_var: Optional[str] = Field(default=None, description="Env var with source SQLAlchemy database URL. Set this OR source_resource_key.", json_schema_extra={"ui:widget": "env_var"})
    destination_url_env_var: Optional[str] = Field(default=None, description="Env var with destination SQLAlchemy database URL. Set this OR destination_resource_key.", json_schema_extra={"ui:widget": "env_var"})
    source_resource_key: Optional[str] = Field(
        default=None,
        description="Key of a registered SQL resource to use for the source connection instead of source_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do.",
    )
    destination_resource_key: Optional[str] = Field(
        default=None,
        description="Key of a registered SQL resource to use for the destination connection instead of destination_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do.",
    )
    source_table: Optional[str] = Field(default=None, description="Source table name (use source_table OR source_query)")
    source_schema: Optional[str] = Field(default=None, description="Source schema name")
    source_query: Optional[str] = Field(default=None, description="Custom SQL query (overrides source_table)")
    source_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Named values bound to :name markers in source_query (SQLAlchemy text() binds, "
            "e.g. `EXEC Integration.GetCityUpdates :last_cutoff, :new_cutoff`). Each value is a "
            "literal, {env: NAME} (read from that env var at run time), {run_config: KEY} "
            "(read at launch from the run config's source_parameters[KEY]; add default: to make "
            "it optional), or {upstream: ASSET_KEY, field: NAME} (what an earlier asset returned, "
            "or one field of its first row: an audit id or a high-water mark). Requires source_query. Positional ? markers are not rewritten: name them."
        ),
    )
    destination_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Fast-load options for the write (SSIS OLE DB destination). keep_identity: true "
            "(SQL Server: SET IDENTITY_INSERT ON around the insert, when the table has an identity "
            "column); keep_nulls: false (write a "
            "NULL as the column default by leaving NULL columns out of the INSERT; append only) "
            "or true (NULL stays NULL, today's behaviour); batch_size: rows per INSERT batch "
            "(overrides chunksize for the write); table_lock: true (SQL Server WITH (TABLOCK), "
            "Postgres LOCK TABLE); check_constraints: false (SQL Server NOCHECK CONSTRAINT ALL for "
            "the load, SQLite ignore_check_constraints). An option the destination dialect has no "
            "equivalent for is logged as not applicable. With if_exists=upsert only batch_size "
            "applies. Default unset: a plain pandas to_sql, as before."
        ),
    )
    destination_table: str = Field(description="Destination table name")
    destination_schema: Optional[str] = Field(default=None, description="Destination schema name")
    if_exists: Literal["fail", "replace", "append", "upsert"] = Field(default="append", description="fail, replace, append, or upsert (requires upsert_key_columns)")
    upsert_key_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Key columns identifying a row for if_exists='upsert' (ADF's SQL sink "
            "writeBehavior='upsert' + upsertSettings.keys). Writes to a staging table, "
            "then upserts by these keys using syntax chosen by the destination's "
            "SQLAlchemy dialect: INSERT...ON CONFLICT (postgresql/sqlite/duckdb), "
            "INSERT...ON DUPLICATE KEY UPDATE (mysql/mariadb), or MERGE INTO "
            "(mssql/oracle/snowflake). A Redshift destination connected via a plain "
            "postgresql:// URL is treated as Postgres (ON CONFLICT), which Redshift does "
            "NOT support -- use dataframe_to_redshift's own upsert for a Redshift "
            "destination instead. The target table is auto-created on first write."
        ),
    )
    delete_column: Optional[str] = Field(
        default=None,
        description=(
            "Column whose truthy value (True, 1, 'true', 'yes', 'y', 'd', 'delete', "
            "'deleted' -- case-insensitive) marks a row for DELETE by upsert_key_columns, "
            "instead of upsert -- true CDC apply (insert + update + delete), not just "
            "insert+update. Only used with if_exists='upsert'. A delete-flagged row is "
            "removed from the destination if matched, and never inserted if unmatched "
            "(e.g. a delete arriving for a key the destination never had, or for a table "
            "that doesn't exist yet -- auto-create then skips it entirely). The column is "
            "written into the destination table like any other column (a CDC audit "
            "trail), not stripped."
        ),
    )
    watermark_column: Optional[Union[str, int]] = Field(default=None, description="Incremental watermark column (e.g. updated_at, id)")
    watermark_env_var: Optional[str] = Field(default=None, description="Env var storing the last watermark value", json_schema_extra={"ui:widget": "env_var"})
    chunksize: int = Field(default=10000, description="Rows to read/write per chunk")
    column_mapping: Optional[dict] = Field(default=None, description="Rename columns: {old: new}")
    column_mapping_mode: Literal["rename_and_keep_all", "mapped_only"] = Field(
        default="rename_and_keep_all",
        description=(
            "rename_and_keep_all (default) -- column_mapping renames matching columns, every other "
            "source column still passes through unchanged. mapped_only -- write ONLY the columns "
            "named in column_mapping (renamed), dropping every other source column -- an explicit "
            "allow-list shape some ADF Copy activity mappings rely on. No effect when column_mapping "
            "is unset."
        ),
    )
    pre_copy_script: Optional[str] = Field(
        default=None,
        description="SQL executed against the destination database immediately before the FIRST write to each "
                    "distinct destination table this asset run touches (e.g. 'TRUNCATE TABLE raw_contacts') -- "
                    "matches Azure Data Factory Copy activity's Sink 'Pre-copy script', which likewise assumes "
                    "an already-provisioned sink table. Runs once per distinct table, not once per partition key "
                    "processed. With template_vars it can name the run's own day, e.g. \"DELETE FROM staging.orders "
                    "WHERE day = '{ds}'\", and then runs once per day. Skipped entirely when dry_run is true.",
    )
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into source_query, pre_copy_script and the text "
            "values of source_parameters when the run starts: {ds}, {next_ds}, {prev_ds}, {ts}, {data_interval_start}, "
            "{data_interval_end}, {partition_key}, {partition_start}, {partition_end}, {run_id} and the other names "
            "sql_asset takes, with formats and offsets ({ds:-3d}, {ts:%H}). Single braces: `{{ ds }}` is filled in when "
            "the project loads, not when it runs."
        ),
    )
    add_partition_key_column: bool = Field(
        default=True,
        description="Add a _partition_key column holding the run's partition to the rows. Turn it off to load a table that already exists without that column.",
    )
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

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run. For time-based "
            "partition types (daily/weekly/monthly/hourly) with a "
            "watermark_column set, this is ONE combined bounded-range query "
            "spanning the whole window (efficient -- not one query per day); "
            "destination_table may not contain '{partition_key}' in this "
            "combination (ambiguous: one combined query can't be split across "
            "multiple destination tables). For static/dynamic/multi partition "
            "types (no natural time window), each partition key is read and "
            "written independently -- destination_table MAY vary per key via "
            "'{partition_key}' templating. 'multi_run' launches one run per "
            "partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is 'none'. Unlike dlt-based ingestion "
            "connectors, this asset writes directly to SQL and returns no "
            "IO-managed value, so 'single_run' works with any IO manager."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the "
            "same pool name, e.g. a limit on connections to one database). The number of slots is set on the deployment."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Log what would be read/written (source query, destination table, watermark/partition "
            "window) and skip the real database connections entirely -- same convention as the "
            "SSIS/Synapse/SAP job-trigger components' own dry_run flag."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='SQL To Database Asset', editable=True)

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

        source_desc = _self.source_query[:50] + "..." if _self.source_query else (
            f"{_self.source_schema + '.' if _self.source_schema else ''}{_self.source_table}"
        )

        if _self.source_parameters and not _self.source_query:
            raise ValueError("sql_to_database_asset: source_parameters needs source_query (they bind its :name markers).")

        # Parameters that come from an earlier asset: loaded by Dagster, one input each.
        _from_upstream = {n: v for n, v in (_self.source_parameters or {}).items() if isinstance(v, dict) and "upstream" in v}
        _inputs = {n: f"parameter_{i}" for i, n in enumerate(_from_upstream)}
        _input_keys = {dg.AssetKey.from_user_string(v["upstream"]) for v in _from_upstream.values()}

        class SQLRunConfig(Config):
            watermark_value: Optional[str] = None  # override watermark at runtime
            source_parameters: Optional[Dict[str, str]] = None  # values for {run_config: KEY} source parameters

        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).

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


        _backfill_policy_obj = None
        if partitions_def is not None and _self.backfill_policy == "single_run":
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and _self.backfill_policy == "multi_run":
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=_self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(freshness_policy=_freshness_policy_obj, retry_policy=_retry_policy,
            key=dg.AssetKey.from_user_string(_self.asset_name),
            description=_self.description or f"SQL:{source_desc} → {_self.destination_table}",
            group_name=_self.group_name,
            kinds=set(_self.kinds or ["sql"]),
            owners=_self.owners or None,
            tags=(_self.asset_tags if isinstance(_self.asset_tags, dict) else {t: "" for t in _self.asset_tags or []}) or None,
            ins={_inputs[n]: dg.AssetIn(key=dg.AssetKey.from_user_string(v["upstream"])) for n, v in _from_upstream.items()},
            deps=[k for k in (dg.AssetKey.from_user_string(d) for d in (_self.deps or [])) if k not in _input_keys],
            pool=_self.pool,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            required_resource_keys={
                k for k in (_self.source_resource_key, _self.destination_resource_key) if k
            },
        )
        def sql_to_database_asset(context: AssetExecutionContext, config: SQLRunConfig, **loaded):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            if _self.dry_run:
                context.log.info(
                    f"[DRY RUN] would read {source_desc!r} and write to "
                    f"{_self.destination_table!r} (if_exists={_self.if_exists}, "
                    f"watermark_column={_self.watermark_column}"
                    + (f", source_parameters={sorted(_self.source_parameters)}" if _self.source_parameters else "")
                    + (f", destination_options={_self.destination_options}" if _self.destination_options else "")
                    + ")"
                )
                return dg.MaterializeResult(metadata={"source": source_desc, "table": _self.destination_table, "status": "dry_run — not executed"})
            import os
            import pandas as pd
            from sqlalchemy import create_engine, text

            def _resolve_db_url(resource_key, url_env_var, side):
                """Resolve a SQLAlchemy-compatible database URL: from a registered
                resource (WHERE to connect) if resource_key is set and the resource
                exposes 'connection_string', otherwise from url_env_var. The write/
                read mechanics (HOW) are unchanged either way."""
                if resource_key:
                    resource = getattr(context.resources, resource_key, None)
                    if resource is None:
                        raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
                    url = getattr(resource, "connection_string", None)
                    if not url:
                        raise ValueError(
                            f"Resource {resource_key!r} ({type(resource).__name__}) does not expose a "
                            f"'connection_string' property, so it can't be used to determine the {side} "
                            f"database URL automatically. Use {side}_url_env_var instead."
                        )
                    return url
                if url_env_var:
                    if url_env_var not in os.environ:
                        raise KeyError(f"Env var '{url_env_var}' is not set")
                    return _require_env(url_env_var)
                raise ValueError(f"Set '{side}_resource_key' or '{side}_url_env_var'.")

            src_url = _resolve_db_url(_self.source_resource_key, _self.source_url_env_var, "source")
            dst_url = _resolve_db_url(_self.destination_resource_key, _self.destination_url_env_var, "destination")

            src_engine = create_engine(_with_installed_driver(src_url))
            dst_engine = _raise_late_errors(create_engine(_with_installed_driver(dst_url)))

            def _params_for(pk, several):
                given = {n: _upstream_value(loaded[_inputs[n]], n, v, pk, several) for n, v in _from_upstream.items()}
                params = resolve_source_parameters(_self.source_parameters, config.source_parameters, given)
                return _fill(params, pk)

            def _fill(value, pk):
                return _render_run_template(value, _run_template_vars(context, pk)) if _self.template_vars and value else value

            if _self.source_parameters:
                context.log.info(f"Binding source parameters: {sorted(_self.source_parameters)}")

            # Build source query
            if _self.source_query:
                base_query = _self.source_query
            else:
                src_table = f"{_self.source_schema + '.' if _self.source_schema else ''}{_self.source_table}"
                base_query = f"SELECT * FROM {src_table}"

            # pre_copy_script runs ONCE per distinct destination table this asset run writes
            # to, not once per partition key -- matches adls_to_database_asset's own one-time-
            # per-table semantics and Azure Data Factory Copy activity's "once per sink".
            _pre_copy_done = set()

            def _pre_copy(dest_table, pks):
                for script in dict.fromkeys(_fill(_self.pre_copy_script, k) for k in pks) if _self.pre_copy_script else ():
                    if (dest_table, script) in _pre_copy_done:
                        continue
                    with dst_engine.begin() as conn:
                        conn.execute(text(script))
                    _pre_copy_done.add((dest_table, script))
                    context.log.info(f"Ran pre_copy_script against {dest_table}")

            def _process_one(pk: Optional[str], several: bool = False):
                """Read + write one partition key's batch (or the whole table
                when pk is None). Time-based partitions get a real bounded
                [start, end) window instead of an open-ended watermark --
                otherwise every partition after the first would re-pull an
                ever-growing superset instead of just its own slice. Matches
                the original (pre-range) single-tick behavior exactly."""
                query = _fill(base_query, pk)
                _source_params = _params_for(pk, several)
                watermark = config.watermark_value
                if not watermark and _self.watermark_env_var:
                    watermark = os.environ.get(_self.watermark_env_var)

                range_start = None
                range_end = None
                if pk is not None:
                    watermark = pk
                    try:
                        _window = context.partition_time_window
                        range_start = _window.start.isoformat()
                        range_end = _window.end.isoformat()
                    except Exception:
                        pass  # static/dynamic/multi partition -- no natural time window

                use_bounded_range = range_start is not None and _self.watermark_column and not _self.source_query

                if use_bounded_range:
                    query += f" WHERE {_self.watermark_column} >= :range_start AND {_self.watermark_column} < :range_end"
                elif watermark and _self.watermark_column and not _self.source_query:
                    query += f" WHERE {_self.watermark_column} > :watermark"

                context.log.info(f"Reading from source: {source_desc}")
                if use_bounded_range:
                    context.log.info(f"Partition window: {_self.watermark_column} in [{range_start}, {range_end})")
                elif watermark and _self.watermark_column:
                    context.log.info(f"Watermark: {_self.watermark_column} > {watermark}")

                with src_engine.connect() as src_conn:
                    if use_bounded_range:
                        df = pd.read_sql(text(query), src_conn, params={"range_start": range_start, "range_end": range_end})
                    elif watermark and _self.watermark_column and not _self.source_query:
                        df = pd.read_sql(text(query), src_conn, params={"watermark": watermark})
                    elif _source_params:
                        df = pd.read_sql(text(query), src_conn, params=_source_params)
                    else:
                        df = pd.read_sql(text(query), src_conn)

                context.log.info(f"Read {len(df)} rows, {len(df.columns)} columns from source")

                df = _apply_column_mapping(df, _self.column_mapping, _self.column_mapping_mode)

                if pk is not None and _self.add_partition_key_column:
                    df["_partition_key"] = pk

                dest_table = _self.destination_table
                if pk is not None and "{partition_key}" in dest_table:
                    dest_table = dest_table.replace("{partition_key}", pk)

                _pre_copy(dest_table, [pk])

                write_or_upsert(
                    df, dest_table, dst_engine, _self.destination_schema, _self.if_exists,
                    _self.upsert_key_columns, _self.chunksize, context.run.run_id,
                    delete_column=_self.delete_column,
                    destination_options=_self.destination_options, log=context.log,
                )

                qualified = f"{_self.destination_schema + '.' if _self.destination_schema else ''}{dest_table}"
                context.log.info(f"Wrote {len(df)} rows to {qualified}")
                watermark_meta = (
                    {"partition_window_start": range_start, "partition_window_end": range_end}
                    if use_bounded_range
                    else ({"watermark": watermark} if watermark else {})
                )
                return df, qualified, watermark_meta

            # Partition key(s) this call must process: a normal tick gives
            # exactly one (or none); a single_run/multi_run backfill gives
            # the whole range.
            partition_keys: List[Optional[str]] = [None]
            is_range = False
            if context.has_partition_key or context.has_partition_key_range:
                partition_keys = list(context.partition_keys)
                is_range = context.has_partition_key_range

            if not is_range:
                # Normal tick (0 or 1 partition key) -- identical to the
                # original (pre-backfill_policy) behavior.
                df, qualified, watermark_meta = _process_one(partition_keys[0])
                extra_metadata = {"table": qualified, **watermark_meta}
                preview_df = df
            else:
                # A single_run/multi_run backfill range. If the WHOLE range
                # has one natural bounded time window (time-based partition
                # types with watermark_column set), one combined query is
                # both correct and far more efficient than looping per key.
                try:
                    _window = context.partition_time_window
                    _range_start = _window.start.isoformat()
                    _range_end = _window.end.isoformat()
                except Exception:
                    _range_start = _range_end = None

                use_combined_range = (
                    _range_start is not None and _self.watermark_column and not _self.source_query
                )
                if use_combined_range:
                    if "{partition_key}" in _self.destination_table:
                        raise ValueError(
                            "destination_table contains '{partition_key}' but this run "
                            "covers a partition RANGE (single_run/multi_run backfill) over "
                            "a bounded time window -- a single combined query can't be "
                            "split across multiple destination tables in one run. Remove "
                            "the {partition_key} templating, or use a static/dynamic "
                            "partition_type if per-partition destination tables are needed."
                        )
                    query = base_query + f" WHERE {_self.watermark_column} >= :range_start AND {_self.watermark_column} < :range_end"
                    context.log.info(f"Reading from source: {source_desc}")
                    context.log.info(
                        f"Partition window: {_self.watermark_column} in [{_range_start}, {_range_end})"
                    )
                    with src_engine.connect() as src_conn:
                        df = pd.read_sql(
                            text(query), src_conn,
                            params={"range_start": _range_start, "range_end": _range_end},
                        )
                    context.log.info(f"Read {len(df)} rows, {len(df.columns)} columns from source")
                    df = _apply_column_mapping(df, _self.column_mapping, _self.column_mapping_mode)
                    dest_table = _self.destination_table
                    _pre_copy(dest_table, partition_keys)
                    write_or_upsert(
                        df, dest_table, dst_engine, _self.destination_schema, _self.if_exists,
                        _self.upsert_key_columns, _self.chunksize, context.run.run_id,
                        delete_column=_self.delete_column,
                        destination_options=_self.destination_options, log=context.log,
                    )
                    qualified = f"{_self.destination_schema + '.' if _self.destination_schema else ''}{dest_table}"
                    context.log.info(f"Wrote {len(df)} rows to {qualified}")
                    extra_metadata = {
                        "table": qualified,
                        "partition_window_start": _range_start,
                        "partition_window_end": _range_end,
                    }
                    preview_df = df
                else:
                    # Static/dynamic/multi partitioning with no time window --
                    # each key is read + written independently (destination
                    # table may legitimately differ per key, e.g. one table
                    # per customer, same as _to_database_asset components).
                    dfs = []
                    tables_written: List[str] = []
                    for pk in partition_keys:
                        df_pk, qualified_pk, _ = _process_one(pk, several=True)
                        dfs.append(df_pk)
                        if qualified_pk not in tables_written:
                            tables_written.append(qualified_pk)
                    df = pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
                    extra_metadata = {"table": ", ".join(tables_written)}
                    preview_df = df

            _preview_metadata = {}
            if _self.include_preview_metadata:
                _prev_df = preview_df.sample(min(_self.preview_rows, len(preview_df))) if len(preview_df) > _self.preview_rows * 10 else preview_df.head(_self.preview_rows)
                _cols = list(_prev_df.columns)
                _preview_metadata["preview"] = dg.MetadataValue.md(
                    "| " + " | ".join(_cols) + " |\n"
                    "| " + " | ".join(["---"] * len(_cols)) + " |\n" +
                    "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in _prev_df.itertuples(index=False))
                )

            return dg.MaterializeResult(metadata={**_preview_metadata,
                "dagster/row_count": len(df),
                "num_rows": len(df),
                "num_columns": len(df.columns),
                "columns": list(df.columns),
                "source": source_desc,
                **extra_metadata,
            })

        return dg.Definitions(assets=[sql_to_database_asset])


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
