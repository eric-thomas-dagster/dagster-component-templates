"""ADLS to Database Asset Component.

Reads a file from Azure Data Lake Storage (ADLS Gen2) and writes it to a
database table via SQLAlchemy. Designed to be triggered by adls_monitor.

Mirrors s3_to_database_asset — same format support, same destination config.
"""
from typing import Any, Dict, List, Literal, Optional, Union
import dagster as dg
from dagster import AssetExecutionContext, Config
from pydantic import Field, field_validator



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



# BEGIN nested cells (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _cells_as_text(df):
    """Nested values as JSON text: a table cell cannot hold an object or a list."""
    import json

    for i in range(len(df.columns)):
        if df.iloc[:, i].map(lambda v: isinstance(v, (dict, list))).any():
            df.isetitem(i, df.iloc[:, i].map(lambda v: json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else v))
    return df
# END nested cells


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


def _decompress_bytes(content: bytes, compression: Optional[str]) -> bytes:
    """Undo a resolved compression codec ('gzip', 'bz2', 'xz', 'zip' -- first member -- or 'zstd')."""
    if not compression:
        return content
    import io
    if compression == "gzip":
        import gzip
        return gzip.decompress(content)
    if compression == "bz2":
        import bz2
        return bz2.decompress(content)
    if compression == "xz":
        import lzma
        return lzma.decompress(content)
    if compression == "zip":
        import zipfile
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            names = [n for n in zf.namelist() if not n.endswith("/")]
            if not names:
                raise ValueError("compression='zip': the archive holds no file.")
            return zf.read(names[0])
    if compression == "zstd":
        import zstandard
        return zstandard.ZstdDecompressor().decompressobj().decompress(content)
    raise ValueError(f"Unsupported compression {compression!r} for json_native_types.")


def _autodetect_json_lines(content: bytes, *, encoding: Optional[str], compression: Optional[str]):
    """json_lines='auto': (lines, content, encoding, compression) for one file. The file is decompressed and
    decoded here; a leading '[' means one JSON array, a file that parses as a single JSON object becomes one
    compact line (one row), anything else is JSON Lines. The returned content is plain UTF-8 text."""
    import json

    text = _decompress_bytes(content, compression).decode(encoding or "utf-8-sig")
    stripped = text.lstrip("\ufeff \t\r\n")
    lines = True
    if stripped.startswith("["):
        lines = False
    elif stripped.startswith("{"):
        try:
            whole = json.loads(stripped)
        except ValueError:
            whole = None  # several objects: JSON Lines
        if isinstance(whole, dict):
            stripped = json.dumps(whole, ensure_ascii=False)
    return lines, stripped.encode("utf-8"), "utf-8", None


def _read_json_native(content: bytes, *, lines: bool, encoding: Optional[str], compression: Optional[str], as_text: bool):
    """JSON -> DataFrame keeping JSON's own types (json_native_types): a string stays a string
    ('001' is not turned into 1), an integer stays an integer even when other rows have null or
    lack the key (pandas nullable Int64, not 2.0), a float stays a float. Nested objects are
    flattened into 'parent.child' columns (as pandas.json_normalize does); a list (or an object
    left inside a list) is written as its JSON text. as_text (read_as_text): every non-null value
    becomes the text JSON wrote for it -- 3 -> '3', 1.5 -> '1.5', true -> 'true' -- null stays
    null."""
    import json
    import pandas as pd

    text = _decompress_bytes(content, compression).decode(encoding or "utf-8-sig")
    if lines:
        records = [json.loads(line) for line in text.splitlines() if line.strip()]
    else:
        parsed = json.loads(text)
        records = parsed if isinstance(parsed, list) else [parsed]

    def _flatten(obj, prefix, out):
        for k, v in obj.items():
            key = f"{prefix}{k}"
            if isinstance(v, dict) and v:
                _flatten(v, key + ".", out)
            else:
                out[key] = v
        return out

    flat = [_flatten(r, "", {}) if isinstance(r, dict) else {0: r} for r in records]
    columns: List[Any] = []
    seen = set()
    for r in flat:
        for k in r:
            if k not in seen:
                seen.add(k)
                columns.append(k)

    def _cell(v):
        if isinstance(v, (list, dict)):
            return json.dumps(v)
        if as_text and v is not None and not isinstance(v, str):
            return json.dumps(v)  # JSON's own text: 3 -> '3', 1.5 -> '1.5', True -> 'true'
        return v

    data = {}
    for c in columns:
        values = [_cell(r.get(c)) for r in flat]
        non_null = [v for v in values if v is not None]
        if non_null and all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
            try:
                data[c] = pd.array(values, dtype="Int64") if len(non_null) < len(values) else pd.array(values, dtype="int64")
                continue
            except (OverflowError, TypeError, ValueError):
                pass
        if non_null and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
            data[c] = pd.array([float("nan") if v is None else float(v) for v in values], dtype="float64")
            continue
        data[c] = pd.Series(values, dtype=object)
    return pd.DataFrame(data, columns=columns)


# BEGIN JSON path mappings (inlined per component; the same block is in adls_to_database_asset and
# cloud_storage_copy_asset -- keep the copies identical). ADF Copy activity TabularTranslator semantics:
# `collection_reference` names the array iterated (one row per element); a mapping path starting with '$'
# is read from the document root, any other path from the current element of the collection.
def _parse_json_path(path: str):
    """'$', "$['a']['b']", '$.a.b', "['a']", 'a.b', 'a[0].b', '$.a[0]' -> (from_root, [key or index, ...])."""
    p = (path or "").strip()
    from_root = p.startswith("$")
    if from_root:
        p = p[1:]
    tokens: List[Any] = []
    i = 0
    while i < len(p):
        c = p[i]
        if c == ".":
            i += 1
            continue
        if c == "[":
            if i + 1 < len(p) and p[i + 1] in "'\"":
                q = p[i + 1]
                end = p.index(q, i + 2)
                tokens.append(p[i + 2:end])
                i = p.index("]", end) + 1
            else:
                end = p.index("]", i)
                inner = p[i + 1:end].strip()
                tokens.append(int(inner) if inner.lstrip("-").isdigit() else inner)
                i = end + 1
            continue
        j = i
        while j < len(p) and p[j] not in ".[":
            j += 1
        tokens.append(p[i:j].strip())
        i = j
    return from_root, tokens


def _json_path_get(obj: Any, tokens: List[Any]) -> Any:
    for t in tokens:
        if isinstance(t, int):
            if not isinstance(obj, list) or not -len(obj) <= t < len(obj):
                return None
            obj = obj[t]
        elif isinstance(obj, dict):
            if t not in obj:
                return None
            obj = obj[t]
        else:
            return None
    return obj


def _json_path_rows(documents: List[Any], mappings: List[Dict[str, str]], collection_reference: Optional[str] = None,
                    as_text: bool = False) -> List[Dict[str, Any]]:
    """Rows for `mappings` ([{path, column}]) over JSON `documents`. Without collection_reference, one row per
    document and every path is read from the document. With it, one row per element of the array it names
    (a document whose array is missing or empty gives no row; an object there counts as one element); a
    path starting with '$' reads the document root, any other path the element. An object or array value
    is written as its JSON text; with as_text every non-null value becomes the text JSON wrote for it."""
    import json as _json

    parsed = []
    for m in mappings:
        path = m.get("path") if isinstance(m, dict) else None
        column = m.get("column") if isinstance(m, dict) else None
        if not path or not column:
            raise ValueError(f"json_path_mappings: every entry needs 'path' and 'column' (got {m!r}).")
        parsed.append((column, *_parse_json_path(path)))
    coll_tokens = _parse_json_path(collection_reference)[1] if collection_reference else None

    def _cell(v):
        if isinstance(v, (dict, list)):
            return _json.dumps(v, ensure_ascii=False)
        if as_text and v is not None and not isinstance(v, str):
            return _json.dumps(v)
        return v

    rows: List[Dict[str, Any]] = []
    for doc in documents:
        if coll_tokens is None:
            elements = [doc]
        else:
            coll = _json_path_get(doc, coll_tokens)
            elements = coll if isinstance(coll, list) else ([coll] if isinstance(coll, dict) else [])
        for el in elements:
            rows.append({
                col: _cell(_json_path_get(doc if (from_root or coll_tokens is None) else el, tokens))
                for col, from_root, tokens in parsed
            })
    return rows


def _json_path_frame(text: str, mappings: List[Dict[str, str]], collection_reference: Optional[str] = None,
                     lines: bool = False, as_text: bool = False):
    """DataFrame for json_path_mappings from one file's text: JSON Lines (lines=True) is one document per
    line; otherwise a top-level array is one document per element (ADF arrayOfObjects) and anything else is
    one document. Columns keep JSON's types (integers with nulls become nullable Int64)."""
    import json as _json
    import pandas as pd

    if lines:
        documents = [_json.loads(line) for line in text.splitlines() if line.strip()]
    else:
        parsed = _json.loads(text.lstrip("\ufeff"))
        documents = parsed if isinstance(parsed, list) else [parsed]
    rows = _json_path_rows(documents, mappings, collection_reference, as_text=as_text)
    columns = [m["column"] for m in mappings]
    data = {}
    for c in columns:
        values = [r.get(c) for r in rows]
        non_null = [v for v in values if v is not None]
        if non_null and all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
            data[c] = pd.array(values, dtype="Int64" if len(non_null) < len(values) else "int64")
        elif non_null and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
            data[c] = pd.array([float("nan") if v is None else float(v) for v in values], dtype="float64")
        else:
            data[c] = pd.Series(values, dtype=object)
    return pd.DataFrame(data, columns=columns)


def _restore_json_path(value: Any) -> Any:
    """Undo Dagster's template rendering of a JSON path. Dagster renders every string attribute of a
    component YAML as a Jinja NativeTemplate, which runs ast.literal_eval on the result: a relative path
    written "['sku']" (the bracket form the docs show) reaches the component as the list ['sku'], "[0]" as
    [0], a key "123" as the int 123. Turn those back into the path text ("['sku']", "[0]", "123")."""
    if isinstance(value, (list, tuple)):
        parts = []
        for t in value:
            if isinstance(t, bool) or not isinstance(t, (str, int)):
                return value  # not something a path renders to: let validation report it
            if isinstance(t, int):
                parts.append(f"[{t}]")
            else:
                q = '"' if "'" in t else "'"
                parts.append(f"[{q}{t}{q}]")
        return "".join(parts)
    if isinstance(value, (bool, int, float)):
        return str(value)
    return value


def _restore_json_path_mappings(value: Any) -> Any:
    """_restore_json_path on every mapping's 'path'; a numeric-looking 'column' ("2024") back to text."""
    if not isinstance(value, list):
        return value
    out = []
    for m in value:
        if isinstance(m, dict):
            m = dict(m)
            if "path" in m:
                m["path"] = _restore_json_path(m["path"])
            if isinstance(m.get("column"), (bool, int, float)):
                m["column"] = str(m["column"])
        out.append(m)
    return out


# END JSON path mappings


def _restore_zero_padded_columns(df, content: bytes, csv_kwargs: dict, dtype_mapping):
    """Fixes the real reported null_value/type-inference bug: pandas' na_values-aware dtype
    inference can turn a zero-padded text column (e.g. '001') into a number once null_value
    removes the non-numeric token that was blocking numeric inference (see null_value's own
    field description for the full mechanism) -- silently losing the padding ('001' -> 1).

    Re-reads the same bytes as plain text (dtype=str, keep_default_na=False, same na_values --
    the exact combination read_as_text already proves pandas accepts) and, for every column NOT
    already pinned by dtype_mapping, restores the ORIGINAL text whenever pandas coerced that
    column to a number AND the raw text actually contains a zero-padded value ('0' followed by
    another digit, optionally signed) that a numeric round-trip would lose. A genuinely numeric
    column with no zero-padded values (e.g. plain '123') is left exactly as pandas inferred it --
    this does NOT force every column to text the way read_as_text does, only the ones that would
    otherwise silently lose data."""
    import re
    from io import BytesIO

    import pandas as pd

    raw_kwargs = dict(csv_kwargs)
    raw_kwargs["dtype"] = str
    raw_kwargs["keep_default_na"] = False
    raw_df = pd.read_csv(BytesIO(content), **raw_kwargs)

    zero_padded = re.compile(r"^[+-]?0\d+$")
    pinned = set((dtype_mapping or {}).keys())
    for col in df.columns:
        if col in pinned or col not in raw_df.columns:
            continue
        if not pd.api.types.is_numeric_dtype(df[col].dtype):
            continue  # pandas kept this column as text already -- nothing coerced, nothing to restore
        raw_series = raw_df[col]
        real_text = raw_series[raw_series.notna()].astype(str)
        if real_text.str.match(zero_padded).any():
            df[col] = raw_series
    return df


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


class ADLSToDatabaseAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use object_store_copy_asset (see the README's Deprecated section).

    Read a file from ADLS Gen2 and write it to a database table.

    Triggered by adls_monitor passing container/blob_name via run_config.

    Example:
        ```yaml
        type: dagster_community_components.ADLSToDatabaseAssetComponent
        attributes:
          asset_name: adls_orders_ingest
          connection_string_env_var: AZURE_STORAGE_CONNECTION_STRING
          database_url_env_var: DATABASE_URL
          table_name: raw_orders
          file_format: parquet
        ```
    """

    asset_name: str = Field(description="Dagster asset name")
    azure_account_url_env_var: Optional[str] = Field(
        default=None,
        description="Env var with a full, already-authenticated Azure Blob service account URL -- "
                    "'https://<account>.blob.core.windows.net' with a SAS token appended as its query string "
                    "(e.g. '...core.windows.net/?sv=2023-01-03&sp=rwdlacx&se=...&sig=...', exactly what the Azure "
                    "Portal's 'Generate SAS' blade hands you, or an account-level SAS URL from az storage account "
                    "generate-sas). When set, used directly as azure.storage.blob.BlobServiceClient's own "
                    "account_url with credential=None -- the SDK parses the SAS token straight out of the URL's "
                    "query string itself, bypassing connection_string_env_var/azure_account_name_env_var/"
                    "azure_account_key_env_var/azure_sas_token_env_var entirely, and takes precedence over all of "
                    "them when set. NOT an fsspec/adlfs URI: investigated both -- adlfs's real 'az://'/'abfs://' "
                    "URIs (confirmed against the installed adlfs package) never carry credentials in the URI "
                    "itself (account_key/sas_token/connection_string are separate 'storage_options', not part of "
                    "the URL), and this component doesn't use fsspec/adlfs at all -- it talks to Azure directly "
                    "via azure-storage-blob's BlobServiceClient, whose own account_url *does* genuinely accept an "
                    "embedded SAS token this way (confirmed live against the installed azure-storage-blob SDK).",
                    json_schema_extra={"ui:widget": "env_var"},
    )
    adls_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Azure storage connection in this project. Its login is used instead of the connection settings here.",
    )
    connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Env var with an ADLS connection string. Set this OR azure_account_name_env_var paired with "
                    "EITHER azure_account_key_env_var OR azure_sas_token_env_var. Ignored when "
                    "azure_account_url_env_var is set; takes precedence over both of those pairs otherwise.",
                    json_schema_extra={"ui:widget": "env_var"},
    )
    azure_account_name_env_var: Optional[str] = Field(
        default=None,
        description="Env var with the storage account name. Only used when connection_string_env_var is not set; "
                    "must be paired with EITHER azure_account_key_env_var OR azure_sas_token_env_var.",
                    json_schema_extra={"ui:widget": "env_var"},
    )
    azure_account_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var with the storage account key. Only used when connection_string_env_var and "
                    "azure_sas_token_env_var are both not set; must be paired with azure_account_name_env_var.",
                    json_schema_extra={"ui:widget": "env_var"},
    )
    azure_sas_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with a SAS (Shared Access Signature) token. Alternative to azure_account_key_env_var "
                    "for when the storage account's full key shouldn't be handed out -- set this instead of (not in "
                    "addition to) azure_account_key_env_var, paired with azure_account_name_env_var. Takes "
                    "precedence over azure_account_key_env_var when both happen to be set. Used via "
                    "azure.core.credentials.AzureSasCredential, the same mechanism this repo's adls_ingestion "
                    "component already uses for SAS-token auth.",
                    json_schema_extra={"ui:widget": "env_var"},
    )
    container_name: Optional[str] = Field(
        default=None,
        description=(
            "Static container name, used when a materialization's run_config doesn't supply "
            "'container_name' (e.g. when this asset isn't triggered by adls_monitor at all). A "
            "run_config value, when given, still takes precedence -- this is a fallback, not a "
            "conflicting source."
        ),
    )
    blob_name: Optional[str] = Field(
        default=None,
        description=(
            "Static blob name/path, used the same way as container_name -- a fallback for when "
            "run_config doesn't supply 'blob_name'. '{partition_key}' is replaced with the running "
            "partition, same as table_name. When `wildcard` is set, this is treated as a DIRECTORY "
            "(a blob name prefix) that `wildcard` is matched under, and every matching blob is read "
            "and written -- the static-path + wildcard Copy-activity shape a sensor-free pipeline needs."
        ),
    )
    wildcard: Optional[str] = Field(
        default=None,
        description=(
            "Glob pattern (e.g. '*.csv') matched against blob names under blob_name (treated as a "
            "directory prefix). Every matching blob is read and written to table_name (NOT templated "
            "per-match -- all matches are loaded into the same table). Requires blob_name and "
            "container_name to be set statically on the component (not via run_config)."
        ),
    )
    recursive: bool = Field(
        default=False,
        description="wildcard only. Match blobs in 'subdirectories' (blob names containing '/') under blob_name too.",
    )
    database_url: Optional[str] = Field(default=None, description="SQLAlchemy database URL. Set this OR database_url_env_var OR resource_key.")
    database_url_env_var: Optional[str] = Field(default=None, description="Env var with SQLAlchemy database URL. Set this OR database_url OR resource_key.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description="Key of a registered SQL resource (e.g. postgres_resource) to use for the destination connection instead of database_url/database_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do.",
    )
    table_name: str = Field(description="Destination table name")
    schema_name: Optional[str] = Field(default=None, description="Destination schema name")
    if_exists: str = Field(default="append", description="fail, replace, or append")
    file_format: str = Field(default="auto", description="csv, json, parquet, excel, or auto (auto: .parquet -> parquet, .json -> json, .xlsx/.xls -> excel, anything else -> csv)")
    json_lines: Union[bool, Literal["auto"]] = Field(
        default=False,
        description="JSON only: the file is JSON Lines (one JSON object per line, .jsonl/.ndjson) rather than a single JSON array. Use with file_format: json. "
                    "'auto': decide per file from its content (ADF's setOfObjects / arrayOfObjects): a file whose first "
                    "character is '[' is read as one array, a file holding a single JSON object as one row, anything "
                    "else as JSON Lines. Default False: one array (or object) per file, as before.",
    )
    json_native_types: bool = Field(
        default=False,
        description="JSON only: keep JSON's own types instead of pandas.read_json's inference. A string stays a "
                    "string ('001' stays '001', not 1); an integer stays an integer when other rows have null or "
                    "lack the key (nullable Int64, not 2.0); a float stays a float. Nested objects are flattened "
                    "into 'parent.child' columns (as pandas.json_normalize does) and lists are written as JSON "
                    "text. With read_as_text, each value becomes the text JSON wrote for it (3 -> '3', not "
                    "'3.0'; true -> 'true'). dtype_mapping is applied afterwards. Default False: "
                    "pandas.read_json, as before.",
    )
    json_path_mappings: Optional[List[Dict[str, str]]] = Field(
        default=None,
        description="JSON only: per-column JSON paths, [{path, column}, ...] (ADF's TabularTranslator mappings). "
                    "Only the mapped columns are read, in this order. A path starting with '$' (\"$['Contact']['Email']\", "
                    "'$.id') is read from the document root; any other path (\"['sku']\", 'sku', 'price.amount') from "
                    "the current element of collection_reference. Objects and arrays are written as JSON text; "
                    "read_as_text makes every value text. Works with json_lines (true / auto). Default: unset, "
                    "the whole document is read as before.",
    )
    collection_reference: Optional[str] = Field(
        default=None,
        description="JSON only, with json_path_mappings: the array iterated for rows (ADF's collectionReference, "
                    "e.g. \"$['orders']\"): one row per element, a document whose array is missing or empty gives no row. "
                    "Unset: one row per document (a file holding a top-level array is one document per element).",
    )
    sheet_name: Optional[Union[str, int]] = Field(
        default=None,
        description="Excel only: worksheet to read, by name ('Orders') or 0-based position (default: the first sheet).",
    )
    csv_delimiter: str = Field(default=",", description="CSV delimiter")
    header_row: Optional[int] = Field(
        default=0,
        description="CSV only: row number to use as column names (0-indexed, None for no header -- columns come "
                    "out named 0, 1, 2, ...). Same field name/semantics as file_ingestion's header_row.",
    )
    csv_quotechar: Optional[str] = Field(default=None, description="CSV only: quote character (pandas default '\"' when unset).")
    csv_escapechar: Optional[str] = Field(default=None, description="CSV only: escape character for quote/delimiter characters inside a field.")
    row_delimiter: Optional[str] = Field(
        default=None,
        description="CSV only: the ROW/line terminator (as opposed to csv_delimiter, which separates COLUMNS "
                    "within a row) -- for files using a non-standard line ending, e.g. a lone '\\r' (old Mac-style) "
                    "instead of '\\n' or '\\r\\n'. Passed through to pandas' own read_csv(lineterminator=...). Must "
                    "be exactly one character -- confirmed live against the installed pandas that "
                    "lineterminator is length-1 only (pandas raises 'ValueError: Only length-1 line terminators "
                    "supported' for anything longer, e.g. '\\r\\n'); this component raises that same restriction "
                    "as a clear error at component-construction time instead of waiting for a run to fail on it. "
                    "Leave unset for pandas' own default universal-newline handling ('\\n'/'\\r\\n'/'\\r' all "
                    "treated as line breaks).",
    )
    read_as_text: bool = Field(
        default=False,
        description="CSV/JSON/Excel: read every column as a plain string (pandas dtype=str, keep_default_na=False) so "
                    "numeric-looking values (e.g. zip codes, account numbers) and the literal text 'NA' survive "
                    "unchanged instead of being coerced to a number or to NaN. Overrides dtype_mapping when set. "
                    "null_value is still honored when this is true -- cells matching null_value become null; "
                    "every other cell (including pandas' own default NA tokens like 'NA') stays plain text.",
    )
    null_value: Optional[str] = Field(
        default=None,
        description="CSV only: string pandas should treat as null (passed as na_values), in addition to pandas' "
                    "own defaults when read_as_text is false. Still honored when read_as_text is true -- cells "
                    "matching null_value become null; every other cell stays plain text, unretyped. "
                    "FIXED INTERACTION (was a real bug, now auto-protected -- see dtype_mapping for the manual "
                    "escape hatch): without read_as_text, setting null_value can itself change a column's "
                    "inferred dtype, not just substitute nulls. A column like '001'/'002'/'MISSING' is kept as "
                    "plain string (object dtype, leading zeros intact) by pandas' own default inference, because "
                    "the non-numeric 'MISSING' token blocks it from being read as fully numeric -- but setting "
                    "null_value='MISSING' turns that same token into NaN, which REMOVES the thing blocking "
                    "numeric inference, so pandas converts the rest of the column to float and '001' becomes "
                    "1.0, silently losing the padding. This component now detects exactly that case at read "
                    "time (re-reads the raw text and checks whether any cell pandas coerced to a number was "
                    "actually zero-padded) and restores ONLY the affected column(s) to their original text -- "
                    "every genuinely numeric column (no zero-padding, e.g. a plain '123' id) still gets pandas' "
                    "normal numeric inference, unaffected. This is a narrower, safer fix than forcing dtype=str "
                    "on every column (read_as_text's behavior), which would also silently re-type every OTHER, "
                    "legitimately-numeric column to text. dtype_mapping remains available to pin a column "
                    "explicitly (e.g. for a numeric-looking identifier with no leading zero that you still want "
                    "kept as text for other reasons) and always wins over this automatic detection.",
    )
    encoding: Optional[str] = Field(
        default=None,
        description="CSV/JSON: text encoding to decode the file with (e.g. 'latin-1', 'utf-16'). Defaults to "
                    "pandas' own default (utf-8) when unset.",
    )
    compression: Optional[str] = Field(
        default=None,
        description="CSV/JSON only: compression codec for the downloaded blob -- 'gzip', 'bz2', 'zip', 'xz', "
                    "'zstd', 'infer' (detect from blob_name's extension: .gz/.bz2/.zip/.xz/.zst), or unset/None for "
                    "an uncompressed file. Passed through to pandas' own compression= kwarg. Needed because the "
                    "blob is downloaded into an in-memory buffer with no filename, so pandas' own "
                    "compression='infer' (which only works against a real file path) can't detect it -- this field "
                    "implements that same extension-based inference from blob_name itself. Ignored for parquet, "
                    "which carries its own compression already.",
    )
    dtype_mapping: Optional[str] = Field(
        default=None,
        description='Typed columns: JSON string of {column: pandas dtype}, e.g. \'{"id": "int64", "amount": "float64"}\'. '
                    "Applies to CSV and JSON reads (passed as pandas' own dtype= kwarg); has no effect on parquet, "
                    "which already carries its own column types. Same field name/shape as file_ingestion's and "
                    "s3_to_database_asset's dtype_mapping. Ignored when read_as_text is true (which forces dtype=str "
                    "for every column instead). null_value's own zero-padding loss is now auto-detected and fixed "
                    "without needing this field (see null_value's description) -- pin a column here only when you "
                    "want to force a SPECIFIC type regardless of auto-detection, e.g. '{\"id\": \"str\"}' for a "
                    "column you want kept as text for reasons beyond zero-padding, or '{\"amount\": \"float64\"}' "
                    "to force a type pandas wouldn't infer on its own. A pinned column always wins over the "
                    "automatic null_value protection.",
    )
    pre_copy_script: Optional[str] = Field(
        default=None,
        description="SQL executed against the destination database immediately before the FIRST write to each "
                    "distinct destination table this asset run touches (e.g. 'TRUNCATE TABLE orders') -- matches "
                    "Azure Data Factory Copy activity's Sink 'Pre-copy script', which likewise assumes an "
                    "already-provisioned sink table. Runs once per distinct table, not once per matched blob -- in "
                    "wildcard mode, every matched file normally shares one table_name, so it fires exactly once for "
                    "the whole asset; a partition_key-templated table_name that resolves to several distinct tables "
                    "in one run gets its own one-time run per table. Skipped entirely when dry_run is true.",
    )
    dry_run: bool = Field(
        default=False,
        description="If true, validates config and logs the container/blob path(s) (or, in wildcard mode, the "
                    "pattern) that WOULD be read and the destination table(s) they'd be written to, WITHOUT ever "
                    "touching Azure -- no credentials are resolved, no BlobServiceClient is constructed, and no "
                    "download or listing call is made. pre_copy_script and the actual write to the destination "
                    "table are also skipped; nothing reaches the database. Use to validate a new "
                    "wildcard/column_mapping/dtype_mapping config, or that credentials/paths are wired correctly, "
                    "without needing live Azure access or a real row/column count from the file itself.",
    )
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

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (downloads and "
            "writes each partition's own blob/table independently -- blob_name "
            "and table_name can both vary per partition key). 'multi_run' "
            "launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. Unlike dlt-based ingestion connectors, "
            "this asset writes directly to SQL and returns no IO-managed value, "
            "so 'single_run' works with any IO manager."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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

    @field_validator("json_path_mappings", mode="before")
    @classmethod
    def _restore_rendered_json_paths(cls, v):
        return _restore_json_path_mappings(v)

    @field_validator("collection_reference", mode="before")
    @classmethod
    def _restore_rendered_collection_reference(cls, v):
        return _restore_json_path(v)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_wildcard(self):
        if self.wildcard and not (self.container_name and self.blob_name):
            raise ValueError("ADLSToDatabaseAssetComponent: wildcard requires container_name and blob_name to be set statically on the component.")
        return self

    @model_validator(mode="after")
    def _validate_auth(self):
        has_account_url = bool(self.azure_account_url_env_var)
        has_conn_str = bool(self.connection_string_env_var)
        has_key_pair = bool(self.azure_account_name_env_var and self.azure_account_key_env_var)
        has_sas_pair = bool(self.azure_account_name_env_var and self.azure_sas_token_env_var)
        if not (self.adls_resource_key or has_account_url or has_conn_str or has_key_pair or has_sas_pair):
            raise ValueError(
                "ADLSToDatabaseAssetComponent: choose a connection (adls_resource_key), OR set azure_account_url_env_var, OR connection_string_env_var, OR "
                "azure_account_name_env_var paired with EITHER azure_account_key_env_var OR azure_sas_token_env_var."
            )
        return self

    @model_validator(mode="after")
    def _validate_row_delimiter(self):
        if self.row_delimiter is not None and len(self.row_delimiter) != 1:
            raise ValueError(
                f"ADLSToDatabaseAssetComponent: row_delimiter must be a single character (pandas' read_csv "
                f"lineterminator= only supports length-1 terminators), got {self.row_delimiter!r} "
                f"(length {len(self.row_delimiter)}). Confirmed live against the installed pandas: "
                "read_csv(lineterminator='\\r\\n') raises 'ValueError: Only length-1 line terminators supported'."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='ADLS To Database Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import warnings

        warnings.warn(
            "adls_to_database_asset is deprecated: use object_store_copy_asset (source_url: abfss://container@account.dfs.core.windows.net/path, dest_table + table_* fields, Azure credentials in source_storage_options_env_vars; see its README's Deprecated section).",
            DeprecationWarning,
            stacklevel=2,
        )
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

        backfill_policy = None
        if partitions_def is not None and _self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and _self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=_self.backfill_policy_max_partitions_per_run or 1
            )

        class ADLSFileConfig(Config):
            container_name: Optional[str] = None
            blob_name: Optional[str] = None
            blob_size: Optional[int] = None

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
            description=_self.description or f"ADLS → {_self.table_name}",
            group_name=_self.group_name,
            kinds={"adls", "sql"},
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            required_resource_keys={k for k in (_self.resource_key, _self.adls_resource_key) if k},
        )
        def adls_to_database_asset(context: AssetExecutionContext, config: ADLSFileConfig):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            import os
            from io import BytesIO
            import pandas as pd
            from azure.storage.blob import BlobServiceClient
            from sqlalchemy import create_engine

            db_url = _resolve_db_url(context, _self.resource_key, _self.database_url, _self.database_url_env_var)
            engine = create_engine(db_url)

            dtype_mapping = None
            if _self.dtype_mapping:
                import json
                try:
                    dtype_mapping = json.loads(_self.dtype_mapping)
                except json.JSONDecodeError as e:
                    raise ValueError(f"ADLSToDatabaseAssetComponent: dtype_mapping is not valid JSON: {e}") from e

            effective_container = config.container_name or _self.container_name
            if not effective_container:
                raise ValueError(
                    "ADLSToDatabaseAssetComponent: no container_name -- set it via run_config "
                    "(e.g. from adls_monitor) or statically on the component."
                )

            def _resolve_blob_name(partition_key):
                blob_name = config.blob_name or _self.blob_name
                if not blob_name:
                    raise ValueError(
                        "ADLSToDatabaseAssetComponent: no blob_name -- set it via run_config "
                        "(e.g. from adls_monitor) or statically on the component."
                    )
                if partition_key is not None:
                    blob_name = blob_name.replace("{partition_key}", partition_key)
                return blob_name

            def _resolve_table_name(partition_key):
                table_name = _self.table_name
                if partition_key is not None:
                    table_name = table_name.replace("{partition_key}", partition_key)
                return table_name

            if _self.dry_run:
                # Validate config/connectivity WITHOUT ever touching Azure: no credentials are
                # resolved and no BlobServiceClient is constructed at all -- not even a listing
                # call for wildcard mode. This is deliberately the simplest, truest-to-the-word
                # reading of dry_run (a user validating config shouldn't need live Azure access
                # just to dry-run this asset): report the container/blob path(s) -- and, for
                # wildcard mode, the pattern -- that WOULD have been read, make zero Azure calls.
                if _self.wildcard:
                    prefix = _self.blob_name.rstrip("/")
                    pattern = (
                        f"{effective_container}/{prefix}/**/{_self.wildcard}"
                        if _self.recursive else f"{effective_container}/{prefix}/{_self.wildcard}"
                    )
                    context.log.info(
                        f"dry_run: would list blobs under {pattern} and read every match -- "
                        "skipping Azure entirely (no credentials resolved, no listing or download call made)."
                    )
                    would_read = [pattern]
                    tables = [f"{_self.schema_name + '.' if _self.schema_name else ''}{_self.table_name}"]
                else:
                    partition_keys = [None]
                    if context.has_partition_key or context.has_partition_key_range:
                        partition_keys = list(context.partition_keys)
                    would_read = []
                    tables = []
                    for pk in partition_keys:
                        blob_name = _resolve_blob_name(pk)
                        table_name = _resolve_table_name(pk)
                        dest = f"{_self.schema_name + '.' if _self.schema_name else ''}{table_name}"
                        context.log.info(
                            f"dry_run: would read {effective_container}/{blob_name} and write to {dest} -- "
                            "skipping Azure entirely (no credentials resolved, no blob downloaded)."
                        )
                        would_read.append(f"{effective_container}/{blob_name}")
                        tables.append(dest)
                    tables = sorted(set(tables))
                return dg.MaterializeResult(metadata={
                    "dry_run": True,
                    "container": effective_container,
                    "would_read": would_read if len(would_read) != 1 else would_read[0],
                    "table": tables[0] if len(tables) == 1 else tables,
                    "file_format": _self.file_format,
                })

            if _self.adls_resource_key:
                client = getattr(context.resources, _self.adls_resource_key).get_blob_client()
            elif _self.azure_account_url_env_var:
                # A full, already-authenticated account URL (e.g. a SAS URL with the token in its own
                # query string) -- credential=None here is deliberate: BlobServiceClient parses the SAS
                # token straight out of account_url's query string itself (confirmed live against the
                # installed azure-storage-blob SDK's own _parse_url()/parse_query() handling), so nothing
                # else needs constructing. Bypasses every other auth field entirely.
                account_url = _require_env(_self.azure_account_url_env_var)
                client = BlobServiceClient(account_url=account_url, credential=None)
            elif _self.connection_string_env_var:
                conn_str = _require_env(_self.connection_string_env_var)
                client = BlobServiceClient.from_connection_string(conn_str)
            elif _self.azure_sas_token_env_var:
                from azure.core.credentials import AzureSasCredential
                account_name = _require_env(_self.azure_account_name_env_var)
                sas_token = _require_env(_self.azure_sas_token_env_var)
                client = BlobServiceClient(
                    account_url=f"https://{account_name}.blob.core.windows.net",
                    credential=AzureSasCredential(sas_token),
                )
            else:
                account_name = _require_env(_self.azure_account_name_env_var)
                account_key = _require_env(_self.azure_account_key_env_var)
                client = BlobServiceClient(
                    account_url=f"https://{account_name}.blob.core.windows.net",
                    credential=account_key,
                )

            # pre_copy_script runs ONCE per distinct destination table this asset run writes to -- not once
            # per source file. Matters in wildcard mode (every matched blob shares one table_name): running a
            # TRUNCATE-shaped script before EVERY file would wipe out the previous file's just-written rows
            # within the same run. Matches Azure Data Factory Copy activity's own "once per sink" semantics,
            # generalized to the (table_name can vary per partition key) case this component already supports.
            _pre_copy_done = set()

            def _read_and_write(container_name, blob_name, table_name):
                context.log.info(f"Downloading {container_name}/{blob_name}")
                blob = client.get_blob_client(container=container_name, blob=blob_name)
                content = blob.download_blob().readall()

                fmt = _self.file_format
                if fmt == "auto":
                    name = blob_name.lower()
                    fmt = "parquet" if name.endswith(".parquet") else "json" if name.endswith(".json") else "excel" if name.endswith((".xlsx", ".xls")) else "csv"

                # compression='infer' can't be resolved by pandas itself here -- the blob is downloaded into
                # an in-memory buffer with no filename, and pandas' own 'infer' only detects compression from
                # a real file path. Resolve it ourselves from blob_name's extension instead (per-blob, so
                # wildcard mode can mix compressed and uncompressed files in the same match set).
                _compression = _self.compression
                if _compression == "infer":
                    _lower_name = blob_name.lower()
                    _ext_map = {".gz": "gzip", ".bz2": "bz2", ".zip": "zip", ".xz": "xz", ".zst": "zstd"}
                    _compression = next((c for ext, c in _ext_map.items() if _lower_name.endswith(ext)), None)

                _json_lines = _self.json_lines
                _json_encoding = _self.encoding
                if fmt == "json" and _json_lines == "auto":
                    _json_lines, content, _json_encoding, _compression = _autodetect_json_lines(
                        content, encoding=_self.encoding, compression=_compression,
                    )
                    context.log.info(f"json_lines=auto: {blob_name} read as {'JSON Lines' if _json_lines else 'one JSON array'}")

                if fmt == "parquet":
                    df = pd.read_parquet(BytesIO(content))
                elif fmt == "json" and _self.json_path_mappings:
                    df = _json_path_frame(
                        _decompress_bytes(content, _compression).decode(_json_encoding or "utf-8-sig"),
                        _self.json_path_mappings, _self.collection_reference,
                        lines=bool(_json_lines), as_text=_self.read_as_text,
                    )
                    if dtype_mapping and not _self.read_as_text:
                        df = df.astype(dtype_mapping)
                elif fmt == "json" and _self.json_native_types:
                    df = _read_json_native(
                        content, lines=bool(_json_lines), encoding=_json_encoding,
                        compression=_compression, as_text=_self.read_as_text,
                    )
                    if dtype_mapping and not _self.read_as_text:
                        df = df.astype(dtype_mapping)
                elif fmt == "json":
                    json_kwargs = {"orient": "records", "dtype": str if _self.read_as_text else dtype_mapping}
                    if _json_lines:
                        json_kwargs["lines"] = True
                    if _json_encoding is not None:
                        json_kwargs["encoding"] = _json_encoding
                    if _compression is not None:
                        json_kwargs["compression"] = _compression
                    df = pd.read_json(BytesIO(content), **json_kwargs)
                elif fmt == "excel":
                    excel_kwargs = {"sheet_name": 0 if _self.sheet_name is None else _self.sheet_name, "header": _self.header_row}
                    if _self.read_as_text:
                        excel_kwargs["dtype"] = str
                        # As for CSV: pandas' default NA tokens ('NA', 'N/A', 'null', ...) stay text;
                        # empty cells stay null; null_value (below) still becomes null.
                        excel_kwargs["keep_default_na"] = False
                        excel_kwargs["na_values"] = [""]
                    elif dtype_mapping:
                        excel_kwargs["dtype"] = dtype_mapping
                    if _self.null_value is not None:
                        excel_kwargs["na_values"] = excel_kwargs.get("na_values", []) + [_self.null_value]
                    df = pd.read_excel(BytesIO(content), **excel_kwargs)
                else:
                    csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row}
                    if _self.read_as_text:
                        csv_kwargs["dtype"] = str
                        csv_kwargs["keep_default_na"] = False
                    else:
                        csv_kwargs["dtype"] = dtype_mapping
                    # Honored in BOTH modes: with read_as_text, cells matching null_value still become null
                    # (keep_default_na=False above only suppresses pandas' own default NA tokens like 'NA',
                    # not an explicit na_values match) while every other cell stays plain text, unretyped.
                    if _self.null_value is not None:
                        csv_kwargs["na_values"] = [_self.null_value]
                    if _self.csv_quotechar is not None:
                        csv_kwargs["quotechar"] = _self.csv_quotechar
                    if _self.csv_escapechar is not None:
                        csv_kwargs["escapechar"] = _self.csv_escapechar
                    if _self.row_delimiter is not None:
                        csv_kwargs["lineterminator"] = _self.row_delimiter
                    if _self.encoding is not None:
                        csv_kwargs["encoding"] = _self.encoding
                    if _compression is not None:
                        csv_kwargs["compression"] = _compression
                    df = pd.read_csv(BytesIO(content), **csv_kwargs)
                    if _self.null_value is not None and not _self.read_as_text:
                        df = _restore_zero_padded_columns(df, content, csv_kwargs, dtype_mapping)

                context.log.info(f"Loaded {len(df)} rows, {len(df.columns)} columns")

                if _self.column_mapping:
                    df = df.rename(columns=_self.column_mapping)

                dest = f"{_self.schema_name + '.' if _self.schema_name else ''}{table_name}"
                pre_copy_key = (_self.schema_name, table_name)
                if _self.pre_copy_script and pre_copy_key not in _pre_copy_done:
                    from sqlalchemy import text
                    with engine.begin() as conn:
                        conn.execute(text(_self.pre_copy_script))
                    _pre_copy_done.add(pre_copy_key)
                    context.log.info(f"Ran pre_copy_script against {dest}")

                _cells_as_text(df).to_sql(table_name, con=engine, schema=_self.schema_name,
                          if_exists=_self.if_exists, index=False, **_table_write_options(engine, df))
                context.log.info(f"Wrote {len(df)} rows to {dest}")
                return {"df": df, "blob_name": blob_name, "table_name": table_name, "fmt": fmt}

            if _self.wildcard:
                # Static wildcard mode: every blob under blob_name (a directory prefix) matching
                # wildcard, all loaded into the same table_name -- no run_config needed at all.
                import fnmatch
                prefix = _self.blob_name.rstrip("/")
                container_client = client.get_container_client(effective_container)
                matched = []
                for b in container_client.list_blobs(name_starts_with=prefix + "/"):
                    rel = b.name[len(prefix) + 1:]
                    if not _self.recursive and "/" in rel:
                        continue
                    if fnmatch.fnmatch(rel, _self.wildcard):
                        matched.append(b.name)
                if not matched:
                    raise dg.Failure(f"ADLSToDatabaseAssetComponent: no blobs under {effective_container}/{prefix}/ matched wildcard {_self.wildcard!r}.")
                results = [_read_and_write(effective_container, blob_name, _self.table_name) for blob_name in sorted(matched)]
            else:
                # Partition key(s) this call must process: a normal tick gives
                # exactly one; a single_run backfill gives the whole range.
                # blob_name AND table_name can BOTH vary per partition key here
                # (e.g. a per-customer static partition writing to its own
                # table), so -- unlike s3_to_database_asset, which always
                # writes one combined frame to one fixed table -- each key is
                # processed and written independently; nothing is concatenated.
                partition_keys = [None]
                if context.has_partition_key or context.has_partition_key_range:
                    partition_keys = list(context.partition_keys)

                results = [
                    _read_and_write(effective_container, _resolve_blob_name(pk), _resolve_table_name(pk))
                    for pk in partition_keys
                ]

            _preview_metadata = {}
            if _self.include_preview_metadata:
                _prev_source = results[-1]["df"]
                _prev_df = _prev_source.sample(min(_self.preview_rows, len(_prev_source))) if len(_prev_source) > _self.preview_rows * 10 else _prev_source.head(_self.preview_rows)
                _cols = list(_prev_df.columns)
                _preview_metadata["preview"] = dg.MetadataValue.md(
                    "| " + " | ".join(_cols) + " |\n"
                    "| " + " | ".join(["---"] * len(_cols)) + " |\n" +
                    "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in _prev_df.itertuples(index=False))
                )

            total_rows = sum(len(r["df"]) for r in results)
            tables = sorted({f"{_self.schema_name + '.' if _self.schema_name else ''}{r['table_name']}" for r in results})
            return dg.MaterializeResult(metadata={**_preview_metadata,
                "dagster/row_count": total_rows,
                "num_rows": total_rows,
                "num_columns": results[-1]["df"].shape[1],
                "columns": list(results[-1]["df"].columns),
                "container": effective_container,
                "blob": results[-1]["blob_name"] if len(results) == 1 else [r["blob_name"] for r in results],
                "table": tables[0] if len(tables) == 1 else tables,
                "file_format": results[-1]["fmt"],
            })

        return dg.Definitions(assets=[adls_to_database_asset])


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
