"""PolarsPipelineComponent — single-asset multi-step polars LazyFrame pipeline.

Two YAML shapes are supported, both run inside a single Dagster asset and a
single polars query graph (so the optimizer can fuse + parallelize across
ALL ops, including across steps):

  (a) Flat shape (one source, one ops chain, one sink) — top-level `upstream_asset_key` +
      `operations`. One LazyFrame, one chain of ops:

      upstream_asset_key: raw_orders
      operations:
        - {op: filter, predicate: "status = 'paid'"}
        - {op: group_by, group_by: [region], aggregations: {revenue: {col: amount, agg: sum}}}

  (b) Multi-step `steps:` form — multiple sources (each from a Dagster
      upstream OR from an earlier step's output via `{kind: ref, ref: <id>}`),
      named outputs, an `op: sql` escape hatch, and an optional `sinks:`
      list (writes side-outputs to disk as parquet/csv).

      steps:
        - id: paid_orders
          source: {kind: upstream, upstream_asset_key: raw_orders}
          operations:
            - {op: filter, predicate: "status = 'paid'"}
        - id: gold_customers
          source: {kind: upstream, upstream_asset_key: raw_customers}
          operations:
            - {op: filter, predicate: "tier = 'gold'"}
        - id: enriched
          source: {kind: ref, ref: paid_orders}
          operations:
            - {op: join, right: {ref: gold_customers}, on_columns: [customer_id], how: inner}
            - {op: sql, sql: "SELECT *, amount * 0.15 AS commission FROM self"}
            - {op: group_by, group_by: [region],
               aggregations: {revenue: {col: amount, agg: sum}}}
      sinks:
        - {from: enriched, kind: parquet, path: "./out/enriched.parquet"}
      # The asset's RETURN value is the last step's frame (or `primary_step`
      # if you name one explicitly).

  (c) `source: {kind: encrypted_file, ...}` / `sinks: [{kind: encrypted_file, ...}]`
      — real AWS Encryption SDK envelope encryption (same mechanism as
      `FieldEncryptionComponent`, but file-level: decrypts/encrypts the
      whole file's bytes, not a DataFrame cell). Lets a single asset do
      decrypt -> transform -> re-encrypt -> stage in one materialization:

      steps:
        - id: staged
          source: {kind: encrypted_file, path: "incoming/{partition.bank}/{partition.batch_day}.csv.enc",
                   format: csv, key_source: raw_key, raw_key_env_var: BANK_FILE_KEY}
          operations:
            - {op: rename, mapping: {acct: account_id}}
            - {op: cast, mapping: {amount: Float64}}
      sinks:
        - {from: staged, kind: encrypted_file, path: "staged/{partition.bank}.csv.enc",
           format: csv, key_source: raw_key, raw_key_env_var: BANK_FILE_KEY}
      # key_source: 'raw_key' (env var holds a base64 symmetric key) or 'kms'
      # (kms_key_ids:). encryption_context: is bound per-file via an
      # automatic `path: <resolved path>` entry, so ciphertext can't be
      # silently swapped between files/partitions.
"""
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
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


_VALID_OPS = {"filter", "with_columns", "select", "drop", "rename",
              "group_by", "sort", "head", "tail", "head_per_group", "limit", "sample", "text_case",
              "unique", "join", "union", "drop_nulls", "fill_null", "cast", "sql",
              "explode", "to_datetime", "coalesce", "route",
              "pivot", "lookup", "window_calculation", "unpivot", "rank",
              "surrogate_key", "window", "alter_row", "assert", "flatten", "parse", "stringify"}


# Fields each op cannot run without: every entry is a group of alternatives, at least one of which must be set.
# Checked when the project loads, so a wrong field name fails `dg check defs` (and an AI plan's Apply) instead of
# only failing later, mid-run. Only ops whose requirements are certain are listed.
_OP_REQUIRED_FIELDS = {
    "filter": [("predicate",)],
    "with_columns": [("expressions", "python_expressions", "bulk_python_expressions")],
    "select": [("columns",)],
    "drop": [("columns",)],
    "rename": [("mapping", "name_expression")],
    "group_by": [("group_by",), ("aggregations",)],
    "sort": [("by",)],
    "sample": [("n", "fraction")],
    "text_case": [("columns",), ("case",)],
    "cast": [("mapping",)],
    "join": [("right",)],
    "lookup": [("right",)],
    "pivot": [("index",), ("pivot_column",), ("value_columns",)],
    "to_datetime": [("column",)],
    "coalesce": [("columns",), ("output_column",)],
    "route": [("routes",)],
    "sql": [("sql",)],
    "surrogate_key": [("column",)],
    "window": [("columns",)],
    "alter_row": [("policies",)],
    "assert": [("checks",)],
    "flatten": [("column",)],
    "parse": [("column",)],
    "stringify": [("columns", "column")],
}

# Common wrong names for an op's fields (often from AI-written plans) -> the real field. Applied only when the real
# field is absent and the value has the expected shape, so a correct config is never touched.
_OP_FIELD_ALIASES = {
    "filter": {"condition": "predicate", "where": "predicate", "expression": "predicate"},
    "with_columns": {"columns": "expressions", "exprs": "expressions", "new_columns": "expressions"},
    "rename": {"columns": "mapping", "renames": "mapping"},
    "group_by": {"by": "group_by", "keys": "group_by", "aggs": "aggregations", "agg": "aggregations"},
    "sort": {"columns": "by", "sort_by": "by"},
    "cast": {"columns": "mapping", "types": "mapping", "dtypes": "mapping"},
    "sql": {"query": "sql"},
}
# Aliases that only make sense for a {name: value} mapping (with_columns `columns: [a, b]` is a mistake we can't fix).
_MAPPING_ONLY_ALIASES = {("with_columns", "columns"), ("rename", "columns"), ("cast", "columns")}


def _fix_and_check_op(step_id, index: int, op: dict) -> None:
    """Rewrite well-known wrong field names in place, then fail early when a required field is still missing."""
    kind = op["op"].lower()
    for wrong, right in _OP_FIELD_ALIASES.get(kind, {}).items():
        if wrong in op and right not in op:
            if (kind, wrong) in _MAPPING_ONLY_ALIASES and not isinstance(op[wrong], dict):
                continue
            op[right] = op.pop(wrong)
    for alternatives in _OP_REQUIRED_FIELDS.get(kind, []):
        if not any(op.get(f) not in (None, "", [], {}) for f in alternatives):
            need = " or ".join(f"`{f}:`" for f in alternatives)
            got = sorted(k for k in op if k != "op")
            raise ValueError(
                f"step {step_id!r} op #{index + 1} ({kind}) needs {need}; it has {got or 'no other fields'}."
            )


# Java SimpleDateFormat/DateTimeFormatter -> polars (Rust chrono) strptime token
# translation -- confirmed against the real installed polars 2.0's chrono-strftime
# syntax (NOT identical to Java's letter-token grammar, e.g. polars uses %-prefixed
# tokens throughout, Java uses bare letters repeated for width). Longest tokens
# first so e.g. "yyyy" matches before "yy".
_JAVA_TO_POLARS_DATE_TOKENS = [
    ("yyyy", "%Y"), ("yy", "%y"),
    ("MMMM", "%B"), ("MMM", "%b"), ("MM", "%m"),
    ("dd", "%d"),
    ("HH", "%H"), ("hh", "%I"),
    ("mm", "%M"),
    ("ss", "%S"),
    ("SSS", "%3f"),  # millisecond fraction
    ("a", "%p"),
    ("XXX", "%:z"), ("XX", "%z"), ("X", "%z"),
    ("Z", "%z"),
    ("E", "%a"),
]


def _translate_java_date_pattern(java_pattern: str) -> str:
    """Translate a Java SimpleDateFormat/DateTimeFormatter pattern (e.g.
    `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`) into polars' chrono-strftime format string.
    Literal text quoted with single quotes (Java's escape mechanism, e.g. 'T')
    is passed through unquoted/unchanged. Unrecognized letter-runs are left
    as-is (better to surface a clearly-wrong-looking format than silently drop
    characters)."""
    out = []
    i = 0
    n = len(java_pattern)
    while i < n:
        ch = java_pattern[i]
        if ch == "'":
            # Quoted literal text — Java's escape for literal characters
            # (e.g. 'T' in yyyy-MM-dd'T'HH:mm:ss). A doubled '' is a literal quote.
            j = i + 1
            lit = []
            while j < n:
                if java_pattern[j] == "'":
                    if j + 1 < n and java_pattern[j + 1] == "'":
                        lit.append("'")
                        j += 2
                        continue
                    j += 1
                    break
                lit.append(java_pattern[j])
                j += 1
            out.append("".join(lit))
            i = j
            continue
        matched = False
        for tok, repl in _JAVA_TO_POLARS_DATE_TOKENS:
            if java_pattern.startswith(tok, i):
                out.append(repl)
                i += len(tok)
                matched = True
                break
        if not matched:
            out.append(ch)
            i += 1
    return "".join(out)


def _resolve_struct_path(pl_module, path: str):
    """StreamSets-style nested field path (`/a/b` or `a.b`) -> a polars Expr
    drilling into struct columns via chained `.struct.field(...)` calls. A
    bare name with no separator is just `pl.col(name)`."""
    parts = [p for p in path.replace("/", ".").split(".") if p]
    if not parts:
        raise ValueError(f"empty field path: {path!r}")
    expr = pl_module.col(parts[0])
    for p in parts[1:]:
        expr = expr.struct.field(p)
    return expr


def _apply_partition_template(s: str, partition_key: Optional[str], partition: Optional[Dict[str, str]] = None) -> str:
    """Substitute `{partition_key}` and `{partition.<name>}` into a template string."""
    if not s or "{" not in s:
        return s
    out = s.replace("{partition_key}", str(partition_key or ""))
    for k, v in (partition or {}).items():
        out = out.replace("{" + f"partition.{k}" + "}", str(v))
    return out


def _is_uri(path: str) -> bool:
    """True if `path` looks like a URI (has a `scheme://` prefix). Catches
    s3 / gs / gcs / az / abfs / abfss / http / https / ftp / file / any
    future scheme without maintaining a hardcoded list. Doesn't confuse
    Windows drive letters (`C:\\`) since those don't contain `://`."""
    return "://" in path


def _csv_null_values(src: Dict[str, Any]) -> Optional[List[str]]:
    """`null_value`: the text (one string or a list) read as null. None when unset, which keeps the reader's defaults."""
    v = src.get("null_value")
    if v is None:
        return None
    return [str(x) for x in v] if isinstance(v, (list, tuple)) else [str(v)]


_LINE_ENDINGS = {"lf": "\n", "crlf": "\r\n"}


def _line_ending(sink: Dict[str, Any], label: str) -> Optional[str]:
    v = sink.get("line_ending")
    if v is None:
        return None
    if str(v).lower() not in _LINE_ENDINGS:
        raise ValueError(f"{label}: line_ending must be 'lf' or 'crlf', got {v!r}")
    return _LINE_ENDINGS[str(v).lower()]


def _unescape_csv(text: str, src: Dict[str, Any], label: str) -> str:
    """`escape_char`: that character before a quote means a literal quote, and doubled before a quote means itself. It
    stays as it is anywhere else (C:\\dir), unlike the readers' own escape option, which drops it."""
    esc, quote = str(src["escape_char"]), str(src.get("quote_char") or '"')
    if len(esc) != 1:
        raise ValueError(f"{label}: escape_char must be one character, got {esc!r}")
    if esc == quote:                                     # a doubled quote is what every reader takes already
        return text

    def fix(m):
        n = len(m[1])
        return esc * (n // 2) + (quote * 2 if n % 2 else quote)
    return re.sub(f"({re.escape(esc)}+){re.escape(quote)}", fix, text)


def _scan_csv(pl_module, path: str, src: Dict[str, Any], delimiter: str, label: str):
    """A CSV file as a LazyFrame, with a CSV source's options (see _read_file_source)."""
    import codecs
    import inspect
    schema_overrides_raw = src.get("schema_overrides")
    schema_overrides = None
    if schema_overrides_raw:
        # YAML can't express a polars DataType object directly -- values are plain dtype-name
        # strings (e.g. "Utf8"/"String", "Int64", "Float64"), looked up as real attributes on the
        # polars module itself (works across versions: every standard dtype -- old or renamed
        # alias alike -- is always a direct pl.<Name> attribute, confirmed against the installed
        # polars 2.0.0; no hardcoded name->dtype table to drift out of sync with a polars release).
        schema_overrides = {}
        for col, dtype_name in schema_overrides_raw.items():
            if not hasattr(pl_module, dtype_name):
                raise ValueError(
                    f"{label}: schema_overrides[{col!r}] names an "
                    f"unknown polars dtype {dtype_name!r} (not a pl.{dtype_name} attribute)"
                )
            schema_overrides[col] = getattr(pl_module, dtype_name)
    kwargs: Dict[str, Any] = {"separator": delimiter, "has_header": src.get("has_header", True)}
    if src.get("quote_char") is not None:
        kwargs["quote_char"] = src["quote_char"]
    if schema_overrides:
        kwargs["schema_overrides"] = schema_overrides
    nulls = _csv_null_values(src)
    if src.get("read_as_text"):
        kwargs["infer_schema"] = False
        nulls = nulls or []                              # text as it is in the file: only null_value becomes null
    if nulls is not None:
        if "" not in nulls:                              # polars 1.43 renamed this argument and inverted it
            renamed = "empty_string_is_null" in inspect.signature(pl_module.scan_csv).parameters
            kwargs.update({"empty_string_is_null": False} if renamed else {"missing_utf8_is_empty_string": True})
        if nulls:
            kwargs["null_values"] = nulls
    encoding = src.get("encoding")
    if not src.get("escape_char") and (not encoding or codecs.lookup(encoding).name in ("utf-8", "utf-8-sig", "ascii")):
        return pl_module.scan_csv(path, **kwargs)
    with open(path, "rb") as f:                          # polars reads only UTF-8, so decode first
        data = f.read().decode(encoding or "utf-8-sig")
    if src.get("escape_char"):
        data = _unescape_csv(data, src, label)
    return pl_module.read_csv(data.encode("utf-8"), **kwargs).lazy()


def _csv_write_kwargs(sink: Dict[str, Any], label: str) -> Dict[str, Any]:
    """DataFrame.write_csv arguments for a CSV sink's options."""
    kwargs: Dict[str, Any] = {"separator": sink.get("delimiter", ","), "include_header": sink.get("has_header", True)}
    if sink.get("quote_char") is not None:
        kwargs["quote_char"] = sink["quote_char"]
    if sink.get("quote_all"):
        kwargs["quote_style"] = "always"
    if sink.get("null_value") is not None:
        kwargs["null_value"] = str(sink["null_value"])
    ending = _line_ending(sink, label)
    if ending:
        kwargs["line_terminator"] = ending
    return kwargs


def _wildcard_files(path: str, storage_options: Optional[Dict[str, Any]], label: str) -> Optional[List[str]]:
    """The files a `kind: file` path with a wildcard (`*`, or `?` on a local path) matches, sorted; None when it has none."""
    if _is_uri(path):
        if "*" not in path:
            return None
        import fsspec
        fs, inner = fsspec.core.url_to_fs(path, **(storage_options or {}))
        files = [str(fs.unstrip_protocol(p)) for p in fs.glob(inner)]
    else:
        if not any(c in path for c in "*?") or os.path.exists(path):
            return None
        import glob as _glob
        files = [p for p in _glob.glob(path.replace("[", "[[]"), recursive=True) if os.path.isfile(p)]
    if not files:
        raise FileNotFoundError(f"{label}: no file matches {path}")
    return sorted(files)


_FILE_NAME_FORMATS = ("name", "stem", "full_path")


def _file_name_value(path: str, src: Dict[str, Any], label: str) -> str:
    fmt = str(src.get("file_name_format") or "name").lower()
    if fmt not in _FILE_NAME_FORMATS:
        raise ValueError(f"{label}: file_name_format must be one of {', '.join(_FILE_NAME_FORMATS)}, got {fmt!r}")
    name = path.replace("\\", "/").rsplit("/", 1)[-1]
    if fmt == "full_path":
        return path if _is_uri(path) else os.path.abspath(path)
    return name if fmt == "name" else os.path.splitext(name)[0]


def _split_path(path: str, columns: List[str], values: Any, label: str) -> str:
    """A `split_by` sink's path for one group: each `{column}` replaced by the group's value."""
    for col, value in zip(columns, values):
        text = "" if value is None or value != value else str(value)
        if any(c in text for c in "/\\") or text in (".", ".."):
            raise ValueError(f"{label}: the value {text!r} of {col!r} can't be part of a file name")
        path = path.replace("{" + col + "}", text)
    return path


def _split_columns(sink: Dict[str, Any], columns: Any, label: str) -> List[str]:
    split = sink["split_by"]
    split = [split] if isinstance(split, str) else list(split)
    missing = [c for c in split if c not in list(columns)]
    if missing:
        raise ValueError(f"{label}: split_by column(s) {missing} are not in the data (columns: {list(columns)})")
    unused = [c for c in split if "{" + c + "}" not in str(sink.get("path") or "")]
    if unused:
        raise ValueError(f"{label}: path must contain {{{unused[0]}}} for split_by, or the files would overwrite each other")
    return split


_TABLE_MODES = (None, "append", "upsert_on_match", "delete_and_append")


def _read_file_source(pl_module, src: Dict[str, Any], partition_key: Optional[str], partition_map: Optional[Dict[str, str]]):
    """Read `kind: file` or `kind: url` into a polars LazyFrame.

    Supported formats: json | ndjson | csv | parquet | ipc | avro.
    Auto-detects from the file extension when `format:` is unset.
    Path/url is `{partition_key}` / `{partition.<name>}` templated.

    CSV-only options -- matching an Azure Data Factory Copy activity's declared-type source read,
    which this polars CSV scan's own default schema INFERENCE cannot reproduce on its own (e.g. a
    column of zero-padded codes like "001" silently becomes the integer 1): `has_header` (bool,
    default true), `quote_char` (default polars' own '"'), `schema_overrides` ({column: polars
    dtype name as a string, e.g. "Utf8"/"String"/"Int64"/"Float64"} -- pins specific columns'
    types instead of letting inference guess; every standard polars dtype name is looked up
    directly as a pl.<Name> attribute, so any dtype polars itself exposes works here),
    `encoding` (e.g. "cp1252"; default UTF-8), `read_as_text` (true: every column stays text, exactly as in the file,
    except those in `schema_overrides`) and `null_value` (the text, or list of texts, read as null; use "" for empty
    fields. Unset keeps the default; with `read_as_text` and no `null_value`, empty fields stay "").

    Cloud URLs (s3:// / gs:// / az:// / abfs:// / http(s)://): pre-fetched
    via fsspec into a temp file, then read locally. This is format-agnostic
    and works for every polars reader without depending on version-specific
    cloud plugins. For very large files consider using
    `pl.scan_parquet(s3://...)` directly in a separate asset instead.
    """
    kind = src.get("kind", "file")
    raw_path = src.get("path") if kind == "file" else src.get("url")
    if not raw_path:
        raise ValueError(f"polars_pipeline source kind={kind!r} requires {'path' if kind == 'file' else 'url'}")
    path = _apply_partition_template(raw_path, partition_key, partition_map)
    files = _wildcard_files(path, src.get("storage_options"), f"polars_pipeline source kind={kind!r}") if kind == "file" else None
    if files is not None:                               # one frame, columns matched by name
        return pl_module.concat([_read_file_source(pl_module, {**src, "path": f}, None, None) for f in files], how="diagonal_relaxed")
    if src.get("file_name_field"):
        name = _file_name_value(path, src, f"polars_pipeline source kind={kind!r}")
        plain = {**src, ("path" if kind == "file" else "url"): path, "file_name_field": None}
        return _read_file_source(pl_module, plain, None, None).with_columns(pl_module.lit(name).alias(src["file_name_field"]))
    fmt = (src.get("format") or "").lower()
    if not fmt:
        low = path.lower()
        if low.endswith(".ndjson") or low.endswith(".jsonl"):
            fmt = "ndjson"
        elif low.endswith(".json"):
            fmt = "json"
        elif low.endswith(".csv") or low.endswith(".tsv"):
            fmt = "csv"
        elif low.endswith(".parquet") or low.endswith(".pq"):
            fmt = "parquet"
        elif low.endswith(".ipc") or low.endswith(".arrow"):
            fmt = "ipc"
        elif low.endswith(".avro"):
            fmt = "avro"
        else:
            raise ValueError(
                f"polars_pipeline: can't infer format from {path!r} — set `format:` explicitly."
            )
    delimiter = src.get("delimiter", "\t" if path.lower().endswith(".tsv") else ",")
    # Cloud URL pre-fetch — universal for any format. `storage_options:`
    # in the source spec is forwarded to fsspec.open (e.g. anon: true,
    # endpoint_url: '...', key/secret pairs). `_is_uri` catches any scheme
    # (s3 / gs / az / abfs / http / https / ftp / …) without a hardcoded list.
    local_path = path
    if _is_uri(path):
        try:
            import fsspec
        except ImportError:
            raise ImportError(
                "polars_pipeline: reading cloud URLs requires fsspec + a backend "
                "(pip install 's3fs' | 'gcsfs' | 'adlfs')."
            )
        import tempfile as _tempfile
        storage_options = src.get("storage_options") or {}
        _tmp = _tempfile.NamedTemporaryFile(suffix=_suffix_for(fmt), delete=False)
        try:
            with fsspec.open(path, "rb", **storage_options) as fin:
                # Stream in chunks — file could be large.
                while True:
                    chunk = fin.read(8 * 1024 * 1024)  # 8 MiB
                    if not chunk:
                        break
                    _tmp.write(chunk)
        finally:
            _tmp.close()
        local_path = _tmp.name

    # scan_* returns LazyFrame (streaming-friendly); read_json is eager only.
    if fmt == "csv":
        return _scan_csv(pl_module, local_path, src, delimiter, f"polars_pipeline source kind={kind!r}")
    if fmt == "parquet":
        return pl_module.scan_parquet(local_path)
    if fmt == "ndjson":
        return pl_module.scan_ndjson(local_path)
    if fmt == "json":
        return pl_module.read_json(local_path).lazy()
    if fmt == "ipc":
        return pl_module.scan_ipc(local_path)
    if fmt == "avro":
        return pl_module.read_avro(local_path).lazy()
    raise ValueError(f"polars_pipeline: format {fmt!r} not supported")


def _suffix_for(fmt: str) -> str:
    return {
        "csv": ".csv", "parquet": ".parquet", "ndjson": ".ndjson",
        "json": ".json", "ipc": ".ipc", "avro": ".avro",
    }.get(fmt, ".dat")


def _read_inline_source(pl_module, src: Dict[str, Any]):
    """`kind: inline` — rows or raw delimited text embedded directly in the
    YAML (no external file to read). Two shapes: `rows: [{...}, ...]` (list of records, JSON-like)
    or `text: "..."` + `format: csv|ndjson` (raw delimited text)."""
    if "rows" in src:
        rows = src["rows"]
        if not isinstance(rows, list):
            raise ValueError("polars_pipeline source kind=inline: 'rows' must be a list of records")
        return pl_module.DataFrame(rows).lazy()
    if "text" in src:
        text = src["text"]
        fmt = (src.get("format") or "csv").lower()
        import io as _io
        if fmt == "csv":
            delimiter = src.get("delimiter", ",")
            return pl_module.read_csv(_io.StringIO(text), separator=delimiter).lazy()
        if fmt == "ndjson":
            return pl_module.read_ndjson(_io.StringIO(text)).lazy()
        raise ValueError(f"polars_pipeline source kind=inline: format {fmt!r} not supported for 'text' (use 'csv' or 'ndjson')")
    raise ValueError("polars_pipeline source kind=inline requires 'rows' (list of records) or 'text' (+ format)")


def _check_sql_source(where: str, src: Any) -> None:
    """Fail when the project loads, not mid-run, if a `kind: sql` source cannot work."""
    if not isinstance(src, dict) or src.get("kind") not in ("sql", "jdbc"):
        return
    if not (src.get("resource_key") or src.get("url_env_var")):
        raise ValueError(f"{where}: source kind=sql requires 'resource_key' or 'url_env_var'")
    if not (src.get("query") or src.get("table")):
        raise ValueError(f"{where}: source kind=sql requires 'query' or 'table'")


@contextmanager
def _sql_source_connection(src: Dict[str, Any], context, component: str):
    """What a `kind: sql` source reads through: the resource's connection or engine (`resource_key`), or an engine for
    the SQLAlchemy URL in the environment variable `url_env_var`, disposed afterwards."""
    resource_key, url_env_var = src.get("resource_key"), src.get("url_env_var")
    if resource_key:
        resource = getattr(context.resources, resource_key, None)
        if resource is None:
            raise ValueError(f"{component} source kind=sql: resource {resource_key!r} is not registered in this project's Definitions.")
        with _acquire_connection(resource, resource_key) as conn:
            yield conn
        return
    if not url_env_var:
        raise ValueError(f"{component} source kind=sql requires 'resource_key' or 'url_env_var'")
    url = os.environ.get(url_env_var)
    if not url:
        raise ValueError(f"{component} source kind=sql: env var {url_env_var!r} is unset or empty")
    from sqlalchemy import create_engine
    engine = create_engine(url)
    try:
        yield engine
    finally:
        engine.dispose()


def _read_sql_source(pl_module, src: Dict[str, Any], context, asset_name: str, step_id: str, offset_sink: Dict[str, Any]):
    """`kind: sql` (alias `jdbc`) — read from a SQL database. Plain mode:
    `query:` runs once per materialization. `incremental: true` mode:
    `offset_column` + `initial_offset` give a resumable `WHERE offset_column >
    <last stored value> ORDER BY offset_column` read, with the new high-water
    mark computed via a cheap bounded MAX() query (not by scanning the
    collected result, which may never be materialized if this step feeds a
    lazily-fused later step) and written into `offset_sink[step_id]` for the
    caller to persist as output metadata -- same
    'dagster_community_components/last_offset' mechanism
    mongodb_reader/elasticsearch_reader already use, no separate state file."""
    import sqlalchemy

    if not src.get("incremental"):
        query = src.get("query") or f"SELECT * FROM {src['table']}"
        with _sql_source_connection(src, context, "polars_pipeline") as conn:
            return pl_module.read_database(query, conn, infer_schema_length=None).lazy()

    offset_column = src.get("offset_column")
    if not offset_column:
        raise ValueError("polars_pipeline source kind=sql incremental: true requires 'offset_column'")
    table = src.get("table")
    base_query = src.get("query")
    if not table and not base_query:
        raise ValueError("polars_pipeline source kind=sql incremental: true requires 'table' or a base 'query'")

    from dagster import AssetKey
    event = context.instance.get_latest_materialization_event(AssetKey.from_user_string(asset_name))
    prev_offset = None
    if event is not None and event.asset_materialization is not None:
        md = event.asset_materialization.metadata.get(f"dagster_community_components/last_offset/{step_id}")
        prev_offset = getattr(md, "value", None) if md is not None else None
    current_offset = prev_offset if prev_offset is not None else src.get("initial_offset")

    source_expr = f"({base_query}) AS _t" if base_query else table
    predicate = f"WHERE {offset_column} > :offset" if current_offset is not None else ""
    full_query = f"SELECT * FROM {source_expr} {predicate} ORDER BY {offset_column}"
    max_query = f"SELECT MAX({offset_column}) AS _max_offset FROM {source_expr} {predicate}"
    params = {"offset": current_offset} if current_offset is not None else {}

    with _sql_source_connection(src, context, "polars_pipeline") as engine_or_conn:
        with (engine_or_conn.connect() if hasattr(engine_or_conn, "connect") else nullcontext(engine_or_conn)) as conn:
            max_row = conn.execute(sqlalchemy.text(max_query), params).fetchone()
        new_offset = max_row[0] if max_row else None
        offset_sink[step_id] = new_offset if new_offset is not None else current_offset
        df = pl_module.read_database(sqlalchemy.text(full_query), engine_or_conn, execute_options={"parameters": params} if params else None, infer_schema_length=None)
    return df.lazy()


# BEGIN file-level AWS Encryption SDK I/O (encrypted_file source/sink kinds) --
# Same real AWS Encryption SDK (envelope encryption, not a toy cipher),
# raw-key or KMS-backed, as FieldEncryptionComponent (transforms/field_encryption)
# -- but operating on a WHOLE FILE's raw bytes instead of one DataFrame cell.
# Per this repo's house rule (no shared helper files), this is NOT imported
# from field_encryption's module -- it's a fresh copy of the same mechanism
# at a different granularity.
def _build_esdk_key_provider(cfg: Dict[str, Any]):
    """Build an AWS Encryption SDK master key provider from a source/sink
    config dict's key_source/raw_key_env_var/kms_key_ids/key_id fields --
    same raw_key/kms modes and provider construction as FieldEncryptionComponent."""
    from aws_encryption_sdk.identifiers import WrappingAlgorithm, EncryptionKeyType
    from aws_encryption_sdk.internal.crypto.wrapping_keys import WrappingKey
    from aws_encryption_sdk.key_providers.raw import RawMasterKeyProvider
    import aws_encryption_sdk as _esdk

    key_source = (cfg.get("key_source") or "raw_key").lower()
    key_id = cfg.get("key_id") or "polars-pipeline-encrypted-file-key"
    if key_source == "raw_key":
        raw_key_env_var = cfg.get("raw_key_env_var")
        if not raw_key_env_var:
            raise ValueError("encrypted_file: key_source='raw_key' requires raw_key_env_var")
        raw_key_b64 = os.environ.get(raw_key_env_var, "")
        if not raw_key_b64:
            raise ValueError(f"encrypted_file: raw_key_env_var {raw_key_env_var!r} is unset or empty")
        raw_key_bytes = base64.b64decode(raw_key_b64)

        class _StaticRawMasterKeyProvider(RawMasterKeyProvider):
            provider_id = "polars-pipeline-encrypted-file"

            def __new__(cls, *args, **kwargs):
                return super(RawMasterKeyProvider, cls).__new__(cls)

            def __init__(self_mk, **kwargs):
                RawMasterKeyProvider.__init__(self_mk, **kwargs)

            def _get_raw_key(self_mk, key_id):
                return WrappingKey(
                    wrapping_algorithm=WrappingAlgorithm.AES_256_GCM_IV12_TAG16_NO_PADDING,
                    wrapping_key=raw_key_bytes,
                    wrapping_key_type=EncryptionKeyType.SYMMETRIC,
                )

        provider = _StaticRawMasterKeyProvider()
        provider.add_master_key(key_id)
        return provider
    if key_source == "kms":
        kms_key_ids = cfg.get("kms_key_ids")
        if not kms_key_ids:
            raise ValueError("encrypted_file: key_source='kms' requires kms_key_ids")
        ids = kms_key_ids if isinstance(kms_key_ids, list) else [kms_key_ids]
        return _esdk.StrictAwsKmsMasterKeyProvider(key_ids=ids)
    raise ValueError(f"encrypted_file: key_source must be 'raw_key' or 'kms', got {key_source!r}")


def _infer_format_stripping_enc_suffix(path: str) -> Optional[str]:
    """Same extension-sniffing _read_file_source uses, but strips a trailing
    .enc/.encrypted suffix first (e.g. 'orders.csv.enc' -> infer from 'orders.csv')."""
    low = path.lower()
    for suf in (".enc", ".encrypted"):
        if low.endswith(suf):
            low = low[: -len(suf)]
            break
    if low.endswith(".ndjson") or low.endswith(".jsonl"):
        return "ndjson"
    if low.endswith(".json"):
        return "json"
    if low.endswith(".csv") or low.endswith(".tsv"):
        return "csv"
    if low.endswith(".parquet") or low.endswith(".pq"):
        return "parquet"
    if low.endswith(".ipc") or low.endswith(".arrow"):
        return "ipc"
    if low.endswith(".avro"):
        return "avro"
    return None


def _read_encrypted_file_source(pl_module, src: Dict[str, Any], partition_key: Optional[str], partition_map: Optional[Dict[str, str]]):
    """Read `kind: encrypted_file` -- decrypt the file's raw bytes via the
    real AWS Encryption SDK (file-level, same mechanism as
    FieldEncryptionComponent but whole-file instead of per-cell), then parse
    the plaintext bytes with the same format dispatch `_read_file_source`
    uses once bytes are on disk.

    Encryption-context binding: always adds a `path: <resolved path>` entry
    (the ACTUAL post-partition-template path, not the raw template string)
    on top of whatever `encryption_context:` is configured, so ciphertext
    can't be silently swapped between files/partitions -- same discipline
    FieldEncryptionComponent applies per-column.
    """
    try:
        import aws_encryption_sdk
    except ImportError as e:
        raise ImportError(
            "polars_pipeline: source kind=encrypted_file requires aws-encryption-sdk. "
            "Run: pip install aws-encryption-sdk"
        ) from e

    raw_path = src.get("path")
    if not raw_path:
        raise ValueError("polars_pipeline source kind=encrypted_file requires 'path'")
    path = _apply_partition_template(raw_path, partition_key, partition_map)

    fmt = (src.get("format") or "").lower()
    if not fmt:
        fmt = _infer_format_stripping_enc_suffix(path) or ""
        if not fmt:
            raise ValueError(
                f"polars_pipeline: can't infer format from {path!r} — set `format:` explicitly."
            )

    if _is_uri(path):
        try:
            import fsspec
        except ImportError:
            raise ImportError(
                "polars_pipeline: reading encrypted cloud URLs requires fsspec + a backend "
                "(pip install 's3fs' | 'gcsfs' | 'adlfs')."
            )
        storage_options = src.get("storage_options") or {}
        with fsspec.open(path, "rb", **storage_options) as fin:
            ciphertext = fin.read()
    else:
        with open(path, "rb") as fin:
            ciphertext = fin.read()

    key_provider = _build_esdk_key_provider(src)
    esdk_client = aws_encryption_sdk.EncryptionSDKClient(
        commitment_policy=aws_encryption_sdk.CommitmentPolicy.REQUIRE_ENCRYPT_REQUIRE_DECRYPT
    )
    expected_context = {**(src.get("encryption_context") or {}), "path": path}
    plaintext, header = esdk_client.decrypt(source=ciphertext, key_provider=key_provider)
    for k, v in expected_context.items():
        if header.encryption_context.get(k) != v:
            raise ValueError(
                f"polars_pipeline encrypted_file source: encryption_context mismatch for "
                f"path {path!r}: expected {k}={v!r}, got {header.encryption_context.get(k)!r}"
            )

    import tempfile as _tempfile
    _tmp = _tempfile.NamedTemporaryFile(suffix=_suffix_for(fmt), delete=False)
    try:
        _tmp.write(plaintext)
    finally:
        _tmp.close()

    delimiter = src.get("delimiter", ",")
    if fmt == "csv":
        return _scan_csv(pl_module, _tmp.name, src, delimiter, "polars_pipeline source kind=encrypted_file")
    if fmt == "parquet":
        return pl_module.scan_parquet(_tmp.name)
    if fmt == "ndjson":
        return pl_module.scan_ndjson(_tmp.name)
    if fmt == "json":
        return pl_module.read_json(_tmp.name).lazy()
    if fmt == "ipc":
        return pl_module.scan_ipc(_tmp.name)
    if fmt == "avro":
        return pl_module.read_avro(_tmp.name).lazy()
    raise ValueError(f"polars_pipeline: format {fmt!r} not supported")


def _write_encrypted_file_sink(df, sink: Dict[str, Any], partition_key: Optional[str], partition_map: Optional[Dict[str, str]]) -> str:
    """Write `kind: encrypted_file` -- serialize the DataFrame to bytes in
    the given format, then encrypt those bytes via the real AWS Encryption
    SDK (file-level, same config shape as the encrypted_file source kind)
    before writing to `path`. Returns the resolved path for metadata."""
    try:
        import aws_encryption_sdk
    except ImportError as e:
        raise ImportError(
            "polars_pipeline: sink kind=encrypted_file requires aws-encryption-sdk. "
            "Run: pip install aws-encryption-sdk"
        ) from e

    raw_path = sink.get("path")
    if not raw_path:
        raise ValueError("polars_pipeline sink kind=encrypted_file requires 'path'")
    path = _apply_partition_template(raw_path, partition_key, partition_map)

    fmt = (sink.get("format") or "").lower()
    if not fmt:
        fmt = _infer_format_stripping_enc_suffix(path) or ""
        if not fmt:
            raise ValueError(
                f"polars_pipeline sink kind=encrypted_file: can't infer format from {path!r} — "
                "set `format:` explicitly."
            )
    if fmt not in ("csv", "parquet", "ndjson", "json"):
        raise ValueError(
            f"polars_pipeline sink kind=encrypted_file: format {fmt!r} not supported. "
            "Use 'csv' | 'parquet' | 'ndjson' | 'json'."
        )

    import io as _io
    buf = _io.BytesIO()
    if fmt == "csv":
        text = df.write_csv(**_csv_write_kwargs(sink, "polars_pipeline sink kind=encrypted_file"))
        buf.write(text.encode(sink.get("encoding") or "utf-8"))
    elif fmt == "parquet":
        df.write_parquet(buf)
    else:  # ndjson / json
        df.write_ndjson(buf)
    plaintext = buf.getvalue()

    key_provider = _build_esdk_key_provider(sink)
    esdk_client = aws_encryption_sdk.EncryptionSDKClient(
        commitment_policy=aws_encryption_sdk.CommitmentPolicy.REQUIRE_ENCRYPT_REQUIRE_DECRYPT
    )
    ctx = {**(sink.get("encryption_context") or {}), "path": path}
    ciphertext, _header = esdk_client.encrypt(source=plaintext, key_provider=key_provider, encryption_context=ctx)

    if _is_uri(path):
        try:
            import fsspec
        except ImportError:
            raise ImportError(
                "polars_pipeline: writing encrypted cloud URLs requires fsspec + a backend "
                "(pip install 's3fs' | 'gcsfs' | 'adlfs')."
            )
        storage_options = sink.get("storage_options") or {}
        with fsspec.open(path, "wb", **storage_options) as fout:
            fout.write(ciphertext)
    else:
        with open(path, "wb") as fout:
            fout.write(ciphertext)
    return path
# END file-level AWS Encryption SDK I/O


def _build_partitions_def(
    partition_type: Optional[str], partition_start: Optional[str],
    partition_values: Optional[Any], dynamic_partition_name: Optional[str],
    partition_dimensions: Optional[List[Dict[str, Any]]],
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Strict partition-def builder — matches ml_pipeline's shape."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError(
            "polars_pipeline: set either partition_type OR partition_dimensions, not both."
        )
    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":  return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("partition dimension type='static' requires 'values'")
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
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})
    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start")
    if partition_type == "daily":   return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":  return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":  return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")

_PL_AGG_FUNCS = {"sum", "mean", "avg", "min", "max", "count", "median",
                 "std", "var", "first", "last", "nunique", "n_unique", "count_all"}


def _sort_settings(op: Dict[str, Any], default_nulls_last: bool) -> Tuple[List[str], List[bool], List[bool]]:
    """(by, descending, nulls last), one value per `by` column, for a `sort` op. `descending` and `nulls_last` take a
    bool or a list; `na_position` (first | last) and `na_position_per_column` are other spellings of `nulls_last`."""
    by = [op["by"]] if isinstance(op["by"], str) else list(op["by"])

    def per_column(name, value):
        if not isinstance(value, (list, tuple)):
            return [value] * len(by)
        if len(value) != len(by):
            raise ValueError(f"sort op: {name} length ({len(value)}) must match 'by' length ({len(by)})")
        return list(value)

    nulls_last = [bool(v) for v in per_column("nulls_last", op["nulls_last"] if op.get("nulls_last") is not None else default_nulls_last)]
    for name in ("na_position", "na_position_per_column"):
        if op.get(name) is not None:
            positions = per_column(name, op[name])
            bad = [p for p in positions if p not in ("first", "last")]
            if bad:
                raise ValueError(f"sort op: {name} must be 'first' or 'last', got {bad[0]!r}")
            nulls_last = [p == "last" for p in positions]
    return by, [bool(v) for v in per_column("descending", op.get("descending", False))], nulls_last


def _pl_agg(pl_module, src_col: str, out_col: str, func: str):
    col = pl_module.col(src_col)
    f = func.lower()
    if f == "sum":     expr = col.sum()
    elif f in ("mean", "avg"): expr = col.mean()
    elif f == "min":   expr = col.min()
    elif f == "max":   expr = col.max()
    elif f == "count": expr = col.count()
    elif f == "count_all": expr = pl_module.len()       # rows in the group, whatever the column holds
    elif f == "median": expr = col.median()
    elif f == "std":   expr = col.std()
    elif f == "var":   expr = col.var()
    elif f == "first": expr = col.first()
    elif f == "last":  expr = col.last()
    elif f in ("nunique", "n_unique"): expr = col.n_unique()
    else:
        raise ValueError(f"agg func {func!r} not supported. Use one of {sorted(_PL_AGG_FUNCS)}")
    return expr.alias(out_col)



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


def _sample_positions(height: int, op: dict) -> Tuple[int, Optional[List[int]]]:
    """Row count and, for a random sample, the sorted row positions to keep (None = the first `count` rows).

    Shared shape with the other pipeline engine: plain `random.Random(seed)` so the same seed picks the same rows
    in pandas_pipeline and polars_pipeline. Rows keep their original order either way."""
    import random as _random
    n, fraction = op.get("n"), op.get("fraction")
    if (n is None) == (fraction is None):
        raise ValueError("sample op: set exactly one of 'n' (a row count) or 'fraction' (0 to 1)")
    if n is not None:
        if int(n) < 0:
            raise ValueError(f"sample op: n must be 0 or more, got {n!r}")
        count = min(int(n), height)
    else:
        if not 0 <= float(fraction) <= 1:
            raise ValueError(f"sample op: fraction must be between 0 and 1, got {fraction!r}")
        count = int(height * float(fraction))
    if not op.get("random", True):
        return count, None
    return count, sorted(_random.Random(op.get("seed")).sample(range(height), count))


# ---- ADF Mapping Data Flow ops -------------------------------------------------------------------------------------
# surrogate_key, window, alter_row, assert, flatten, parse, stringify. Same op names and fields in pandas_pipeline and
# polars_pipeline, with a SQL form in warehouse_pipeline. Semantics follow the data flow reference (Microsoft's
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


def _pl_order_args(order_by: List[str], asc: List[bool], nulls_first: bool) -> Dict[str, Any]:
    return {"descending": [not a for a in asc], "nulls_last": not nulls_first, "maintain_order": True}


def _pl_surrogate_key(pl, lf, op: Dict[str, Any]):
    col, start, step = _surrogate_key_spec(op)
    order_by, asc, nulls_first = _df_order(op, "surrogate_key op")
    idx = pl.int_range(0, pl.len(), dtype=pl.Int64)
    if order_by:
        idx = idx.sort_by(order_by, **_pl_order_args(order_by, asc, nulls_first)).arg_sort().cast(pl.Int64)
    return lf.with_columns((idx * step + start).cast(pl.Int64).alias(col))


def _pl_window(pl, lf, op: Dict[str, Any]):
    group_by, order_by, asc, nulls_first, specs = _window_spec(op)
    rid = "__df_window_rid"
    lf = lf.with_row_index(rid)
    if order_by:
        lf = lf.sort(order_by, **_pl_order_args(order_by, asc, nulls_first))

    def over(e):
        return e.over(group_by) if group_by else e

    rn = pl.int_range(1, pl.len() + 1, dtype=pl.Int64)
    exprs = []
    for name, fn, col, offset, default, frame in specs:
        if fn == "row_number":
            e = rn
        elif fn in ("rank", "dense_rank"):
            change = pl.any_horizontal([pl.col(c).ne_missing(pl.col(c).shift(1)) for c in order_by]).fill_null(True)
            change = pl.when(rn == 1).then(True).otherwise(change)
            e = change.cast(pl.Int64).cum_sum() if fn == "dense_rank" else pl.when(change).then(rn).otherwise(None).forward_fill()
        elif fn in ("lag", "lead"):
            shift = offset if fn == "lag" else -offset
            e = pl.col(col).shift(shift, fill_value=default) if default is not None else pl.col(col).shift(shift)
        elif fn == "count" and not col:
            e = pl.len().cast(pl.Int64) if frame is None else (rn if frame[1] is None else pl.min_horizontal(rn, pl.lit(frame[1] + 1, dtype=pl.Int64)))
        elif frame is None:
            c = pl.col(col)
            e = {"sum": pl.when(c.count() > 0).then(c.sum()), "mean": c.mean(), "min": c.min(), "max": c.max(),
                 "count": c.count().cast(pl.Int64), "first": c.first(), "last": c.last()}[fn]
        elif frame[1] is None:
            c = pl.col(col)
            if fn == "mean":
                e = c.cum_sum().forward_fill() / c.cum_count()
            else:
                e = {"sum": c.cum_sum().forward_fill(), "min": c.cum_min().forward_fill(), "max": c.cum_max().forward_fill(),
                     "count": c.cum_count().cast(pl.Int64), "first": c.first(), "last": c}[fn]
        else:
            c, w = pl.col(col), frame[1] + 1
            e = {"sum": c.rolling_sum(w, min_samples=1), "mean": c.rolling_mean(w, min_samples=1),
                 "min": c.rolling_min(w, min_samples=1), "max": c.rolling_max(w, min_samples=1),
                 "count": c.is_not_null().cast(pl.Int64).rolling_sum(w, min_samples=1),
                 "first": pl.when(rn > frame[1]).then(c.shift(frame[1])).otherwise(c.first()), "last": c}[fn]
        exprs.append(over(e).alias(name))
    return lf.with_columns(exprs).sort(rid).drop(rid)


def _pl_alter_row(pl, lf, op: Dict[str, Any]):
    policies, col, default = _alter_row_spec(op)
    return lf.with_columns(pl.sql_expr(_alter_row_case_sql(policies, default)).alias(col))


def _pl_assert(pl, lf, op: Dict[str, Any], step_outputs: Dict[str, Any]):
    checks, on_failure, error_col, prefix = _assert_spec(op)
    work, markers, flags = lf, [], []
    for i, c in enumerate(checks):
        keep = pl.sql_expr(c["filter"]).fill_null(False) if c.get("filter") else pl.lit(True)
        if c["expect"] == "true":
            f = pl.sql_expr(_assert_true_fail_sql(c)).fill_null(False)
        elif c["expect"] == "unique":
            cols = _df_list(c["columns"])
            eligible = keep & ~pl.any_horizontal([pl.col(x).is_null() for x in cols]) if c.get("ignore_nulls") else keep
            f = eligible & ~pl.struct(cols).is_first_distinct().over(eligible)
        else:
            right_id = c["right"].get("ref")
            if right_id not in step_outputs:
                raise ValueError(f"assert op: check {c['id']!r} right.ref={right_id!r} doesn't match any earlier step id")
            lk = _df_list(c.get("on_columns") or c.get("left_on"))
            rk = _df_list(c.get("on_columns") or c.get("right_on"))
            marker = f"__assert_found_{i}"
            keys = [f"__assert_key_{i}_{j}" for j in range(len(rk))]
            right = step_outputs[right_id].select([pl.col(r).alias(k) for r, k in zip(rk, keys)]).unique()
            work = work.join(right.with_columns(pl.lit(True).alias(marker)), left_on=lk, right_on=keys, how="left",
                             maintain_order="left", coalesce=True)
            markers.append(marker)
            f = keep & pl.col(marker).is_null()
        flags.append((c, f.alias(prefix + c["id"])))
    if on_failure == "fail":
        got = work.select([f for _, f in flags]).collect()
        for c, _ in flags:
            values = got[prefix + c["id"]].to_list()
            if any(values):
                raise ValueError(_assert_message(c, sum(bool(v) for v in values), values.index(True) + 1))
        return lf
    names = [prefix + c["id"] for c, _ in flags]
    work = work.with_columns([f for _, f in flags])
    work = work.with_columns(pl.any_horizontal([pl.col(n) for n in names]).alias(error_col))
    return work.drop(markers) if markers else work


def _pl_struct_path(pl, expr, dtype, path: str, where: str):
    """Follow a dotted path through struct fields; field names match case-insensitively when there is no exact match."""
    for part in str(path).split("."):
        if not isinstance(dtype, pl.Struct):
            raise ValueError(f"{where}: {path!r} reads into a value that is not a struct ({dtype})")
        names = [f.name for f in dtype.fields]
        name = part if part in names else next((n for n in names if n.lower() == part.lower()), None)
        if name is None:
            raise ValueError(f"{where}: no field {part!r} on the path {path!r}; fields are {names}")
        dtype = next(f.dtype for f in dtype.fields if f.name == name)
        expr = expr.struct.field(name)
    return expr


def _pl_flatten(pl, lf, op: Dict[str, Any]):
    col, out_col, keep_empty, fields = _flatten_spec(op)
    dtype = lf.collect_schema()[col]
    if isinstance(dtype, pl.Array):
        lf, dtype = lf.with_columns(pl.col(col).cast(pl.List(dtype.inner))), pl.List(dtype.inner)
    if isinstance(dtype, pl.List):
        if not keep_empty:
            lf = lf.filter(pl.col(col).list.len() > 0)
        if out_col != col:
            lf = lf.with_columns(pl.col(col).alias(out_col))
        try:  # polars 2 drops an empty list unless told otherwise; a null or empty array keeps one null row
            lf = lf.explode(out_col, empty_as_null=True, keep_nulls=True)
        except TypeError:  # older polars: empty lists already explode to null
            lf = lf.explode(out_col)
        item_dtype = dtype.inner
    else:
        if not keep_empty:
            lf = lf.filter(pl.col(col).is_not_null())
        if out_col != col:
            lf = lf.with_columns(pl.col(col).alias(out_col))
        item_dtype = dtype
    if fields:
        lf = lf.with_columns([_pl_struct_path(pl, pl.col(out_col), item_dtype, p, "flatten op").alias(n) for n, p in fields.items()])
    return lf


def _pl_parse(pl, lf, op: Dict[str, Any]):
    """Parsing needs the values to know the result's type (a struct's fields), so the text column is read once here."""
    col, out_col, fields = _parse_spec(op)
    parsed = [_json_loads_or_none(v) for v in lf.select(pl.col(col)).collect().to_series().to_list()]
    new = []
    if out_col:
        new.append(pl.Series(out_col, parsed, strict=False))
    for name, path in fields.items():
        new.append(pl.Series(name, [_json_path(p, path) if p is not None else None for p in parsed], strict=False))
    return lf.with_columns([pl.lit(s).alias(s.name) for s in new])


def _pl_jsonable(v):
    if isinstance(v, dict):
        return {k: _pl_jsonable(x) for k, x in v.items()}
    if hasattr(v, "to_list"):
        v = v.to_list()
    if isinstance(v, (list, tuple)):
        return [_pl_jsonable(x) for x in v]
    if isinstance(v, float) and v != v:
        return None
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


def _pl_stringify(pl, lf, op: Dict[str, Any]):
    cols, col, out_col = _stringify_spec(op)
    if cols:
        return lf.with_columns(pl.struct(cols).struct.json_encode().alias(out_col))
    dtype = lf.collect_schema()[col]
    if isinstance(dtype, pl.Struct):
        e = pl.col(col).struct.json_encode()
    else:
        e = pl.col(col).map_elements(
            lambda v: _json.dumps(_pl_jsonable(v), separators=(",", ":"), ensure_ascii=False, default=str),
            return_dtype=pl.String, skip_nulls=True)
    return lf.with_columns(pl.when(pl.col(col).is_null()).then(None).otherwise(e).alias(out_col))


@contextmanager
def _sa_transaction(conn):
    """One transaction on a SQLAlchemy engine or connection."""
    if hasattr(conn, "connect") and not hasattr(conn, "in_transaction"):          # an Engine
        with conn.begin() as c:
            yield c
    elif conn.in_transaction():
        yield conn
        conn.commit()
    else:
        with conn.begin():
            yield conn


def _to_pandas_exact(df):
    """to_pandas() for writing to a table: an integer column with nulls would become float64, which keeps about 15 digits,
    so a column with bigger values than that is handed over as Python integers."""
    import pandas as pd
    pdf = df.to_pandas()
    for col, dtype in df.schema.items():
        if dtype.is_integer() and df[col].null_count() and max(abs(df[col].min() or 0), abs(df[col].max() or 0)) > 2 ** 53:
            pdf[col] = pd.Series(df[col].to_list(), index=pdf.index, dtype=object)
    return pdf


def _sqlite_numbers(pdf, conn):
    """SQLite takes no DECIMAL, nor an integer over 64 bits: those values go in as float, as pandas writes them. Any other
    database gets the exact values."""
    from decimal import Decimal
    if getattr(getattr(conn, "dialect", None), "name", None) != "sqlite" and not type(conn).__module__.startswith("sqlite3"):
        return pdf

    def fit(v):
        return float(v) if isinstance(v, Decimal) or (isinstance(v, int) and abs(v) >= 2 ** 63) else v
    objects = [i for i, t in enumerate(pdf.dtypes) if t == object]
    pdf = pdf.copy(deep=False) if objects else pdf
    for i in objects:
        pdf.isetitem(i, type(pdf.iloc[:, i])([fit(v) for v in pdf.iloc[:, i]], index=pdf.index, dtype=object))
    return pdf


def _key_filters(keys, columns: List[str]):
    """(WHERE text, params) in batches that select the rows with these keys. Several key columns are spelled with AND and
    OR, as SQL Server has no (a, b) IN (...); a batch stays under its limit of 2,100 parameters."""
    rows = list(keys[columns].itertuples(index=False, name=None))
    size = min(400, 1800 // len(columns))
    for start in range(0, len(rows), size):
        params, parts = {}, []
        for i, row in enumerate(rows[start:start + size]):
            for j, v in enumerate(row):
                params[f"k{i}_{j}"] = None if v is None or v != v else v.item() if hasattr(v, "item") else v      # NaN is a null
            parts.append(f":k{i}_0" if len(columns) == 1 else "(" + " AND ".join(f"{c} = :k{i}_{j}" for j, c in enumerate(columns)) + ")")
        yield (f"{columns[0]} IN ({', '.join(parts)})" if len(columns) == 1 else " OR ".join(parts)), params


def _write_row_actions(conn, qualified: str, table: str, schema, sdf, action_col: str, match_cols: List[str],
                       batch_name: str) -> Dict[str, int]:
    """Write a frame tagged by an `alter_row` op to a keyed table: delete rows act on an existing key, update rows
    replace an existing row, upsert rows replace or add, insert rows add a key the table lacks. A row whose action
    cannot apply (update or delete of a missing key, insert of a key already there) is skipped, as a MERGE with
    those WHEN clauses would. Works on a DuckDB-style connection (.register) or a SQLAlchemy connection/engine.
    Returns the row counts per action written."""
    import pandas as _pd
    if action_col not in sdf.columns:
        raise ValueError(f"row_action_column {action_col!r} is not a column of the frame; add an alter_row op first")
    if not match_cols:
        raise ValueError("a sink with row_action_column needs 'match: [key column, ...]'")
    acts = sdf[action_col].astype("string").str.lower().fillna("insert")
    bad = sorted(set(acts) - {"insert", "update", "delete", "upsert"})
    if bad:
        raise ValueError(f"row_action_column {action_col!r} has values {bad}; expected insert, update, delete or upsert")
    data = sdf.drop(columns=[action_col]).reset_index(drop=True)
    acts = acts.reset_index(drop=True)
    data = _sqlite_numbers(data, conn)
    keys = data[match_cols].drop_duplicates()
    key_list = ", ".join(match_cols)
    duck = hasattr(conn, "register") and hasattr(conn, "execute") and hasattr(conn, "unregister")

    def _split(existing_keys: set):
        exists = _pd.Series([tuple(k) in existing_keys for k in data[match_cols].itertuples(index=False, name=None)], dtype=bool)
        delete_mask = acts.isin(["delete", "update", "upsert"]) & exists
        insert_mask = acts.eq("upsert") | (acts.eq("update") & exists) | (acts.eq("insert") & ~exists)
        counts = {a: int(((acts == a) & (insert_mask if a != "delete" else delete_mask)).sum()) for a in ("insert", "update", "upsert", "delete")}
        return data.loc[delete_mask, match_cols].drop_duplicates(), data.loc[insert_mask], counts

    if duck:
        conn.register(batch_name, data)
        conn.register(batch_name + "_keys", keys)
        try:
            conn.execute(f"CREATE TABLE IF NOT EXISTS {qualified} AS SELECT * FROM {batch_name} WHERE 1=0")
            found = conn.execute(f"SELECT DISTINCT {key_list} FROM {qualified} WHERE ({key_list}) IN "
                                 f"(SELECT {key_list} FROM {batch_name}_keys)").fetchall()
            to_delete, to_insert, counts = _split({tuple(r) for r in found})
            conn.register(batch_name + "_del", to_delete)
            conn.register(batch_name + "_ins", to_insert)
            conn.execute("BEGIN TRANSACTION")
            try:
                conn.execute(f"DELETE FROM {qualified} WHERE ({key_list}) IN (SELECT {key_list} FROM {batch_name}_del)")
                conn.execute(f"INSERT INTO {qualified} SELECT * FROM {batch_name}_ins")
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        finally:
            for suffix in ("", "_keys", "_del", "_ins"):
                try:
                    conn.unregister(batch_name + suffix)
                except Exception:  # noqa: BLE001
                    pass
        return counts

    from sqlalchemy import text as _sa_text

    with _sa_transaction(conn) as c:
        data.head(0).to_sql(table, c, schema=schema, if_exists="append", index=False)
        found: set = set()
        for where, params in _key_filters(keys, match_cols):
            found |= {tuple(r) for r in c.execute(_sa_text(f"SELECT {key_list} FROM {qualified} WHERE {where}"), params)}
        to_delete, to_insert, counts = _split(found)
        for where, params in _key_filters(to_delete, match_cols):
            c.execute(_sa_text(f"DELETE FROM {qualified} WHERE {where}"), params)
        if len(to_insert):
            to_insert.to_sql(table, c, schema=schema, if_exists="append", index=False)
    return counts


def _apply_op(pl, lf, op: Dict[str, Any], step_outputs: Dict[str, Any]):
    """Apply one op to a polars LazyFrame; returns the updated LazyFrame.

    step_outputs is the map of prior-step ids → their final LazyFrame, used
    by ops that reference other steps (join, union, sql).
    """
    kind = op["op"].lower()
    if kind == "filter":
        ctx = pl.SQLContext({"self": lf, **step_outputs})
        return ctx.execute(f"SELECT * FROM self WHERE {op['predicate']}", eager=False)
    if kind == "with_columns":
        # Two escape hatches:
        #   expressions: {col: "SQL EXPR"}      # via pl.sql_expr — SQL subset
        #   python_expressions: {col: "PY EXPR"} # via eval — full pl.* API
        # Both may appear in the same op; SQL first, then Python (Python can
        # reference columns that SQL just created).
        exprs = op.get("expressions") or {}
        py_exprs = op.get("python_expressions") or {}
        bulk_exprs = op.get("bulk_python_expressions") or []
        if not exprs and not py_exprs and not bulk_exprs:
            raise ValueError(
                "with_columns needs `expressions:` (SQL — parsed by polars.sql_expr), "
                "`python_expressions:` (Python — eval'd with pl bound), or "
                "`bulk_python_expressions:` (a dtype/regex-selected transform applied "
                "across several columns at once). See the polars SQL reference at "
                "https://docs.pola.rs/api/python/stable/reference/sql.html"
            )
        try:
            if exprs:
                lf = lf.with_columns([pl.sql_expr(e).alias(name) for name, e in exprs.items()])
        except Exception as e:  # noqa: BLE001
            raise ValueError(
                f"with_columns.expressions failed at SQL parse. Expressions "
                f"are polars-SQL (NOT the Python pl.* API). Common gotchas: "
                f"NOW() isn't in polars-SQL — use `python_expressions:` with "
                f"pl.lit(datetime.utcnow()) instead. A constant on its own must be written 'text'::VARCHAR: YAML loading strips the quotes from a value that is only 'text'. "
                f"Original error: {e}"
            )
        if py_exprs:
            # Restricted eval — namespace exposes polars + safe stdlib bits.
            # Users write pl.lit(datetime.utcnow()) style; no builtins.
            from datetime import datetime as _dt, timezone as _tz, date as _date, timedelta as _td
            _ns = {"pl": pl, "datetime": _dt, "timezone": _tz, "date": _date, "timedelta": _td}
            built_exprs = []
            for name, code in py_exprs.items():
                try:
                    e_obj = eval(code, {"__builtins__": {}}, _ns)  # noqa: S307
                except Exception as e:  # noqa: BLE001
                    raise ValueError(
                        f"python_expressions[{name!r}] eval failed: {e}. "
                        f"Namespace has: pl, datetime, timezone, date, timedelta. "
                        f"Example: 'pl.lit(datetime.utcnow())'"
                    )
                built_exprs.append(e_obj.alias(name))
            lf = lf.with_columns(built_exprs)
        if bulk_exprs:
            # StreamSets' Field Mapper applies ONE expression to every field matching a
            # selector (e.g. every string column, uppercased) -- `python_expressions`
            # can't express this: it requires a {name: expr} dict, and aliasing a
            # selector-expanded expression to one fixed name collides (confirmed live:
            # polars raises "the name '<name>' passed to with_columns is duplicate" the
            # moment a selector like pl.all()/pl.col(pl.String)/cs.matches(...) expands to
            # more than one column under a single .alias()). The fix: apply the
            # expression WITHOUT any alias at all -- confirmed live, a selector-based
            # transform with no .alias() keeps each column's own original name, so there's
            # nothing to collide. `pl.selectors` is available in the same `_ns` as `pl`
            # itself under the name `cs` (its own standard alias in polars' own docs).
            from datetime import datetime as _dt, timezone as _tz, date as _date, timedelta as _td
            import polars.selectors as _cs
            _ns = {"pl": pl, "cs": _cs, "datetime": _dt, "timezone": _tz, "date": _date, "timedelta": _td}
            built_bulk = []
            for code in bulk_exprs:
                try:
                    e_obj = eval(code, {"__builtins__": {}}, _ns)  # noqa: S307
                except Exception as e:  # noqa: BLE001
                    raise ValueError(
                        f"bulk_python_expressions entry {code!r} eval failed: {e}. "
                        f"Namespace has: pl, cs (polars.selectors), datetime, timezone, "
                        f"date, timedelta. Example: 'pl.col(pl.String).str.to_uppercase()' "
                        f"or 'cs.matches(\"^raw_\").cast(pl.Float64)'. Do NOT call "
                        f".alias(...) -- that's exactly what breaks a multi-column selector."
                    )
                built_bulk.append(e_obj)
            lf = lf.with_columns(built_bulk)
        return lf
    if kind == "select":
        # Plain names pass straight to lf.select(). A name containing '/' or '.'
        # is a StreamSets-style nested struct path (e.g. '/a/b' or 'a.b') --
        # resolved via struct.field() and aliased to the path with separators
        # replaced by '__' so it lands as a flat top-level column (no collision
        # with a same-named leaf under a different parent).
        cols = op["columns"]
        if any(("/" in c or "." in c) for c in cols if isinstance(c, str)):
            exprs = []
            for c in cols:
                if isinstance(c, str) and ("/" in c or "." in c):
                    exprs.append(_resolve_struct_path(pl, c).alias(c.replace("/", "__").replace(".", "__").strip("_")))
                else:
                    exprs.append(pl.col(c))
            return lf.select(exprs)
        return lf.select(cols)
    if kind == "drop":
        # Nested-struct-path drop isn't supported (would require rebuilding the
        # parent struct) -- top-level column names only. Use `select` to pick
        # the nested fields you want instead.
        return lf.drop(op["columns"])
    if kind == "rename":
        # Nested-struct-path rename isn't supported for the same reason as
        # drop -- top-level column names only. Use `select` (which can extract
        # + alias a nested path to a new top-level name) instead.
        name_expression = op.get("name_expression")
        if name_expression:
            # StreamSets' Field Mapper can rename EVERY field by an expression of its
            # OWN name (e.g. lowercase every column name) -- an explicit {old: new}
            # `mapping` can't express "apply this rule to every column" without naming
            # each one. `name` is bound to each existing column name (a plain Python str,
            # evaluated once per column via collect_schema().names() -- the non-
            # deprecated way to read a LazyFrame's column names without resolving data,
            # confirmed live) -- e.g. 'name.lower()' or 're.sub("^raw_", "", name)'.
            import re as _re
            _ns = {"name": None, "re": _re}
            mapping = {}
            for col in lf.collect_schema().names():
                _ns["name"] = col
                try:
                    new_name = eval(name_expression, {"__builtins__": {}}, _ns)  # noqa: S307
                except Exception as e:  # noqa: BLE001
                    raise ValueError(
                        f"rename.name_expression {name_expression!r} eval failed on "
                        f"column {col!r}: {e}. Namespace has: name (the current column "
                        f"name, a str), re. Example: 'name.lower()'."
                    )
                if not isinstance(new_name, str):
                    raise ValueError(
                        f"rename.name_expression {name_expression!r} must return a str, "
                        f"got {type(new_name).__name__} for column {col!r}."
                    )
                if new_name != col:
                    mapping[col] = new_name
            return lf.rename(mapping)
        return lf.rename(op["mapping"])
    if kind == "explode":
        return lf.explode(op["columns"] if isinstance(op.get("columns"), list) else op["column"])
    if kind == "to_datetime":
        # `pattern` is a JAVA SimpleDateFormat/DateTimeFormatter string (StreamSets'
        # convention, e.g. yyyy-MM-dd'T'HH:mm:ss.SSSXXX) -- translated to polars'
        # chrono-strftime format. Pass `pattern_style: polars` to use a native
        # polars/chrono format string as-is instead.
        column = op["column"]
        out_col = op.get("output_column", column)
        pattern = op["pattern"]
        if (op.get("pattern_style") or "java").lower() != "polars":
            pattern = _translate_java_date_pattern(pattern)
        dtype = pl.Datetime if (op.get("type") or "datetime").lower() == "datetime" else pl.Date
        return lf.with_columns(
            pl.col(column).str.strptime(dtype, format=pattern, strict=op.get("strict", False)).alias(out_col)
        )
    if kind == "coalesce":
        return lf.with_columns(
            pl.coalesce([pl.col(c) for c in op["columns"]]).alias(op["output_column"])
        )
    if kind == "route":
        # Multi-output routing: one input frame -> several named lanes by
        # predicate (polars-SQL, same dialect `filter` uses), with an optional
        # default/catch-all lane for rows matching none. Each lane becomes a
        # referenceable step output under step_outputs[f"{this_step_id}.{lane}"]
        # -- wired up by the caller (build_defs), not here, since this function
        # only has access to one LazyFrame's worth of context. Returning a dict
        # of lane -> LazyFrame signals the caller to fan it out instead of
        # treating the return value as a single next-lf.
        routes = op["routes"]  # [{name, predicate}, ...]
        default_name = op.get("default")
        ctx = pl.SQLContext({"self": lf, **step_outputs})
        lanes: Dict[str, Any] = {}
        matched_any = None
        for r in routes:
            name, predicate = r["name"], r["predicate"]
            lane_lf = ctx.execute(f"SELECT * FROM self WHERE {predicate}", eager=False)
            lanes[name] = lane_lf
        if default_name:
            # Catch-all: rows matching none of the predicates. A row whose predicate is
            # NULL (not true, not false -- a comparison against a null field, say) is
            # neither "matched" nor excluded by a plain `NOT (p)`, because NOT NULL is
            # itself NULL in three-valued SQL logic -- confirmed live: such a row then
            # vanishes from every lane, including this default one. COALESCE(..., FALSE)
            # treats "unknown" the same as "didn't match", landing the row here instead --
            # confirmed live against a real null-predicate row that this fix now routes to
            # the default lane (StreamSets' own Stream Selector sends an unknown-predicate
            # row to the default lane too, which this matches).
            negated = " AND ".join(f"NOT COALESCE(({r['predicate']}), FALSE)" for r in routes)
            lanes[default_name] = ctx.execute(f"SELECT * FROM self WHERE {negated}", eager=False) if negated else lf
        return {"__route__": lanes}
    if kind == "group_by":
        group_by = op["group_by"]
        aggregations = op["aggregations"]
        aggs = []
        for out_col, spec in aggregations.items():
            if isinstance(spec, dict) and "col" in spec and "agg" in spec:
                aggs.append(_pl_agg(pl, spec["col"], out_col, spec["agg"]))
            elif isinstance(spec, dict) and str(spec.get("agg", "")).lower() == "count_all":
                aggs.append(_pl_agg(pl, out_col, out_col, "count_all"))
            else:
                aggs.append(_pl_agg(pl, out_col, out_col, spec))
        # maintain_order=True: polars' streaming engine (default since 2.0) doesn't
        # guarantee group_by output order otherwise -- a silent reordering, not an
        # error, and this pipeline's own `head`/`limit`/`sort` steps can run right
        # after a group_by in the same config-driven chain (sort doesn't need the
        # order kept, but an unsorted head/limit right after group_by absolutely does).
        return lf.group_by(group_by, maintain_order=True).agg(aggs)
    if kind == "sort":
        by, descending, nulls_last = _sort_settings(op, default_nulls_last=False)     # ADF's Sort puts nulls first too
        return lf.sort(by=by, descending=descending, nulls_last=nulls_last, maintain_order=True)
    if kind == "head" or kind == "limit":
        return lf.head(op["n"])
    if kind == "tail":
        return lf.tail(op["n"])
    if kind == "text_case":
        cols, case, suffix = _text_case_settings(op)
        exprs = []
        for c in cols:
            s = pl.col(c).cast(pl.String)
            if case == "upper":
                e = s.str.to_uppercase()
            elif case == "lower":
                e = s.str.to_lowercase()
            elif case == "title":
                e = s.str.to_titlecase()
            else:
                e = pl.concat_str([s.str.slice(0, 1).str.to_uppercase(), s.str.slice(1).str.to_lowercase()])
            exprs.append(e.alias(c + suffix))
        return lf.with_columns(exprs)
    if kind == "sample":
        if not op.get("random", True) and op.get("n") is not None:
            return lf.head(max(int(op["n"]), 0))
        df = lf.collect()
        count, positions = _sample_positions(df.height, op)
        return (df.head(count) if positions is None else df[positions, :]).lazy()
    if kind == "head_per_group":
        return lf.group_by(op["group_by"], maintain_order=True).head(op["n"])
    if kind == "unique":
        return lf.unique(
            subset=op.get("subset"),
            keep=op.get("keep", "first"),
            maintain_order=op.get("maintain_order", True),
        )
    if kind == "drop_nulls":
        return lf.drop_nulls(subset=op.get("subset"))
    if kind == "fill_null":
        return lf.fill_null(op.get("value", 0))
    if kind == "cast":
        mapping = op["mapping"]
        type_map = {name: getattr(pl, t) for name, t in mapping.items()}
        return lf.cast(type_map)
    if kind == "join":
        # Right side can be: {ref: <step_id>} (preferred) or a column name string isn't meaningful here.
        right_spec = op["right"]
        if not isinstance(right_spec, dict) or "ref" not in right_spec:
            raise ValueError("polars_pipeline join.right must be {ref: <step_id>}")
        right_id = right_spec["ref"]
        if right_id not in step_outputs:
            raise ValueError(f"join.right.ref={right_id!r} doesn't match any earlier step id")
        right_lf = step_outputs[right_id]
        how = op.get("how", "inner").lower()
        # maintain_order: polars' streaming engine (default since 2.0) doesn't
        # guarantee join output row order otherwise -- a silent reordering, not
        # an error. Preserve whichever side a pandas-trained user would still
        # expect stable (left's order for inner/left/semi/anti, right's for a
        # right join, both concatenated for a full join); not applicable to cross.
        _maintain_order_by_how = {
            "inner": "left", "left": "left", "semi": "left", "anti": "left",
            "right": "right", "full": "left_right", "outer": "left_right",
        }
        _mo = {"maintain_order": _maintain_order_by_how[how]} if how in _maintain_order_by_how else {}
        # suffix: polars' own default is '_right' on any overlapping non-join
        # column name; expose it so a converted Spark/StreamSets join that
        # expects a different disambiguation suffix doesn't have to rename
        # columns afterward.
        suffix = op.get("suffix", "_right")
        on_cols = op.get("on_columns") or op.get("on")
        if on_cols:
            return lf.join(right_lf, on=on_cols, how=how, suffix=suffix, **_mo)
        left_on, right_on = op.get("left_on"), op.get("right_on")
        if left_on and right_on:
            return lf.join(right_lf, left_on=left_on, right_on=right_on, how=how, suffix=suffix, **_mo)
        if how == "cross":
            return lf.join(right_lf, how="cross", suffix=suffix)
        raise ValueError("join op: provide 'on_columns' OR 'left_on' + 'right_on'")
    if kind == "union":
        other = op.get("other")
        if not isinstance(other, dict) or "ref" not in other:
            raise ValueError("polars_pipeline union.other must be {ref: <step_id>}")
        other_id = other["ref"]
        if other_id not in step_outputs:
            raise ValueError(f"union.other.ref={other_id!r} doesn't match any earlier step id")
        other_lf = step_outputs[other_id]
        mode = (op.get("mode") or "by_name").lower()
        if mode not in ("by_name", "by_position"):
            raise ValueError(f"union op: mode must be 'by_name' or 'by_position', got {mode!r}")
        # by_name: match columns by name across inputs, filling any missing ones with
        # null (dataframe_union's own default). by_position: take column order from the
        # left side and stack the right side positionally, tolerating mismatched dtypes.
        how = "diagonal_relaxed" if mode == "by_name" else "vertical_relaxed"
        out = pl.concat([lf, other_lf], how=how)
        if op.get("distinct", False):
            out = out.unique(maintain_order=True)
        return out
    if kind == "sql":
        sql = op.get("sql")
        if not sql or not isinstance(sql, str):
            raise ValueError("op='sql' requires a non-empty 'sql' string")
        # `self` is the current chain; prior step ids are usable by name.
        ctx = pl.SQLContext({"self": lf, **step_outputs})
        return ctx.execute(sql, eager=False)
    if kind == "pivot":
        # ADF's Pivot transform. Polars' pivot is eager-only in the sense
        # that matters here (a restricted/declared `pivot_values` output
        # schema can't be known from a lazy plan alone) -- collect first,
        # same pattern this file's sink handling already uses for an
        # eager-only step (see `df = step_outputs[from_id].collect()` in
        # build_defs). Note: polars' own pivot kwargs are `on`/`index`/
        # `values`/`aggregate_function` -- NOT pandas pivot_table's
        # `columns`/`index`/`values` names, verified against the installed
        # polars 2.0 DataFrame.pivot signature directly.
        index_cols = op["index"] if isinstance(op["index"], list) else [op["index"]]
        pivot_col = op["pivot_column"]
        value_cols = op["value_columns"] if isinstance(op["value_columns"], list) else [op["value_columns"]]
        agg_func = str(op.get("agg_func", "sum")).lower()
        _PIVOT_AGG_ALIASES = {"avg": "mean", "count": "len", "countdistinct": "len", "n_unique": "len"}
        agg_func = _PIVOT_AGG_ALIASES.get(agg_func, agg_func)
        fill_value = op.get("fill_value", 0)
        pivot_values = op.get("pivot_values")

        df = lf.collect()
        # Passing `values` as a list (even a 1-element list) is what makes
        # polars itself pick the right naming convention: bare pivot-value
        # column names when there's exactly one value column, "<value_col>_
        # <pivot_value>" when there are several -- confirmed directly
        # against the installed polars version, not assumed.
        pivoted = df.pivot(
            on=pivot_col, index=index_cols, values=value_cols,
            aggregate_function=agg_func, maintain_order=True,
        )
        single_value_col = len(value_cols) == 1
        if pivot_values:
            # ADF's declared-schema Pivot: a pivot_values entry absent from
            # the data still produces a column (filled/null), and the output
            # is restricted to EXACTLY these pivot values, nothing else.
            expected_cols = [
                (str(pv) if single_value_col else f"{vc}_{pv}", vc)
                for vc in value_cols for pv in pivot_values
            ]
            existing = set(pivoted.columns)
            missing = [(name, vc) for name, vc in expected_cols if name not in existing]
            if missing:
                fill_exprs = []
                for name, vc in missing:
                    # Match the dtype of an actual pivoted sibling column for
                    # this value_col (e.g. Float64 for a mean aggregate)
                    # rather than the raw un-aggregated column's dtype, which
                    # agg_func may not preserve (sum of ints stays int, mean
                    # of ints becomes float).
                    siblings = [
                        c for c in pivoted.columns
                        if c not in index_cols and (single_value_col or c.startswith(f"{vc}_"))
                    ]
                    dtype = pivoted.schema[siblings[0]] if siblings else df.schema.get(vc)
                    lit = pl.lit(fill_value, dtype=dtype) if fill_value is not None else pl.lit(None, dtype=dtype)
                    fill_exprs.append(lit.alias(name))
                pivoted = pivoted.with_columns(fill_exprs)
            pivoted = pivoted.select(index_cols + [name for name, _ in expected_cols])
        if fill_value is not None:
            value_pivot_cols = [c for c in pivoted.columns if c not in index_cols]
            pivoted = pivoted.with_columns([pl.col(c).fill_null(fill_value) for c in value_pivot_cols])
        return pivoted.lazy()
    if kind == "lookup":
        # ADF's Lookup transform -- field shape matches the canonical standalone
        # `assets/transforms/lookup` LookupComponent (and pandas_pipeline's/
        # pyspark_pipeline's own lookup ops) exactly, so YAML vocabulary
        # transfers across all four.
        right_spec = op["right"]
        if not isinstance(right_spec, dict) or "ref" not in right_spec:
            raise ValueError("polars_pipeline lookup.right must be {ref: <step_id>}")
        right_id = right_spec["ref"]
        if right_id not in step_outputs:
            raise ValueError(f"lookup.right.ref={right_id!r} doesn't match any earlier step id")
        right_lf = step_outputs[right_id]

        on_cols = op.get("on_columns") or op.get("on")
        if on_cols:
            on_cols = on_cols if isinstance(on_cols, list) else [on_cols]
            left_on, right_on = on_cols, on_cols
        else:
            left_on, right_on = op.get("left_on"), op.get("right_on")
            if not (left_on and right_on):
                raise ValueError("lookup op: provide 'on_columns' OR 'left_on' + 'right_on'")
            left_on = left_on if isinstance(left_on, list) else [left_on]
            right_on = right_on if isinstance(right_on, list) else [right_on]

        multiple_match = (op.get("multiple_match") or "first").lower()
        if multiple_match not in ("first", "last", "all", "all_as_list"):
            raise ValueError(
                f"lookup op: multiple_match must be 'first', 'last', 'all', or 'all_as_list', "
                f"got {op.get('multiple_match')!r}"
            )
        on_no_match = (op.get("on_no_match") or "pass").lower()
        if on_no_match not in ("pass", "error"):
            raise ValueError(f"lookup op: on_no_match must be 'pass' or 'error', got {op.get('on_no_match')!r}")
        match_sort_by = op.get("match_sort_by")
        if match_sort_by:
            match_sort_by = match_sort_by if isinstance(match_sort_by, list) else [match_sort_by]
        match_sort_ascending = op.get("match_sort_ascending", True)
        output_mode = (op.get("output_mode") or "columns").lower()
        if output_mode not in ("columns", "is_match"):
            raise ValueError(f"lookup op: output_mode must be 'columns' or 'is_match', got {output_mode!r}")
        output_column = op.get("output_column") or "is_match"
        columns_to_add = op.get("columns_to_add")
        rename = op.get("rename")
        match_flag_column = op.get("match_flag_column")
        if output_mode == "is_match" and (columns_to_add or rename or match_flag_column):
            raise ValueError(
                "lookup op: columns_to_add/rename/match_flag_column have no effect in "
                "output_mode='is_match' (no lookup columns are attached) -- unset them."
            )
        if rename:
            _overlap = set(rename) & set(right_on)
            if _overlap:
                raise ValueError(f"lookup op: `rename` must not rename join key column(s) {sorted(_overlap)}.")

        # Deduped-to-one-row-per-key keys-only frame -- reused for the
        # on_no_match='error' probe, output_mode='is_match', and
        # match_flag_column, all of which only care whether >=1 match exists.
        right_keys_only = right_lf.select(right_on).unique(subset=right_on, keep="first", maintain_order=True)

        if on_no_match == "error":
            _probe_col = "__lookup_error_probe__"
            _probe = right_keys_only.with_columns(pl.lit(True).alias(_probe_col))
            _joined_probe = lf.join(_probe, left_on=left_on, right_on=right_on, how="left", maintain_order="left")
            _unmatched = _joined_probe.filter(pl.col(_probe_col).is_null()).select(pl.len()).collect().item()
            if _unmatched:
                raise ValueError(
                    f"lookup op: {_unmatched} row(s) had no match in the lookup stream on "
                    f"join key(s) {left_on} (on_no_match='error')."
                )

        if output_mode == "is_match":
            # Existence-only check -- the join can neither fan out nor pull in
            # any other right-side column; a semi-join-shaped result.
            probe_col = f"__lookup_probe_{output_column}__"
            right_probe = right_keys_only.with_columns(pl.lit(True).alias(probe_col))
            joined = lf.join(right_probe, left_on=left_on, right_on=right_on, how="left", maintain_order="left")
            return joined.with_columns(
                pl.col(probe_col).fill_null(False).alias(output_column)
            ).drop(probe_col)

        # output_mode == 'columns'
        added_cols_all = [c for c in right_lf.collect_schema().names() if c not in right_on]
        added_cols = columns_to_add if columns_to_add else added_cols_all
        # match_sort_by columns must survive into `right_subset` even when they aren't in
        # columns_to_add (the sort below needs to read them) -- dropped again right after
        # resolving, unless the caller also explicitly asked to keep them via columns_to_add.
        sort_only_cols = (
            [c for c in match_sort_by if c not in right_on and c not in added_cols]
            if (match_sort_by and multiple_match in ("first", "last")) else []
        )
        subset_cols = list(dict.fromkeys(right_on + [c for c in added_cols if c not in right_on] + sort_only_cols))
        right_subset = right_lf.select(subset_cols)

        if multiple_match in ("first", "last"):
            # 'first'/'last': sort candidates by match_sort_by (if set) then keep exactly
            # one row per key -- guarantees a true 1:1 lookup even when multiple right-side
            # rows share the same join key. Unset match_sort_by: first-occurrence/arbitrary
            # pick (polars' own row order) -- NOT deterministic across runs with reordered
            # upstream data; set match_sort_by for a reproducible result.
            keep = "first" if multiple_match == "first" else "last"
            if match_sort_by:
                descending = (
                    [not a for a in match_sort_ascending] if isinstance(match_sort_ascending, list)
                    else [not match_sort_ascending] * len(match_sort_by)
                )
                right_resolved = right_subset.sort(by=match_sort_by, descending=descending).unique(
                    subset=right_on, keep=keep, maintain_order=True
                )
            else:
                right_resolved = right_subset.unique(subset=right_on, keep=keep, maintain_order=True)
            _drop_sort_only = [c for c in sort_only_cols if c in right_resolved.collect_schema().names()]
            if _drop_sort_only:
                right_resolved = right_resolved.drop(_drop_sort_only)
        elif multiple_match == "all":
            right_resolved = right_subset
        else:  # all_as_list
            agg_cols = [c for c in added_cols if c not in right_on]
            if agg_cols:
                right_resolved = right_subset.group_by(right_on, maintain_order=True).agg(
                    [pl.col(c) for c in agg_cols]
                )
            else:
                right_resolved = right_subset.unique(subset=right_on, keep="first", maintain_order=True)

        if rename:
            _resolved_cols = set(right_resolved.collect_schema().names())
            _rename = {k: v for k, v in rename.items() if k in _resolved_cols}
            if _rename:
                right_resolved = right_resolved.rename(_rename)

        suffix = op.get("suffix", "_right")
        merged = lf.join(right_resolved, left_on=left_on, right_on=right_on, how="left", suffix=suffix, maintain_order="left")

        if match_flag_column:
            probe2 = right_keys_only.with_columns(pl.lit(True).alias(match_flag_column))
            merged = merged.join(probe2, left_on=left_on, right_on=right_on, how="left", maintain_order="left")
            merged = merged.with_columns(pl.col(match_flag_column).fill_null(False))
        return merged
    if kind == "window_calculation":
        # ADF's Window transform, scoped to JUST the two statistical
        # functions not already covered by this file's own `sort`/`group_by`
        # or the standalone `rank` component: ntile and cume_dist. Polars has
        # no built-in ntile/cume_dist expression (verified against the
        # installed polars 2.0's `pl`/`Expr` namespace) -- both are built
        # from `rank`/`cum_count` + arithmetic, each formula hand-verified
        # against the standard SQL NTILE/CUME_DIST definitions before use.
        function = str(op["function"]).lower()
        if function not in ("ntile", "cume_dist"):
            raise ValueError(
                f"window_calculation.function must be 'ntile' or 'cume_dist', got {op['function']!r}"
            )
        order_by = op["order_by"] if isinstance(op["order_by"], list) else [op["order_by"]]
        group_by = op.get("group_by")
        if group_by and not isinstance(group_by, list):
            group_by = [group_by]
        output_column = op["output_column"]

        if function == "ntile":
            n = op.get("n")
            if not n or int(n) < 1:
                raise ValueError("window_calculation.function='ntile' requires a positive integer 'n'")
            n = int(n)
            # Sort the whole frame by (group_by + order_by) so that a
            # per-group cumulative row count below becomes a true 1..N rank
            # -- polars' own cum_count()/len() over a partition key follow
            # the frame's CURRENT physical row order, they don't re-sort, so
            # the sort has to happen first.
            lf = lf.sort(by=(group_by or []) + order_by, maintain_order=True)
            order_expr = pl.col(order_by[0])
            if group_by:
                r = order_expr.cum_count().over(group_by)
                count_n = pl.len().over(group_by)
            else:
                r = order_expr.cum_count()
                count_n = pl.len()
            # Standard SQL NTILE bucket assignment: base = N // n rows per
            # bucket, the first (N % n) buckets get one extra row each. Hand-
            # verified: N=10, n=4 -> bucket sizes [3, 3, 2, 2] (ranks 1-3,
            # 4-6, 7-8, 9-10), matching Postgres' own NTILE(4) over 10 rows.
            base = count_n // n
            rem = count_n % n
            threshold = rem * (base + 1)
            bucket_low = ((r - 1) // (base + 1)) + 1
            bucket_high = rem + ((r - threshold - 1) // base) + 1
            bucket = pl.when(r <= threshold).then(bucket_low).otherwise(bucket_high)
            return lf.with_columns(bucket.cast(pl.Int64).alias(output_column))

        # cume_dist: standard SQL CUME_DIST() = (count of rows with value <=
        # this row's value) / (total rows in partition). rank(method='max')
        # over an ascending order gives exactly that numerator for every row
        # in a tie group -- hand-verified: values [10, 20, 20, 30] ->
        # cume_dist [0.25, 0.75, 0.75, 1.0].
        order_expr = pl.struct(order_by) if len(order_by) > 1 else pl.col(order_by[0])
        if group_by:
            r = order_expr.rank(method="max").over(group_by)
            count_n = pl.len().over(group_by)
        else:
            r = order_expr.rank(method="max")
            count_n = pl.len()
        return lf.with_columns((r.cast(pl.Float64) / count_n.cast(pl.Float64)).alias(output_column))
    if kind == "unpivot":
        # ADF's Unpivot transform. `.unpivot()` is the current polars 2.0 method name
        # (verified against the installed version directly -- `.melt()` no longer exists);
        # kwargs are `on` (value columns) / `index` (id columns) / `variable_name` /
        # `value_name`, NOT pandas.melt's `id_vars`/`value_vars`/`var_name`.
        id_columns = op.get("id_columns")
        if not id_columns:
            raise ValueError("unpivot op requires 'id_columns'")
        id_columns = id_columns if isinstance(id_columns, list) else [id_columns]
        value_columns = op.get("value_columns")
        if value_columns is not None and not isinstance(value_columns, list):
            value_columns = [value_columns]
        var_name = op.get("var_name", "variable")
        value_name = op.get("value_name", "value")
        df = lf.collect()
        out = df.unpivot(on=value_columns, index=id_columns, variable_name=var_name, value_name=value_name)
        if op.get("drop_null_values", False):
            out = out.filter(pl.col(value_name).is_not_null())
        return out.lazy()
    if kind == "rank":
        # ADF's Rank transform, full tie-breaking method set (unlike window_calculation,
        # scoped to just ntile/cume_dist). polars' native Expr.rank() only supports a single
        # sort key (method: average/min/max/dense/ordinal/random -- verified against the
        # installed polars 2.0's RankMethod) -- multi-column order_by needs the same
        # sorted-partition + value-change-detection technique pandas_pipeline's own `rank`
        # op uses, built from polars primitives instead.
        order_by = op["order_by"] if isinstance(op["order_by"], list) else [op["order_by"]]
        method = str(op.get("method") or "average").lower()
        _method_alias = {"first": "ordinal"}
        method = _method_alias.get(method, method)
        _valid_rank_methods = {"average", "min", "max", "ordinal", "dense", "ntile", "cume_dist"}
        if method not in _valid_rank_methods:
            raise ValueError(
                f"rank op: method must be one of {sorted(_valid_rank_methods | {'first'})}, "
                f"got {op.get('method')!r}"
            )
        ascending = op.get("ascending", True)
        ascending = ascending if isinstance(ascending, list) else [ascending] * len(order_by)
        descending = [not a for a in ascending]
        group_by = op.get("group_by")
        if group_by and not isinstance(group_by, list):
            group_by = [group_by]
        output_column = op.get("output_column") or f"{'_'.join(str(c) for c in order_by)}_rank"

        if len(order_by) == 1 and method not in ("ntile", "cume_dist"):
            # Single sort key: polars' own native rank handles ties directly, descending
            # applied via the column's own sort direction.
            rank_expr = pl.col(order_by[0])
            if descending[0]:
                rank_expr = rank_expr.rank(method=method, descending=True)
            else:
                rank_expr = rank_expr.rank(method=method)
            if group_by:
                rank_expr = rank_expr.over(group_by)
            return lf.with_columns(rank_expr.cast(pl.Float64).alias(output_column))

        # Multi-column order_by (or ntile/cume_dist, which already have their own
        # sort-based implementation below): sort by (group_by + order_by) with each
        # column's own direction, then detect value-change across ALL order_by columns
        # row-to-row within each partition -- same lexicographic-tie-group technique as
        # pandas_pipeline's own `_rank_by_multiple_columns` helper, built from polars'
        # shift()/cum_sum()/over() primitives instead of a pandas groupby.apply.
        sort_keys = (group_by or []) + order_by
        sort_descending = ([False] * len(group_by) if group_by else []) + descending
        lf = lf.sort(by=sort_keys, descending=sort_descending, maintain_order=True)
        pos_expr = pl.col(order_by[0]).cum_count()
        if group_by:
            pos_expr = pos_expr.over(group_by)
        lf = lf.with_columns(pos_expr.alias("__rank_pos__"))

        if method == "ntile":
            n = op.get("ntile_buckets")
            if not n or int(n) < 1:
                raise ValueError("rank op: method='ntile' requires a positive integer 'ntile_buckets'")
            n = int(n)
            if group_by:
                count_n = pl.len().over(group_by)
            else:
                count_n = pl.len()
            base = count_n // n
            rem = count_n % n
            threshold = rem * (base + 1)
            r = pl.col("__rank_pos__")
            bucket_low = ((r - 1) // (base + 1)) + 1
            bucket_high = rem + ((r - threshold - 1) // base) + 1
            bucket = pl.when(r <= threshold).then(bucket_low).otherwise(bucket_high)
            out = lf.with_columns(bucket.cast(pl.Int64).alias(output_column))
            return out.drop("__rank_pos__")
        if method == "cume_dist":
            if group_by:
                count_n = pl.len().over(group_by)
            else:
                count_n = pl.len()
            # Need the tie-group's MAX position (standard CUME_DIST), computed the same
            # value-change-detection way as the other multi-key methods below.
            change_exprs = []
            for c in order_by:
                prev = pl.col(c).shift(1)
                if group_by:
                    prev = prev.over(group_by)
                change_exprs.append(prev.is_null() | (pl.col(c) != prev))
            is_new = pl.any_horizontal(change_exprs) if len(change_exprs) > 1 else change_exprs[0]
            lf = lf.with_columns(is_new.cast(pl.Int64).alias("__rank_isnew__"))
            dense_expr = pl.col("__rank_isnew__").cum_sum()
            if group_by:
                dense_expr = dense_expr.over(group_by)
            lf = lf.with_columns(dense_expr.alias("__rank_dense__"))
            dense_group_cols = (group_by or []) + ["__rank_dense__"]
            max_pos = pl.col("__rank_pos__").max().over(dense_group_cols)
            out = lf.with_columns((max_pos.cast(pl.Float64) / count_n.cast(pl.Float64)).alias(output_column))
            return out.drop("__rank_pos__", "__rank_isnew__", "__rank_dense__")

        # average / min / max / dense / ordinal, multi-column case.
        if method == "ordinal":
            out = lf.with_columns(pl.col("__rank_pos__").cast(pl.Float64).alias(output_column))
            return out.drop("__rank_pos__")
        change_exprs = []
        for c in order_by:
            prev = pl.col(c).shift(1)
            if group_by:
                prev = prev.over(group_by)
            change_exprs.append(prev.is_null() | (pl.col(c) != prev))
        is_new = pl.any_horizontal(change_exprs) if len(change_exprs) > 1 else change_exprs[0]
        lf = lf.with_columns(is_new.cast(pl.Int64).alias("__rank_isnew__"))
        dense_expr = pl.col("__rank_isnew__").cum_sum()
        if group_by:
            dense_expr = dense_expr.over(group_by)
        lf = lf.with_columns(dense_expr.alias("__rank_dense__"))
        if method == "dense":
            out = lf.with_columns(pl.col("__rank_dense__").cast(pl.Float64).alias(output_column))
            return out.drop("__rank_pos__", "__rank_isnew__", "__rank_dense__")
        dense_group_cols = (group_by or []) + ["__rank_dense__"]
        min_pos = pl.col("__rank_pos__").min().over(dense_group_cols)
        max_pos = pl.col("__rank_pos__").max().over(dense_group_cols)
        if method == "min":
            result_expr = min_pos
        elif method == "max":
            result_expr = max_pos
        else:  # average
            result_expr = (min_pos + max_pos).cast(pl.Float64) / 2.0
        out = lf.with_columns(result_expr.cast(pl.Float64).alias(output_column))
        return out.drop("__rank_pos__", "__rank_isnew__", "__rank_dense__")
    if kind == "surrogate_key":
        return _pl_surrogate_key(pl, lf, op)
    if kind == "window":
        return _pl_window(pl, lf, op)
    if kind == "alter_row":
        return _pl_alter_row(pl, lf, op)
    if kind == "assert":
        return _pl_assert(pl, lf, op, step_outputs)
    if kind == "flatten":
        return _pl_flatten(pl, lf, op)
    if kind == "parse":
        return _pl_parse(pl, lf, op)
    if kind == "stringify":
        return _pl_stringify(pl, lf, op)
    raise ValueError(f"polars_pipeline op={kind!r} not supported. Valid: {sorted(_VALID_OPS)}")



def _upstream_to_lazy(pl, obj: Any):
    if isinstance(obj, pl.LazyFrame):
        return obj
    if isinstance(obj, pl.DataFrame):
        return obj.lazy()
    return pl.from_pandas(obj).lazy()


def _read_step_source(pl, context, step: Dict[str, Any], step_outputs: Dict[str, Any], upstreams: Dict[str, Any],
                      upstream_arg_names: Dict[str, str], partition_key: Optional[str], partition_map: Dict[str, str],
                      asset_name: str, incremental_offsets: Dict[str, Any]):
    """A step's starting LazyFrame from its `source:` (upstream, file/url, encrypted_file, inline, sql, ref)."""
    sid = step["id"]
    src = step.get("source") or {}
    src_kind = src.get("kind", "upstream")
    if src_kind in ("upstream", "upstream_asset"):
        uk = src.get("upstream_asset_key") or ""
        arg = upstream_arg_names[uk]
        lf = _upstream_to_lazy(pl, upstreams[arg])
    elif src_kind in ("file", "url"):
        lf = _read_file_source(pl, src, partition_key, partition_map)
        context.log.info(
            f"step {sid} source: read {src_kind} → {(src.get('path') or src.get('url'))!r}"
        )
    elif src_kind == "encrypted_file":
        lf = _read_encrypted_file_source(pl, src, partition_key, partition_map)
        context.log.info(
            f"step {sid} source: decrypted encrypted_file → {src.get('path')!r}"
        )
    elif src_kind == "inline":
        lf = _read_inline_source(pl, src)
        context.log.info(f"step {sid} source: inline ({len(src.get('rows') or [])} row(s) or raw text)")
    elif src_kind in ("sql", "jdbc"):
        lf = _read_sql_source(pl, src, context, asset_name, sid, incremental_offsets)
        context.log.info(
            f"step {sid} source: sql"
            + (f" (incremental on {src.get('offset_column')})" if src.get("incremental") else "")
        )
    elif src_kind == "ref":
        ref = src.get("ref") or ""
        if ref not in step_outputs:
            raise ValueError(f"step {sid!r}: source ref={ref!r} not yet defined")
        lf = step_outputs[ref]
    else:
        raise ValueError(f"step {sid!r}: source.kind={src_kind!r} not supported. Use 'upstream' | 'file' | 'url' | 'encrypted_file' | 'inline' | 'sql' | 'ref'.")

    return lf


def _write_sink(pl, context, sink: Dict[str, Any], df, from_id: str, partition_key: Optional[str],
                partition_map: Dict[str, str]) -> Dict[str, Any]:
    """Write one sink (parquet / csv / avro / ndjson / encrypted_file / table) from a collected DataFrame; return its metadata."""
    sink_metadata: Dict[str, Any] = {}
    kind = (sink.get("kind") or "parquet").lower()

    if sink.get("split_by") and kind not in ("parquet", "csv", "avro", "ndjson"):
        raise ValueError(f"sink from={from_id!r} kind={kind}: split_by works on file sinks only")
    if sink.get("split_by"):                            # one file per value
        label = f"sink from={from_id!r}"
        split, written = _split_columns(sink, df.columns, label), []
        groups = df.partition_by(split, maintain_order=True, as_dict=False) if df.height else []
        for g in groups:
            target = _split_path(sink["path"], split, g.select(split).row(0), label)
            part = g if sink.get("keep_split_columns") else g.drop(split)
            _write_sink(pl, context, {**sink, "split_by": None, "path": target}, part, from_id, partition_key, partition_map)
            written.append(_apply_partition_template(target, partition_key, partition_map))
        sink_metadata[f"polars/sink/{from_id}/files"] = MetadataValue.json(written[:100])
        sink_metadata[f"polars/sink/{from_id}/file_count"] = MetadataValue.int(len(written))
        sink_metadata[f"polars/sink/{from_id}/row_count"] = MetadataValue.int(df.height)
        return sink_metadata

    if kind in ("parquet", "csv", "avro", "ndjson"):
        path = sink.get("path")
        if not path:
            raise ValueError(f"sink from={from_id!r}: 'path' is required")
        path = _apply_partition_template(path, partition_key, partition_map)
        mode = (sink.get("mode") or "overwrite").lower()
        partition_by = sink.get("partition_by")
        if mode not in ("overwrite", "append"):
            raise ValueError(f"sink from={from_id!r}: mode must be 'overwrite' or 'append', got {mode!r}")
        if partition_by and kind != "parquet":
            raise ValueError(f"sink from={from_id!r}: 'partition_by' (directory/partitioned output) is only supported for kind=parquet")
        if mode == "append" and os.path.exists(path):
            # Polars has no native append for parquet/csv/avro/ndjson -- read the
            # existing file, concat, rewrite. Single-writer assumption (same as every
            # other file sink in this component); not concurrent-write-safe. Each
            # format reads back as ITSELF -- a prior version of this branch read every
            # non-parquet kind as CSV, which would have corrupted an avro append.
            if kind == "parquet":
                existing = pl.read_parquet(path)
            elif kind == "avro":
                existing = pl.read_avro(path)
            elif kind == "ndjson":
                existing = pl.read_ndjson(path)
            else:  # csv
                if not sink.get("has_header", True):
                    raise ValueError(f"sink from={from_id!r}: mode: append needs a header line (has_header: true)")
                old = {**sink, "read_as_text": True, "null_value": sink.get("null_value") or ""}
                existing = _scan_csv(pl, path, old, sink.get("delimiter", ","), f"sink from={from_id!r}").collect()
            df = pl.concat([existing, df], how="diagonal_relaxed")
        if kind == "parquet":
            if partition_by:
                df.write_parquet(path, partition_by=partition_by, mkdir=True)
            else:
                df.write_parquet(path)
        elif kind == "csv":
            csv_kwargs = _csv_write_kwargs(sink, f"sink from={from_id!r}")
            if sink.get("encoding"):                    # polars writes only UTF-8, so encode here
                data = df.write_csv(**csv_kwargs).encode(sink["encoding"])
                if _is_uri(path):
                    import fsspec
                    with fsspec.open(path, "wb", **(sink.get("storage_options") or {})) as f:
                        f.write(data)
                else:
                    with open(path, "wb") as f:
                        f.write(data)
            else:
                df.write_csv(path, **csv_kwargs)
        elif kind == "ndjson":
            df.write_ndjson(path)
        else:  # avro
            df.write_avro(path)
        sink_metadata[f"polars/sink/{from_id}/path"] = MetadataValue.path(path)
        if mode == "append":
            sink_metadata[f"polars/sink/{from_id}/mode"] = MetadataValue.text("append")
    elif kind == "encrypted_file":
        written_path = _write_encrypted_file_sink(df, sink, partition_key, partition_map)
        sink_metadata[f"polars/sink/{from_id}/path"] = MetadataValue.path(written_path)
        sink_metadata[f"polars/sink/{from_id}/encrypted"] = MetadataValue.bool(True)
    elif kind == "table":
        # Write to any Dagster resource that exposes .get_engine() /
        # .get_connection() (e.g. postgres_resource, duckdb_resource,
        # snowflake_resource, ...). Mirrors ml_pipeline.table_sinks
        # and streaming_consumer._write_sink.
        #
        # Auto-detects DuckDB's `.register()` fast path: if the
        # yielded connection has .register/.execute/.unregister, we
        # register the polars frame as a view and INSERT ... SELECT
        # * FROM view — 10-100x faster than SQLAlchemy to_sql on
        # large batches and zero-copy for polars. Otherwise falls
        # back to df.to_pandas().to_sql (works with every
        # SQLAlchemy resource: postgres / snowflake / bigquery /
        # mysql / mssql / oracle / db2 / …). Users always write
        # `kind: table` — no vendor-specific YAML flags.
        resource_key = sink.get("resource_key")
        if not resource_key:
            raise ValueError(f"sink from={from_id!r} kind=table: 'resource_key' is required")
        table = _apply_partition_template(sink.get("table") or "", partition_key, partition_map)
        if not table:
            raise ValueError(f"sink from={from_id!r} kind=table: 'table' is required")
        schema = sink.get("schema")
        if_exists = sink.get("if_exists", "append")
        partition_col = sink.get("partition_column")
        # `mode: upsert_on_match` + `match: [col, ...]` gives partition-
        # rewrite idempotency: DELETE existing rows keyed by match, then
        # INSERT the new batch. Safe to re-run the same partition without
        # duplicating rows. When absent, falls back to `if_exists` semantics.
        mode = (sink.get("mode") or "").lower() or None
        match_cols: List[str] = list(sink.get("match") or [])
        if mode not in _TABLE_MODES:
            raise ValueError(f"sink from={from_id!r} kind=table: mode must be one of {', '.join(m for m in _TABLE_MODES if m)}, got {mode!r}")
        if mode == "delete_and_append" and sink.get("row_action_column"):
            raise ValueError(f"sink from={from_id!r} kind=table: mode: delete_and_append can't be combined with row_action_column")
        if mode == "upsert_on_match" and not match_cols:
            raise ValueError(
                f"sink from={from_id!r} mode=upsert_on_match requires 'match: [col, ...]'"
            )

        # Add partition_column with the partition_key value — analytics-friendly
        # single-table pattern (WHERE partition_date = ...).
        if partition_key and partition_col:
            df = df.with_columns(pl.lit(str(partition_key)).alias(partition_col))

        resource = getattr(context.resources, resource_key)
        qualified = f"{schema}.{table}" if schema else table
        row_action_col = sink.get("row_action_column")
        with _acquire_connection(resource, resource_key) as conn:
            if row_action_col:
                # alter_row: delete / update / upsert / insert per row, keyed by `match`.
                counts = _write_row_actions(conn, qualified, table, schema, _to_pandas_exact(df), row_action_col, match_cols,
                                            "_polars_sink_batch")
                sink_metadata[f"polars/sink/{from_id}/mode"] = MetadataValue.text(f"row_actions({','.join(match_cols)})")
                sink_metadata[f"polars/sink/{from_id}/row_actions"] = MetadataValue.json(counts)
            # Fast path: DuckDB-style .register() / .execute() / .unregister().
            elif (
                hasattr(conn, "register")
                and hasattr(conn, "execute")
                and hasattr(conn, "unregister")
            ):
                conn.register("_polars_sink_batch", df)
                try:
                    if mode == "upsert_on_match":
                        # DELETE rows whose match tuple exists in the batch,
                        # then INSERT the batch. Idempotent per-partition.
                        conn.execute(
                            f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                            f"SELECT * FROM _polars_sink_batch WHERE 1=0"
                        )
                        match_tuple = ", ".join(match_cols)
                        conn.execute("BEGIN TRANSACTION")
                        try:
                            conn.execute(
                                f"DELETE FROM {qualified} WHERE ({match_tuple}) IN "
                                f"(SELECT DISTINCT {match_tuple} FROM _polars_sink_batch)"
                            )
                            conn.execute(
                                f"INSERT INTO {qualified} "
                                f"SELECT * FROM _polars_sink_batch"
                            )
                            conn.execute("COMMIT")
                        except Exception:
                            conn.execute("ROLLBACK")
                            raise
                        sink_metadata[f"polars/sink/{from_id}/mode"] = MetadataValue.text(
                            f"upsert_on_match({','.join(match_cols)})"
                        )
                    elif mode == "delete_and_append":        # every row goes, the table and its definition stay
                        conn.execute("BEGIN TRANSACTION")
                        try:
                            conn.execute(f"DELETE FROM {qualified}")
                            conn.execute(f"INSERT INTO {qualified} BY NAME SELECT * FROM _polars_sink_batch")
                            conn.execute("COMMIT")
                        except Exception:
                            conn.execute("ROLLBACK")
                            raise
                        sink_metadata[f"polars/sink/{from_id}/mode"] = MetadataValue.text("delete_and_append")
                    elif if_exists == "replace":
                        conn.execute(
                            f"CREATE OR REPLACE TABLE {qualified} AS "
                            f"SELECT * FROM _polars_sink_batch"
                        )
                    else:
                        conn.execute(
                            f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                            f"SELECT * FROM _polars_sink_batch WHERE 1=0"
                        )
                        conn.execute("BEGIN TRANSACTION")
                        try:
                            conn.execute(
                                f"INSERT INTO {qualified} "
                                f"SELECT * FROM _polars_sink_batch"
                            )
                            conn.execute("COMMIT")
                        except Exception:
                            conn.execute("ROLLBACK")
                            raise
                    sink_metadata[f"polars/sink/{from_id}/fast_path"] = MetadataValue.text(
                        "duckdb-register"
                    )
                finally:
                    try:
                        conn.unregister("_polars_sink_batch")
                    except Exception:  # noqa: BLE001
                        pass
            else:
                # Fallback: SQLAlchemy path. `mode: upsert_on_match` runs
                # DELETE + to_sql(append) in a single transaction.
                if mode == "upsert_on_match":
                    pdf = _sqlite_numbers(_to_pandas_exact(df), conn)
                    from sqlalchemy import text as _sa_text
                    with _sa_transaction(conn) as c:
                        for where, params in _key_filters(pdf[match_cols].drop_duplicates(), match_cols):
                            c.execute(_sa_text(f"DELETE FROM {qualified} WHERE {where}"), params)
                        pdf.to_sql(table, c, schema=schema, if_exists="append", index=False)
                    sink_metadata[f"polars/sink/{from_id}/mode"] = MetadataValue.text(
                        f"upsert_on_match({','.join(match_cols)})"
                    )
                elif mode == "delete_and_append":            # one transaction: a failed write keeps the old rows
                    from sqlalchemy import text as _sa_text
                    with _sa_transaction(conn) as c:
                        c.execute(_sa_text(f"DELETE FROM {qualified}"))
                        _sqlite_numbers(_to_pandas_exact(df), conn).to_sql(table, c, schema=schema, if_exists="append", index=False)
                    sink_metadata[f"polars/sink/{from_id}/mode"] = MetadataValue.text("delete_and_append")
                else:
                    _sqlite_numbers(_to_pandas_exact(df), conn).to_sql(
                        table, conn, schema=schema, if_exists=if_exists, index=False,
                    )
                sink_metadata[f"polars/sink/{from_id}/fast_path"] = MetadataValue.text(
                    "sqlalchemy-to_sql"
                )

        sink_metadata[f"polars/sink/{from_id}/table"] = MetadataValue.text(qualified)
        sink_metadata[f"polars/sink/{from_id}/resource_key"] = MetadataValue.text(resource_key)
        context.log.info(
            f"table sink {from_id!r} → {qualified} "
            f"(via {resource_key}, {if_exists}, {df.height} rows)"
        )
    else:
        raise ValueError(
            f"sink.kind={kind!r} not supported. Use 'parquet' | 'csv' | 'avro' | 'ndjson' | 'encrypted_file' | 'table'."
        )
    sink_metadata[f"polars/sink/{from_id}/row_count"] = MetadataValue.int(df.height)
    return sink_metadata


def _frame_metadata(context, result_pl, include_preview: bool, preview_rows: int) -> Dict[str, Any]:
    """Row count, column schema, size and an optional preview of the asset's (collected) frame."""
    from dagster import TableSchema, TableColumn
    row_count = result_pl.height
    _meta_df = result_pl.to_pandas()
    _col_schema = TableSchema(columns=[
        TableColumn(name=str(col), type=str(_meta_df.dtypes[col]))
        for col in _meta_df.columns
    ])
    try:
        mem_bytes = int(result_pl.estimated_size())
    except Exception:  # noqa: BLE001
        mem_bytes = 0
    metadata: Dict[str, Any] = {
        "dagster/row_count": MetadataValue.int(row_count),
        "dagster/column_schema": MetadataValue.table_schema(_col_schema),
        "polars/estimated_bytes": MetadataValue.int(mem_bytes),
        "polars/estimated_mb": MetadataValue.float(round(mem_bytes / (1024 * 1024), 3)),
    }
    if include_preview and row_count > 0:
        try:
            _prev = _meta_df.sample(min(preview_rows, row_count)) if row_count > preview_rows * 10 else _meta_df.head(preview_rows)
            metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
        except Exception as e:
            context.log.warning(f"preview emission failed: {e}")
    return metadata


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


# ---- control-flow mode: the polars engine behind the interpreter ------------------------------------------------

# Fields of an operation that hold SQL text: '@{...}' in them becomes a SQL literal (see _resolve_sql).
_SQL_OP_FIELDS = {"filter": ("predicate",), "with_columns": ("expressions",), "sql": ("sql",), "route": ("routes",)}
# Fields never resolved: Python source run by eval, so a parameter must not be spliced into it.
_LITERAL_OP_FIELDS = ("python_expressions", "bulk_python_expressions", "name_expression")
# Top-level fields and step keys that switch the component into control-flow mode.
_ENGINE_FIELDS = ("parameters", "variables", "outputs", "pipelines", "global_parameters")
_ENVELOPE_KEYS = ("op", "depends_on", "retry", "retry_interval_seconds", "timeout_seconds", "state", "inactive", "on_inactive_mark_as")


def _json_value(v):
    """json.dumps default for looked-up rows: a datetime as ISO 8601 with every digit it has and no trailing zeros, which
    SQL Server's DATETIME accepts back; anything else as text."""
    if isinstance(v, datetime):
        head, dot, rest = v.isoformat().partition(".")
        digits = re.match(r"\d*", rest).group(0)
        return head + ("." + digits.rstrip("0") if digits.rstrip("0") else "") + rest[len(digits):]
    return v.isoformat() if isinstance(v, date) else str(v)


_COPY_STEPS = True                                        # this component runs the interpreter's copy steps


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


class _PolarsStepEngine:
    """What the interpreter calls for data. Pipeline mode collects each data step (so its rowCount is known and later
    steps see a fixed result); a step's ops still run as one lazy plan."""

    def __init__(self, pl, context, upstreams, upstream_arg_names, partition_key, partition_map, asset_name, incremental_offsets, streaming):
        self.pl, self.context, self.upstreams, self.upstream_arg_names = pl, context, upstreams, upstream_arg_names
        self.partition_key, self.partition_map, self.asset_name = partition_key, partition_map, asset_name
        self.incremental_offsets, self.streaming = incremental_offsets, streaming
        self.sink_metadata: Dict[str, Any] = {}
        self.previews: Optional["StepPreviews"] = None

    def _collect(self, lf):
        try:
            return lf.collect(engine="streaming" if self.streaming else "auto")
        except TypeError:
            return lf.collect()

    def is_frame(self, v):
        return isinstance(v, (self.pl.DataFrame, self.pl.LazyFrame)) or type(v).__name__ == "DataFrame"

    def as_frame(self, v):
        if isinstance(v, self.pl.DataFrame):
            return v
        if isinstance(v, self.pl.LazyFrame):
            return self._collect(v)
        return self.pl.from_pandas(v)

    def to_pandas(self, f):
        return f.to_pandas()

    def from_pandas(self, df):
        return self.pl.from_pandas(df)

    def count(self, f):
        return int(f.height)

    def columns(self, f):
        return [str(c) for c in f.columns]

    def to_records(self, f, n):
        return json.loads(json.dumps(f.head(n).to_dicts(), default=_json_value))

    def _lazy_datasets(self, scope):
        return {k: (v.lazy() if isinstance(v, self.pl.DataFrame) else v) for k, v in scope.visible_datasets().items()}

    def _source_frame(self, name, source, datasets):
        return _read_step_source(self.pl, self.context, {"id": name, "source": source}, datasets, self.upstreams,
                                 self.upstream_arg_names, self.partition_key, self.partition_map, self.asset_name,
                                 self.incremental_offsets)

    def data_step(self, run, scope, st):
        datasets = self._lazy_datasets(scope)
        lf = self._stage(st, "source", self._source_frame(st["id"], _resolve_source(st.get("source") or {}, run, scope), datasets), first=True)
        ops = st.get("operations") or []
        for op in ops:
            sql_fields = _SQL_OP_FIELDS.get(str(op.get("op", "")).lower(), ())
            op = {k: (v if k in _LITERAL_OP_FIELDS else _resolve_sql(v, run, scope) if k in sql_fields else _resolve(v, run, scope))
                  for k, v in op.items()}
            label = op.pop("label", None)
            lf = self._stage(st, label or op["op"], _apply_op(self.pl, lf, op, datasets))
        if isinstance(lf, dict) and "__route__" in lf:          # op: route -> one dataset per lane, '<id>.<lane>'
            lanes = lf["__route__"]
            for lane, lane_lf in lanes.items():
                scope.datasets[f"{st.get('as') or st['name']}.{lane}"] = self._collect(lane_lf)
            default = ops[-1].get("default") if ops else None
            return self._collect(lanes[default]) if default in lanes else self.pl.DataFrame()
        return self._collect(lf)

    def _stage(self, st, label, lf, first=False):
        """With previews on, run the plan up to here, to count it."""
        if not self.previews or isinstance(lf, dict):
            return lf
        df = self.as_frame(lf)
        self.previews.stage(st.get("as") or st["name"], label, df, first)
        return df.lazy()

    def read(self, spec, run):
        if spec.get("source"):
            return self._collect(self._source_frame(spec.get("name") or "lookup", spec["source"], {}))
        resource_key = spec.get("resource_key")
        if not resource_key:
            raise PipelineExprError("a lookup with query needs resource_key")
        with _acquire_connection(getattr(run.resources, resource_key), resource_key) as conn:
            if hasattr(conn, "execute") and hasattr(conn, "register"):          # a DuckDB connection
                return self.pl.from_pandas(conn.execute(spec["query"]).df())
            return self.pl.read_database(spec["query"], conn, infer_schema_length=None)

    def write(self, f, spec, run):
        name = spec.get("name") or "write"
        self.sink_metadata.update(_write_sink(self.pl, self.context, spec, f, name, self.partition_key, self.partition_map))
        target = {"table": spec["table"]} if spec.get("table") else {"path": _apply_partition_template(spec.get("path") or "", self.partition_key, self.partition_map)}
        return {**target, "rowsWritten": int(f.height)}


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


class PolarsPipelineComponent(Component, Model, Resolvable):
    """Multi-step polars LazyFrame pipeline in a single Dagster asset.

    Two shapes:
      * Flat shape: `upstream_asset_key` + `operations`.
      * Multi-step: `steps:` (each with `source`/`operations`) plus optional
        `sinks:` for side-output parquet/csv writes. The asset's return
        value is the `primary_step`'s frame (default: last step).

    Supported ops: filter, with_columns, select, drop, rename, group_by,
    sort, head/limit, tail, head_per_group, sample, text_case, unique, drop_nulls, fill_null,
    cast, join, union, sql, explode, to_datetime, coalesce, route, pivot,
    lookup, window_calculation, unpivot, rank,
    surrogate_key, window, alter_row, assert, flatten, parse, stringify.

    **More about some ops:**
      - `select`/`rename` accept a nested field path
        (`/a/b` or `a.b`) in addition to plain column names — `select`
        extracts + flattens a nested struct field to a new top-level column;
        `drop`/`rename` only work on top-level columns (select the fields
        you want instead for a nested rename/drop).
      - `explode: {columns: [...]}` explodes a list/array column into rows.
      - `to_datetime: {column, pattern, output_column?, pattern_style?}`
        parses a string column into a datetime. `pattern` is a JAVA
        SimpleDateFormat/DateTimeFormatter string by default (e.g.
        `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`) — translated to polars' own format
        automatically. Pass `pattern_style: polars` to use a native
        polars/chrono format string as-is. **Known limitation:** chrono's
        `%z` (what Java's X/Z tokens translate to) requires an explicit
        numeric offset (`+0000`) — a bare ISO-8601 `Z` (Zulu/UTC) literal in
        the input string will fail to parse; strip/replace a trailing `Z`
        with `+0000` upstream (e.g. in a `with_columns.python_expressions:`
        step) if your source data uses it.
      - `coalesce: {columns: [...], output_column}` — first non-null across
        several columns (`pl.coalesce`).
      - `route: {routes: [{name, predicate}, ...], default?}` fans one step
        out into several named lanes by predicate (same polars-SQL dialect
        as `filter`), with an optional `default` catch-all lane for rows
        matching no predicate. Each lane is referenceable as
        `source: {kind: ref, ref: "<step_id>.<lane_name>"}` from a later
        step, or as a sink's `from:`; if `default` is set, the bare step id
        also resolves to that lane.
      - `join` accepts `suffix:` (default `_right`, polars' own default) for
        disambiguating overlapping non-join column names. `how: semi`/
        `how: anti` test for a match -- semi keeps left rows
        WITH a match (no right-side columns in the output), anti keeps left
        rows WITHOUT one.
      - `sort` accepts `nulls_last: bool | [bool, ...]` (default `False` --
        nulls first) for per-column
        null-ordering control, passed straight through to polars'
        `LazyFrame.sort(nulls_last=...)`.
      - `pivot`: `{op: pivot, index: [col, ...],
        pivot_column: col, value_columns: [col, ...], agg_func: sum,
        pivot_values: [v1, v2, ...]?, fill_value: 0?}`. Multiple `index`
        columns group by all of them; multiple `value_columns` each get
        their own set of pivoted columns (named `<value_col>_<pivot_value>`
        when there's more than one value column, a bare `<pivot_value>` when
        there's just one). `pivot_values`, when set, restricts the output to
        exactly those pivot_column values becoming columns, and a value in the list absent
        from the data still produces a column filled with `fill_value`
        (or null if `fill_value` is unset).
      - `lookup`: `{op: lookup, right: {ref:
        <step_id>}, on_columns: [...] | left_on/right_on, match_sort_by:
        [...]?, match_sort_ascending: true | [...]?, output_mode:
        columns|is_match, output_column: <name>}`. Same `right: {ref: ...}`
        shape as `join`. `output_mode: columns` (default) behaves like a
        left join. `output_mode: is_match` instead produces a single boolean
        `output_column` (existence check only, every other right-side
        column dropped). When `match_sort_by` is set, multiple right-side
        rows sharing a key are resolved to exactly one match by sorting the
        right side (direction via `match_sort_ascending`) and keeping the
        first row per key before the join -- a true 1:1 lookup regardless of
        how many right rows share a key.
      - `window_calculation` (statistical functions NOT already covered by `sort`/`group_by`/the
        standalone `rank` component): `{op: window_calculation, function:
        ntile|cume_dist, order_by: [...], group_by: [...]?, n: <int>
        (ntile only), output_column: <name>}`. `ntile` buckets each
        `group_by` partition (or the whole frame if unset) into `n` roughly
        equal groups ordered by `order_by` (standard SQL NTILE semantics:
        extra rows go to the earliest buckets). `cume_dist` computes each
        row's cumulative distribution (fraction of rows in its partition
        with an `order_by` value <= its own, standard SQL CUME_DIST
        semantics).
      - Spark SQL functions in `with_columns`/
        `filter` expressions: most string/math/date functions have a direct
        polars-SQL equivalent (see the SQL reference link below). Functions
        with NO equivalent — use `python_expressions:` instead, or note the
        gap: `monotonically_increasing_id()` has no polars equivalent (no
        built-in monotonic-row-id concept); emulate it with `pl.int_range()`
        in a `python_expressions:` block if row numbering is all you need.

    **Expression syntax is SQL, not Python.** Every string value under
    `filter.predicate`, `with_columns.expressions.<col>`, and `sort.by`
    is parsed via `polars.sql_expr()` — you write `"amount - tax"` or
    `"COALESCE(status, 'unknown')"`, NOT `pl.col('amount') - pl.col('tax')`.
    See the polars SQL reference:
      https://docs.pola.rs/api/python/stable/reference/sql.html
    for the supported function catalog. `CAST(x AS INT)`, `CASE WHEN`,
    `LIKE`, string / substring / concat / regex functions all work.

    **Escape hatch: `python_expressions:` on `with_columns`.** When the
    polars-SQL subset is too narrow — e.g. `NOW()` isn't in polars-SQL —
    use the Python API instead:

        operations:
          - op: with_columns
            expressions:                        # SQL — polars.sql_expr
              total: "amount * quantity"
            python_expressions:                 # Python — pl.* API
              ingest_ts: "pl.lit(datetime.utcnow())"
              partition_col: "pl.lit(context.partition_key)"

    Namespace exposes `pl` + `datetime` / `timezone` / `date` /
    `timedelta`. Both blocks may co-exist; SQL runs first, then Python
    (so Python expressions can reference SQL-created columns).

    `op: sql` uses polars's SQLContext where the current chain is available
    as `self` and earlier step outputs are available by id.

    **Encrypted file I/O.** `source: {kind: encrypted_file, ...}` and
    `sinks: [{kind: encrypted_file, ...}]` decrypt/encrypt a whole file's
    bytes via the real AWS Encryption SDK (same mechanism as
    `FieldEncryptionComponent`, file-level instead of per-cell) — lets one
    asset do decrypt -> transform (via the ops above) -> re-encrypt ->
    stage in a single materialization. See the module docstring for a
    worked example.
    """

    asset_name: str = Field(description="Output Dagster asset name")

    # Flat-shape single-source shape ------------------------------------------
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Top-level single-source shape: Dagster upstream asset key (pandas or polars DataFrame). Mutually exclusive with `source:`.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "File / URL source shape. `{kind: file, path, format?, delimiter?, file_name_field?, has_header?, "
            "quote_char?, escape_char?, schema_overrides?}` or `{kind: url, url, format?, delimiter?, "
            "file_name_field?, has_header?, quote_char?, escape_char?, schema_overrides?}` (CSV only: has_header default true, "
            "quote_char default '\"', schema_overrides: {column: polars dtype name e.g. "
            "'Utf8'/'Int64'/'Float64'} -- pins a column's type instead of letting polars' own "
            "schema inference guess, e.g. a zero-padded code column like '001' silently becoming "
            "the integer 1) or `{kind: upstream_asset, "
            "upstream_asset_key}` or `{kind: encrypted_file, path, format?, key_source?, "
            "raw_key_env_var?, kms_key_ids?, key_id?, encryption_context?}` (decrypts the "
            "file's raw bytes via the real AWS Encryption SDK before parsing — same "
            "mechanism as FieldEncryptionComponent, file-level instead of per-cell), or "
            "`{kind: inline, rows: [...]}` / `{kind: inline, text: '...', format: csv|ndjson}` "
            "(rows or raw text embedded directly in the YAML — with no "
            "external file), or `{kind: sql, resource_key?, "
            "url_env_var?, query?, table?, offset_column?, incremental?, initial_offset?}` "
            "(reads via a SQLAlchemy-exposing resource or a raw connection URL env var; "
            "`incremental: true` gives a resumable `WHERE offset_column > <last stored "
            "value>` read, high-water mark persisted via output metadata — same mechanism "
            "mongodb_reader/elasticsearch_reader use). `path`/`url` support `{partition_key}` "
            "and `{partition.<name>}` templating. Format is inferred from extension (.json / "
            ".ndjson / .csv / .parquet / .ipc / avro — a trailing .enc/.encrypted is stripped "
            "first) when unset. Mutually exclusive with `upstream_asset_key`."
            " CSV sources also take `encoding` (e.g. cp1252), `read_as_text: true` (every column stays text, as in the file) and `null_value` (the text, or list of texts, read as null; \"\" for empty fields)."
        ),
    )
    operations: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Flat shape: ordered list of ops applied to upstream_asset_key OR source. Compiles to one anonymous step.",
    )

    # Multi-step shape -----------------------------------------------------
    steps: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Named steps. Each: {id, source: {kind: upstream|ref, upstream_asset_key|ref}, "
            "operations: [...]}."
            " Pipeline mode (control flow): steps may also be {name, op} control steps (filter, foreach, "
            "if, switch, until, set_variable, append_variable, fail, wait, execute_pipeline, lookup, write, "
            "invoke_component, call_resource, call_python), and any step takes depends_on, retry, timeout_seconds "
            "and state: inactive. Fields take @expressions; @{...} inside SQL text becomes a SQL literal."
        ),
    )
    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional side-output writes. Each: {from: <step_id>, kind: parquet|csv|avro|"
            "ndjson|encrypted_file|table, path: '...'}. `kind: encrypted_file` additionally takes "
            "`format?, key_source?, raw_key_env_var?, kms_key_ids?, key_id?, "
            "encryption_context?` — encrypts the serialized bytes via the real AWS "
            "Encryption SDK before writing (same mechanism as FieldEncryptionComponent, "
            "file-level instead of per-cell). `parquet`/`csv`/`avro`/`ndjson` additionally take "
            "`mode: overwrite|append` (append reads-concats-rewrites; single-writer, not "
            "concurrent-safe) and, for `kind: parquet` only, `partition_by: [col, ...]` to "
            "write a Hive-style directory of part-files instead of one file (polars' native "
            "`write_parquet(partition_by=...)`). `kind: table` takes resource_key, table, schema?, if_exists?, `mode: upsert_on_match` + `match: [keys]`, `mode: delete_and_append` (empties the table and adds the rows in one transaction), and `row_action_column` + `match: [keys]` to apply an alter_row op's insert/update/delete/upsert tag per row (the tag column is not written). These run after the chain finishes; the "
            "asset's return value comes from primary_step."
            " `kind: csv` also takes `delimiter`, `encoding`, `quote_all`, `quote_char`, `has_header`, `null_value` and `line_ending: lf|crlf`."
        ),
    )
    primary_step: Optional[str] = Field(
        default=None,
        description="Step id whose frame is returned as the asset's output (default: last step).",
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
    pool: Optional[str] = Field(
        default=None,
        description="Dagster concurrency pool this asset's step takes a slot in, shared by every asset with the same pool name. The number of slots is set on the deployment (dagster instance concurrency set <pool> <n>), not here.",
    )
    pipeline_name: Optional[str] = Field(
        default=None,
        description="The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column.",
    )
    global_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Factory-wide values, read as @pipeline().globalParameters.<name>.",
    )

    # Partitions ---------------------------------------------------------
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' | 'weekly' | 'monthly' | 'hourly' | 'cron' | 'static' | 'dynamic' | 'multi' | None for unpartitioned.",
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
        description="ISO date for time-based partition types (daily/weekly/monthly/hourly).",
    )
    partition_values: Optional[Any] = Field(
        default=None,
        description="Comma-separated string OR list — the fixed partition keys for static/multi partitioning.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'. Must match the sensor's `dynamic_partitions_name`.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec (list of {name, type, start, values, dynamic_partition_name} dicts). Set INSTEAD of partition_type for multi-dimensional partitioning.",
    )

    # Asset metadata + execution -----------------------------------------
    output_type: str = Field(
        default="polars",
        description="'polars' (default) or 'pandas' — what the asset returns.",
    )
    streaming: bool = Field(
        default=False,
        description="Use polars streaming engine for the final collect.",
    )
    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    metadata: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Asset-level metadata dict — passed straight through to "
            "`@asset(metadata=...)`. Useful for keys the IO manager reads at "
            "handle_output time (e.g. `{partition_expr: created_at}` for "
            "`DuckDBPolarsIOManagerComponent`, or "
            "`{dagster/column_schema: <schema>}` for a hand-authored schema). "
            "Kept separate from `asset_tags` — tags are for catalog filtering, "
            "metadata is arbitrary key-value data consumed by tooling."
        ),
    )
    step_previews: bool = Field(
        default=False,
        description=(
            "Show what every step did to the data: rows and columns after its source and after each operation, and a few "
            "sample rows, as the `polars/step_previews` metadata and in the run's log. The sample rows are stored in Dagster's "
            "event log, so leave it off for sensitive data or set step_preview_rows: 0. Polars then runs the operations one by one, which is slower. Give an operation a `label:` "
            "to name it in the preview."
        ),
    )
    step_preview_rows: int = Field(default=5, ge=0, le=50, description="Sample rows per step with step_previews. 0 shows only counts and columns.")
    step_execution: Literal["single_op", "op_per_step", "asset_per_step"] = Field(
        default="single_op",
        description=(
            "'single_op' (default) runs all steps in one op. 'op_per_step' runs every top-level step as its own op of the same "
            "asset: its own box, log, time and retries in the run, and re-execution from the step that failed. Slower, because the "
            "data is stored between steps; loops and branches stay one op. 'asset_per_step' makes every top-level step an asset of its own, <asset_name>_steps/<step>, so the asset graph shows the whole flow and one step can be materialized again from what the others stored."
        ),
    )
    step_io_manager_key: str = Field(
        default="io_manager",
        description=(
            "With step_execution: op_per_step or asset_per_step, the IO manager that stores the data between steps. It must store any Python object, as "
            "Dagster's default does: set another key when your `io_manager` only takes tables, or when steps run on different machines."
        ),
    )
    include_preview_metadata: bool = Field(default=False)
    preview_rows: int = Field(default=25, ge=1, le=500)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), csv=(), tags=('asset_tags',))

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

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_description(cls) -> str:
        return "Multi-step polars LazyFrame pipeline in a single Dagster asset (query-plan fusion across all steps)."

    def _normalize(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[str]]:
        """Return (steps, sinks, upstream_keys).

        upstream_keys is the deduplicated list of Dagster upstream asset
        keys this asset depends on (collected from `upstream_asset_key`
        flat-shape field + any kind=upstream / kind=upstream_asset sources
        across steps). File / url source kinds don't produce upstream keys.
        """
        flat_upstream = bool(self.upstream_asset_key)
        flat_source = bool(self.source)
        flat_ops = self.operations is not None
        multi_present = bool(self.steps)

        if flat_upstream and flat_source:
            raise ValueError("polars_pipeline: set either `upstream_asset_key` OR `source:`, not both.")
        if multi_present and (flat_upstream or flat_source or flat_ops):
            raise ValueError(
                "polars_pipeline: choose ONE shape — top-level "
                "`upstream_asset_key`/`source:` + `operations`, OR `steps:`."
            )
        if multi_present:
            steps = list(self.steps or [])
            sinks = list(self.sinks or [])
            upstream_keys: List[str] = []
            for s in steps:
                src = s.get("source") or {}
                # Accept both 'upstream' (legacy) and 'upstream_asset' (matches ml_pipeline).
                if src.get("kind") in ("upstream", "upstream_asset"):
                    k = src.get("upstream_asset_key")
                    if not k:
                        raise ValueError(f"step {s.get('id')!r}: source kind=upstream needs 'upstream_asset_key'")
                    if k not in upstream_keys:
                        upstream_keys.append(k)
            return steps, sinks, upstream_keys

        if not flat_ops:
            raise ValueError(
                "polars_pipeline: provide either `steps:` OR top-level "
                "`operations:` (with `upstream_asset_key` OR `source:`)."
            )
        # Flat shape: the one step is named "_default", which nobody writing YAML can guess. Let a sink leave
        # `from` out or name the step after the asset (what AI planners write) and point it at that step.
        flat_sinks = []
        for _sink in list(self.sinks or []):
            _sink = dict(_sink)
            if not _sink.get("from") or _sink.get("from") in (self.asset_name, "default", "main"):
                _sink["from"] = "_default"
            flat_sinks.append(_sink)
        if flat_upstream:
            flat_step = {
                "id": "_default",
                "source": {"kind": "upstream", "upstream_asset_key": self.upstream_asset_key},
                "operations": list(self.operations),
            }
            return [flat_step], flat_sinks, [self.upstream_asset_key]
        # flat_source path (file / url / upstream_asset)
        src = dict(self.source or {})
        if src.get("kind") in ("upstream", "upstream_asset") and src.get("upstream_asset_key"):
            upstream_key = src["upstream_asset_key"]
            flat_step = {
                "id": "_default",
                "source": {"kind": "upstream", "upstream_asset_key": upstream_key},
                "operations": list(self.operations),
            }
            return [flat_step], flat_sinks, [upstream_key]
        # file / url — no upstream dependency
        flat_step = {
            "id": "_default",
            "source": src,
            "operations": list(self.operations),
        }
        return [flat_step], flat_sinks, []

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Polars Pipeline', editable=True)

    def _engine_mode(self) -> bool:
        if any(getattr(self, f) for f in _ENGINE_FIELDS):
            return True
        return any(isinstance(s, dict) and any(k in s for k in _ENVELOPE_KEYS) for s in (self.steps or []))

    def _compile(self, steps):
        """Validate the step lists for control-flow mode: (parameters, variables, steps, child pipelines)."""
        return compile_pipeline("polars_pipeline", self.asset_name, steps, self.parameters, self.variables,
                                self.pipelines, self.outputs)

    def _build_pipeline_defs(self, raw_steps, sinks) -> Definitions:
        """Control-flow mode: `steps:` run through the pipeline interpreter (ADF semantics), data steps with this
        component's own sources, ops and sinks."""
        component = self
        params, variables, steps, children = self._compile(raw_steps)
        every = steps + [s for c in children.values() for s in c["steps"]]
        data_steps = [st for st in _collect(every, "op") if st["op"] in ("data", "copy")]
        upstream_keys: List[str] = []
        for st in data_steps:
            for i, op in enumerate(st.get("operations") or []):
                if not isinstance(op, dict) or "op" not in op:
                    raise ValueError(f"step {st['name']!r} op #{i + 1}: each op must be a dict with an 'op' key")
                if str(op["op"]).lower() not in _VALID_OPS:
                    raise ValueError(f"step {st['name']!r} op #{i + 1}: op={op['op']!r} not supported. Valid: {sorted(_VALID_OPS)}")
            src = st.get("source") or {}
            if src.get("kind") in ("upstream", "upstream_asset") or (st["op"] == "data" and not src.get("kind")):
                k = src.get("upstream_asset_key")
                if not k:
                    raise ValueError(f"step {st['name']!r}: source needs a `kind` (file, sql, ref, inline, ...) or an 'upstream_asset_key'; it has {sorted(st.get('source') or {}) or 'nothing'}")
                if k not in upstream_keys:
                    upstream_keys.append(k)
        top_data = [st for st in steps if st["op"] in ("data", "invoke_component", "call_resource", "call_python")]   # may make a dataset
        if self.primary_step and not any((st.get("as") or st["name"]) == self.primary_step for st in top_data):
            raise ValueError(f"polars_pipeline: primary_step {self.primary_step!r} is not a top-level data step's id (or its 'as:'), or a step that returns a DataFrame")
        for sink in sinks:
            if not any((st.get("as") or st["name"]) == sink.get("from") for st in top_data):
                raise ValueError(f"sink.from={sink.get('from')!r} doesn't match any top-level data step id")
        output_type = self.output_type.lower()
        if output_type not in ("polars", "pandas"):
            raise ValueError(f"output_type must be 'polars' or 'pandas', got {self.output_type!r}")

        write_keys = list(dict.fromkeys(st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS))
        resource_keys = step_resource_keys(every, sinks)
        for st in _collect(every, "source"):
            _check_sql_source(f"step {st['name']!r}", st["source"])

        kinds = list(self.kinds or []) or ["polars"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""
        ins = {f"upstream_{j}": AssetIn(key=AssetKey.from_user_string(k)) for j, k in enumerate(upstream_keys)}
        upstream_arg_names = {k: f"upstream_{j}" for j, k in enumerate(upstream_keys)}
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)

        main_out = "result"
        outs = {main_out: dg.AssetOut(
            key=AssetKey.from_user_string(self.asset_name), description=self.description or self.get_description(),
            group_name=self.group_name, owners=self.owners or None, tags=all_tags, kinds=set(kinds),
            metadata=self.metadata or None, is_required=True,
        )}
        out_names: Dict[str, str] = {}
        for i, k in enumerate(write_keys):
            out_names[k] = f"write_{i}"
            outs[out_names[k]] = dg.AssetOut(key=AssetKey.from_user_string(k), description=f"Written by pipeline {self.asset_name}",
                                             group_name=self.group_name, owners=self.owners or None, kinds=set(kinds), is_required=False)
        config_schema = {name: _config_field(d) for name, d in params.items()}
        streaming = self.streaming
        include_preview, preview_rows = self.include_preview_metadata, self.preview_rows

        def _start(context, upstreams):
            """The engine and the run state for one op."""
            import polars as pl
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            partition_map: Dict[str, str] = {}
            if context.has_partition_key and hasattr(context.partition_key, "keys_by_dimension"):
                partition_map = dict(context.partition_key.keys_by_dimension)
            cfg = dict(getattr(context, "op_execution_context", context).op_config or {})
            run_params = {name: coerce_param(cfg.get(name, d["default"]), d["type"]) for name, d in params.items()}
            incremental_offsets: Dict[str, Any] = {}
            engine = _PolarsStepEngine(pl, context, upstreams, upstream_arg_names, partition_key, partition_map,
                                       component.asset_name, incremental_offsets, streaming)
            run = Run(component.pipeline_name or component.asset_name, run_params, {k: v["default"] for k, v in variables.items()}, engine,
                      context.log.info, context.run.run_id, resources=context.resources)
            run.pipelines, run.global_params = children, dict(component.global_parameters or {})
            if partition_key is not None:
                run.extra = {"partitionKey": str(partition_key), "partition": partition_map}
            return engine, run

        def _write_sinks(context, engine, run, top):
            for sink in sinks:
                engine.sink_metadata.update(_write_sink(engine.pl, context, sink, top.dataset(sink["from"]), sink["from"], engine.partition_key, engine.partition_map))

        def _finish(context, engine, run, outputs, result_df, previews, counts, duration_ms):
            """The asset's value and metadata, from the step log and the primary step's frame."""
            done = {s: sum(1 for r in run.records if r["status"].split(" ")[0] == s) for s in ("Succeeded", "Failed", "Skipped")}
            metadata: Dict[str, Any] = {
                "polars/mode": MetadataValue.text("pipeline"),
                "polars/duration_ms": MetadataValue.int(int(duration_ms)),
                "polars/steps_succeeded": MetadataValue.int(done["Succeeded"]),
                "polars/steps_failed": MetadataValue.int(done["Failed"]),
                "polars/steps_skipped": MetadataValue.int(done["Skipped"]),
                "polars/step_log": MetadataValue.md(_steps_markdown(run.records)),
                "polars/parameters": MetadataValue.json(_jsonable(run.params)),
                "polars/variables": MetadataValue.json(_jsonable(run.vars)),
                "polars/outputs": MetadataValue.json(_jsonable(outputs)),
                "polars/writes": MetadataValue.json(_jsonable(run.writes[:200])),
                "polars/datasets": MetadataValue.json(counts),
            }
            if previews:
                metadata["polars/step_previews"] = MetadataValue.md(step_previews_markdown(previews))
            metadata.update(engine.sink_metadata)
            for step_id, new_offset in engine.incremental_offsets.items():
                if new_offset is not None:
                    metadata[f"dagster_community_components/last_offset/{step_id}"] = MetadataValue.text(str(new_offset))
            if result_df is not None:
                metadata.update(_frame_metadata(context, result_df, include_preview, preview_rows))
                if output_type == "pandas":
                    result_df = result_df.to_pandas()
            return result_df, metadata

        if self.step_execution != "single_op":
            import polars as pl
            check_steps_apart("polars_pipeline", steps, self.step_execution)
            return Definitions(assets=pipeline_by_step({
                "name": re.sub(r"\W", "_", self.asset_name), "asset_name": self.asset_name, "steps": steps, "children": children, "sinks": sinks,
                "primary_step": self.primary_step, "outputs": self.outputs, "upstream_args": upstream_arg_names, "write_outputs": out_names,
                "deps": [k for k in (self.deps or []) if k not in upstream_arg_names], "config_schema": config_schema,
                "preview_rows": self.step_preview_rows if self.step_previews else None, "io_manager_key": self.step_io_manager_key,
                "start": _start, "write_sinks": _write_sinks, "finish": _finish, "pool": self.pool, "partitions_def": partitions_def,
                "backfill_policy": backfill_policy, "group_name": self.group_name, "description": self.description or self.get_description(),
                "metadata": self.metadata, "tags": all_tags, "owners": self.owners, "frame_type": pl.DataFrame,
            }, self.step_execution))

        @dg.multi_asset(
            name=re.sub(r"\W", "_", self.asset_name),
            outs=outs, ins=ins, deps=[AssetKey.from_user_string(k) for k in (self.deps or [])], can_subset=False,
            config_schema=config_schema or None, required_resource_keys=resource_keys or None,
            partitions_def=partitions_def, backfill_policy=backfill_policy, pool=self.pool,
        )
        def _pipeline(context: AssetExecutionContext, **upstreams: Any):
            engine, run = _start(context, upstreams)
            if component.step_previews:
                engine.previews = StepPreviews(engine, component.step_preview_rows, context.log.info)
            top = Scope()
            error, outputs, result_df = None, {}, None
            t0 = time.monotonic()
            try:
                run_steps(run, top, steps)
                outputs = {k: _resolve(v, run, top) for k, v in (component.outputs or {}).items()}
                _write_sinks(context, engine, run, top)
                primary = component.primary_step or next((st.get("as") or st["name"] for st in reversed(top_data)
                                                          if _ci_key(top.datasets, st.get("as") or st["name"]) in top.datasets), None)
                result_df = top.dataset(primary) if primary else None
            except Exception as e:                          # noqa: BLE001 - reported with the step log below
                error = e
            result, metadata = _finish(
                context, engine, run, outputs, result_df if error is None else None,
                [engine.previews.entry(k, v) for k, v in top.datasets.items()] if engine.previews else [],
                {k: engine.count(v) for k, v in top.datasets.items()}, (time.monotonic() - t0) * 1000)
            for key in write_keys:                          # every write target that was written materializes, even on failure
                done = [w for w in run.writes if w.get("asset_key") == key]
                if done:
                    yield dg.Output(None, output_name=out_names[key], metadata=write_asset_metadata(done))
            if error is not None:
                raise dg.Failure(description=f"pipeline {component.asset_name} failed: {error}", metadata=metadata)
            yield dg.Output(result, output_name=main_out, metadata=metadata)

        return Definitions(assets=[_pipeline])

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        steps, sinks, upstream_keys = self._normalize()
        component = self
        if self._engine_mode() or self.step_execution != "single_op":
            return self._build_pipeline_defs(steps, sinks)
        # Validate each step's ops up front.
        for s in steps:
            for i, op in enumerate(s.get("operations") or []):
                if not isinstance(op, dict) or "op" not in op:
                    raise ValueError(f"step {s.get('id')!r} op #{i + 1}: each op must be a dict with an 'op' key")
                if op["op"].lower() not in _VALID_OPS:
                    raise ValueError(
                        f"step {s.get('id')!r} op #{i + 1}: op={op['op']!r} not supported. "
                        f"Valid: {sorted(_VALID_OPS)}"
                    )
                _fix_and_check_op(s.get("id"), i, op)

        asset_name = self.asset_name
        output_type = self.output_type.lower()
        if output_type not in ("polars", "pandas"):
            raise ValueError(f"output_type must be 'polars' or 'pandas', got {self.output_type!r}")
        streaming = self.streaming
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        if not steps:
            raise ValueError("polars_pipeline: at least one step is required.")
        primary_step: str = str(self.primary_step or steps[-1].get("id") or "")
        if not primary_step:
            raise ValueError("polars_pipeline: primary_step could not be determined; every step must have an 'id'.")

        kinds = list(self.kinds or []) or ["polars"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""

        # One AssetIn per distinct upstream — input arg names get sanitized.
        ins = {
            f"upstream_{j}": AssetIn(key=AssetKey.from_user_string(k))
            for j, k in enumerate(upstream_keys)
        }
        upstream_arg_names = {k: f"upstream_{j}" for j, k in enumerate(upstream_keys)}

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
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

        # Auto-detect required Dagster resource keys from table-kind sinks.
        required_resource_keys: set = set()
        for sink in sinks:
            if (sink.get("kind") or "parquet").lower() == "table":
                rk = sink.get("resource_key")
                if rk:
                    required_resource_keys.add(rk)
        for s in steps:
            src = s.get("source") or {}
            _check_sql_source(f"step {s.get('id')!r}", src)
            if src.get("resource_key"):
                required_resource_keys.add(src["resource_key"])

        @asset(
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or self.get_description(),
            owners=self.owners or [],
            tags=all_tags,
            group_name=self.group_name,
            ins=ins,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            kinds=set(kinds),
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            pool=self.pool,
            required_resource_keys=required_resource_keys or None,
            metadata=self.metadata or {},
        )
        def _pipeline_asset(context: AssetExecutionContext, **upstreams: Any) -> Any:
            import polars as pl

            # Partition-key substitution values for file/url path templating.
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                # single_run backfill: represent the whole range as one joined token.
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            partition_map: Dict[str, str] = {}
            if context.has_partition_key:
                pk = context.partition_key
                if hasattr(pk, "keys_by_dimension"):
                    partition_map = dict(pk.keys_by_dimension)

            # step_outputs accumulates the LazyFrame at the END of each step.
            step_outputs: Dict[str, Any] = {}
            preview_engine = _PolarsStepEngine(pl, context, upstreams, upstream_arg_names, partition_key, partition_map, asset_name, {}, streaming)
            previews = StepPreviews(preview_engine, component.step_preview_rows, context.log.info) if component.step_previews else None
            preview_engine.previews = previews

            import time as _time
            step_timings: Dict[str, float] = {}
            step_op_counts: Dict[str, int] = {}
            incremental_offsets: Dict[str, Any] = {}
            for s_idx, step in enumerate(steps):
                sid = step["id"]
                _t0 = _time.time()
                lf = _read_step_source(pl, context, step, step_outputs, upstreams, upstream_arg_names, partition_key, partition_map, asset_name, incremental_offsets)

                if previews:
                    lf = preview_engine._stage({"name": sid}, "source", lf)
                ops = step.get("operations") or []
                context.log.info(f"step {sid} ({s_idx + 1}/{len(steps)}): {len(ops)} op(s)")
                for op in ops:
                    lf = _apply_op(pl, lf, {k: v for k, v in op.items() if k != "label"}, step_outputs)
                    if previews:
                        lf = preview_engine._stage({"name": sid}, op.get("label") or op["op"], lf)
                # `op: route` fans one step out into several named lanes instead
                # of a single next LazyFrame -- each lane becomes referenceable
                # as step_outputs["<step_id>.<lane>"] (reachable via
                # source: {kind: ref, ref: "<step_id>.<lane>"} from a later
                # step, or as a sink's `from:`). If a `default:` catch-all lane
                # was named, the bare step id also resolves to that lane, so
                # `primary_step` / an unqualified ref still works.
                if isinstance(lf, dict) and "__route__" in lf:
                    lanes = lf["__route__"]
                    default_name = ops[-1].get("default") if ops and ops[-1].get("op", "").lower() == "route" else None
                    for lane_name, lane_lf in lanes.items():
                        step_outputs[f"{sid}.{lane_name}"] = lane_lf
                    if default_name and default_name in lanes:
                        step_outputs[sid] = lanes[default_name]
                else:
                    step_outputs[sid] = lf
                # Lazy-plan build time — the actual work happens at .collect()
                # on the primary step. This measures "how long did it take to
                # construct the query graph up through this step".
                step_timings[sid] = round(_time.time() - _t0, 4)
                step_op_counts[sid] = len(ops)

            # Collect the primary step. The polars planner fuses everything
            # touched by that final LazyFrame — including ops in earlier
            # steps it referenced.
            primary_lf = step_outputs[primary_step]
            # Capture the optimized plan BEFORE collect so we can surface it
            # as metadata even if collect fails. .explain() is cheap.
            try:
                explain_plan = str(primary_lf.explain(optimized=True))
            except Exception:  # noqa: BLE001
                try:
                    explain_plan = str(primary_lf.explain())
                except Exception:  # noqa: BLE001
                    explain_plan = "(explain unavailable)"
            _collect_t0 = _time.time()
            try:
                result_pl = primary_lf.collect(engine="streaming" if streaming else "auto")
            except TypeError:
                result_pl = primary_lf.collect(streaming=streaming) if streaming else primary_lf.collect()
            collect_seconds = round(_time.time() - _collect_t0, 4)

            # Run any side-output sinks.
            sink_metadata: Dict[str, Any] = {}
            for sink in sinks:
                from_id = sink.get("from") or ""
                if from_id not in step_outputs:
                    raise ValueError(
                        f"sink.from={from_id!r} doesn't match any step id (step ids: {sorted(step_outputs)}); "
                        "with top-level `operations:` leave `from` out"
                    )
                df = step_outputs[from_id].collect()  # materialize side-output
                sink_metadata.update(_write_sink(pl, context, sink, df, from_id, partition_key, partition_map))

            metadata: Dict[str, Any] = _frame_metadata(context, result_pl, include_preview, preview_rows)
            metadata.update({
                "polars/step_count": MetadataValue.int(len(steps)),
                "polars/primary_step": MetadataValue.text(primary_step or ""),
                "polars/streaming": MetadataValue.bool(streaming),
                "polars/collect_seconds": MetadataValue.float(collect_seconds),
                "polars/step_timings_seconds": MetadataValue.json(step_timings),
                "polars/step_op_counts": MetadataValue.json(step_op_counts),
                "polars/explain": MetadataValue.md(f"```\n{explain_plan}\n```"),
            })
            for step_id, new_offset in incremental_offsets.items():
                if new_offset is not None:
                    metadata[f"dagster_community_components/last_offset/{step_id}"] = MetadataValue.text(str(new_offset))
            metadata.update(sink_metadata)
            if previews:
                metadata["polars/step_previews"] = MetadataValue.md(step_previews_markdown(
                    [previews.entry(k, preview_engine.as_frame(v)) for k, v in step_outputs.items()]))
            context.add_output_metadata(metadata)

            return result_pl if output_type == "polars" else result_pl.to_pandas()

        return Definitions(assets=[_pipeline_asset])
