"""CloudStorageCopyAssetComponent -- a generic "Copy activity" stand-in: moves data from one cloud-storage (or
local) path to another, or into a warehouse table, the same shape as Azure Data Factory's Copy activity's most
common pairs (file-to-file across blob/ADLS/S3/GCS, and file-to-database).

Two modes:
  copy_mode: "binary" (default) -- a raw byte-stream copy, no parsing at all. Matches ADF's default "Binary"
    dataset type, which is how most real file-to-file Copy activities actually run (preserve bytes exactly,
    no schema). Fast, format-agnostic, works for any file type.
  copy_mode: "dataframe" -- reads the source into a DataFrame (same format dispatch as file_ingestion's read
    side: pandas/pyarrow resolve fsspec's s3://, gs://, abfss://, local paths internally; only Avro needs an
    explicit fsspec.open()) and either writes it back out in a (possibly different) file format, or loads it
    into a warehouse table (the exact sink shape rest_api_ingestion's own `sinks: [{kind: table, ...}]` uses).
    Use this mode when the source and sink formats differ, or the sink is a database table.

Source and sink are both plain fsspec URIs (`s3://`, `gs://`, `abfss://...`, local paths); `{partition_key}` in
either is replaced with the running partition at materialization time, matching this repo's existing convention
(e.g. adls_to_database_asset's blob_name/table_name templating).
"""
import os
import shutil
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, field_validator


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


# BEGIN azure storage options (inlined per component; keep copies identical -- see
# tests/test_azure_storage_options_drift.py. fsspec storage_options built only when explicit Azure
# credential env vars are configured for an abfs://.../abfss://.../az://... URI -- ambient fsspec
# credential discovery applies otherwise, same as every other scheme already relies on.
def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _azure_storage_options(uri: str, *, account_name_env_var=None, account_key_env_var=None, connection_string_env_var=None) -> Optional[Dict[str, str]]:
    """fsspec storage_options for an abfs://.../abfss://.../az://... URI, built only when Azure credential env
    vars are configured for it. Returns None for a non-Azure URI, or an Azure one with no explicit credentials
    configured (fsspec's ambient credential discovery applies then, same as the read side already relies on)."""
    if not uri.lower().startswith(("abfs://", "abfss://", "az://")):
        return None
    opts: Dict[str, str] = {}
    if account_name_env_var:
        opts["account_name"] = _require_env(account_name_env_var)
    if connection_string_env_var:
        opts["connection_string"] = _require_env(connection_string_env_var)
    elif account_key_env_var:
        opts["account_key"] = _require_env(account_key_env_var)
    return opts or None
# END azure storage options


def _extra_storage_options(component, uri: str) -> Dict[str, str]:
    """Credentials the shared azure-storage-options block doesn't cover: an Azure SAS token or service
    principal (tenant/client id/secret) for abfs://, abfss://, az:// URIs, and an S3 access key/secret
    (+ optional session token) for s3:// URIs. Empty when none of those env vars are configured."""
    lower = (uri or "").lower()
    opts: Dict[str, str] = {}
    if lower.startswith(("abfs://", "abfss://", "az://")):
        if component.azure_sas_token_env_var:
            opts["sas_token"] = _require_env(component.azure_sas_token_env_var).lstrip("?")
        if component.azure_client_id_env_var:
            opts["tenant_id"] = _require_env(component.azure_tenant_id_env_var)
            opts["client_id"] = _require_env(component.azure_client_id_env_var)
            opts["client_secret"] = _require_env(component.azure_client_secret_env_var)
    elif lower.startswith(("s3://", "s3a://")):
        if component.s3_access_key_id_env_var:
            opts["key"] = _require_env(component.s3_access_key_id_env_var)
        if component.s3_secret_access_key_env_var:
            opts["secret"] = _require_env(component.s3_secret_access_key_env_var)
        if component.s3_session_token_env_var:
            opts["token"] = _require_env(component.s3_session_token_env_var)
    return opts


def _storage_options(component, uri: str) -> Dict[str, str]:
    """All fsspec storage_options for `uri`: the shared Azure account name/key/connection string options plus
    the SAS token / service principal / S3 key options. {} when nothing is configured (ambient discovery)."""
    opts: Dict[str, str] = dict(_azure_storage_options(
        uri, account_name_env_var=component.azure_account_name_env_var,
        account_key_env_var=component.azure_account_key_env_var,
        connection_string_env_var=component.azure_connection_string_env_var,
    ) or {})
    opts.update(_extra_storage_options(component, uri))
    return opts


def _avro_schema(df) -> Dict[str, Any]:
    """A nullable Avro record schema inferred from the DataFrame's dtypes."""
    import re as _re
    fields = []
    for col, dtype in df.dtypes.items():
        kind = getattr(dtype, "kind", "O")
        if kind == "b":
            avro_type: Any = "boolean"
        elif kind in "iu":
            avro_type = "long"
        elif kind == "f":
            avro_type = "double"
        elif kind == "M":
            avro_type = {"type": "long", "logicalType": "timestamp-micros"}
        else:
            avro_type = "string"
        name = _re.sub(r"[^A-Za-z0-9_]", "_", str(col)) or "_"
        if name[0].isdigit():
            name = "_" + name
        fields.append({"name": name, "type": ["null", avro_type], "default": None, "_source": col, "_kind": kind})
    return {"type": "record", "name": "Row", "fields": fields}


def _write_avro(df, uri: str, *, compression: Optional[str] = None, storage_options: Optional[Dict[str, str]] = None):
    import fastavro
    import fsspec
    import pandas as pd
    schema = _avro_schema(df)
    columns = [(f["name"], f["_source"], f["_kind"]) for f in schema["fields"]]
    for f in schema["fields"]:
        f.pop("_source")
        f.pop("_kind")
    records = []
    for row in df.itertuples(index=False, name=None):
        rec = {}
        for (name, _src, kind), value in zip(columns, row):
            if value is None or (not isinstance(value, (list, dict)) and pd.isna(value)):
                rec[name] = None
            elif kind == "b":
                rec[name] = bool(value)
            elif kind in "iu":
                rec[name] = int(value)
            elif kind == "f":
                rec[name] = float(value)
            elif kind == "M":
                rec[name] = pd.Timestamp(value).to_pydatetime()
            else:
                rec[name] = str(value)
        records.append(rec)
    with fsspec.open(uri, "wb", **(storage_options or {})) as f:
        fastavro.writer(f, fastavro.parse_schema(schema), records, codec=compression or "null")


def _write_orc(df, uri: str, *, compression: Optional[str] = None, storage_options: Optional[Dict[str, str]] = None):
    import io
    import fsspec
    buf = io.BytesIO()
    df.to_orc(buf, index=False, engine_kwargs={"compression": compression} if compression else None)
    with fsspec.open(uri, "wb", **(storage_options or {})) as f:
        f.write(buf.getvalue())


_LINE_TERMINATORS = {"lf": "\n", "crlf": "\r\n", "cr": "\r", "\\n": "\n", "\\r\\n": "\r\n", "\\r": "\r"}


def _line_terminator(value: Optional[str]) -> Optional[str]:
    """'lf' / 'crlf' / 'cr' (names that survive YAML), an escaped '\\n' / '\\r\\n', or the literal characters."""
    if value is None:
        return None
    return _LINE_TERMINATORS.get(value.lower() if value.isalpha() else value, value)


def _csv_write_kwargs(component) -> Dict[str, Any]:
    """to_csv kwargs from the sink_csv_* options. {} when none are set -- the same plain to_csv call as before."""
    kwargs: Dict[str, Any] = {}
    if component is None:
        return kwargs
    if component.sink_csv_delimiter is not None:
        kwargs["sep"] = component.sink_csv_delimiter
    if component.sink_csv_quotechar is not None:
        kwargs["quotechar"] = component.sink_csv_quotechar
    if component.sink_csv_escapechar is not None:
        kwargs["escapechar"] = component.sink_csv_escapechar
    if component.sink_csv_quote_all:
        import csv as _csv
        kwargs["quoting"] = _csv.QUOTE_ALL
    if not component.sink_csv_header:
        kwargs["header"] = False
    if component.sink_csv_line_terminator is not None:
        kwargs["lineterminator"] = _line_terminator(component.sink_csv_line_terminator)
    if component.sink_null_value is not None:
        kwargs["na_rep"] = component.sink_null_value
    if component.sink_encoding is not None:
        kwargs["encoding"] = component.sink_encoding
    return kwargs


def _write_json(df, uri: str, *, lines: bool, component=None, storage_options: Optional[Dict[str, str]] = None):
    """JSON / JSON Lines sink. With no sink_json_* option set: the same df.to_json call as before. Otherwise
    date_format / force_ascii go to pandas; sink_json_escape_slashes=False re-serializes the records with the
    standard json module (pandas always writes '/' as '\\/')."""
    kwargs: Dict[str, Any] = {"storage_options": storage_options} if storage_options else {}
    date_format = getattr(component, "sink_json_date_format", None)
    force_ascii = getattr(component, "sink_json_force_ascii", True)
    escape_slashes = getattr(component, "sink_json_escape_slashes", True)
    if escape_slashes:
        if date_format is not None:
            kwargs["date_format"] = date_format
        if not force_ascii:
            kwargs["force_ascii"] = False
        df.to_json(uri, orient="records", lines=lines, **kwargs)
        return
    import json as _json
    import fsspec
    records = _json.loads(df.to_json(orient="records", date_format=date_format or "epoch", force_ascii=False))
    dump = lambda obj: _json.dumps(obj, ensure_ascii=force_ascii, separators=(",", ":"))  # noqa: E731
    text = "".join(dump(r) + "\n" for r in records) if lines else dump(records)
    with fsspec.open(uri, "w", encoding="utf-8", **(storage_options or {})) as f:
        f.write(text)


def _write_dataframe(df, uri: str, fmt: str, *, compression: Optional[str] = None, storage_options: Optional[Dict[str, str]] = None, component=None):
    kwargs: Dict[str, Any] = {"storage_options": storage_options} if storage_options else {}
    if fmt == "csv":
        df.to_csv(uri, index=False, compression=compression, **_csv_write_kwargs(component), **kwargs)
    elif fmt == "jsonl":
        _write_json(df, uri, lines=True, component=component, storage_options=storage_options)
    elif fmt == "json":
        _write_json(df, uri, lines=False, component=component, storage_options=storage_options)
    elif fmt == "parquet":
        df.to_parquet(uri, compression=compression, **kwargs)
    elif fmt == "avro":
        _write_avro(df, uri, compression=compression, storage_options=storage_options)
    elif fmt == "orc":
        _write_orc(df, uri, compression=compression, storage_options=storage_options)
    else:
        raise ValueError(f"Unsupported sink_format: {fmt!r} (supported: csv, jsonl, json, parquet, avro, orc)")


# ── dataframe read dispatch (mirrors file_ingestion's own read-side format dispatch) ──────────────────────────
_SOURCE_FORMATS = ("auto", "csv", "tsv", "json", "jsonl", "parquet", "excel", "avro", "orc", "feather")


def _detect_format_from_uri(uri: str) -> str:
    lower = uri.lower()
    if lower.endswith((".gz", ".bz2", ".xz", ".zip")):
        lower = lower.rsplit(".", 1)[0]
    for ext, fmt in (
        (".csv", "csv"), (".tsv", "tsv"), (".jsonl", "jsonl"), (".ndjson", "jsonl"),
        (".json", "json"), (".parquet", "parquet"), (".pq", "parquet"),
        (".xlsx", "excel"), (".xls", "excel"), (".avro", "avro"), (".orc", "orc"),
        (".feather", "feather"), (".arrow", "feather"), (".ipc", "feather"),
    ):
        if lower.endswith(ext):
            return fmt
    raise ValueError(f"Could not auto-detect format from URI {uri!r}. Set source_format explicitly to one of: {_SOURCE_FORMATS[1:]}")


def _read_avro(uri: str, storage_options: Optional[Dict[str, str]] = None):
    import fastavro
    import fsspec
    import pandas as pd
    with fsspec.open(uri, "rb", **(storage_options or {})) as f:
        rows = list(fastavro.reader(f))
    return pd.DataFrame(rows)


def _csv_read_kwargs(component, fmt: str) -> Dict[str, Any]:
    """read_csv kwargs from the CSV options (csv/tsv sources). {} (or just the tab delimiter for tsv) when
    none are set -- the same plain pd.read_csv(uri) call as before."""
    kwargs: Dict[str, Any] = {}
    if fmt == "tsv":
        kwargs["delimiter"] = "\t"
    if component is None:
        return kwargs
    if component.csv_delimiter is not None:
        kwargs["delimiter"] = component.csv_delimiter
    if component.csv_quotechar is not None:
        kwargs["quotechar"] = component.csv_quotechar
    if component.csv_escapechar is not None:
        kwargs["escapechar"] = component.csv_escapechar
    if component.header_row != 0:
        kwargs["header"] = component.header_row
    if component.encoding is not None:
        kwargs["encoding"] = component.encoding
    if component.read_as_text:
        kwargs["dtype"] = str
        kwargs["keep_default_na"] = False
    if component.null_value is not None:
        kwargs["na_values"] = [component.null_value]
    return kwargs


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


def _read_dataframe(uri: str, fmt: str, *, component=None, storage_options: Optional[Dict[str, str]] = None):
    import pandas as pd
    if fmt == "auto":
        fmt = _detect_format_from_uri(uri)
    if fmt in ("json", "jsonl") and component is not None and getattr(component, "json_path_mappings", None):
        import fsspec
        with fsspec.open(uri, "rb", compression="infer", **(storage_options or {})) as f:
            text = f.read().decode(component.encoding or "utf-8-sig")
        lines = fmt == "jsonl"
        if not lines:
            stripped = text.lstrip("\ufeff \t\r\n")
            if stripped.startswith("{"):
                import json as _json
                try:
                    _json.loads(stripped)
                except ValueError:
                    lines = True  # several objects, one per line
        return _json_path_frame(text, component.json_path_mappings, component.collection_reference,
                                lines=lines, as_text=component.read_as_text)
    so: Dict[str, Any] = {"storage_options": storage_options} if storage_options else {}
    if fmt in ("csv", "tsv"):
        df = pd.read_csv(uri, **_csv_read_kwargs(component, fmt), **so)
        if component is not None and component.header_row is None and component.headerless_column_prefix:
            df.columns = [f"{component.headerless_column_prefix}{i}" for i in range(len(df.columns))]
        return df
    json_kwargs: Dict[str, Any] = {}
    if component is not None:
        if component.encoding is not None:
            json_kwargs["encoding"] = component.encoding
        if component.read_as_text:
            json_kwargs["dtype"] = str
    if fmt == "json":
        return pd.read_json(uri, **json_kwargs, **so)
    if fmt == "jsonl":
        return pd.read_json(uri, lines=True, **json_kwargs, **so)
    if fmt == "parquet":
        return pd.read_parquet(uri, **so)
    if fmt == "excel":
        return pd.read_excel(uri, **so)
    if fmt == "avro":
        return _read_avro(uri, storage_options)
    if fmt == "orc":
        if storage_options:
            import io
            import fsspec
            with fsspec.open(uri, "rb", **storage_options) as f:
                return pd.read_orc(io.BytesIO(f.read()))
        return pd.read_orc(uri)
    if fmt == "feather":
        return pd.read_feather(uri, **so)
    raise ValueError(f"Unsupported source_format: {fmt!r} (supported: {_SOURCE_FORMATS})")


# BEGIN warehouse table sink (inlined per component; keep copies identical -- see
# tests/test_warehouse_table_sink_drift.py. Ported verbatim from rest_api_ingestion's own `sinks: [{kind: table,
# ...}]` dict-shaped sink -- DuckDB .register() fast path, SQLAlchemy to_sql fallback, mode: upsert_on_match via
# a transactional DELETE+INSERT keyed by `match`.)
def _write_table_sink(context, df, sink: Dict[str, Any]) -> Dict[str, Any]:
    from contextlib import nullcontext
    sink_df = df.copy()
    sink_resource_key = sink.get("resource_key")
    if not sink_resource_key:
        raise ValueError("sink_table requires 'resource_key'")
    sink_table = sink.get("table")
    if not sink_table:
        raise ValueError("sink_table requires 'table'")
    sink_schema = sink.get("schema")
    sink_if_exists = sink.get("if_exists", "append")
    sink_mode = (sink.get("mode") or "").lower() or None
    sink_match: List[str] = list(sink.get("match") or [])
    if sink_mode == "upsert_on_match" and not sink_match:
        raise ValueError("sink_table mode=upsert_on_match requires 'match: [col, ...]'")

    resource = getattr(context.resources, sink_resource_key)

    def _acquire():
        if hasattr(resource, "get_connection"):
            gc = resource.get_connection()
            return gc if hasattr(gc, "__enter__") else nullcontext(gc)
        if hasattr(resource, "get_engine"):
            eng = resource.get_engine()
            return eng if hasattr(eng, "__enter__") else nullcontext(eng)
        raise ValueError(f"sink resource {sink_resource_key!r} must expose .get_connection() or .get_engine()")

    qualified = f"{sink_schema}.{sink_table}" if sink_schema else sink_table
    out: Dict[str, Any] = {}
    with _acquire() as conn:
        if hasattr(conn, "register") and hasattr(conn, "execute") and hasattr(conn, "unregister"):
            conn.register("_copy_sink_batch", sink_df)
            try:
                if sink_mode == "upsert_on_match":
                    conn.execute(f"CREATE TABLE IF NOT EXISTS {qualified} AS SELECT * FROM _copy_sink_batch WHERE 1=0")
                    match_tuple = ", ".join(sink_match)
                    conn.execute("BEGIN TRANSACTION")
                    try:
                        conn.execute(f"DELETE FROM {qualified} WHERE ({match_tuple}) IN (SELECT DISTINCT {match_tuple} FROM _copy_sink_batch)")
                        conn.execute(f"INSERT INTO {qualified} SELECT * FROM _copy_sink_batch")
                        conn.execute("COMMIT")
                    except Exception:
                        conn.execute("ROLLBACK")
                        raise
                elif sink_if_exists == "replace":
                    conn.execute(f"CREATE OR REPLACE TABLE {qualified} AS SELECT * FROM _copy_sink_batch")
                else:
                    conn.execute(f"CREATE TABLE IF NOT EXISTS {qualified} AS SELECT * FROM _copy_sink_batch WHERE 1=0")
                    conn.execute("BEGIN TRANSACTION")
                    try:
                        conn.execute(f"INSERT INTO {qualified} SELECT * FROM _copy_sink_batch")
                        conn.execute("COMMIT")
                    except Exception:
                        conn.execute("ROLLBACK")
                        raise
                out["fast_path"] = "duckdb-register"
            finally:
                try:
                    conn.unregister("_copy_sink_batch")
                except Exception:  # noqa: BLE001
                    pass
        else:
            if sink_mode == "upsert_on_match":
                from sqlalchemy import text as _sa_text
                distinct = sink_df[sink_match].drop_duplicates()
                match_tuple = ", ".join(sink_match)
                if len(distinct) > 0:
                    placeholders = ", ".join("(" + ", ".join(f":v{i}_{j}" for j in range(len(sink_match))) + ")" for i in range(len(distinct)))
                    params_sql = {}
                    for i, row in enumerate(distinct.itertuples(index=False)):
                        for j, v in enumerate(row):
                            params_sql[f"v{i}_{j}"] = v
                    tx = conn.begin() if hasattr(conn, "begin") else None
                    if tx is not None:
                        with tx as _c:
                            _c.execute(_sa_text(f"DELETE FROM {qualified} WHERE ({match_tuple}) IN ({placeholders})"), params_sql)
                            sink_df.to_sql(sink_table, _c, schema=sink_schema, if_exists="append", index=False)
                    else:
                        sink_df.to_sql(sink_table, conn, schema=sink_schema, if_exists="append", index=False)
                else:
                    sink_df.to_sql(sink_table, conn, schema=sink_schema, if_exists="append", index=False)
            else:
                sink_df.to_sql(sink_table, conn, schema=sink_schema, if_exists=sink_if_exists, index=False)
            out["fast_path"] = "sqlalchemy-to_sql"
    out["rows"] = len(sink_df)
    out["mode"] = f"upsert_on_match({','.join(sink_match)})" if sink_mode == "upsert_on_match" else sink_if_exists
    out["qualified"] = qualified
    return out
# END warehouse table sink


def _parse_utc(value: Optional[str]):
    """ISO-8601 date/datetime -> tz-aware UTC datetime (naive values are taken as UTC; 'Z' accepted)."""
    import datetime as _dt
    if value is None:
        return None
    parsed = _dt.datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_dt.timezone.utc)
    return parsed.astimezone(_dt.timezone.utc)


def _file_modified(fs, path: str):
    """A file's last-modified time as a tz-aware UTC datetime, across fsspec backends (local, memory, s3fs,
    gcsfs, adlfs report it under different names)."""
    import datetime as _dt
    value = None
    try:
        value = fs.modified(path)
    except Exception:  # noqa: BLE001 -- not every backend implements modified(); fall back to info()
        info = fs.info(path)
        for k in ("mtime", "LastModified", "last_modified", "updated", "modified", "created"):
            if info.get(k) is not None:
                value = info[k]
                break
    if value is None:
        raise ValueError(f"Could not read a modified time for {path!r} (needed by modified_after/modified_before).")
    if isinstance(value, (int, float)):
        value = _dt.datetime.fromtimestamp(value, tz=_dt.timezone.utc)
    elif isinstance(value, str):
        value = _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=_dt.timezone.utc)
    return value


_COMPRESSION_EXTS = (".gz", ".bz2", ".xz", ".zip", ".zst", ".snappy")
_SINK_EXTS = {"csv": ".csv", "jsonl": ".jsonl", "json": ".json", "parquet": ".parquet", "avro": ".avro", "orc": ".orc"}


def _glob_regex(pattern: str, question_mark: str = "exactly_one"):
    """A compiled regex for a glob pattern (relative path): '**/' = any folders (or none), '*' = any run of
    characters inside one path segment, '[...]' / '[!...]' character classes, and '?' = exactly one character
    (glob) or, with question_mark='zero_or_one', zero or one character (ADF's wildcard semantics)."""
    import re as _re
    out: List[str] = []
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
            continue
        if pattern.startswith("**", i):
            out.append(".*")
            i += 2
            continue
        c = pattern[i]
        if c == "*":
            out.append("[^/]*")
        elif c == "?":
            out.append("[^/]?" if question_mark == "zero_or_one" else "[^/]")
        elif c == "[" and pattern.find("]", i + 2) != -1:
            j = pattern.find("]", i + 2)
            cls = pattern[i + 1:j]
            if cls.startswith("!"):
                cls = "^" + cls[1:]
            out.append("[" + cls.replace("\\", "\\\\") + "]")
            i = j + 1
            continue
        else:
            out.append(_re.escape(c))
        i += 1
    return _re.compile("".join(out) + r"\Z")


def _select_matching_files(
    source_dir: str, wildcard: str, recursive: bool, opts_fn, *, wildcard_folder: Optional[str] = None,
    modified_after: Optional[str] = None, modified_before: Optional[str] = None,
    question_mark: str = "exactly_one",
):
    """The files under `source_dir` matching wildcard (inside folders matching wildcard_folder; recursively when
    `recursive`), filtered on last-modified time. Returns (fs, [(fs_path, rel_path, uri)], skipped_by_modified).
    question_mark='zero_or_one': '?' matches zero or one character, as in ADF (glob's own '?' is exactly one)."""
    import fsspec
    fs, root = fsspec.core.url_to_fs(source_dir, **(opts_fn(source_dir) or {}))
    root = root.rstrip("/")
    rel_pattern = (wildcard_folder.strip("/") + "/" if wildcard_folder else "") + ("**/" if recursive else "") + wildcard
    regex = None
    if question_mark == "zero_or_one" and "?" in rel_pattern:
        regex = _glob_regex(rel_pattern, question_mark)
        rel_pattern = rel_pattern.replace("?", "*")  # a superset; the regex keeps the real matches
    pattern = f"{root}/{rel_pattern}"
    source_scheme = source_dir.split("://", 1)[0] + "://" if "://" in source_dir else ""
    after, before = _parse_utc(modified_after), _parse_utc(modified_before)

    selected: List[tuple] = []
    skipped_by_modified = 0
    for match in sorted(fs.glob(pattern)):
        if fs.isdir(match):
            continue
        rel = match[len(root):].lstrip("/")
        if regex is not None and not regex.match(rel):
            continue
        if after is not None or before is not None:
            mtime = _file_modified(fs, match)
            if (after is not None and mtime < after) or (before is not None and mtime >= before):
                skipped_by_modified += 1
                continue
        src_uri = source_scheme + match if source_scheme else match
        selected.append((match, rel, src_uri))
    return fs, selected, skipped_by_modified


def _split_name(name: str):
    """'a.csv.gz' -> ('a', '.csv.gz'); 'a.csv' -> ('a', '.csv'); 'a' -> ('a', '')."""
    import posixpath
    stem, ext = posixpath.splitext(name)
    if ext.lower() in _COMPRESSION_EXTS:
        stem2, ext2 = posixpath.splitext(stem)
        if ext2:
            return stem2, ext2 + ext
    return stem, ext


def _flatten_names(rels: List[str], on_conflict: str, sink_dir: str) -> List[str]:
    """Destination file names for copy_behavior='flatten'. Unique base names are kept. Names shared by several
    matched files fail (on_conflict='fail') or, with on_conflict='rename', every file sharing that name gets an
    ADF-style generated unique name: '<stem>_<8 hex chars of a hash of its relative path><ext>' -- stable across
    reruns, since it depends only on the file's own path."""
    import collections
    import hashlib
    import posixpath
    names = [posixpath.basename(r) for r in rels]
    counts = collections.Counter(names)
    dupes = sorted(n for n, c in counts.items() if c > 1)
    if dupes and on_conflict != "rename":
        raise ValueError(
            f"copy_behavior='flatten' would write several files to the same name in {sink_dir}: {dupes} "
            "(set flatten_name_conflict: rename to give them unique names)"
        )
    out: List[str] = []
    for rel, name in zip(rels, names):
        if counts[name] > 1:
            stem, ext = _split_name(name)
            name = f"{stem}_{hashlib.sha1(rel.encode('utf-8')).hexdigest()[:8]}{ext}"
        out.append(name)
    clash = sorted({n for n in out if out.count(n) > 1})
    if clash:
        raise ValueError(f"copy_behavior='flatten': generated names still collide in {sink_dir}: {clash}")
    return out


def _copy_matching_files(
    source_dir: str, wildcard: str, recursive: bool, sink_dir: str,
    opts_fn, *, wildcard_folder: Optional[str] = None, copy_behavior: str = "preserve",
    modified_after: Optional[str] = None, modified_before: Optional[str] = None,
    delete_source: bool = False, merge_skip_header_rows: bool = False,
    flatten_name_conflict: str = "fail", question_mark: str = "exactly_one",
    if_exists: str = "overwrite",
) -> Dict[str, Any]:
    """copy_mode='binary' + wildcard only: binary-copies every file under `source_dir` matching `wildcard`
    (inside folders matching `wildcard_folder`, if set; recursively, if `recursive`) to `sink_dir` -- same-
    format file copy across blob/ADLS/S3/local, the common ADF "copy everything matching *.csv in this
    folder" Copy-activity shape. copy_behavior: preserve keeps the relative path, flatten writes every file
    at sink_dir's root (flatten_name_conflict: fail on duplicate names, or rename them uniquely), merge
    concatenates every file's bytes (in path order) into the one file sink_dir.
    modified_after (inclusive) / modified_before (exclusive) filter on each file's last-modified time.
    delete_source removes each source file once ALL files were copied. merge_skip_header_rows (merge only):
    keep the first file's first line (the header), drop the first line of every later file, and put a newline
    between files when one doesn't end with one.
    if_exists (checked for EVERY destination before anything is copied): overwrite (default) replaces existing
    files; fail raises FileExistsError naming them and copies / deletes nothing; skip leaves each existing
    destination (and, for a move, its source file) alone and copies the rest."""
    import fsspec
    fs, selected, skipped_by_modified, dst_uris = _plan_matching_copy(
        source_dir, wildcard, recursive, sink_dir, opts_fn, wildcard_folder=wildcard_folder,
        copy_behavior=copy_behavior, modified_after=modified_after, modified_before=modified_before,
        flatten_name_conflict=flatten_name_conflict, question_mark=question_mark,
    )
    sink_dir = sink_dir.rstrip("/")

    skipped_existing: List[str] = []
    if if_exists != "overwrite" and selected:
        existing = _existing_destinations(sorted(set(dst_uris)), opts_fn)
        if existing and if_exists == "fail":
            raise FileExistsError(_exists_message(existing))
        if existing:  # skip
            skipped_existing = existing
            keep = [i for i, d in enumerate(dst_uris) if d not in set(existing)]
            selected = [selected[i] for i in keep]
            dst_uris = [dst_uris[i] for i in keep]

    copied: List[Dict[str, Any]] = []
    if copy_behavior == "merge":
        if selected:
            with fsspec.open(sink_dir, "wb", **(opts_fn(sink_dir) or {})) as d:
                last_byte = b""  # last byte written so far (merge_skip_header_rows' newline check)
                for i, (_match, _rel, src_uri) in enumerate(selected):
                    with fsspec.open(src_uri, "rb", **(opts_fn(src_uri) or {})) as s:
                        if not merge_skip_header_rows:
                            shutil.copyfileobj(s, d)
                        else:
                            if i > 0:
                                s.readline()  # drop this file's header row (through its \n, so \r\n too)
                            first = True
                            for chunk in iter(lambda: s.read(1024 * 1024), b""):
                                if first and last_byte and last_byte != b"\n":
                                    d.write(b"\n")  # previous file had no trailing newline
                                first = False
                                d.write(chunk)
                                last_byte = chunk[-1:]
                    copied.append({"source": src_uri, "sink": sink_dir})
    else:
        for (_match, _rel, src_uri), dst_uri in zip(selected, dst_uris):
            with fsspec.open(src_uri, "rb", **(opts_fn(src_uri) or {})) as s, fsspec.open(dst_uri, "wb", **(opts_fn(dst_uri) or {})) as d:
                shutil.copyfileobj(s, d)
            copied.append({"source": src_uri, "sink": dst_uri})

    deleted = 0
    if delete_source:
        for match, _rel, _src_uri in selected:
            fs.rm(match)
            deleted += 1
    return {"copied": copied, "skipped_by_modified": skipped_by_modified, "deleted": deleted, "skipped_existing": skipped_existing}


def _plan_matching_copy(
    source_dir: str, wildcard: str, recursive: bool, sink_dir: str, opts_fn, *,
    wildcard_folder: Optional[str] = None, copy_behavior: str = "preserve",
    modified_after: Optional[str] = None, modified_before: Optional[str] = None,
    flatten_name_conflict: str = "fail", question_mark: str = "exactly_one",
):
    """The matched files and the destination URI each is written to (merge: every file -> sink_dir itself).
    Returns (fs, selected, skipped_by_modified, dst_uris), dst_uris parallel to selected."""
    fs, selected, skipped_by_modified = _select_matching_files(
        source_dir, wildcard, recursive, opts_fn, wildcard_folder=wildcard_folder,
        modified_after=modified_after, modified_before=modified_before, question_mark=question_mark,
    )
    sink_dir = sink_dir.rstrip("/")
    if copy_behavior == "merge":
        return fs, selected, skipped_by_modified, [sink_dir] * len(selected)
    rels = [rel for _m, rel, _s in selected]
    dst_rels = _flatten_names(rels, flatten_name_conflict, sink_dir) if copy_behavior == "flatten" else rels
    return fs, selected, skipped_by_modified, [f"{sink_dir}/{r}" for r in dst_rels]


def _existing_destinations(uris: List[str], opts_fn) -> List[str]:
    """The URIs in `uris` that already exist (fsspec .exists(), any filesystem)."""
    import fsspec
    out: List[str] = []
    for uri in uris:
        fs, path = fsspec.core.url_to_fs(uri, **(opts_fn(uri) or {}))
        if fs.exists(path):
            out.append(uri)
    return out


def _exists_message(existing: List[str]) -> str:
    shown = existing[:20]
    more = f" (and {len(existing) - len(shown)} more)" if len(existing) > len(shown) else ""
    return (
        f"CloudStorageCopyAssetComponent: if_exists='fail' and the destination already exists: "
        f"{', '.join(shown)}{more}. Nothing was copied, moved or deleted."
    )


def _ensure_local_parent(uri: str) -> None:
    """pandas writers need the parent folder of a local path to exist (object stores have no folders)."""
    if "://" in uri and not uri.lower().startswith(("file://", "local://")):
        return
    import fsspec
    fs, path = fsspec.core.url_to_fs(uri)
    fs.makedirs(fs._parent(path), exist_ok=True)


def _convert_matching_files(context, component, source_dir: str, sink_path: Optional[str], opts_fn) -> Dict[str, Any]:
    """copy_mode='dataframe' + wildcard: reads every matching file into a DataFrame (format per file when
    source_format is 'auto') and writes it out in sink_format. copy_behavior preserve / flatten: one output
    per input, at its relative path (preserve) or in sink_path's root (flatten), named per sink_file_naming.
    merge: every file's rows concatenated into the one file sink_path. sink_table: every file's rows are
    loaded into the table in one write."""
    import posixpath
    import pandas as pd
    fs, selected, skipped_by_modified = _select_matching_files(
        source_dir, component.wildcard or "*", component.recursive, opts_fn,
        wildcard_folder=component.wildcard_folder, modified_after=component.modified_after,
        modified_before=component.modified_before, question_mark=component.wildcard_question_mark,
    )

    def _read(src_uri):
        return _read_dataframe(src_uri, component.source_format, component=component, storage_options=opts_fn(src_uri) or None)

    outputs: List[Dict[str, Any]] = []
    total_rows = 0
    sink_result = None
    if component.sink_table or component.copy_behavior == "merge":
        frames = [_read(src_uri) for _m, _r, src_uri in selected]
        if frames:
            df = pd.concat(frames, ignore_index=True)
            total_rows = len(df)
            if component.sink_table:
                sink_result = _write_table_sink(context, df, component.sink_table)
            else:
                _ensure_local_parent(sink_path)
                _write_dataframe(df, sink_path, component.sink_format, compression=component.sink_compression, storage_options=opts_fn(sink_path) or None, component=component)
            for _m, _r, src_uri in selected:
                outputs.append({"source": src_uri, "sink": sink_path or (sink_result or {}).get("qualified")})
    else:
        sink_dir = sink_path.rstrip("/")
        rels = [rel for _m, rel, _s in selected]
        dst_rels = _flatten_names(rels, component.flatten_name_conflict, sink_dir) if component.copy_behavior == "flatten" else rels
        for (_match, _rel, src_uri), dst_rel in zip(selected, dst_rels):
            if component.sink_file_naming != "source_name":
                folder, name = posixpath.split(dst_rel)
                ext = (_SINK_EXTS[component.sink_format] if component.sink_file_naming == "sink_format_extension"
                       else component.sink_file_naming)
                name = _split_name(name)[0] + ext
                dst_rel = posixpath.join(folder, name) if folder else name
            dst_uri = f"{sink_dir}/{dst_rel}"
            _ensure_local_parent(dst_uri)
            df = _read(src_uri)
            _write_dataframe(df, dst_uri, component.sink_format, compression=component.sink_compression, storage_options=opts_fn(dst_uri) or None, component=component)
            total_rows += len(df)
            outputs.append({"source": src_uri, "sink": dst_uri, "rows": len(df)})

    deleted = 0
    if component.delete_source_after_copy:
        for match, _rel, _src_uri in selected:
            fs.rm(match)
            deleted += 1
    return {"outputs": outputs, "rows": total_rows, "skipped_by_modified": skipped_by_modified, "deleted": deleted, "sink_result": sink_result}


def _delete_source_file(uri: str, storage_options: Optional[Dict[str, str]]):
    import fsspec
    fs, path = fsspec.core.url_to_fs(uri, **(storage_options or {}))
    fs.rm(path)


def _directory_operation(operation: str, uri: str, storage_options: Optional[Dict[str, str]], *, fail_if_exists: bool = False) -> Dict[str, Any]:
    """file_operation create_directory / delete_directory / delete_directory_contents on one directory (any
    fsspec URI or local path, Windows paths included). Returns counts for the metadata."""
    import fsspec
    fs, path = fsspec.core.url_to_fs(uri, **(storage_options or {}))
    exists = fs.exists(path)
    if operation == "create_directory":
        if exists and fail_if_exists:
            raise FileExistsError(f"file_operation='create_directory': {uri} already exists (fail_if_directory_exists).")
        if not exists:
            fs.makedirs(path, exist_ok=True)
        return {"created": not exists}
    if not exists or not fs.isdir(path):
        raise FileNotFoundError(f"file_operation={operation!r}: directory {uri} does not exist.")
    entries = fs.ls(path, detail=False)
    if operation == "delete_directory":
        fs.rm(path, recursive=True)
        if fs.exists(path):  # some object stores keep an empty folder marker
            try:
                fs.rmdir(path)
            except Exception:  # noqa: BLE001
                pass
        return {"entries_deleted": len(entries), "directory_deleted": True}
    if operation == "delete_directory_contents":
        for entry in entries:
            fs.rm(entry, recursive=True)
        return {"entries_deleted": len(entries)}
    raise ValueError(f"unknown file_operation {operation!r}")


def _render_path_template(template: str, partition_key) -> str:
    """Substitute `{partition_key}` (the whole combined key, as before) AND,
    for a MultiPartitionsDefinition run, each individual dimension by name
    (e.g. `{site}`, `{date}`) from `partition_key.keys_by_dimension` -- a
    single combined-key placeholder can't address a `<site>/<date>/` layout,
    since 'dc_01' never appears verbatim in a combined key like
    '2024-01-02|dc_01'."""
    if partition_key is None:
        return template
    rendered = template.replace("{partition_key}", str(partition_key))
    keys_by_dimension = getattr(partition_key, "keys_by_dimension", None)
    if keys_by_dimension:
        for dim, value in keys_by_dimension.items():
            rendered = rendered.replace("{" + dim + "}", value)
    return rendered


def _compute_file_hash(uri: str, algorithm: str, azure_opts: Optional[Dict[str, str]]) -> str:
    import hashlib
    import fsspec

    h = hashlib.new(algorithm)
    with fsspec.open(uri, "rb", **(azure_opts or {})) as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _make_verify_manifest_check(component, asset_key: "dg.AssetKey"):
    """Optional post-copy integrity check: the manifest lists the files the
    SENDER expects to have landed and their hashes -- the obvious check for
    a file transfer ("everything in the sender's manifest arrived with the
    same hash"). Re-globs sink_path (wildcard mode) or targets it directly
    (single-file mode) rather than sharing state with the asset's own run,
    since an asset check executes as its own step."""
    cfg = component.verify_manifest
    manifest_path_template = cfg["path"]
    hash_field = cfg["hash_field"]
    file_field = cfg.get("file_field", "file")
    algorithm = cfg.get("hash_algorithm", "md5")
    blocking = bool(cfg.get("blocking", True))

    @dg.asset_check(asset=asset_key, name="verify_manifest", blocking=blocking)
    def _check(context: dg.AssetCheckExecutionContext):
        import json
        import fsspec

        partition_key = context.partition_key if context.has_partition_key else None

        def _azure_opts(uri):
            return _storage_options(component, uri)

        manifest_path = _render_path_template(manifest_path_template, partition_key)
        with fsspec.open(manifest_path, "r", **(_azure_opts(manifest_path) or {})) as f:
            manifest = json.load(f)

        sink_path = _render_path_template(component.sink_path, partition_key) if component.sink_path else None
        sink_dir = sink_path.rstrip("/") if (component.wildcard or component.wildcard_folder) and component.copy_behavior != "merge" else None

        import os as _os

        missing: List[str] = []
        mismatches: List[str] = []
        for entry in manifest:
            rel_file = entry[file_field]
            expected_hash = entry[hash_field]
            if sink_dir:
                file_uri = f"{sink_dir}/{rel_file}"
            else:
                # Single-file mode: exactly one file was ever produced (sink_path itself).
                # A manifest entry naming anything else was never produced -- missing,
                # not silently checked against sink_path regardless of its own name.
                if _os.path.basename(rel_file) != _os.path.basename(sink_path):
                    missing.append(rel_file)
                    continue
                file_uri = sink_path
            try:
                actual_hash = _compute_file_hash(file_uri, algorithm, _azure_opts(file_uri))
            except FileNotFoundError:
                missing.append(rel_file)
                continue
            if actual_hash != expected_hash:
                mismatches.append(rel_file)

        passed = not missing and not mismatches
        return dg.AssetCheckResult(
            passed=passed,
            metadata={
                "manifest_entries": len(manifest),
                "missing_files": missing,
                "hash_mismatches": mismatches,
            },
        )

    return _check


# ── Partition helper (standard across this repo's components) ─────────────────────────────────────────────────

def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("static partition requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dynamic partition requires a name")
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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


class CloudStorageCopyAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use object_store_copy_asset (create_directory: its operation='create_directory';
    delete_directory / delete_directory_contents: fsspec_delete_asset).
    A generic Copy-activity stand-in: moves data from one cloud-storage (or local) path to another, or into a
    warehouse table.

    ```yaml
    type: dagster_community_components.CloudStorageCopyAssetComponent
    attributes:
      asset_key: copy/orders_blob_to_adls
      source_path: s3://raw-bucket/orders/{partition_key}.parquet
      sink_path: abfss://landing@acct.dfs.core.windows.net/orders/{partition_key}.parquet
      partition_type: daily
      partition_start: "2024-01-01"
    ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'copy/orders_to_adls').")
    source_path: str = Field(
        description=(
            "Source fsspec URI (s3://, gs://, abfss://..., or a local/plain path). '{partition_key}' is "
            "replaced with the running partition. When `wildcard` is set, this is treated as a DIRECTORY "
            "(not a single file) that `wildcard` is matched under."
        ),
    )
    wildcard: Optional[str] = Field(
        default=None,
        description=(
            "Glob pattern (e.g. '*.csv') matched under source_path, which is then treated as a directory. "
            "copy_mode='binary': every matching file is binary-copied to the same relative path under sink_path -- "
            "the common 'copy everything matching *.csv in this folder' same-format file copy (needs sink_path). "
            "copy_mode='dataframe': every matching file is read and written in sink_format, one output file per "
            "input under sink_path (or merged / loaded into sink_table). Leave unset for the default single-file "
            "source_path -> sink_path/sink_table copy. '?' matches exactly one character unless "
            "wildcard_question_mark='zero_or_one' (ADF)."
        ),
    )
    recursive: bool = Field(
        default=False,
        description="wildcard only. Match files in subdirectories under source_path too (equivalent to a '**/' prefix on wildcard).",
    )
    wildcard_folder: Optional[str] = Field(
        default=None,
        description=(
            "Glob pattern for the FOLDERS under source_path whose files are copied (e.g. '2026-*' or "
            "'region=*/day=*'), ADF's wildcardFolderPath. Files inside matching folders are matched by `wildcard` "
            "(default '*' when only wildcard_folder is set). Same requirements as wildcard."
        ),
    )
    wildcard_question_mark: Literal["exactly_one", "zero_or_one"] = Field(
        default="exactly_one",
        description=(
            "wildcard / wildcard_folder only. What '?' matches: 'exactly_one' (default, glob's meaning) or "
            "'zero_or_one' -- ADF's wildcard meaning, so 'file?.csv' matches file.csv as well as file1.csv."
        ),
    )
    copy_behavior: Literal["preserve", "flatten", "merge"] = Field(
        default="preserve",
        description=(
            "wildcard mode only. 'preserve' (default): each file lands at the same relative path under "
            "sink_path. 'flatten': every file lands directly in sink_path's root under its own file name (two matched "
            "files sharing a name fail, unless flatten_name_conflict='rename'). 'merge': every matched file is "
            "combined, in path order, into the ONE file sink_path (binary: a plain byte concatenation -- CSVs "
            "with header rows keep each file's header, unless merge_skip_header_rows; dataframe: the rows are "
            "concatenated and written once)."
        ),
    )
    flatten_name_conflict: Literal["fail", "rename"] = Field(
        default="fail",
        description=(
            "copy_behavior='flatten' only. 'fail' (default): fail when two matched files share a file name. "
            "'rename': every file sharing a name gets an ADF-style generated unique name, "
            "'<stem>_<8 hex chars of a hash of its relative path><ext>' (e.g. data_1a2b3c4d.csv) -- stable across "
            "reruns. Files with a unique name keep it."
        ),
    )
    merge_skip_header_rows: bool = Field(
        default=False,
        description=(
            "copy_behavior='merge' only. True: header-aware merge for CSV-like text files -- keep the first "
            "file's header row, drop the first line of every later file, and insert a newline between files "
            "when a file doesn't end with one. False (default): plain byte concatenation, as before."
        ),
    )
    modified_after: Optional[str] = Field(
        default=None,
        description="wildcard mode only. Copy only files last modified at or after this ISO-8601 date/datetime (naive = UTC), ADF's modifiedDatetimeStart.",
    )
    modified_before: Optional[str] = Field(
        default=None,
        description="wildcard mode only. Copy only files last modified before this ISO-8601 date/datetime (naive = UTC, exclusive), ADF's modifiedDatetimeEnd.",
    )
    if_exists: Literal["overwrite", "fail", "skip"] = Field(
        default="overwrite",
        description=(
            "What a file copy / move does when a destination file already exists (SSIS File System Task "
            "OverwriteDestination). 'overwrite' (default, as before): replace it. 'fail': raise an error naming "
            "the existing destination(s) before writing anything -- in wildcard mode every destination is checked "
            "first, so nothing is copied, and a move deletes no source. 'skip': leave an existing destination (and, "
            "for a move, its source) alone, copy the rest, and list the skipped destinations in metadata. dry_run "
            "reports what would fail / be skipped without failing. Binary copies and moves (single file or "
            "wildcard) and single-file copy_mode='dataframe' to sink_path."
        ),
    )
    delete_source_after_copy: bool = Field(
        default=False,
        description=(
            "Delete the source file(s) once the copy succeeded (ADF's deleteFilesAfterCompletion). In wildcard "
            "mode every copied file is deleted after ALL of them were copied; files filtered out are kept."
        ),
    )
    file_operation: Literal["copy", "create_directory", "delete_directory", "delete_directory_contents"] = Field(
        default="copy",
        description=(
            "'copy' (default): copy (or move) source_path to the sink, as before. The other operations act on "
            "the directory source_path alone and need no sink (SSIS File System Task): 'create_directory' "
            "creates it with its parents (an existing one is used unless fail_if_directory_exists), "
            "'delete_directory' removes it with everything in it, 'delete_directory_contents' empties it "
            "and keeps it. A delete of a missing directory fails. Local paths (Windows ones included) and "
            "any fsspec URI."
        ),
    )
    fail_if_directory_exists: bool = Field(
        default=False,
        description="file_operation='create_directory' only: fail when the directory already exists (SSIS UseDirectoryIfExists=false).",
    )
    json_path_mappings: Optional[List[Dict[str, str]]] = Field(
        default=None,
        description=(
            "copy_mode='dataframe', JSON / JSON Lines sources only: per-column JSON paths, [{path, column}, ...] "
            "(ADF's TabularTranslator mappings). Only the mapped columns are read, in this order. A path starting "
            "with '$' (\"$['Contact']['Email']\", '$.id') is read from the document root; any other path "
            "(\"['sku']\", 'sku', 'price.amount') from the current element of collection_reference. Objects and "
            "arrays are written as JSON text; read_as_text makes every value text. Default: unset, the file is "
            "read with pandas as before."
        ),
    )
    collection_reference: Optional[str] = Field(
        default=None,
        description=(
            "With json_path_mappings: the array iterated for rows (ADF's collectionReference, e.g. \"$['orders']\"): "
            "one row per element, a document whose array is missing or empty gives no row. Unset: one row per "
            "document (a file holding a top-level array is one document per element)."
        ),
    )
    copy_mode: Literal["binary", "dataframe", "move"] = Field(
        default="binary",
        description=(
            "'move': a binary copy, then the source file(s) are deleted (the same as copy_mode='binary' with "
            "delete_source_after_copy=true; SSIS MoveFile). "
            "'binary' (default): a raw byte-stream copy, no parsing -- matches ADF's default Binary dataset "
            "type, the shape most real file-to-file Copy activities actually use. 'dataframe': read the source "
            "into a DataFrame and either write it out in a (possibly different) file format, or load it into a "
            "warehouse table via sink_table. Required (not binary) when sink_table is set, or when sink_format "
            "differs from the source's real format."
        ),
    )
    source_format: Literal["auto", "csv", "tsv", "json", "jsonl", "parquet", "excel", "avro", "orc", "feather"] = Field(
        default="auto",
        description="copy_mode='dataframe' only. 'auto' detects from source_path's extension.",
    )

    sink_path: Optional[str] = Field(
        default=None,
        description="File sink: fsspec URI ('{partition_key}' templated). Exactly one of sink_path / sink_table must be set.",
    )
    sink_format: Optional[Literal["csv", "jsonl", "json", "parquet", "avro", "orc"]] = Field(
        default=None,
        description=(
            "copy_mode='dataframe' + sink_path only (required then). Ignored for copy_mode='binary' -- bytes are "
            "written verbatim, no re-serialization. 'avro' needs fastavro (schema inferred from the DataFrame, "
            "every field nullable); 'orc' needs pyarrow."
        ),
    )
    sink_compression: Optional[str] = Field(default=None, description="copy_mode='dataframe' + sink_path only. e.g. 'gzip', 'snappy' (parquet), 'deflate'/'snappy' (avro codec), 'zstd'/'snappy' (orc).")
    sink_file_naming: str = Field(
        default="sink_format_extension",
        description=(
            "copy_mode='dataframe' + wildcard (preserve / flatten) only: how each output file is named. "
            "'sink_format_extension' (default): the source file's name with its extension (and any compression "
            "extension) replaced by sink_format's, e.g. orders.csv.gz -> orders.parquet. 'source_name': the "
            "source file's name unchanged, as ADF does when the sink dataset names no file. An extension "
            "starting with '.', e.g. '.json': the source file's extension replaced by that one instead of "
            "sink_format's, so JSON Lines output (sink_format: jsonl) can be named orders.json as ADF names it."
        ),
    )
    sink_csv_delimiter: Optional[str] = Field(default=None, description="copy_mode='dataframe', sink_format='csv' only. Column delimiter written (default ',').")
    sink_csv_quotechar: Optional[str] = Field(default=None, description="copy_mode='dataframe', sink_format='csv' only. Quote character written (default '\"').")
    sink_csv_escapechar: Optional[str] = Field(default=None, description="copy_mode='dataframe', sink_format='csv' only. Escape character written before quote/delimiter characters inside a field (default: quotes are doubled).")
    sink_csv_quote_all: bool = Field(default=False, description="copy_mode='dataframe', sink_format='csv' only. Quote every field, not just the ones that need it (ADF's quoteAllText).")
    sink_csv_header: bool = Field(default=True, description="copy_mode='dataframe', sink_format='csv' only. Write the header row (ADF's firstRowAsHeader). Default true.")
    sink_csv_line_terminator: Optional[str] = Field(default=None, description="copy_mode='dataframe', sink_format='csv' only. Row separator: 'lf', 'crlf' or 'cr' (names that survive YAML), or the literal characters. Unset: the OS default, as before.")
    sink_null_value: Optional[str] = Field(default=None, description="copy_mode='dataframe', sink_format='csv' only. Text written for null cells (default: empty), ADF's nullValue.")
    sink_encoding: Optional[str] = Field(default=None, description="copy_mode='dataframe', sink_format='csv' only. Text encoding of the written file, e.g. 'utf-8', 'utf-8-sig', 'latin-1' (default utf-8).")
    sink_json_date_format: Optional[Literal["epoch", "iso"]] = Field(default=None, description="copy_mode='dataframe', sink_format json/jsonl only. How datetimes are written: 'epoch' (milliseconds) or 'iso' (ISO-8601 strings). Unset: pandas' default, as before.")
    sink_json_force_ascii: bool = Field(default=True, description="copy_mode='dataframe', sink_format json/jsonl only. True (default, as before): non-ASCII characters are written as \\u escapes. False: written as UTF-8 text, as ADF does.")
    sink_json_escape_slashes: bool = Field(default=True, description="copy_mode='dataframe', sink_format json/jsonl only. True (default, as before): '/' is written as '\\/' (pandas' behaviour). False: '/' is written as-is, as ADF does.")

    csv_delimiter: Optional[str] = Field(default=None, description="copy_mode='dataframe', csv/tsv source only. Column delimiter (default ',' for csv, tab for tsv).")
    csv_quotechar: Optional[str] = Field(default=None, description="copy_mode='dataframe', csv/tsv source only. Quote character (pandas default '\"' when unset).")
    csv_escapechar: Optional[str] = Field(default=None, description="copy_mode='dataframe', csv/tsv source only. Escape character for quote/delimiter characters inside a field.")
    header_row: Optional[int] = Field(
        default=0,
        description="copy_mode='dataframe', csv/tsv source only. Row number holding the column names (0-indexed, default 0); null for no header row (columns come out named 0, 1, 2, ..., or per headerless_column_prefix). Same name/semantics as adls_to_database_asset's header_row.",
    )
    headerless_column_prefix: Optional[str] = Field(
        default=None,
        description="copy_mode='dataframe', csv/tsv source with header_row: null only. Name the columns '<prefix>0', '<prefix>1', ... instead of 0, 1, ...; 'Prop_' gives ADF's names for a headerless file (Prop_0, Prop_1, ...).",
    )
    encoding: Optional[str] = Field(default=None, description="copy_mode='dataframe', csv/tsv/json/jsonl source only. Text encoding of the source file, e.g. 'utf-8', 'latin-1', 'cp1252' (pandas default utf-8 when unset).")
    null_value: Optional[str] = Field(default=None, description="copy_mode='dataframe', csv/tsv source only. Cell text read as null (e.g. '\\N' or 'NULL'), ADF's nullValue.")
    read_as_text: bool = Field(
        default=False,
        description="copy_mode='dataframe', csv/tsv/json/jsonl source only. Read every column as text (no type inference), so values like '001' keep their leading zeros and 'NA' stays the string 'NA' (null_value still becomes null).",
    )
    sink_table: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Warehouse-table sink (requires copy_mode='dataframe'). Keys: resource_key (required), table "
            "(required), schema, if_exists: append|replace (default append), mode: upsert_on_match (partition-"
            "rewrite idempotent DELETE-then-INSERT keyed by match), match: [col, ...] (required for "
            "upsert_on_match). Auto-detects DuckDB's .register() fast path; falls back to SQLAlchemy to_sql. "
            "Exactly one of sink_path / sink_table must be set."
        ),
    )

    azure_account_name_env_var: Optional[str] = Field(default=None, description="Only used when source_path or sink_path is an abfs://.../abfss://... URI.", json_schema_extra={"ui:widget": "env_var"})
    azure_account_key_env_var: Optional[str] = Field(default=None, description="Only used when source_path or sink_path is an abfs://.../abfss://... URI (ignored if azure_connection_string_env_var is also set).", json_schema_extra={"ui:widget": "env_var"})
    azure_connection_string_env_var: Optional[str] = Field(default=None, description="Only used when source_path or sink_path is an abfs://.../abfss://... URI. Takes precedence over azure_account_key_env_var.", json_schema_extra={"ui:widget": "env_var"})
    azure_sas_token_env_var: Optional[str] = Field(default=None, description="Env var holding an Azure SAS token (with or without the leading '?'). Only used for abfs://.../abfss://.../az://... URIs; pair with azure_account_name_env_var.", json_schema_extra={"ui:widget": "env_var"})
    azure_tenant_id_env_var: Optional[str] = Field(default=None, description="Service principal: env var holding the Entra ID (Azure AD) tenant id. Set together with azure_client_id_env_var and azure_client_secret_env_var; only used for abfs://.../abfss://.../az://... URIs.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_id_env_var: Optional[str] = Field(default=None, description="Service principal: env var holding the application (client) id. Set together with azure_tenant_id_env_var and azure_client_secret_env_var.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_secret_env_var: Optional[str] = Field(default=None, description="Service principal: env var holding the client secret. Set together with azure_tenant_id_env_var and azure_client_id_env_var.", json_schema_extra={"ui:widget": "env_var"})
    s3_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS access key id, used for s3:// URIs (ambient AWS credentials apply when unset).", json_schema_extra={"ui:widget": "env_var"})
    s3_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS secret access key, used for s3:// URIs.", json_schema_extra={"ui:widget": "env_var"})
    s3_session_token_env_var: Optional[str] = Field(default=None, description="Optional env var holding an AWS session token (temporary credentials), used for s3:// URIs.", json_schema_extra={"ui:widget": "env_var"})

    verify_manifest: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Optional post-copy integrity check, run as a blocking/non-blocking AssetCheckResult: "
            "a manifest file (fsspec URI; '{partition_key}' and MultiPartitionKey dimension "
            "placeholders templated the same as source_path/sink_path) listing the files the "
            "sender expects to have landed and their hashes. Keys: path (required -- the "
            "manifest's own URI), hash_field (required -- the JSON key in each manifest entry "
            "holding that file's expected hash), file_field (default 'file' -- the JSON key "
            "holding the file's path, relative to sink_path's directory in wildcard mode, or "
            "matched directly against sink_path in single-file mode), hash_algorithm (default "
            "'md5', any hashlib algorithm), blocking (bool, default true). The manifest itself is "
            "a JSON list of {<file_field>: ..., <hash_field>: ...} objects. Fails if any manifest "
            "entry's file is missing from the copy, or its computed hash doesn't match."
        ),
    )

    dry_run: bool = Field(default=False, description="Log what would be copied and skip touching source/sink entirely.")

    group_name: Optional[str] = Field(default="ingestion", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-includes 'cloud-storage' if empty.")

    partition_type: Optional[str] = Field(default=None)
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying partitions definition (defaults to UTC).")
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Any] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent copies sharing the same pool name.")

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
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="before")
    @classmethod
    def _copy_mode_move(cls, data):
        """copy_mode: move is a binary copy with delete_source_after_copy."""
        if isinstance(data, dict) and data.get("copy_mode") == "move":
            data = {**data, "copy_mode": "binary", "delete_source_after_copy": True}
        return data

    @model_validator(mode="after")
    def _validate_sink_file_naming(self):
        import re as _re
        v = self.sink_file_naming
        if v not in ("sink_format_extension", "source_name") and not _re.fullmatch(r"\.[A-Za-z0-9][A-Za-z0-9._-]*", v or ""):
            raise ValueError(
                "CloudStorageCopyAssetComponent: sink_file_naming must be 'sink_format_extension', 'source_name' "
                f"or an extension starting with '.' such as '.json' (got {v!r})."
            )
        return self

    @model_validator(mode="after")
    def _validate_sink(self):
        if self.file_operation != "copy":
            if self.sink_path or self.sink_table or self.wildcard or self.wildcard_folder:
                raise ValueError(
                    f"CloudStorageCopyAssetComponent: file_operation={self.file_operation!r} acts on the directory "
                    "source_path alone; leave sink_path, sink_table, wildcard and wildcard_folder unset."
                )
            if self.if_exists != "overwrite":
                raise ValueError("CloudStorageCopyAssetComponent: if_exists needs file_operation='copy' (use fail_if_directory_exists for create_directory).")
            return self
        if self.fail_if_directory_exists:
            raise ValueError("CloudStorageCopyAssetComponent: fail_if_directory_exists needs file_operation='create_directory'.")
        if self.if_exists != "overwrite":
            if not self.sink_path:
                raise ValueError("CloudStorageCopyAssetComponent: if_exists 'fail' / 'skip' needs sink_path (a file destination, not sink_table).")
            if self.copy_mode == "dataframe" and (self.wildcard or self.wildcard_folder):
                raise ValueError("CloudStorageCopyAssetComponent: if_exists 'fail' / 'skip' is for binary copies / moves and single-file dataframe copies, not copy_mode='dataframe' with wildcard.")
        if self.json_path_mappings and self.copy_mode != "dataframe":
            raise ValueError("CloudStorageCopyAssetComponent: json_path_mappings needs copy_mode='dataframe'.")
        if self.collection_reference and not self.json_path_mappings:
            raise ValueError("CloudStorageCopyAssetComponent: collection_reference needs json_path_mappings.")
        if bool(self.sink_path) == bool(self.sink_table):
            raise ValueError("CloudStorageCopyAssetComponent: set exactly one of sink_path or sink_table.")
        if self.sink_table and self.copy_mode != "dataframe":
            raise ValueError("CloudStorageCopyAssetComponent: sink_table requires copy_mode='dataframe'.")
        if self.sink_path and self.copy_mode == "dataframe" and not self.sink_format:
            raise ValueError("CloudStorageCopyAssetComponent: copy_mode='dataframe' with sink_path requires sink_format.")
        wildcard_mode = bool(self.wildcard or self.wildcard_folder)
        if wildcard_mode and self.copy_mode == "binary" and not self.sink_path:
            raise ValueError("CloudStorageCopyAssetComponent: wildcard with copy_mode='binary' requires sink_path (not sink_table).")
        if wildcard_mode and self.sink_table and self.copy_behavior != "preserve":
            raise ValueError("CloudStorageCopyAssetComponent: copy_behavior flatten/merge needs sink_path (a sink_table always receives every file's rows).")
        if self.merge_skip_header_rows and self.copy_mode != "binary":
            raise ValueError("CloudStorageCopyAssetComponent: merge_skip_header_rows is for copy_mode='binary' (a dataframe merge writes one header on its own).")
        if not wildcard_mode:
            for name in ("modified_after", "modified_before"):
                if getattr(self, name):
                    raise ValueError(f"CloudStorageCopyAssetComponent: {name} requires wildcard (or wildcard_folder).")
            if self.copy_behavior != "preserve":
                raise ValueError("CloudStorageCopyAssetComponent: copy_behavior flatten/merge requires wildcard (or wildcard_folder).")
        if self.merge_skip_header_rows and self.copy_behavior != "merge":
            raise ValueError("CloudStorageCopyAssetComponent: merge_skip_header_rows requires copy_behavior='merge'.")
        for name in ("modified_after", "modified_before"):
            if getattr(self, name):
                try:
                    _parse_utc(getattr(self, name))
                except ValueError:
                    raise ValueError(f"CloudStorageCopyAssetComponent: {name}={getattr(self, name)!r} is not an ISO-8601 date/datetime.") from None
        sp = [self.azure_tenant_id_env_var, self.azure_client_id_env_var, self.azure_client_secret_env_var]
        if any(sp) and not all(sp):
            raise ValueError("CloudStorageCopyAssetComponent: a service principal needs all of azure_tenant_id_env_var, azure_client_id_env_var and azure_client_secret_env_var.")
        if self.verify_manifest:
            if not self.verify_manifest.get("path") or not self.verify_manifest.get("hash_field"):
                raise ValueError("CloudStorageCopyAssetComponent: verify_manifest requires 'path' and 'hash_field'.")
            if not self.sink_path:
                raise ValueError("CloudStorageCopyAssetComponent: verify_manifest requires sink_path (not sink_table).")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Cloud Storage Copy Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import warnings

        if self.file_operation == "copy":
            message = (
                "cloud_storage_copy_asset is deprecated: use object_store_copy_asset (source_url / dest_url, "
                "dest_format for conversion, dest_table + table_* for a table; see its README's migration table)."
            )
        elif self.file_operation == "create_directory":
            message = (
                "cloud_storage_copy_asset is deprecated: use object_store_copy_asset with operation: create_directory "
                "(dest_url = this source_path; fail_if_directory_exists keeps its name)."
            )
        else:
            message = (
                f"cloud_storage_copy_asset is deprecated: use fsspec_delete_asset for file_operation={self.file_operation!r} "
                "(path = this source_path, recursive: true, remove_empty_folders: true"
                + (", remove_root_folder_if_empty: true" if self.file_operation == "delete_directory" else "")
                + "; see the README's Deprecated section)."
            )
        warnings.warn(message, DeprecationWarning, stacklevel=2)
        component = self
        kinds = set(component.kinds) if component.kinds else {"cloud-storage"}
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (component.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(component.retry_policy_backoff or "fixed").upper()]),
            )

        partitions_def = _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, component.partition_dimensions,
            cron_schedule=component.partition_cron_schedule,
            cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
        )

        required_resource_keys = set()
        if component.sink_table and component.sink_table.get("resource_key"):
            required_resource_keys.add(component.sink_table["resource_key"])

        @dg.asset(
            key=dg.AssetKey(component.asset_key.split("/")),
            description=component.description or f"Copy {component.source_path} -> {component.sink_path or (component.sink_table or {}).get('table')}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=kinds,
            partitions_def=partitions_def,
            required_resource_keys=required_resource_keys or None,
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _cloud_storage_copy_asset(context: dg.AssetExecutionContext):
            raw_key = context.partition_key if context.has_partition_key else None
            source_path = _render_path_template(component.source_path, raw_key)
            sink_path = None
            if component.sink_path:
                sink_path = _render_path_template(component.sink_path, raw_key)

            if component.file_operation != "copy":
                if component.dry_run:
                    context.log.info(f"[dry_run] would {component.file_operation} {source_path}")
                    return dg.MaterializeResult(metadata={
                        "dry_run": dg.MetadataValue.bool(True),
                        "source_path": dg.MetadataValue.text(source_path),
                        "file_operation": dg.MetadataValue.text(component.file_operation),
                    })
                outcome = _directory_operation(
                    component.file_operation, source_path, _storage_options(component, source_path),
                    fail_if_exists=component.fail_if_directory_exists,
                )
                context.log.info(f"{component.file_operation} {source_path}: {outcome}")
                return dg.MaterializeResult(metadata={
                    "source_path": dg.MetadataValue.text(source_path),
                    "file_operation": dg.MetadataValue.text(component.file_operation),
                    "dry_run": dg.MetadataValue.bool(False),
                    **{k: dg.MetadataValue.int(v) if isinstance(v, int) and not isinstance(v, bool) else dg.MetadataValue.bool(v)
                       for k, v in outcome.items()},
                })

            if component.dry_run:
                target = sink_path or (component.sink_table or {}).get("table")
                if component.wildcard or component.wildcard_folder:
                    context.log.info(f"[dry_run] would copy files matching {component.wildcard or '*'!r} under {source_path} -> {target}")
                else:
                    context.log.info(f"[dry_run] would copy {source_path} -> {target}")
                dry_metadata: Dict[str, Any] = {"dry_run": dg.MetadataValue.bool(True), "source_path": dg.MetadataValue.text(source_path)}
                if component.if_exists != "overwrite":
                    # read-only: list the destinations that already exist, without failing
                    opts_fn = lambda uri: _storage_options(component, uri)  # noqa: E731
                    if component.wildcard or component.wildcard_folder:
                        _fs, _sel, _skipped, dsts = _plan_matching_copy(
                            source_path, component.wildcard or "*", component.recursive, sink_path, opts_fn,
                            wildcard_folder=component.wildcard_folder, copy_behavior=component.copy_behavior,
                            modified_after=component.modified_after, modified_before=component.modified_before,
                            flatten_name_conflict=component.flatten_name_conflict, question_mark=component.wildcard_question_mark,
                        )
                    else:
                        dsts = [sink_path]
                    existing = _existing_destinations(sorted(set(dsts)), opts_fn)
                    label = "would_fail_existing" if component.if_exists == "fail" else "would_skip_existing"
                    if existing:
                        context.log.warning(f"[dry_run] if_exists={component.if_exists!r}: {len(existing)} destination(s) already exist: {existing[:20]}")
                    dry_metadata["if_exists"] = dg.MetadataValue.text(component.if_exists)
                    dry_metadata[label] = dg.MetadataValue.json(existing[:500])
                    if component.if_exists == "fail":
                        dry_metadata["would_fail"] = dg.MetadataValue.bool(bool(existing))
                return dg.MaterializeResult(metadata=dry_metadata)

            if component.if_exists != "overwrite" and not (component.wildcard or component.wildcard_folder):
                # single-file copy / move: check the one destination before reading or writing anything
                if _existing_destinations([sink_path], lambda uri: _storage_options(component, uri)):
                    if component.if_exists == "fail":
                        raise FileExistsError(_exists_message([sink_path]))
                    context.log.info(f"if_exists='skip': {sink_path} already exists; left it (and the source) alone")
                    return dg.MaterializeResult(metadata={
                        "source_path": dg.MetadataValue.text(source_path),
                        "sink_path": dg.MetadataValue.text(sink_path),
                        "copy_mode": dg.MetadataValue.text(component.copy_mode),
                        "if_exists": dg.MetadataValue.text("skip"),
                        "skipped_existing": dg.MetadataValue.json([sink_path]),
                        "files_copied": dg.MetadataValue.int(0),
                        "dry_run": dg.MetadataValue.bool(False),
                    })

            if (component.wildcard or component.wildcard_folder) and component.copy_mode == "dataframe":
                wildcard = component.wildcard or "*"
                outcome = _convert_matching_files(context, component, source_path, sink_path, lambda uri: _storage_options(component, uri))
                outputs = outcome["outputs"]
                target = sink_path or (outcome["sink_result"] or {}).get("qualified") or (component.sink_table or {}).get("table")
                context.log.info(f"Converted {len(outputs)} file(s) matching {wildcard!r} under {source_path} -> {target} ({outcome['rows']} rows)")
                df_wc_metadata: Dict[str, Any] = {
                    "source_path": dg.MetadataValue.text(source_path),
                    "wildcard": dg.MetadataValue.text(wildcard),
                    "files_copied": dg.MetadataValue.int(len(outputs)),
                    "dagster/row_count": dg.MetadataValue.int(outcome["rows"]),
                    "num_rows": dg.MetadataValue.int(outcome["rows"]),
                    "outputs": dg.MetadataValue.json(outputs[:500]),
                    "copy_mode": dg.MetadataValue.text("dataframe"),
                    "dry_run": dg.MetadataValue.bool(False),
                }
                if sink_path:
                    df_wc_metadata["sink_path"] = dg.MetadataValue.text(sink_path)
                if outcome["sink_result"]:
                    df_wc_metadata["sink_table"] = dg.MetadataValue.text(outcome["sink_result"]["qualified"])
                    df_wc_metadata["sink_mode"] = dg.MetadataValue.text(outcome["sink_result"]["mode"])
                if component.wildcard_folder:
                    df_wc_metadata["wildcard_folder"] = dg.MetadataValue.text(component.wildcard_folder)
                if component.copy_behavior != "preserve":
                    df_wc_metadata["copy_behavior"] = dg.MetadataValue.text(component.copy_behavior)
                if component.modified_after or component.modified_before:
                    df_wc_metadata["files_skipped_by_modified"] = dg.MetadataValue.int(outcome["skipped_by_modified"])
                if component.delete_source_after_copy:
                    df_wc_metadata["files_deleted"] = dg.MetadataValue.int(outcome["deleted"])
                return dg.MaterializeResult(metadata=df_wc_metadata)

            if component.wildcard or component.wildcard_folder:
                wildcard = component.wildcard or "*"
                outcome = _copy_matching_files(
                    source_path, wildcard, component.recursive, sink_path,
                    lambda uri: _storage_options(component, uri),
                    wildcard_folder=component.wildcard_folder, copy_behavior=component.copy_behavior,
                    merge_skip_header_rows=component.merge_skip_header_rows,
                    modified_after=component.modified_after, modified_before=component.modified_before,
                    delete_source=component.delete_source_after_copy,
                    flatten_name_conflict=component.flatten_name_conflict,
                    question_mark=component.wildcard_question_mark,
                    if_exists=component.if_exists,
                )
                copied = outcome["copied"]
                context.log.info(f"Copied {len(copied)} file(s) matching {wildcard!r} under {source_path} -> {sink_path} ({component.copy_behavior})")
                wc_metadata: Dict[str, Any] = {
                    "source_path": dg.MetadataValue.text(source_path),
                    "sink_path": dg.MetadataValue.text(sink_path),
                    "wildcard": dg.MetadataValue.text(wildcard),
                    "files_copied": dg.MetadataValue.int(len(copied)),
                    "copy_mode": dg.MetadataValue.text("binary"),
                    "dry_run": dg.MetadataValue.bool(False),
                }
                if component.wildcard_folder:
                    wc_metadata["wildcard_folder"] = dg.MetadataValue.text(component.wildcard_folder)
                if component.copy_behavior != "preserve":
                    wc_metadata["copy_behavior"] = dg.MetadataValue.text(component.copy_behavior)
                if component.modified_after or component.modified_before:
                    wc_metadata["files_skipped_by_modified"] = dg.MetadataValue.int(outcome["skipped_by_modified"])
                if component.delete_source_after_copy:
                    wc_metadata["files_deleted"] = dg.MetadataValue.int(outcome["deleted"])
                if component.if_exists != "overwrite":
                    wc_metadata["if_exists"] = dg.MetadataValue.text(component.if_exists)
                    wc_metadata["skipped_existing"] = dg.MetadataValue.json(outcome["skipped_existing"][:500])
                    wc_metadata["files_skipped_existing"] = dg.MetadataValue.int(len(outcome["skipped_existing"]))
                return dg.MaterializeResult(metadata=wc_metadata)

            if component.copy_mode == "binary":
                import fsspec
                src_opts = _storage_options(component, source_path)
                sink_opts = _storage_options(component, sink_path)
                with fsspec.open(source_path, "rb", **src_opts) as src, fsspec.open(sink_path, "wb", **sink_opts) as dst:
                    bytes_copied = shutil.copyfileobj(src, dst) or 0
                    try:
                        bytes_copied = dst.tell()
                    except Exception:  # noqa: BLE001
                        bytes_copied = 0
                context.log.info(f"Copied {source_path} -> {sink_path} ({bytes_copied} bytes, binary)")
                bin_metadata: Dict[str, Any] = {
                    "source_path": dg.MetadataValue.text(source_path),
                    "sink_path": dg.MetadataValue.text(sink_path),
                    "bytes_copied": dg.MetadataValue.int(bytes_copied),
                    "copy_mode": dg.MetadataValue.text("binary"),
                    "dry_run": dg.MetadataValue.bool(False),
                }
                if component.delete_source_after_copy:
                    _delete_source_file(source_path, src_opts)
                    bin_metadata["source_deleted"] = dg.MetadataValue.bool(True)
                return dg.MaterializeResult(metadata=bin_metadata)

            # copy_mode == "dataframe"
            df = _read_dataframe(source_path, component.source_format, component=component, storage_options=_storage_options(component, source_path) or None)
            metadata: Dict[str, Any] = {
                "source_path": dg.MetadataValue.text(source_path),
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "num_rows": dg.MetadataValue.int(len(df)),
                "num_columns": dg.MetadataValue.int(len(df.columns)),
                "copy_mode": dg.MetadataValue.text("dataframe"),
                "dry_run": dg.MetadataValue.bool(False),
            }
            if component.sink_table:
                sink_result = _write_table_sink(context, df, component.sink_table)
                context.log.info(f"sink -> {sink_result['qualified']} ({sink_result['fast_path']}, {sink_result['mode']}, {sink_result['rows']} rows)")
                metadata.update({
                    "sink_table": dg.MetadataValue.text(sink_result["qualified"]),
                    "sink_rows": dg.MetadataValue.int(sink_result["rows"]),
                    "sink_mode": dg.MetadataValue.text(sink_result["mode"]),
                })
            else:
                sink_opts = _storage_options(component, sink_path) or None
                _write_dataframe(df, sink_path, component.sink_format, compression=component.sink_compression, storage_options=sink_opts, component=component)
                context.log.info(f"Wrote {len(df)} rows to {sink_path} ({component.sink_format})")
                metadata["sink_path"] = dg.MetadataValue.text(sink_path)
            if component.delete_source_after_copy:
                _delete_source_file(source_path, _storage_options(component, source_path))
                metadata["source_deleted"] = dg.MetadataValue.bool(True)
            return dg.MaterializeResult(metadata=metadata)

        check_defs = []
        if component.verify_manifest:
            check_defs.append(_make_verify_manifest_check(component, dg.AssetKey(component.asset_key.split("/"))))

        return dg.Definitions(assets=[_cloud_storage_copy_asset], asset_checks=check_defs or None)
