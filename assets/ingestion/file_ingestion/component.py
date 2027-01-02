"""CSV File Ingestion Asset Component."""

from typing import Any, Dict, List, Literal, Optional, Union
import dagster as dg
import pandas as pd
from pathlib import Path
from datetime import datetime
from dagster import (
    BackfillPolicy,
    Component,
    Resolvable,
    Model,
    Definitions,
    AssetExecutionContext,
    ComponentLoadContext,
    AssetKey,
    asset,
    Output,
    MetadataValue,
)
from pydantic import Field



# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


_TEMPLATE_FIELD_RE = None  # built lazily inside helper to avoid module-import cost


def _parse_template_fields(template: str) -> List[str]:
    """Pull `{field}` placeholders out of a Python format-string template.

    `"s3://{bucket}/{key}"` → `["bucket", "key"]`. Used by `from_run_config`
    to construct a Pydantic Config class whose fields match the template.
    """
    import re
    global _TEMPLATE_FIELD_RE
    if _TEMPLATE_FIELD_RE is None:
        _TEMPLATE_FIELD_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*)(?::[^}]*)?\}")
    seen, ordered = set(), []
    for m in _TEMPLATE_FIELD_RE.finditer(template):
        name = m.group(1)
        if name not in seen:
            seen.add(name)
            ordered.append(name)
    return ordered


def _resolve_paths_from_upstream(
    upstream_value: Any,
    dict_key: Optional[str],
    dict_keys: Optional[List[str]],
    dict_key_pattern: Optional[str],
) -> List[tuple]:
    """Resolve paths from an upstream asset value (a dict[filename, path]).

    Returns a list of (source_key, file_path) tuples — source_key is the
    dict key that produced this path (useful for the `_source_file` column
    in `concat_with_source` mode).

    Validation: upstream must be a dict; the selector must match at least
    one entry; missing keys raise clearly so users find typos fast.
    """
    if not isinstance(upstream_value, dict):
        raise TypeError(
            f"from_upstream expects upstream asset value to be a dict, "
            f"got {type(upstream_value).__name__}. "
            f"Use an upstream like `archive_fetcher` that emits "
            f"{{filename: absolute_path}}."
        )
    if dict_key is not None:
        if dict_key not in upstream_value:
            available = sorted(upstream_value.keys())
            raise KeyError(
                f"from_upstream.dict_key={dict_key!r} not found in upstream. "
                f"Available keys: {available}"
            )
        return [(dict_key, upstream_value[dict_key])]
    if dict_keys is not None:
        missing = [k for k in dict_keys if k not in upstream_value]
        if missing:
            raise KeyError(
                f"from_upstream.dict_keys missing from upstream: {missing}. "
                f"Available keys: {sorted(upstream_value.keys())}"
            )
        return [(k, upstream_value[k]) for k in dict_keys]
    if dict_key_pattern is not None:
        from fnmatch import fnmatch
        matched = [(k, v) for k, v in upstream_value.items() if fnmatch(k, dict_key_pattern)]
        if not matched:
            raise KeyError(
                f"from_upstream.dict_key_pattern={dict_key_pattern!r} matched "
                f"nothing in upstream. Available keys: {sorted(upstream_value.keys())}"
            )
        return matched
    raise ValueError(
        "from_upstream requires one of: dict_key, dict_keys, dict_key_pattern"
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


_SUPPORTED_FORMATS = ("auto", "csv", "tsv", "json", "jsonl", "parquet", "excel", "avro", "orc", "feather", "fixed_width")


def _detect_format_from_uri(uri: str) -> str:
    """Pick a reader from a URI's extension. Strips compound `.gz`/`.bz2`,
    and an http(s) URL's query string/fragment (e.g. ".csv?token=abc")."""
    lower = uri.lower()
    for sep in ("?", "#"):
        if sep in lower:
            lower = lower.split(sep, 1)[0]
    if lower.endswith((".gz", ".bz2", ".xz", ".zip")):
        lower = lower.rsplit(".", 1)[0]
    for ext, fmt in (
        (".csv", "csv"),
        (".tsv", "tsv"),
        (".jsonl", "jsonl"),
        (".ndjson", "jsonl"),
        (".json", "json"),
        (".parquet", "parquet"),
        (".pq", "parquet"),
        (".xlsx", "excel"),
        (".xls", "excel"),
        (".avro", "avro"),
        (".orc", "orc"),
        (".feather", "feather"),
        (".arrow", "feather"),
        (".ipc", "feather"),
        # Fixed-width can't be auto-detected by extension; users must set explicitly.
    ):
        if lower.endswith(ext):
            return fmt
    raise ValueError(
        f"Could not auto-detect format from URI {uri!r}. "
        f"Set `format:` explicitly to one of: {_SUPPORTED_FORMATS[1:]}"
    )


def _read_avro(uri: str, columns_to_read, storage_options: Optional[Dict[str, str]] = None) -> pd.DataFrame:
    """Read an Avro file (local path or fsspec URI) into a pandas DataFrame.

    Requires `fastavro` (and the matching fsspec driver for remote URIs:
    s3fs / gcsfs / adlfs). The file's writer-side schema is whatever the
    producer (e.g., Event Hubs Capture) wrote — we just decode records.
    """
    import fastavro
    import fsspec

    with fsspec.open(uri, "rb", **(storage_options or {})) as f:
        reader = fastavro.reader(f)
        rows = list(reader)
    df = pd.DataFrame(rows)
    if columns_to_read:
        # Match pandas behavior: keep only requested columns, error if missing.
        missing = set(columns_to_read) - set(df.columns)
        if missing:
            raise KeyError(f"columns_to_read missing from Avro file: {sorted(missing)}")
        df = df[list(columns_to_read)]
    return df


def _read_file(uri: str, fmt: str, *, delimiter: str, encoding: str,
               skip_rows: int, header_row: Optional[int],
               columns_to_read, dtype_mapping, parse_dates,
               fixed_width_colspecs=None, fixed_width_names=None,
               storage_options: Optional[Dict[str, str]] = None) -> pd.DataFrame:
    """Dispatch to the right pandas reader based on `fmt`.

    `storage_options`, when set (an abfs://.../abfss://... URI with explicit Azure credential env
    vars configured -- see azure_account_name_env_var/azure_account_key_env_var/
    azure_connection_string_env_var), is passed straight through to every pandas reader that
    accepts it (all of them do, for a remote/fsspec-resolvable URI) and to fsspec.open for Avro.
    None for every other scheme -- ambient fsspec credential discovery applies then, unchanged."""
    opts = {"storage_options": storage_options} if storage_options else {}
    if fmt == "auto":
        fmt = _detect_format_from_uri(uri)
    if fmt == "csv":
        return pd.read_csv(uri, delimiter=delimiter, encoding=encoding,
                           skiprows=skip_rows, header=header_row,
                           usecols=columns_to_read, dtype=dtype_mapping,
                           parse_dates=parse_dates, **opts)
    if fmt == "tsv":
        return pd.read_csv(uri, delimiter="\t", encoding=encoding,
                           skiprows=skip_rows, header=header_row,
                           usecols=columns_to_read, dtype=dtype_mapping,
                           parse_dates=parse_dates, **opts)
    if fmt == "json":
        return pd.read_json(uri, encoding=encoding, **opts)
    if fmt == "jsonl":
        return pd.read_json(uri, lines=True, encoding=encoding, **opts)
    if fmt == "parquet":
        # Parquet doesn't take encoding/delimiter; columns_to_read maps to `columns`.
        return pd.read_parquet(uri, columns=columns_to_read, **opts)
    if fmt == "excel":
        return pd.read_excel(uri, skiprows=skip_rows, header=header_row,
                             usecols=columns_to_read, dtype=dtype_mapping,
                             parse_dates=parse_dates, **opts)
    if fmt == "avro":
        return _read_avro(uri, columns_to_read, storage_options=storage_options)
    if fmt == "orc":
        # ORC = the Hadoop/Hive columnar format. pyarrow.orc is the reader;
        # pandas has had read_orc since 1.5. Use pandas directly so we
        # consistently return a DataFrame.
        return pd.read_orc(uri, columns=columns_to_read, **opts)
    if fmt == "feather":
        # Apache Arrow IPC / Feather v2. Fastest format for pandas↔pyarrow
        # round-trips. pandas.read_feather supports remote URIs via pyarrow.
        return pd.read_feather(uri, columns=columns_to_read, **opts)
    if fmt == "fixed_width":
        # Mainframe-style fixed-width text. Pass colspecs/names via the
        # component's `fixed_width_colspecs` and `fixed_width_names` fields.
        return _read_fixed_width(uri, encoding=encoding, skip_rows=skip_rows,
                                 columns_to_read=columns_to_read,
                                 colspecs=fixed_width_colspecs,
                                 names=fixed_width_names,
                                 header_row=header_row,
                                 storage_options=storage_options)
    raise ValueError(f"Unsupported format: {fmt!r} (supported: {_SUPPORTED_FORMATS})")


def _read_fixed_width(uri: str, *, encoding: str, skip_rows: int, columns_to_read,
                      colspecs, names, header_row: Optional[int],
                      storage_options: Optional[Dict[str, str]] = None) -> pd.DataFrame:
    """Read a fixed-width text file (mainframe-style).

    `colspecs` is a list of `(start, end)` tuples (0-indexed, exclusive `end`)
    or the special string `"infer"`. `names` is the column-name list when
    there's no header row. Configured via the component's
    `fixed_width_colspecs` and `fixed_width_names` fields — passed through
    here from the build_defs closure.
    """
    opts = {"storage_options": storage_options} if storage_options else {}
    return pd.read_fwf(
        uri,
        colspecs=colspecs if colspecs is not None else "infer",
        names=names,
        header=header_row,
        skiprows=skip_rows,
        encoding=encoding,
        usecols=columns_to_read,
        **opts,
    )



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


# BEGIN http auth headers (inlined per component; keep copies identical -- see
# tests/test_http_url_source.py. Pandas forwards `storage_options` straight through
# as request headers for an http://.../https://... URI (see
# pandas.io.common.get_handle's `urllib.request.Request(filepath_or_buffer,
# headers=storage_options)`) -- so the dict this returns IS the headers dict, not a
# nested fsspec-style storage_options shape the way the Azure/remote-filesystem
# schemes above use. Built only when http_auth_type is 'basic' or 'bearer'; returns
# None for a non-HTTP(S) URI or auth_type='none' (unauthenticated requests go
# through unchanged, same as before this field existed).
def _http_auth_headers(uri: str, *, auth_type: str = "none", username_env_var=None, password_env_var=None, token_env_var=None) -> Optional[Dict[str, str]]:
    if not uri.lower().startswith(("http://", "https://")):
        return None
    if auth_type == "none":
        return None
    if auth_type == "basic":
        if not (username_env_var and password_env_var):
            raise ValueError("http_auth_type='basic' requires http_auth_username_env_var + http_auth_password_env_var.")
        import base64
        creds = f"{_require_env(username_env_var)}:{_require_env(password_env_var)}".encode()
        return {"Authorization": f"Basic {base64.b64encode(creds).decode()}"}
    if auth_type == "bearer":
        if not token_env_var:
            raise ValueError("http_auth_type='bearer' requires http_auth_token_env_var.")
        return {"Authorization": f"Bearer {_require_env(token_env_var)}"}
    raise ValueError(f"unknown http_auth_type: {auth_type!r}")
# END http auth headers


# ── newest published file + local download cache ─────────────────────────────────────────────
def _is_http(uri: str) -> bool:
    return str(uri).lower().startswith(("http://", "https://"))


def _is_remote(uri: str) -> bool:
    return "://" in str(uri) and not str(uri).lower().startswith("file://")


def _http_exists(url: str, headers: Optional[Dict[str, str]] = None, timeout: float = 30) -> bool:
    """HEAD the URL; a 2xx means it is published. CDNs that hide missing files (CloudFront in front of a
    private bucket answers 403) count as missing."""
    import urllib.error
    import urllib.request

    req = urllib.request.Request(url, method="HEAD", headers=dict(headers or {}))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310 -- the configured source URL
            return 200 <= r.status < 300
    except urllib.error.HTTPError:
        return False


def _step_back(dt: datetime, step: str, n: int) -> datetime:
    from datetime import timedelta

    if step == "day":
        return dt - timedelta(days=n)
    month = dt.month - 1 - n
    year = dt.year + month // 12
    return dt.replace(year=year, month=month % 12 + 1, day=1)


def _newest_file(pattern: str, mode: str, *, storage_options=None, probe_step: str = "month", probe_limit: int = 12,
                 now: Optional[datetime] = None) -> str:
    """The newest file for `pattern`.

    mode 'modified' / 'name': `pattern` is an fsspec glob (local path, s3://, gs://, abfss://, ...); the match
    with the latest modification time / the greatest name wins. Not for http(s), which can't be listed.
    mode 'date_probe': `pattern` holds strftime codes (`.../yellow_tripdata_%Y-%m.parquet`); tries today's date,
    then one `probe_step` (month or day) further back each time, up to `probe_limit` steps, and returns the first
    that exists (HEAD for http(s), exists() otherwise). Fits sources that publish one file per period with a lag."""
    if mode == "date_probe":
        now = now or datetime.utcnow()
        tried = []
        for i in range(int(probe_limit) + 1):
            candidate = _step_back(now, probe_step, i).strftime(pattern)
            if candidate in tried:
                continue
            tried.append(candidate)
            if _is_http(candidate):
                if _http_exists(candidate, headers=storage_options):
                    return candidate
            else:
                import fsspec

                fs, path = fsspec.core.url_to_fs(candidate, **(storage_options or {}))
                if fs.exists(path):
                    return candidate
        raise FileNotFoundError(f"file_ingestion: no published file for {pattern!r} in the last {probe_limit} {probe_step}(s); tried {tried}")
    if _is_http(pattern):
        raise ValueError("file_ingestion: newest_file 'modified' / 'name' needs a listable store (local, s3://, gs://, ...); "
                         "for an http(s) source use newest_file: date_probe with strftime codes in file_path.")
    import fsspec

    fs, path = fsspec.core.url_to_fs(pattern, **(storage_options or {}))
    matches = [m for m in fs.glob(path) if not fs.isdir(m)]
    if not matches:
        raise FileNotFoundError(f"file_ingestion: no file matches {pattern!r}")
    if mode == "name":
        best = max(matches)
    else:
        def _mtime(m):
            info = fs.info(m)
            v = info.get("mtime") or info.get("LastModified") or info.get("last_modified") or info.get("updated") or info.get("created") or 0
            if hasattr(v, "timestamp"):
                return v.timestamp()
            try:
                return float(v)
            except (TypeError, ValueError):
                return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        best = max(matches, key=_mtime)
    protocol = pattern.split("://", 1)[0] if "://" in pattern else None
    return f"{protocol}://{best}" if protocol and "://" not in best else best


def _cached_download(uri: str, cache_dir: str, *, storage_options=None) -> str:
    """Download a remote file once into `cache_dir` (keyed by URL) and return the local path; later reads of the
    same URL use the local copy. For published files that don't change once released (and sources such as the
    NYC TLC trip-data CDN, which throttles or blocks repeated remote reads)."""
    import hashlib
    import os

    os.makedirs(cache_dir, exist_ok=True)
    name = str(uri).split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1] or "file"
    local = os.path.join(cache_dir, f"{hashlib.sha256(str(uri).encode()).hexdigest()[:16]}-{name}")
    if os.path.exists(local) and os.path.getsize(local) > 0:
        return local
    tmp = local + ".part"
    if _is_http(uri):
        import shutil
        import urllib.request

        req = urllib.request.Request(uri, headers=dict(storage_options or {}))
        with urllib.request.urlopen(req, timeout=300) as r, open(tmp, "wb") as f:  # noqa: S310
            shutil.copyfileobj(r, f)
    else:
        import fsspec

        with fsspec.open(uri, "rb", **(storage_options or {})) as src, open(tmp, "wb") as f:
            while True:
                chunk = src.read(1 << 20)
                if not chunk:
                    break
                f.write(chunk)
    os.replace(tmp, local)
    return local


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


# BEGIN preview-safe metadata (inlined per component; keep copies identical — see tests/test_preview_safe_metadata_drift.py)
def _safe_preview_markdown(df, preview_rows: int, max_cell_chars: int = 200) -> str:
    """Row-sample/head to preview_rows, then truncate every cell's text representation to
    max_cell_chars before rendering to markdown. Without this, a text/content column embeds a
    document's FULL text in materialization metadata -- confirmed real: a single large page's
    full body alone pushed a Dagster+ materialization event past its 5 MB per-event limit,
    failing the run. Truncation happens on the already-sampled rows only (cheap)."""
    sample = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)

    def _truncate(v):
        s = "" if v is None else str(v)
        return s if len(s) <= max_cell_chars else s[:max_cell_chars] + "…"

    sample = sample.map(_truncate) if hasattr(sample, "map") else sample.applymap(_truncate)
    return sample.to_markdown(index=False)
# END preview-safe metadata


# BEGIN file-name-field helper (inlined per file reader; keep copies identical)
def _file_name_value(path, fmt):
    """The source file's name as Alteryx 'Output File Name as Field' gives it: full_path (absolute
    for a local file), name (with extension) or stem (without extension)."""
    import os as _os

    path = _os.fspath(path) if not isinstance(path, str) else path
    if fmt == "full_path":
        return path if "://" in path else _os.path.abspath(path)
    name = path[max(path.rfind("/"), path.rfind("\\")) + 1:]
    if fmt == "name":
        return name
    if fmt == "stem":
        return _os.path.splitext(name)[0]
    raise ValueError(f"file_name_format must be full_path, name or stem (got {fmt!r}).")
# END file-name-field helper


class FileIngestionComponent(Component, Model, Resolvable):
    """
    Unified tabular-file ingestion. Reads CSV / TSV / JSON / JSONL / Parquet
    / Excel into a pandas DataFrame.

    Three input modes (mutually exclusive — set exactly one):
      - `file_path:` — a fixed local path, fsspec URI (s3://, gs://, …), or
        http(s):// URL (see `http_auth_type` for an authenticated URL)
      - `from_upstream:` — resolve path(s) from an upstream asset's dict value
      - `from_run_config:` — resolve a URI from sensor-injected RunConfig,
        with optional `{partition_key}` interpolation for dynamic-partition flows.

    Backward-compatible replacement for `csv_file_ingestion` — that component
    is kept as an alias but new projects should use this one.
    """

    asset_name: str = Field(description="Name of the asset")
    format: str = Field(
        default="auto",
        description=(
            "File format: 'auto' (detect from extension), 'csv', 'tsv', "
            "'json' (one object/array per file), 'jsonl' (one JSON object "
            "per line — also accepts .ndjson), 'parquet', 'excel'. "
            "Default 'auto' inspects the URI's extension."
        ),
    )
    file_path: Optional[str] = Field(
        default=None,
        description=(
            "Path to the CSV file to ingest — a local path, fsspec URI "
            "(s3://, gs://, abfss://, …), or an http(s):// URL. Mutually "
            "exclusive with `from_upstream` — set exactly one."
        ),
    )
    from_upstream: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Read the file path(s) from an upstream asset's runtime value, "
            "rather than hardcoding `file_path`. The upstream asset must "
            "return a `dict[filename, absolute_path]` — e.g., what "
            "`archive_fetcher` emits.\n\n"
            "Shape:\n"
            "  {asset: <upstream_asset_key>, dict_key: \"movies.csv\"}\n"
            "      — pick one entry by its dict key → single file → one DataFrame.\n"
            "  {asset: <upstream_asset_key>, dict_keys: [\"a.csv\", \"b.csv\"], combine: concat}\n"
            "      — pick several entries → concatenate row-wise into one DataFrame.\n"
            "  {asset: <upstream_asset_key>, dict_key_pattern: \"*.csv\", combine: concat}\n"
            "      — glob (fnmatch) over dict keys → concatenate.\n\n"
            "`combine` accepts: 'concat' (default — pd.concat rows) or "
            "'concat_with_source' (concat + adds a `_source_file` column "
            "naming the originating dict key)."
        ),
    )
    from_run_config: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Read the file path from RunConfig injected by a sensor or "
            "schedule, rather than hardcoding `file_path`. The sensor "
            "passes a `config` dict whose fields get interpolated into "
            "a URI template.\n\n"
            "Shape:\n"
            "  {uri_template: \"s3://{bucket}/{key}\"}\n"
            "      — `{bucket}` and `{key}` become required RunConfig fields. "
            "      The sensor sets them per RunRequest; the asset reads "
            "      `pd.read_csv(s3://<bucket>/<key>)` at runtime.\n\n"
            "  {uri_template: \"{path}\"}\n"
            "      — single-field shape; sensor passes one `path` string.\n\n"
            "Works with any URI fsspec supports (s3://, gs://, az://, "
            "file://, plus bare local paths). Auth uses fsspec's ambient "
            "credential discovery (or the azure_*_env_var fields below for "
            "an explicit Azure credential)."
        ),
    )
    azure_account_name_env_var: Optional[str] = Field(
        default=None,
        description="Only used when file_path (or the resolved from_upstream/from_run_config URI) is an abfs://.../abfss://... URI.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    azure_account_key_env_var: Optional[str] = Field(
        default=None,
        description="Only used when the resolved URI is an abfs://.../abfss://... URI (ignored if azure_connection_string_env_var is also set).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    azure_connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Only used when the resolved URI is an abfs://.../abfss://... URI. Takes precedence over azure_account_key_env_var.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    http_auth_type: Literal["none", "basic", "bearer"] = Field(
        default="none",
        description=(
            "Auth for an http:// or https:// file_path (or resolved "
            "from_upstream/from_run_config URI). 'basic' requires "
            "http_auth_username_env_var + http_auth_password_env_var; "
            "'bearer' requires http_auth_token_env_var. Ignored for "
            "non-HTTP(S) URIs. 'none' (default) makes an unauthenticated "
            "request, same as before this field existed."
        ),
    )
    http_auth_username_env_var: Optional[str] = Field(default=None, description="Required for http_auth_type='basic'.", json_schema_extra={"ui:widget": "env_var"})
    http_auth_password_env_var: Optional[str] = Field(default=None, description="Required for http_auth_type='basic'.", json_schema_extra={"ui:widget": "env_var"})
    http_auth_token_env_var: Optional[str] = Field(default=None, description="Required for http_auth_type='bearer'.", json_schema_extra={"ui:widget": "env_var"})
    description: Optional[str] = Field(
        default="",
        description="Description of the asset"
    )
    group_name: Optional[str] = Field(
        default="",
        description="Asset group name for organization"
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).",
    )

    # CSV Reading Options
    file_name_field: Optional[str] = Field(
        default=None,
        description=(
            "Add a column with this name holding the source file's name (Alteryx 'Output File Name "
            "as Field'); file_name_format sets its form. Default unset: no column."
        ),
    )
    file_name_format: Literal["full_path", "name", "stem"] = Field(
        default="name",
        description=(
            "With file_name_field: full_path (absolute path), name (default, file name with "
            "extension) or stem (file name without extension)."
        ),
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. file_path is in a bucket of that kind. Default: the machine's own sign-in.")
    delimiter: str = Field(
        default=",",
        description="CSV delimiter character"
    )
    encoding: str = Field(
        default="utf-8",
        description="File encoding"
    )
    skip_rows: int = Field(
        default=0,
        description="Number of rows to skip at the start"
    )
    header_row: Optional[int] = Field(
        default=0,
        description="Row number to use as column names (0-indexed, None for no header)"
    )

    # Data Processing Options
    columns_to_read: Optional[Union[str, int]] = Field(
        default="",
        description="Comma-separated list of column names to read (empty = all columns)"
    )
    dtype_mapping: Optional[str] = Field(
        default="",
        description="Column type mappings as JSON string, e.g. {\"col1\": \"int64\", \"col2\": \"float64\"}"
    )
    parse_dates: Optional[str] = Field(
        default="",
        description="Comma-separated list of columns to parse as dates"
    )

    # Output Options
    newest_file: Literal["none", "modified", "name", "date_probe"] = Field(
        default="none",
        description=(
            "file_path mode: read the newest published file instead of one fixed path. 'modified' / 'name': "
            "file_path is a glob (local, s3://, gs://, abfss://...; e.g. 's3://bucket/exports/orders_*.csv') and "
            "the match with the latest modification time / greatest name is read. 'date_probe': file_path holds "
            "strftime codes (e.g. 'https://example.com/trip-data/yellow_tripdata_%Y-%m.parquet'); the component "
            "tries today's date, then steps back (newest_probe_step) up to newest_probe_limit times, and reads the "
            "first file that exists (HEAD request for http(s), which can't be listed). 'none' (default): file_path "
            "as given."
        ),
    )
    newest_probe_step: Literal["month", "day"] = Field(default="month", description="newest_file: date_probe -- step back one month (default) or one day per try.")
    newest_probe_limit: int = Field(default=12, description="newest_file: date_probe -- how many steps back to try before failing.")
    download_cache_dir: Optional[str] = Field(
        default=None,
        description=(
            "Download a remote file_path (http(s), s3://, gs://, ...) once into this local directory, keyed by URL, "
            "and read the local copy on later runs instead of fetching it again. For published files that never "
            "change once released. Some sources block repeated remote reads (the NYC TLC trip-data CDN does), so "
            "set this for them. Unset (default): read remotely every run. On Dagster+ Serverless the directory "
            "only lasts for the run."
        ),
    )
    cache_to_parquet: bool = Field(
        default=False,
        description="Whether to cache the data to a parquet file for better performance"
    )
    parquet_path: Optional[str] = Field(
        default="",
        description="Path where parquet cache will be stored (auto-generated if empty)"
    )

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a preview of the output data in metadata (first 5 rows as markdown table). Used by builder UIs to render asset shape without warehouse access."
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )

    fixed_width_colspecs: Optional[List[List[int]]] = Field(
        default=None,
        description=(
            "For `format: fixed_width` only — list of [start, end] character "
            "positions (0-indexed, exclusive end) per column. Example for a "
            "mainframe COBOL layout:\n"
            "  fixed_width_colspecs:\n"
            "    - [0, 10]      # 10-char customer ID\n"
            "    - [10, 40]     # 30-char name\n"
            "    - [40, 48]     # 8-char date (YYYYMMDD)\n"
            "    - [48, 58]     # 10-char amount with decimals\n"
            "If omitted, pandas attempts to auto-infer column boundaries from "
            "whitespace in the first row (usually unreliable for tight EBCDIC "
            "layouts — set this explicitly)."
        ),
    )

    fixed_width_names: Optional[List[str]] = Field(
        default=None,
        description=(
            "For `format: fixed_width` only — column names list. Required "
            "unless the file has a header row (then set `header_row: 0`)."
        ),
    )

    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

    partition_type: Optional[str] = Field(

        default=None,

        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', or None for unpartitioned. With a partition type set, the partition key is exposed via context.partition_key for use in filtering / templating.",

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

        description="Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is set.",

    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset -- only applies "
            "to the 'fixed file_path' mode (file_path set, no sensor/upstream "
            "config). 'single_run' materializes an entire backfill range in one "
            "run (reads and concatenates one file per partition in the range, "
            "including per-partition parquet caching if cache_to_parquet is "
            "set). 'multi_run' launches one run per partition (optionally "
            "capped via backfill_policy_max_partitions_per_run). Leave unset "
            "for Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )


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




    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current date partition key.",
    )

    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='File Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions for the CSV ingestion asset."""

        # Capture fields for closure
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        file_path = self.file_path
        azure_account_name_env_var = self.azure_account_name_env_var
        azure_account_key_env_var = self.azure_account_key_env_var
        azure_connection_string_env_var = self.azure_connection_string_env_var
        http_auth_type = self.http_auth_type
        http_auth_username_env_var = self.http_auth_username_env_var
        http_auth_password_env_var = self.http_auth_password_env_var
        http_auth_token_env_var = self.http_auth_token_env_var
        newest_file = self.newest_file or "none"
        newest_probe_step = self.newest_probe_step
        newest_probe_limit = self.newest_probe_limit
        download_cache_dir = self.download_cache_dir

        def _storage_options_for(uri: str) -> Optional[Dict[str, str]]:
            azure_opts = _azure_storage_options(
                uri, account_name_env_var=azure_account_name_env_var,
                account_key_env_var=azure_account_key_env_var,
                connection_string_env_var=azure_connection_string_env_var,
            )
            if azure_opts is not None:
                return azure_opts
            if "://" in uri and _bucket_options(uri):
                return _bucket_options(uri)
            return _http_auth_headers(
                uri, auth_type=http_auth_type,
                username_env_var=http_auth_username_env_var,
                password_env_var=http_auth_password_env_var,
                token_env_var=http_auth_token_env_var,
            )
        file_format = (self.format or "auto").lower()
        if file_format not in _SUPPORTED_FORMATS:
            raise ValueError(
                f"{asset_name}: format must be one of {_SUPPORTED_FORMATS}, "
                f"got {file_format!r}"
            )

        # Fixed-width passthrough config (only used when format=fixed_width)
        fw_colspecs = (
            [tuple(c) for c in self.fixed_width_colspecs]
            if self.fixed_width_colspecs else None
        )
        fw_names = list(self.fixed_width_names) if self.fixed_width_names else None

        # Validate exactly one of: file_path | from_upstream | from_run_config
        from_upstream_cfg = self.from_upstream or {}
        from_run_config_cfg = self.from_run_config or {}
        upstream_asset_key = from_upstream_cfg.get("asset") if from_upstream_cfg else None
        dict_key = from_upstream_cfg.get("dict_key") if from_upstream_cfg else None
        dict_keys = from_upstream_cfg.get("dict_keys") if from_upstream_cfg else None
        dict_key_pattern = from_upstream_cfg.get("dict_key_pattern") if from_upstream_cfg else None
        combine_mode = (from_upstream_cfg.get("combine") or "concat") if from_upstream_cfg else "concat"
        run_config_uri_template = from_run_config_cfg.get("uri_template") if from_run_config_cfg else None

        _modes_set = sum(bool(x) for x in (file_path, upstream_asset_key, run_config_uri_template))
        if _modes_set != 1:
            raise ValueError(
                f"{asset_name}: must set exactly one of "
                "`file_path` / `from_upstream` / `from_run_config` "
                f"(got {_modes_set} set)."
            )
        if upstream_asset_key:
            _selectors_set = sum(x is not None for x in (dict_key, dict_keys, dict_key_pattern))
            if _selectors_set != 1:
                raise ValueError(
                    "from_upstream requires exactly one of: dict_key, dict_keys, "
                    f"dict_key_pattern (got {_selectors_set} set)"
                )
            if combine_mode not in ("concat", "concat_with_source"):
                raise ValueError(
                    f"from_upstream.combine must be 'concat' or 'concat_with_source', "
                    f"got {combine_mode!r}"
                )
        if run_config_uri_template:
            _tpl_fields = _parse_template_fields(run_config_uri_template)
            if not _tpl_fields:
                raise ValueError(
                    f"from_run_config.uri_template must contain at least one "
                    f"`{{field}}` placeholder, got {run_config_uri_template!r}."
                )

        description = self.description
        group_name = self.group_name or None
        delimiter = self.delimiter
        encoding = self.encoding
        skip_rows = self.skip_rows
        header_row = self.header_row
        cache_to_parquet = self.cache_to_parquet
        parquet_path = self.parquet_path
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        # Parse column list
        columns_to_read = None
        if self.columns_to_read:
            columns_to_read = [c.strip() for c in self.columns_to_read.split(",")]

        # Parse dtype mapping
        dtype_mapping = None
        if self.dtype_mapping:
            import json
            try:
                dtype_mapping = json.loads(self.dtype_mapping)
            except json.JSONDecodeError:
                pass

        # Parse date columns
        parse_dates = None
        if self.parse_dates:
            parse_dates = [c.strip() for c in self.parse_dates.split(",")]

        # Infer kinds from component name if not explicitly set
        _comp_name = "csv_file_ingestion"  # component directory name
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "s3": "s3", "adls": "azure", "azure": "azure", "gcs": "gcp",
            "google": "gcp", "databricks": "databricks", "dbt": "dbt",
            "kafka": "kafka", "mongodb": "mongodb", "redis": "redis",
            "neo4j": "neo4j", "elasticsearch": "elasticsearch", "pinecone": "pinecone",
            "chromadb": "chromadb", "pgvector": "postgres",
        }
        _inferred_kinds = self.kinds or []
        if not _inferred_kinds:
            _comp_lower = asset_name.lower()
            for keyword, kind in _kind_map.items():
                if keyword in _comp_lower:
                    _inferred_kinds.append(kind)
            if not _inferred_kinds:
                _inferred_kinds = ["python"]

        # Build combined tags: user tags + kind tags
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        # Build freshness policy
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []
        column_lineage = self.column_lineage if hasattr(self, 'column_lineage') else None


        # Build partition definition (auto-generated; supports daily, weekly,


        # monthly, hourly partitions out of the box).
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)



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




        # --- Branch A0: from_run_config — read URI from sensor-injected RunConfig ---
        if run_config_uri_template:
            from dagster import Config
            from pydantic import create_model

            _tpl_fields = _parse_template_fields(run_config_uri_template)
            # `partition_key` is sourced from context, not RunConfig — exclude it
            # from the generated Config class.
            _config_fields = [f for f in _tpl_fields if f != "partition_key"]
            _IngestRunConfig = create_model(
                f"{asset_name.title().replace('_', '')}RunConfig",
                __base__=Config,
                **{f: (str, ...) for f in _config_fields},
            )

            @asset(
                retry_policy=_retry_policy,
                partitions_def=partitions_def,
                key=AssetKey.from_user_string(asset_name),
                description=description or f"CSV data from runtime URI (template: {run_config_uri_template})",
                owners=owners,
                tags=_all_tags,
                freshness_policy=_freshness_policy,
                group_name=group_name,
                metadata={
                    "uri_template": run_config_uri_template,
                    "config_fields": MetadataValue.json(_tpl_fields),
                    "delimiter": delimiter,
                    "encoding": encoding,
                },
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
                required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            )
            def csv_ingestion_asset(context: AssetExecutionContext, config: _IngestRunConfig):
                """Asset that reads a file from a runtime-injected URI.

                `{partition_key}` in the template resolves to context.partition_key
                (when the asset is partitioned). Other `{field}` placeholders
                come from the sensor-injected RunConfig.
                """
                _sign_in_to_buckets(context, self.bucket_resource_key)
                if _column_lineage_md:
                    context.add_output_metadata(_column_lineage_md)
                _bindings = dict(config.model_dump())
                if "partition_key" in _tpl_fields:
                    if not context.has_partition_key:
                        raise ValueError(
                            "uri_template uses {partition_key} but this asset "
                            "is not partitioned. Set partition_type: dynamic "
                            "(or another partition type) on the asset."
                        )
                    _bindings["partition_key"] = context.partition_key
                uri = run_config_uri_template.format(**_bindings)
                context.log.info(
                    f"Reading file (format={file_format}) from URI {uri} "
                    f"(template: {run_config_uri_template!r}, bindings: {_bindings})"
                )
                df = _read_file(
                    uri, file_format,
                    delimiter=delimiter, encoding=encoding,
                    skip_rows=skip_rows, header_row=header_row,
                    columns_to_read=columns_to_read, dtype_mapping=dtype_mapping,
                    parse_dates=parse_dates,
                    fixed_width_colspecs=fw_colspecs, fixed_width_names=fw_names,
                    storage_options=_storage_options_for(uri),
                )
                if self.file_name_field:
                    df[self.file_name_field] = _file_name_value(uri, self.file_name_format)
                meta = {
                    "row_count": int(len(df)),
                    "column_count": int(len(df.columns)),
                    "resolved_uri": uri,
                    "format": file_format,
                    "columns": df.columns.tolist(),
                }
                if include_preview and len(df) > 0:
                    meta["preview"] = MetadataValue.md(_safe_preview_markdown(df, preview_rows))
                return Output(value=df, metadata=meta)

            return Definitions(assets=[csv_ingestion_asset])

        # --- Branch A: from_upstream — read paths from an upstream asset's dict ---
        if upstream_asset_key:
            from dagster import AssetIn

            @asset(
                retry_policy=_retry_policy,
                partitions_def=partitions_def,
                key=AssetKey.from_user_string(asset_name),
                description=description or f"CSV data from upstream {upstream_asset_key}",
                owners=owners,
                tags=_all_tags,
                freshness_policy=_freshness_policy,
                group_name=group_name,
                metadata={
                    "upstream_asset": upstream_asset_key,
                    "delimiter": delimiter,
                    "encoding": encoding,
                    "from_upstream_selector": (
                        f"dict_key={dict_key!r}" if dict_key is not None
                        else f"dict_keys={dict_keys!r}" if dict_keys is not None
                        else f"dict_key_pattern={dict_key_pattern!r}"
                    ),
                },
                ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
                required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            )
            def csv_ingestion_asset(context: AssetExecutionContext, upstream):
                """Asset that reads CSV file(s) from paths resolved against an upstream dict."""
                _sign_in_to_buckets(context, self.bucket_resource_key)
                if _column_lineage_md:
                    context.add_output_metadata(_column_lineage_md)
                resolved = _resolve_paths_from_upstream(
                    upstream, dict_key, dict_keys, dict_key_pattern
                )
                context.log.info(
                    f"Resolved {len(resolved)} file(s) from {upstream_asset_key}: "
                    f"{[k for k, _ in resolved]}"
                )
                dfs: List[pd.DataFrame] = []
                for source_key, p in resolved:
                    context.log.info(f"  reading {source_key} → {p}")
                    df_part = _read_file(
                        p, file_format,
                        delimiter=delimiter, encoding=encoding,
                        skip_rows=skip_rows, header_row=header_row,
                        columns_to_read=columns_to_read, dtype_mapping=dtype_mapping,
                        parse_dates=parse_dates,
                        storage_options=_storage_options_for(str(p)),
                    )
                    if combine_mode == "concat_with_source":
                        df_part = df_part.assign(_source_file=source_key)
                    if self.file_name_field:
                        df_part[self.file_name_field] = _file_name_value(str(p), self.file_name_format)
                    dfs.append(df_part)
                df = pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
                context.log.info(f"Loaded {len(df)} rows × {len(df.columns)} cols total")
                meta = {
                    "row_count": int(len(df)),
                    "column_count": int(len(df.columns)),
                    "source_files": MetadataValue.json(
                        {k: str(p) for k, p in resolved}
                    ),
                    "columns": df.columns.tolist(),
                }
                if include_preview and len(df) > 0:
                    meta["preview"] = MetadataValue.md(_safe_preview_markdown(df, preview_rows))
                return Output(value=df, metadata=meta)

            return Definitions(assets=[csv_ingestion_asset])

        # --- Branch B: file_path — fixed path on disk (existing behavior) ---
        assert file_path is not None  # validated above

        # backfill_policy only applies to this branch (fixed file_path) --
        # the sensor-driven and from_upstream branches above resolve paths
        # from per-run injected config / an upstream dict, not a uniform
        # date/key-templated path, so a single_run range doesn't generalize
        # the same way there; left unwired for those two.
        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        @asset(retry_policy=_retry_policy, partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description or f"CSV data from {file_path}",
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            metadata={
                "source_file": file_path,
                "delimiter": delimiter,
                "encoding": encoding,
            },
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
        )
        def csv_ingestion_asset(context: AssetExecutionContext):
            """Asset that ingests CSV file into a pandas DataFrame."""
            _sign_in_to_buckets(context, self.bucket_resource_key)

            # Partition key(s) this call must process: a normal tick gives
            # exactly one; a single_run backfill gives the whole range.
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            partition_keys = [None]
            if context.has_partition_key or context.has_partition_key_range:
                partition_keys = list(context.partition_keys)

            def _resolve_path(partition_key):
                """Support partitioned file paths with a {partition_date} placeholder
                (e.g. /data/sales_{partition_date}.csv -> /data/sales_2024-01-01.csv),
                independent of whether the key also uses {partition_key} -- static/
                dynamic partition keys aren't dates, so that substitution must not
                depend on the date parse succeeding."""
                if partition_key is None:
                    context.log.info("Reading CSV (non-partitioned)")
                    return file_path
                context.log.info(f"Reading CSV for partition {partition_key}")
                partitioned_file_path = file_path
                try:
                    partition_date = datetime.strptime(partition_key, "%Y-%m-%d")
                    if "{partition_date}" in file_path:
                        partitioned_file_path = file_path.replace(
                            "{partition_date}", partition_date.strftime("%Y-%m-%d")
                        )
                        context.log.info(f"Using partitioned file path: {partitioned_file_path}")
                        return partitioned_file_path
                except ValueError:
                    context.log.warning(
                        f"Could not parse partition key '{partition_key}' as date, "
                        "using original file path"
                    )
                if "{partition_key}" in file_path:
                    partitioned_file_path = file_path.replace("{partition_key}", partition_key)
                    context.log.info(f"Using partitioned file path: {partitioned_file_path}")
                return partitioned_file_path

            _final_paths: Dict[Any, str] = {}

            def _final_path(partition_key):
                """_resolve_path, then newest_file (pick the newest published file) and download_cache_dir (read
                a local copy of a remote file). Resolved once per partition key."""
                if partition_key in _final_paths:
                    return _final_paths[partition_key]
                path = _resolve_path(partition_key)
                if newest_file != "none":
                    path = _newest_file(path, newest_file, storage_options=_storage_options_for(path),
                                        probe_step=newest_probe_step, probe_limit=newest_probe_limit)
                    context.log.info(f"newest_file={newest_file}: reading {path}")
                    context.add_output_metadata({"source_file_resolved": MetadataValue.text(path)})
                if download_cache_dir and _is_remote(path):
                    local = _cached_download(path, download_cache_dir, storage_options=_storage_options_for(path))
                    context.log.info(f"download_cache_dir: {path} -> {local}")
                    path = local
                _final_paths[partition_key] = path
                return path

            def _read_one(partition_key):
                partitioned_file_path = _final_path(partition_key)

                # Check if we should use cached parquet
                if cache_to_parquet:
                    cache_path = parquet_path or f"{partitioned_file_path}.parquet"
                    cache_file = Path(cache_path)
                    source_file = Path(partitioned_file_path)
                    if cache_file.exists() and cache_file.stat().st_mtime > source_file.stat().st_mtime:
                        context.log.info(f"Loading from parquet cache: {cache_path}")
                        return pd.read_parquet(cache_path)

                context.log.info(f"Reading file (format={file_format}): {partitioned_file_path}")
                try:
                    df = _read_file(
                        partitioned_file_path, file_format,
                        delimiter=delimiter, encoding=encoding,
                        skip_rows=skip_rows, header_row=header_row,
                        columns_to_read=columns_to_read, dtype_mapping=dtype_mapping,
                        parse_dates=parse_dates,
                        fixed_width_colspecs=fw_colspecs, fixed_width_names=fw_names,
                        storage_options=_storage_options_for(partitioned_file_path),
                    )
                    context.log.info(f"Loaded {len(df)} rows, {len(df.columns)} columns")
                    if cache_to_parquet:
                        cache_path = parquet_path or f"{partitioned_file_path}.parquet"
                        context.log.info(f"Caching to parquet: {cache_path}")
                        df.to_parquet(cache_path, index=False)
                    return df
                except FileNotFoundError:
                    context.log.warning(
                        f"file_ingestion: source file not found at {partitioned_file_path!r}. "
                        "Returning empty DataFrame so downstream chain can still materialize."
                    )
                    return pd.DataFrame()
                except pd.errors.EmptyDataError:
                    context.log.error(f"CSV file is empty: {partitioned_file_path}")
                    raise
                except Exception as e:
                    context.log.error(f"Error reading CSV file: {str(e)}")
                    raise

            def _read_one_named(partition_key):
                _df = _read_one(partition_key)
                if self.file_name_field and len(_df.columns):
                    _df[self.file_name_field] = _file_name_value(_final_path(partition_key), self.file_name_format)
                return _df

            dfs = [_read_one_named(pk) for pk in partition_keys]
            df = pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]

            context.log.info(f"Columns: {list(df.columns)}")
            context.log.info(f"Memory usage: {df.memory_usage(deep=True).sum() / 1024 / 1024:.2f} MB")

            # Add row count metadata. Cast numpy scalars to native Python
            # types so Dagster's event log serializer can handle them.
            context.add_output_metadata({
                "dagster/row_count": int(len(df)),
                "num_rows": int(len(df)),
                "num_columns": int(len(df.columns)),
                "columns": list(df.columns),
                "memory_mb": float(df.memory_usage(deep=True).sum()) / 1024 / 1024,
            })

            if include_preview and len(df) > 0:
                return Output(
                    value=df,
                    metadata={
                        "dagster/row_count": len(df),
                        "row_count": len(df),
                        "columns": df.columns.tolist(),
                        "preview": MetadataValue.md(_safe_preview_markdown(df, preview_rows))
                    }
                )
            else:
                return df

        return Definitions(assets=[csv_ingestion_asset])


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
