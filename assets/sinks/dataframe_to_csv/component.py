"""DataframeToCsv Component.

Write a DataFrame asset to a CSV file.
"""
import os
from typing import Annotated, Any, Dict, List, Optional, Union
from typing import Literal

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import BeforeValidator, Field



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

def _str_list_item(v):
    """A column/group name can be a numeric-looking YAML scalar (e.g. a column
    literally named 2024). Dagster's Resolver builds its own validation model
    straight from the field's type annotation and checks the raw YAML/templated
    value against THAT first -- a plain List[str] annotation would reject a bare
    int right there, before this class's own model_validator ever runs (same
    root cause documented on soda_check's `variables` field). Attaching the
    str-ification to the annotation itself (BeforeValidator), instead of a
    class-level model_validator, makes it run as part of that first pass too.
    """
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    return v


_StrList = Annotated[List[str], BeforeValidator(_str_list_item)]



class _PartitionKeyContext:
    """Delegates to the real context but pins ONE key of a backfill range as the partition key."""

    def __init__(self, context, key):
        self._ctx = context
        self._key = key

    def __getattr__(self, name):
        return getattr(self._ctx, name)

    @property
    def has_partition_key(self):
        return True

    @property
    def partition_key(self):
        return self._key

    @property
    def has_partition_key_range(self):
        return False

    @property
    def partition_keys(self):
        return [self._key]


def _path_is_partition_templated(path):
    """True when path has a {placeholder} other than {run_id} / ${ENV_VAR}."""
    import re

    return bool(re.search(r"(?<!\$)\{(?!run_id\})", path or ""))


def _query_source_table(context, source_table, connection_url_env_var, partition_filter_column):
    """Warehouse-query mode: query `source_table` directly via SQLAlchemy
    instead of reading an upstream asset's DataFrame through an IO manager --
    for exporting a dbt/warehouse table that has no DataFrame-returning
    Dagster asset of its own.

    Filters server-side (`WHERE {partition_filter_column} = :pk`, the VALUE
    parameterized, not string-interpolated -- `source_table`/
    `partition_filter_column` are trusted component config, not per-run
    input, so only the run-varying partition key value needs parameterizing)
    when the run has exactly one partition key. For a backfill range (several
    partition keys in one run), no filter is applied here -- the whole table
    is fetched and the caller's existing partition_date_column/
    partition_static_column client-side filtering splits it per key instead,
    same as the upstream-asset mode already does.
    """
    import sqlalchemy
    from dagster import EnvVar

    db_url = EnvVar(connection_url_env_var).get_value()
    if not db_url:
        raise ValueError(f"{connection_url_env_var} is not set.")
    engine = sqlalchemy.create_engine(db_url)
    try:
        if partition_filter_column and context.has_partition_key:
            pk = context.partition_key
            pk_value = pk.keys_by_dimension.get("date", str(pk)) if hasattr(pk, "keys_by_dimension") else str(pk)
            query = sqlalchemy.text(f"SELECT * FROM {source_table} WHERE {partition_filter_column} = :pk")
            context.log.info(f"Querying {source_table} filtered to {partition_filter_column} = {pk_value!r}")
            return pd.read_sql(query, engine, params={"pk": pk_value})
        context.log.info(f"Querying {source_table} (no single partition key to filter on)")
        return pd.read_sql(f"SELECT * FROM {source_table}", engine)
    finally:
        engine.dispose()


def _write_each_partition_key(context, upstream, write_one, can_split_rows):
    """Run ``write_one`` once per partition key of a single_run/multi_run backfill range.

    A path templated on the partition key must produce one file per key. The
    upstream value for the range is either a ``{partition_key: DataFrame}`` dict
    (what a partition-aware IO manager hands an asset consuming a range) -- sliced
    per key here -- or one frame spanning the range, which is only splittable
    when the component filters rows per key (``can_split_rows``).
    """
    if not isinstance(upstream, dict) and not can_split_rows:
        raise ValueError(
            "A backfill range (backfill_policy) with a path templated on the partition key needs "
            "either a per-partition upstream (dict of DataFrames per partition key) or "
            "partition_date_column/partition_static_column to split rows per key; "
            "otherwise every key's file would receive the whole range."
        )
    metas = []
    for _k in context.partition_keys:
        _piece = upstream[_k] if isinstance(upstream, dict) and _k in upstream else upstream
        _res = write_one(_PartitionKeyContext(context, _k), _piece)
        metas.append(dict(_res.metadata or {}))
    merged = dict(metas[-1])
    for _name in ("row_count", "dagster/row_count"):
        if all(_name in _m for _m in metas):
            merged[_name] = MetadataValue.int(sum(int(getattr(_m[_name], "value", _m[_name])) for _m in metas))
    merged["partition_keys_written"] = MetadataValue.int(len(metas))
    return merged



# BEGIN file-name-from-field helper (inlined per writer: dataframe_to_csv / _excel / _parquet; keep copies identical)
def _file_name_for_value(path, value, mode):
    """The file one value of the file-name field goes to (Alteryx "Take File/Table Name From Field").

    full_path: the value is the whole path. replace_name: the value replaces the file name, keeping
    the directory (and the extension, when the value has none). prefix / suffix: the value goes
    before the file name / between the name and its extension."""
    if mode == "full_path":
        return os.path.expandvars(value)
    cut = max(path.rfind("/"), path.rfind("\\")) + 1
    directory, name = path[:cut], path[cut:]
    stem, ext = os.path.splitext(name)
    if mode == "replace_name":
        new_name = value if os.path.splitext(value)[1] else value + ext
    elif mode == "prefix":
        new_name = value + name
    elif mode == "suffix":
        new_name = stem + value + ext
    else:
        raise ValueError(f"file_name_mode must be full_path, replace_name, prefix or suffix (got {mode!r}).")
    return directory + new_name


def _split_by_file_name_field(frame, path, field, mode, keep_field):
    """[(file path, rows)] in first-appearance order: one file per value of `field`."""
    if field not in frame.columns:
        raise ValueError(f"file_name_from_field: column {field!r} is not in the DataFrame.")
    pieces = []
    for value, rows in frame.groupby(field, dropna=False, sort=False):
        value = value[0] if isinstance(value, tuple) else value
        value = "" if pd.isna(value) else str(value)
        pieces.append((_file_name_for_value(path, value, mode), rows if keep_field else rows.drop(columns=[field])))
    return pieces


def _merge_file_results(results, paths):
    """One MaterializeResult for several files written by the file-name field."""
    rows = 0
    for res in results:
        md = dict(getattr(res, "metadata", None) or {})
        v = md.get("dagster/row_count", md.get("row_count"))
        rows += int(getattr(v, "value", v) or 0)
    return MaterializeResult(metadata={
        "row_count": MetadataValue.int(rows),
        "dagster/row_count": MetadataValue.int(rows),
        "file_count": MetadataValue.int(len(paths)),
        "file_path": MetadataValue.path(paths[0] if paths else ""),
        "file_paths": MetadataValue.json(list(paths)),
    })
# END file-name-from-field helper


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class DataframeToCsvComponent(Component, Model, Resolvable):
    """Write a DataFrame to a CSV file."""

    asset_name: Optional[str] = Field(
        default=None,
        description="Output Dagster asset name. Required unless `exports:` is set (mutually exclusive with it).",
    )
    exports: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "One component instance, N export assets: a list of per-export overrides, each "
            "applied on top of this instance's own field values. Each entry requires at least "
            "`asset_name`, `file_path`, and one of `upstream_asset_key`/`source_table`. Mutually "
            "exclusive with the top-level `asset_name` (single-export mode)."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame. Mutually exclusive with `source_table` -- set exactly one.",
    )
    source_table: Optional[str] = Field(
        default=None,
        description=(
            "Fully-qualified warehouse table to query directly (e.g. 'ANALYTICS.PUBLIC.ORDERS'), "
            "instead of reading an upstream asset's DataFrame through an IO manager. Mutually "
            "exclusive with `upstream_asset_key` -- for exporting a dbt/warehouse table that has no "
            "DataFrame-returning Dagster asset of its own. Requires `connection_url_env_var`."
        ),
    )
    connection_url_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a SQLAlchemy URL. Required (and only used) when `source_table` is set.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    partition_filter_column: Optional[str] = Field(
        default=None,
        description=(
            "Only used with `source_table`. Column filtered via `WHERE {partition_filter_column} = "
            "<partition_key>` (parameterized, not string-interpolated) when the run has a single "
            "partition key -- pushes the filter into SQL instead of fetching the whole table. For a "
            "multi-axis partition key, the 'date' dimension is used. For a backfill range (several "
            "partition keys in one run), this filter is NOT applied -- the whole table is fetched and "
            "the existing `partition_date_column`/`partition_static_column` client-side filtering "
            "(the same logic the upstream-asset mode already uses) splits it per key instead."
        ),
    )
    file_path: Optional[str] = Field(
        default=None,
        description=(
            "Destination file path or fsspec URI. Local paths "
            "(`/tmp/out.csv`) and remote URIs (`s3://bucket/out.csv`, "
            "`gs://bucket/out.csv`, `az://container/out.csv`) both work — "
            "pandas' `to_csv()` accepts fsspec URIs natively when the "
            "matching driver (`s3fs` / `gcsfs` / `adlfs`) is installed. "
            "Supports env-var substitution (e.g. `${OUTPUT_DIR}/results.csv`) "
            "and opt-in placeholders substituted at materialization time: "
            "`{partition_key}` (stringified `context.partition_key`), "
            "`{run_id}` (`context.run.run_id`), and — for "
            "`MultiPartitionKey` — any axis name as `{<dim>}` (e.g. "
            "`{date}`, `{customer}`). Legacy placeholders "
            "`{partition_date}` / `{partition_date_next}` remain "
            "supported for daily-partitioned assets."
        )
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. file_path is in a bucket of that kind. storage_options go before it. Default: the machine's own sign-in.")
    delimiter: str = Field(
        default=",",
        description=(
            "Column delimiter. An empty string writes a single-column frame as is: one value per "
            "line, no quoting and no delimiter (Alteryx 'Delimiter: \\0', for flat text output)."
        ),
    )
    header: bool = Field(
        default=True,
        description="Write the column names as the first line (default true; false = Alteryx 'First Row Contains Field Names' unchecked).",
    )
    line_terminator: Optional[str] = Field(
        default=None,
        description=(
            "Line ending, e.g. \"\\n\" or \"\\r\\n\". Default unset: pandas' "
            "default (os.linesep for a local file)."
        ),
    )
    include_index: bool = Field(default=False, description="Include row index in output")
    encoding: str = Field(default="utf-8", description="File encoding")
    storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Optional fsspec storage options forwarded to pandas' `to_csv()` "
            "for cloud writes. Example: `{key: '...', secret: '...'}` for S3, "
            "or `{token: 'anon'}` for public GCS. Env-var-backed secrets belong "
            "in the ambient environment (AWS_ACCESS_KEY_ID / etc.) — this field "
            "is for non-secret knobs (endpoint_url, region, anon)."
        ),
    )
    columns: Optional[_StrList] = Field(
        default=None, description="Subset of columns to write. If None, all columns are written."
    )
    file_name_from_field: Optional[str] = Field(
        default=None,
        description=(
            "Write one file per value of this column (Alteryx 'Take File/Table Name From Field'). "
            "How the value builds each file's path is set by file_name_mode. Default unset: one file."
        ),
    )
    file_name_mode: Literal["full_path", "replace_name", "prefix", "suffix"] = Field(
        default="replace_name",
        description=(
            "With file_name_from_field: full_path = the value is the whole path; replace_name "
            "(default) = the value replaces file_path's file name, keeping its directory (and its "
            "extension when the value has none); prefix = value + file name; suffix = file name + "
            "value, before the extension."
        ),
    )
    keep_file_name_field: bool = Field(
        default=True,
        description=(
            "With file_name_from_field: keep that column in the written files (default true). "
            "false leaves it out (Alteryx 'Keep Field in Output' unchecked)."
        ),
    )
    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the DataFrame about to be written, in "
            "metadata, so builder UIs can show 'what's being sunk' without "
            "warehouse access."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows in the preview when include_preview_metadata=True. Random "
            "sample if len > 10x preview_rows; else head."
        ),
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned",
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
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current date partition key.",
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
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'.",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id').",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in ONE run: the upstream frame "
            "(loaded once, spanning the whole range) is filtered to every partition "
            "key in the range via partition_date_column/partition_static_column and "
            "written together. 'multi_run' launches one run per partition (optionally "
            "capped via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. Requires a partition-range-aware IO manager "
            "for the upstream asset (e.g. a DB-table IO manager with partition_expr "
            "set) -- a generic filesystem IO manager cannot persist/load a single_run "
            "output spanning multiple partitions and raises a clear error at "
            "materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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
    automation_condition: Optional[Any] = Field(
        default=None,
        description=(
            "AutomationCondition for this asset. In YAML, write as a Jinja "
            "template against the dg namespace, e.g. "
            "'{{ dg.AutomationCondition.eager() }}' — Dagster's component "
            "loader resolves it to the actual AutomationCondition object. "
            "Useful when this sink's upstream is a multi-asset with sparse "
            "per-partition materialization (only fires for partitions the "
            "upstream actually emitted)."
        ),
    )


    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on failure. Defines a RetryPolicy when set.",
    )

    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )

    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_description(cls) -> str:
        return "Write a DataFrame to a CSV file."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe To Csv', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        """Dispatch to single-export or collection mode -- mutually exclusive,
        same convention as sql_transform's asset_name/sql vs transforms:."""
        has_single = bool(self.asset_name)
        has_collection = bool(self.exports)
        if has_single and has_collection:
            raise ValueError("Set either asset_name (single export) or exports: (several exports), not both.")
        if not has_single and not has_collection:
            raise ValueError("Set either asset_name (single export) or exports: (several exports).")

        if not has_collection:
            return self._build_single_defs(load_context)

        defs_list = []
        for i, entry in enumerate(self.exports):
            if not isinstance(entry, dict):
                raise ValueError(f"exports[{i}] must be a mapping, got {type(entry).__name__}")
            merged = {**self.model_dump(), **entry, "exports": None}
            try:
                instance = type(self)(**merged)
            except Exception as e:
                raise ValueError(f"exports[{i}] ({entry.get('asset_name', '<no asset_name>')!r}): {e}") from e
            if not instance.asset_name:
                raise ValueError(f"exports[{i}] is missing required field 'asset_name'")
            defs_list.append(instance._build_single_defs(load_context))
        return Definitions.merge(*defs_list)

    def _build_single_defs(self, load_context: ComponentLoadContext) -> Definitions:
        has_upstream = bool(self.upstream_asset_key)
        has_source_table = bool(self.source_table)
        if has_upstream and has_source_table:
            raise ValueError(f"{self.asset_name}: set either upstream_asset_key or source_table, not both.")
        if not has_upstream and not has_source_table:
            raise ValueError(f"{self.asset_name}: set either upstream_asset_key or source_table.")
        if has_source_table and not self.connection_url_env_var:
            raise ValueError(f"{self.asset_name}: source_table requires connection_url_env_var.")
        if not self.file_path:
            raise ValueError(f"{self.asset_name}: file_path is required.")

        # Standard catalog fields — phase 2 wiring
        _column_lineage_md = _column_lineage_metadata(self)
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
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        _all_tags = dict(self.asset_tags or {})
        for _k in (self.kinds or []):
            _all_tags[f"dagster/kind/{_k}"] = ""
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        source_table = self.source_table
        connection_url_env_var = self.connection_url_env_var
        partition_filter_column = self.partition_filter_column
        file_path = self.file_path
        delimiter = self.delimiter
        include_index = self.include_index
        encoding = self.encoding
        storage_options = self.storage_options
        columns = self.columns
        group_name = self.group_name

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_type = self.partition_type
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        # Infer kinds from component name if not explicitly set
        _comp_name = "dataframe_to_csv"  # component directory name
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


        _asset_kwargs = dict(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            key=AssetKey.from_user_string(asset_name),
            partitions_def=partitions_def,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            group_name=group_name,
            description=self.description or DataframeToCsvComponent.get_description(),
            retry_policy=_retry_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        if self.automation_condition is not None:
            _asset_kwargs["automation_condition"] = self.automation_condition
        if upstream_asset_key:
            _asset_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        def _write_one(context, upstream, _path_override=None):
            # Defensive Output/MaterializeResult unwrap — some upstream
            # community components annotate `-> Output` instead of the
            # value type, which can leave the wrapper in the pipeline.
            # Tolerate wrappers by extracting `.value` before continuing.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            # A single_run/multi_run backfill range spans several partition keys:
            # keep rows matching ANY key in the range (one key on a normal run).
            if context.has_partition_key or context.has_partition_key_range:
                import numpy as _np
                _keys = [context.partition_key] if context.has_partition_key else list(context.partition_keys)
                _keep = _np.zeros(len(upstream), dtype=bool)
                for _pk in _keys:
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    _m = _np.ones(len(upstream), dtype=bool)
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        _m &= _in_dates.to_numpy()
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        _m &= (upstream[partition_static_column].astype(str) == _static_key).to_numpy()
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        _m &= (upstream[partition_static_column].astype(str) == str(_pk)).to_numpy()
                    _keep |= _m
                upstream = upstream[_keep]
            # Opt-in placeholder interpolation for file_path. Behavior is
            # byte-for-byte identical to the literal file_path if none of
            # the placeholders are present. Two layers:
            #   1. {partition_key} / {<dim>} / {run_id} — substituted via
            #      str.replace (won't crash on unknown placeholders)
            #   2. legacy {partition_date} / {partition_date_next} — kept
            #      via .format() for backward compat with earlier configs
            _path_to_resolve = file_path
            if context.has_partition_key:
                _pk = context.partition_key
                if hasattr(_pk, "keys_by_dimension"):
                    for _dim, _val in _pk.keys_by_dimension.items():
                        _path_to_resolve = _path_to_resolve.replace("{" + _dim + "}", str(_val))
                    _path_to_resolve = _path_to_resolve.replace("{partition_key}", str(_pk))
                else:
                    _path_to_resolve = _path_to_resolve.replace("{partition_key}", str(_pk))
            _path_to_resolve = _path_to_resolve.replace("{run_id}", context.run.run_id)
            # Legacy date-math placeholders ({partition_date}, {partition_date_next}).
            if context.has_partition_key and "{" in _path_to_resolve:
                from datetime import datetime, timedelta
                _fmt_kwargs: Dict[str, str] = {}
                try:
                    _pdate = datetime.strptime(str(context.partition_key), "%Y-%m-%d")
                    _fmt_kwargs["partition_date"] = _pdate.strftime("%Y-%m-%d")
                    _fmt_kwargs["partition_date_next"] = (
                        _pdate + timedelta(days=1)
                    ).strftime("%Y-%m-%d")
                except ValueError:
                    pass
                try:
                    _path_to_resolve = _path_to_resolve.format(**_fmt_kwargs)
                except KeyError:
                    pass
            resolved_path = os.path.expandvars(_path_to_resolve)
            if _path_override is not None:
                resolved_path = _path_override
            elif self.file_name_from_field:
                _pieces = _split_by_file_name_field(
                    upstream, resolved_path, self.file_name_from_field, self.file_name_mode, self.keep_file_name_field
                )
                _results = [_write_one(context, _rows, _path_override=_p) for _p, _rows in _pieces]
                context.log.info(f"Wrote {len(_pieces)} file(s), one per value of {self.file_name_from_field!r}")
                return _merge_file_results(_results, [_p for _p, _ in _pieces])
            # Skip os.makedirs for cloud / URL destinations — the target
            # doesn't have a filesystem "directory" concept. `"://"` catches
            # every URI scheme (s3, gs, az, abfs, http, https, and any future
            # ones) without maintaining a hardcoded list.
            if "://" not in resolved_path:
                os.makedirs(
                    os.path.dirname(resolved_path) if os.path.dirname(resolved_path) else ".",
                    exist_ok=True,
                )
            df = upstream[[c for c in columns if _path_override is None or c in upstream.columns]] if columns is not None else upstream
            _options = storage_options or (_bucket_options(resolved_path) if "://" in resolved_path else {})
            if delimiter == "":
                # Flat text: one value per line, as is (no quoting, no delimiter).
                if len(df.columns) != 1:
                    raise ValueError(
                        f"dataframe_to_csv: an empty delimiter writes one column as is; got {len(df.columns)} columns "
                        "(set columns: to the one to write)."
                    )
                _eol = self.line_terminator if self.line_terminator is not None else os.linesep
                _lines = ([str(df.columns[0])] if self.header else []) + [
                    "" if (not isinstance(_v, str) and pd.isna(_v)) else str(_v) for _v in df.iloc[:, 0].tolist()
                ]
                _text = "".join(_l + _eol for _l in _lines)
                if "://" in resolved_path:
                    import fsspec

                    with fsspec.open(resolved_path, "w", encoding=encoding, newline="", **_options) as _fh:
                        _fh.write(_text)
                else:
                    with open(resolved_path, "w", encoding=encoding, newline="") as _fh:
                        _fh.write(_text)
                context.log.info(f"Wrote {len(df)} lines to {resolved_path}")
                return MaterializeResult(metadata={
                    "row_count": MetadataValue.int(len(df)),
                    "column_count": MetadataValue.int(1),
                    "file_path": MetadataValue.path(resolved_path),
                    "dagster/row_count": MetadataValue.int(len(df)),
                })
            _to_csv_kwargs: Dict[str, Any] = {
                "sep": delimiter, "index": include_index, "encoding": encoding, "header": self.header,
            }
            if self.line_terminator is not None:
                _to_csv_kwargs["lineterminator"] = self.line_terminator
            if _options:
                _to_csv_kwargs["storage_options"] = _options
            df.to_csv(resolved_path, **_to_csv_kwargs)
            context.log.info(f"Wrote {len(df)} rows to {resolved_path}")
            return MaterializeResult(
                metadata={
                    "row_count": MetadataValue.int(len(df)),
                    "column_count": MetadataValue.int(len(df.columns)),
                    "file_path": MetadataValue.path(resolved_path),
                
                    "dagster/row_count": MetadataValue.int(len(df)),
                    **({"preview": MetadataValue.md((df.sample(preview_rows) if len(df) > preview_rows * 10 else df.head(preview_rows)).to_markdown(index=False))} if include_preview and len(df) > 0 else {}),
                }
            )

        def _after_upstream_resolved(context, upstream) -> MaterializeResult:
            _sign_in_to_buckets(context, self.bucket_resource_key)
            # single_run/multi_run backfill range + path templated on the partition
            # key: one write per key. Otherwise one write (a non-templated path gets
            # the whole range's rows in a single file).
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            if (
                context.has_partition_key_range
                and not context.has_partition_key
                and _path_is_partition_templated(file_path)
            ):
                _merged = _write_each_partition_key(
                    context, upstream, _write_one, can_split_rows=bool(partition_date_column or partition_static_column)
                )
                return MaterializeResult(metadata=_merged)
            return _write_one(context, upstream)

        if source_table:
            # Warehouse-query mode: no upstream asset dependency at all --
            # query the table directly inside the asset body, server-side
            # filtered to the current partition when possible, then reuse the
            # exact same write/templating/partition-split logic above.
            @asset(backfill_policy=_backfill_policy_obj, **_asset_kwargs)
            def _asset(context: AssetExecutionContext) -> MaterializeResult:
                upstream = _query_source_table(context, source_table, connection_url_env_var, partition_filter_column)
                return _after_upstream_resolved(context, upstream)
        else:
            @asset(backfill_policy=_backfill_policy_obj, **_asset_kwargs)
            def _asset(context: AssetExecutionContext, upstream: Any) -> MaterializeResult:
                return _after_upstream_resolved(context, upstream)

        return Definitions(assets=[_asset])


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
