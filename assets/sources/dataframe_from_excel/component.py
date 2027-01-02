"""DataframeFromExcel Component.

Read an Excel workbook (.xlsx/.xlsm/.xls) and output a DataFrame.
"""
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
from dagster import (
    AssetIn,
    AssetExecutionContext,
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



# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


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


class DataframeFromExcelComponent(Component, Model, Resolvable):
    """Read an Excel workbook (.xlsx/.xlsm/.xls) and output a DataFrame."""

    asset_name: str = Field(description="Output Dagster asset name")
    file_path: Optional[str] = Field(
        default=None,
        description=(
            "Path to the Excel workbook. Supports env var substitution, e.g. ${DATA_DIR}/file.xlsx. "
            "Set this OR upstream_asset_key."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Read the workbook from an upstream asset's value instead of file_path: bytes (e.g. a "
            "downloaded .xlsx/.xls), a file-like object, or a path string. Set this OR file_path."
        ),
    )
    sheet_name: Union[str, int] = Field(
        default=0,
        description=(
            "Sheet to read: a sheet name (str) or a 0-based position (int). "
            "Default 0 reads the first sheet, matching pandas.read_excel's own default."
        ),
    )
    header_row: Optional[int] = Field(
        default=0,
        description=(
            "0-based row index to use as the column header. Default 0 (the first "
            "row). Set to None (null in YAML) when the sheet has no header row -- "
            "columns are then auto-named 0, 1, 2, ..."
        ),
    )
    skiprows: Optional[int] = Field(
        default=None, description="Number of rows to skip before the header row"
    )
    nrows: Optional[int] = Field(default=None, description="Maximum number of rows to read")
    usecols: Optional[str] = Field(
        default=None,
        description="Columns to parse, Excel-style, e.g. 'A,C,E:F'. Passed straight through to pandas.read_excel(usecols=...).",
    )
    dtype: Optional[Dict[str, str]] = Field(
        default=None, description="Column dtype overrides, e.g. {id: str, amount: float}"
    )
    parse_dates: Optional[List[str]] = Field(
        default=None, description="Columns to parse as dates"
    )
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
    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional list of sinks that write the loaded DataFrame to a warehouse "
            "table via an existing Dagster resource, in addition to returning the "
            "DataFrame -- skips needing a separate downstream writer asset. Each: "
            "{kind: table, resource_key: <name>, table: <name>, schema: <optional>, "
            "if_exists: append|replace, mode: upsert_on_match, match: [col, col]}. "
            "mode:upsert_on_match gives partition-rewrite idempotency (DELETE-then-"
            "INSERT keyed by match, in a transaction). Auto-detects DuckDB "
            ".register() fast path; falls back to SQLAlchemy for postgres/"
            "snowflake/bigquery/mysql/mssql. The resource named by resource_key "
            "must already be configured elsewhere in the project (e.g. a "
            "snowflake_resource or postgres_resource component instance)."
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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires ONE query/call covering the whole backfill range (partition "
            "tokens reflect the full range, comma-joined for partition_key) "
            "rather than one call per partition. 'multi_run' launches one run "
            "per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when no "
            "partitioning is configured."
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
        description="Asset kinds for the Dagster catalog, e.g. ['excel', 'python']. Auto-inferred from component name if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']}",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 5 rows "
            "as a markdown table). Used by builder UIs to render asset shape "
            "without warehouse access."
        ),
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

    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_description(cls) -> str:
        return "Read an Excel workbook (.xlsx/.xlsm/.xls) and output a DataFrame."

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

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="after")
    def _check_source(self):
        if bool(self.file_path) == bool(self.upstream_asset_key):
            raise ValueError("dataframe_from_excel: set exactly one of file_path or upstream_asset_key.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe From Excel', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        file_path = self.file_path
        upstream_asset_key = self.upstream_asset_key
        sheet_name = self.sheet_name
        header_row = self.header_row
        skiprows = self.skiprows
        nrows = self.nrows
        usecols = self.usecols
        dtype = self.dtype
        parse_dates = self.parse_dates
        group_name = self.group_name

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset,
            timezone=self.partition_timezone,
        )

        # Infer kinds from component name if not explicitly set
        _comp_name = "dataframe_from_excel"  # component directory name
        _kind_map = {
            "excel": "excel", "snowflake": "snowflake", "bigquery": "bigquery",
            "redshift": "redshift", "postgres": "postgres", "postgresql": "postgres",
            "mysql": "mysql", "s3": "s3", "adls": "azure", "azure": "azure",
            "gcs": "gcp", "google": "gcp", "databricks": "databricks",
        }
        _inferred_kinds = self.kinds or []
        if not _inferred_kinds:
            _comp_lower = asset_name.lower()
            for keyword, kind in _kind_map.items():
                if keyword in _comp_lower:
                    _inferred_kinds.append(kind)
            if not _inferred_kinds:
                _inferred_kinds = ["excel", "python"]

        # Build combined tags: user tags + kind tags
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        # Build freshness policy
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []
        column_lineage = self.column_lineage

        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).
        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        _ins = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))} if upstream_asset_key else {}

        sinks = self.sinks or []
        # Dagster wires only the resources an asset declares, so declare every sink's resource_key.
        required_resource_keys = {s.get("resource_key") for s in sinks if s.get("resource_key")}
        _asset_decorator = asset(
            ins=_ins,
            required_resource_keys=required_resource_keys or None,
            retry_policy=_retry_policy,
            backfill_policy=_backfill_policy_obj,
            key=AssetKey.from_user_string(asset_name),
            partitions_def=partitions_def,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            group_name=group_name,
            description=self.description or (DataframeFromExcelComponent.get_description()),
        )

        def _read_workbook(context: AssetExecutionContext, upstream: Any = None) -> pd.DataFrame:
            import io
            import os
            tokens = _partition_vars(context)
            if tokens:
                context.log.info(f"Running for partition: {tokens['partition_key']}")
            engine = None
            if upstream_asset_key:
                if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                    upstream = upstream.value
                if isinstance(upstream, (bytes, bytearray, memoryview)):
                    resolved_path = io.BytesIO(bytes(upstream))  # pandas detects xlsx vs xls from the bytes
                    context.log.info(f"Reading Excel workbook from {len(upstream)} upstream bytes (sheet={sheet_name!r})")
                elif hasattr(upstream, "read"):
                    resolved_path = upstream
                    context.log.info(f"Reading Excel workbook from an upstream file object (sheet={sheet_name!r})")
                elif isinstance(upstream, (str, os.PathLike)):
                    resolved_path = os.fspath(upstream)
                else:
                    raise TypeError(
                        f"dataframe_from_excel: upstream {upstream_asset_key!r} returned {type(upstream).__name__}; "
                        "expected bytes, a file-like object or a path string."
                    )
            else:
                resolved_path = os.path.expandvars(_substitute_partition(file_path, tokens))
                context.log.info(f"Reading Excel workbook from {resolved_path} (sheet={sheet_name!r})")
            if isinstance(resolved_path, str):
                engine = "openpyxl" if resolved_path.lower().endswith((".xlsx", ".xlsm")) else None

            df = pd.read_excel(
                resolved_path,
                sheet_name=sheet_name,
                header=header_row,
                skiprows=skiprows,
                nrows=nrows,
                usecols=usecols,
                dtype=dtype,
                parse_dates=parse_dates or False,
                engine=engine,
            )
            if isinstance(df, dict):
                # sheet_name was a list/None and pandas returned {sheet: DataFrame} -- not
                # supported by this single-sheet-output component. Guard rather than silently
                # emitting the wrong shape.
                raise ValueError(
                    f"sheet_name={sheet_name!r} matched multiple sheets ({list(df.keys())}); "
                    "this component outputs a single DataFrame -- set sheet_name to one sheet."
                )

            if self.file_name_field:
                if isinstance(resolved_path, str):
                    df[self.file_name_field] = _file_name_value(resolved_path, self.file_name_format)
                else:
                    context.log.warning("file_name_field: the workbook came from upstream bytes, so there is no file name.")
                    df[self.file_name_field] = None
            context.log.info(f"Loaded {len(df)} rows and {len(df.columns)} columns from Excel")
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
            }
            _effective_lineage = column_lineage
            if not _effective_lineage:
                _effective_lineage = {col.name: [col.name] for col in _col_schema.columns}
            if _effective_lineage:
                _upstream_key = None  # source component: no upstream asset
                if _upstream_key:
                    _lineage_deps = {}
                    for out_col, in_cols in _effective_lineage.items():
                        _lineage_deps[str(out_col)] = [
                            TableColumnDep(asset_key=_upstream_key, column_name=str(ic))
                            for ic in in_cols
                        ]
                    _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(
                        TableColumnLineage(_lineage_deps)
                    )
            if include_preview and len(df) > 0:
                try:
                    _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")

            if sinks:
                _write_sinks(context, df, sinks, _metadata, "dataframe_from_excel")
            context.add_output_metadata(_metadata)
            return df

        if upstream_asset_key:
            def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
                return _read_workbook(context, upstream)
        else:
            def _asset(context: AssetExecutionContext) -> pd.DataFrame:
                return _read_workbook(context)
        _asset = _asset_decorator(_asset)

        from dagster import build_column_schema_change_checks
        _schema_checks = build_column_schema_change_checks(assets=[_asset])

        return Definitions(assets=[_asset], asset_checks=list(_schema_checks))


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


# BEGIN sinks writer (copied from dataframe_from_csv; keep the copies identical)
def _write_sinks(context, df, sinks, _metadata, component_id):
    """Write `df` to each configured warehouse table (kind: table) through an existing resource.

    DuckDB connections take the .register() fast path; anything else goes through SQLAlchemy
    to_sql. mode: upsert_on_match deletes the rows matching `match` and inserts the batch in one
    transaction. The asset still returns df, so this is additive. Adds sink/<table>/* metadata."""
    from contextlib import nullcontext
    sink_df = df.copy()  # avoid mutating the asset's return value
    for sink in sinks:
        kind = (sink.get("kind") or "table").lower()
        if kind != "table":
            raise ValueError(
                f"{component_id} sinks: only kind=table is supported "
                f"(got {kind!r})"
            )
        sink_resource_key = sink.get("resource_key")
        if not sink_resource_key:
            raise ValueError("sink kind=table requires 'resource_key'")
        sink_table = sink.get("table")
        if not sink_table:
            raise ValueError("sink kind=table requires 'table'")
        sink_schema = sink.get("schema")
        sink_if_exists = sink.get("if_exists", "append")
        sink_mode = (sink.get("mode") or "").lower() or None
        sink_match = list(sink.get("match") or [])
        if sink_mode == "upsert_on_match" and not sink_match:
            raise ValueError(
                "sink mode=upsert_on_match requires 'match: [col, ...]'"
            )

        resource = getattr(context.resources, sink_resource_key)

        def _acquire():
            if hasattr(resource, "get_connection"):
                gc = resource.get_connection()
                return gc if hasattr(gc, "__enter__") else nullcontext(gc)
            if hasattr(resource, "get_engine"):
                eng = resource.get_engine()
                return eng if hasattr(eng, "__enter__") else nullcontext(eng)
            raise ValueError(
                f"sink resource {sink_resource_key!r} must expose "
                f".get_connection() or .get_engine()"
            )

        qualified = f"{sink_schema}.{sink_table}" if sink_schema else sink_table
        with _acquire() as conn:
            # Fast path: DuckDB .register() / .execute() / .unregister().
            if (
                hasattr(conn, "register")
                and hasattr(conn, "execute")
                and hasattr(conn, "unregister")
            ):
                conn.register("_sink_batch", sink_df)
                try:
                    if sink_mode == "upsert_on_match":
                        conn.execute(
                            f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                            f"SELECT * FROM _sink_batch WHERE 1=0"
                        )
                        match_tuple = ", ".join(sink_match)
                        conn.execute("BEGIN TRANSACTION")
                        try:
                            conn.execute(
                                f"DELETE FROM {qualified} WHERE ({match_tuple}) IN "
                                f"(SELECT DISTINCT {match_tuple} FROM _sink_batch)"
                            )
                            conn.execute(
                                f"INSERT INTO {qualified} "
                                f"SELECT * FROM _sink_batch"
                            )
                            conn.execute("COMMIT")
                        except Exception:
                            conn.execute("ROLLBACK")
                            raise
                    elif sink_if_exists == "replace":
                        conn.execute(
                            f"CREATE OR REPLACE TABLE {qualified} AS "
                            f"SELECT * FROM _sink_batch"
                        )
                    else:
                        conn.execute(
                            f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                            f"SELECT * FROM _sink_batch WHERE 1=0"
                        )
                        conn.execute("BEGIN TRANSACTION")
                        try:
                            conn.execute(
                                f"INSERT INTO {qualified} "
                                f"SELECT * FROM _sink_batch"
                            )
                            conn.execute("COMMIT")
                        except Exception:
                            conn.execute("ROLLBACK")
                            raise
                    _metadata[f"sink/{qualified}/fast_path"] = "duckdb-register"
                finally:
                    try:
                        conn.unregister("_sink_batch")
                    except Exception:  # noqa: BLE001
                        pass
            else:
                # SQLAlchemy fallback path.
                if sink_mode == "upsert_on_match":
                    from sqlalchemy import text as _sa_text
                    distinct = sink_df[sink_match].drop_duplicates()
                    match_tuple = ", ".join(sink_match)
                    if len(distinct) > 0:
                        placeholders = ", ".join(
                            "(" + ", ".join(f":v{i}_{j}" for j in range(len(sink_match))) + ")"
                            for i in range(len(distinct))
                        )
                        params_sql = {}
                        for i, row in enumerate(distinct.itertuples(index=False)):
                            for j, v in enumerate(row):
                                params_sql[f"v{i}_{j}"] = v
                        tx = conn.begin() if hasattr(conn, "begin") else None
                        if tx is not None:
                            with tx as _c:
                                _c.execute(
                                    _sa_text(
                                        f"DELETE FROM {qualified} "
                                        f"WHERE ({match_tuple}) IN ({placeholders})"
                                    ),
                                    params_sql,
                                )
                                sink_df.to_sql(
                                    sink_table, _c, schema=sink_schema,
                                    if_exists="append", index=False,
                                )
                        else:
                            sink_df.to_sql(
                                sink_table, conn, schema=sink_schema,
                                if_exists="append", index=False,
                            )
                    else:
                        sink_df.to_sql(
                            sink_table, conn, schema=sink_schema,
                            if_exists="append", index=False,
                        )
                else:
                    sink_df.to_sql(
                        sink_table, conn, schema=sink_schema,
                        if_exists=sink_if_exists, index=False,
                    )
                _metadata[f"sink/{qualified}/fast_path"] = "sqlalchemy-to_sql"

        _metadata[f"sink/{qualified}/rows"] = len(sink_df)
        _metadata[f"sink/{qualified}/mode"] = (
            f"upsert_on_match({','.join(sink_match)})"
            if sink_mode == "upsert_on_match"
            else sink_if_exists
        )
        context.log.info(
            f"sink → {qualified} (via {sink_resource_key}, "
            f"{_metadata[f'sink/{qualified}/mode']}, "
            f"{len(sink_df)} rows)"
        )
# END sinks writer
