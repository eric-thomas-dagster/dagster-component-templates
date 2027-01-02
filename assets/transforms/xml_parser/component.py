"""XmlParser.

Parse XML content in a column into separate fields using XPath expressions.
"""
from typing import Any, Dict, List, Optional, Union, Literal

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
    asset,
    MetadataValue,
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


class XmlParser(Component, Model, Resolvable):
    """Parse XML content in a column into separate fields using XPath expressions."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    xml_column: Union[str, int] = Field(description="Column containing XML strings")
    xpath_expressions: Optional[Dict[str, str]] = Field(
        default=None,
        description="Mapping of {output_column_name: xpath_expression}. Required unless `tree_column` or `flatten_leaves` is set.",
    )
    tree_column: Optional[str] = Field(
        default=None,
        description=(
            "When set, parses the ENTIRE xml_column value into one new column holding a nested "
            "dict tree: each attribute becomes a key `attr|<name>`, an element's own "
            "text becomes a `value` key, and child elements are grouped by tag name into LISTS of "
            "these same dicts -- even a single child becomes a one-item list, for a consistently "
            "shaped structure regardless of cardinality. This is a different operation from "
            "`xpath_expressions` (targeted field extraction): a whole-document parse with a fixed shape "
            "(the shape StreamSets' XML Parser emits, verified against a real engine). Can be used "
            "together with or instead of `xpath_expressions`."
        ),
    )
    streamsets_tree_column: Optional[str] = Field(
        default=None,
        description="Deprecated alias of `tree_column` (kept so existing YAML loads). Use `tree_column`.",
    )
    flatten_leaves: bool = Field(
        default=False,
        description=(
            "Flatten the whole document into one column per leaf (the naming StreamSets' flattened XML "
            "parser uses): each element below the root is `<tag>(<n>)` (n counts same-tag siblings "
            "from 0), path segments are joined with flatten_field_delimiter, and an attribute is "
            "`<element path>#<attr>` (the root's own attributes are `#<attr>`). E.g. "
            "<order id='7'><item sku='a'>x</item></order> gives `#id`=7, `item(0)`=x, `item(0)#sku`=a. "
            "Off by default; can be combined with xpath_expressions / tree_column."
        ),
    )
    streamsets_flatten: bool = Field(
        default=False,
        description="Deprecated alias of `flatten_leaves` (kept so existing YAML loads). Use `flatten_leaves`.",
    )
    flatten_field_delimiter: str = Field(default=".", description="Path separator for flatten_leaves names. Default '.'.")
    flatten_attribute_delimiter: str = Field(default="#", description="Attribute separator for flatten_leaves names. Default '#'.")
    flatten_prefix: Optional[str] = Field(
        default=None,
        description="Prefix added to every flatten_leaves column name (e.g. 'xml_'). Default none.",
    )
    flatten_style: Literal["indexed", "xml_flattener"] = Field(
        default="indexed",
        description=(
            "Naming for flatten_leaves. 'indexed' (default, unchanged): no root segment and every "
            "element below the root indexed, e.g. `#id`, `note(0)`, `items(0).item(1)`. 'xml_flattener': "
            "StreamSets' XML Flattener processor -- names start with the root (or record delimiter) tag, "
            "only repeated sibling elements get an index, only leaf elements carry text, and namespaces "
            "are dropped, e.g. `order#id`, `order.note`, `order.items.item(1)`."
        ),
    )
    flatten_record_delimiter: Optional[str] = Field(
        default=None,
        description=(
            "Element tag that delimits records for flatten_leaves (StreamSets' 'Record Delimiter'): "
            "one output row per matching element anywhere in the document, flattened from that element, "
            "with the row's other columns copied. A document with no match (or not XML) is handled by "
            "flatten_on_error (default keep: one row with empty flatten columns). Default none: one row per document."
        ),
    )
    flatten_ignore_attributes: bool = Field(
        default=False,
        description="Leave XML attributes out of flatten_leaves columns (StreamSets 'Ignore Attributes'). Default false.",
    )
    flatten_on_error: Literal["keep", "drop", "fail"] = Field(
        default="keep",
        description=(
            "What flatten_leaves does with a document that is not parseable XML, or (with "
            "flatten_record_delimiter) has no record-delimiter element. 'keep' (default, unchanged): "
            "one row with empty flatten columns. 'drop': leave the row out. 'fail': fail the run, "
            "naming the row (StreamSets 'On Record Error: Stop Pipeline')."
        ),
    )
    namespace: Optional[Dict[str, str]] = Field(default=None, description="XML namespace mapping e.g. {ns: 'http://...'}")
    mode: str = Field(
        default="first",
        description=(
            "How to handle multi-match xpaths: 'first' returns the first match's text "
            "(scalar); 'findall' returns a list of all matches' text (cell becomes a "
            "list — pair with array_exploder to get one row per match)."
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
            "materializes an entire backfill range in one run (the upstream "
            "DataFrame is filtered once per partition key in the range and the "
            "matching rows are combined). 'multi_run' launches one run per "
            "partition (optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, uncapped). "
            "Ignored when partition_type/partition_dimensions is not set. "
            "'single_run' requires a partition-range-aware IO manager -- a "
            "generic filesystem/default IO manager cannot persist a single_run "
            "output spanning multiple partitions and will raise a clear error at "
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
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']}",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 25 "
            "rows or a sample) for builder UIs."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata. For long DataFrames "
            "(>10x preview_rows), a random sample is used; otherwise head()."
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

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on failure. Defines a RetryPolicy when set.",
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
    def _deprecated_option_names(cls, data):
        # Old StreamSets-named options, already released: map them to the generic names.
        if isinstance(data, dict):
            data = dict(data)
            for old, new in (("streamsets_tree_column", "tree_column"), ("streamsets_flatten", "flatten_leaves")):
                if data.get(old) not in (None, False) and data.get(new) in (None, False):
                    data[new] = data[old]
        return data

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_description(cls) -> str:
        return "Parse XML content in a column into separate fields using XPath expressions."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Xml Parser', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        if not self.xpath_expressions and not self.tree_column and not self.flatten_leaves:
            raise ValueError("XmlParser: set `xpath_expressions`, `tree_column` and/or `flatten_leaves`.")
        _flatten = self.flatten_leaves
        _fdelim = self.flatten_field_delimiter
        _adelim = self.flatten_attribute_delimiter
        _fprefix = self.flatten_prefix or ""
        _fstyle = self.flatten_style
        _fdelimiter = self.flatten_record_delimiter
        _fignore_attrs = self.flatten_ignore_attributes
        _fon_error = self.flatten_on_error
        if _fdelimiter and not _flatten:
            raise ValueError("XmlParser: flatten_record_delimiter needs flatten_leaves: true.")
        # Standard catalog fields — phase 2 wiring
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
        xml_column = self.xml_column
        xpath_expressions = self.xpath_expressions
        tree_column_name = self.tree_column
        namespace = self.namespace
        mode = self.mode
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
        _comp_name = "xml_parser"  # component directory name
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


        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @asset(description=self.description, 
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            retry_policy=_retry_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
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
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        upstream = upstream[_in_dates]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base
            import xml.etree.ElementTree as ET

            if mode not in ("first", "findall"):
                raise ValueError(f"mode must be 'first' or 'findall', got: {mode}")

            def extract_xpath(xml_str, xpath, ns):
                try:
                    root = ET.fromstring(xml_str)
                    result = root.findall(xpath, ns or {})
                    if not result:
                        return [] if mode == "findall" else None
                    if mode == "findall":
                        return [r.text for r in result]
                    return result[0].text
                except Exception:
                    return [] if mode == "findall" else None

            # BEGIN StreamSets XML Parser compatibility tree (verified against a real
            # StreamSets engine's XML Parser output; see component docstring on
            # `tree_column` for the exact convention this reproduces).
            def _element_to_tree_dict(elem):
                out: Dict[str, Any] = {}
                for attr_name, attr_val in elem.attrib.items():
                    out[f"attr|{attr_name}"] = attr_val
                text = (elem.text or "").strip()
                if text:
                    out["value"] = text
                children_by_tag: Dict[str, list] = {}
                for child in elem:
                    children_by_tag.setdefault(child.tag, []).append(_element_to_tree_dict(child))
                # Even a single child becomes a one-item list — StreamSets' own
                # convention for a consistently-shaped structure regardless of
                # how many siblings with that tag exist.
                out.update(children_by_tag)
                return out

            def parse_tree(xml_str):
                try:
                    root = ET.fromstring(xml_str)
                    return _element_to_tree_dict(root)
                except Exception:
                    return None
            # END StreamSets XML Parser compatibility tree

            df = upstream.copy()
            ns = namespace or {}

            for col_name, xpath in (xpath_expressions or {}).items():
                df[col_name] = df[xml_column].apply(lambda x: extract_xpath(x, xpath, ns))

            if tree_column_name:
                df[tree_column_name] = df[xml_column].apply(parse_tree)

            if _flatten:
                def _local(tag):
                    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else tag

                def _flatten_indexed(root):
                    flat: Dict[str, Any] = {}

                    def _walk(elem, path):
                        if not _fignore_attrs:
                            for a_name, a_val in elem.attrib.items():
                                flat[f"{_fprefix}{path}{_adelim}{a_name}"] = a_val
                        text = (elem.text or "").strip()
                        if text and path:
                            flat[f"{_fprefix}{path}"] = text
                        counts: Dict[str, int] = {}
                        for child in elem:
                            if not isinstance(child.tag, str):  # comments / processing instructions
                                continue
                            n = counts.get(child.tag, 0)
                            counts[child.tag] = n + 1
                            seg = f"{child.tag}({n})"
                            _walk(child, f"{path}{_fdelim}{seg}" if path else seg)

                    _walk(root, "")
                    root_text = (root.text or "").strip()
                    if root_text:
                        flat[f"{_fprefix}value"] = root_text
                    return flat

                def _flatten_xml_flattener(root):
                    # StreamSets XML Flattener: root-prefixed paths, index only repeated siblings.
                    flat: Dict[str, Any] = {}

                    def _walk(elem, path):
                        if not _fignore_attrs:
                            for a_name, a_val in elem.attrib.items():
                                flat[f"{_fprefix}{path}{_adelim}{_local(a_name)}"] = a_val
                        kids = [k for k in elem if isinstance(k.tag, str)]
                        if not kids:
                            text = (elem.text or "").strip()
                            if text:
                                flat[f"{_fprefix}{path}"] = text
                            return
                        totals: Dict[str, int] = {}
                        for k in kids:
                            totals[_local(k.tag)] = totals.get(_local(k.tag), 0) + 1
                        seen: Dict[str, int] = {}
                        for k in kids:
                            t = _local(k.tag)
                            n = seen.get(t, 0)
                            seen[t] = n + 1
                            _walk(k, f"{path}{_fdelim}{t}" + (f"({n})" if totals[t] > 1 else ""))

                    _walk(root, _local(root.tag))
                    return flat

                _flatten_one = _flatten_xml_flattener if _fstyle == "xml_flattener" else _flatten_indexed

                def _flatten_error(i, reason):
                    """flatten_on_error for a bad document: [{}] keep, [] drop, raise on fail."""
                    if _fon_error == "fail":
                        raise ValueError(f"XmlParser: flatten_leaves row {i} ({xml_column!r}): {reason}.")
                    if _fon_error == "drop":
                        context.log.warning(f"XmlParser: flatten_leaves dropped row {i}: {reason}.")
                        return []
                    return [{}]

                def _flatten_doc(i, xml_str):
                    """List of flat dicts: one per record (delimiter element), or one for the document."""
                    try:
                        root = ET.fromstring(xml_str)
                    except Exception as _e:
                        return _flatten_error(i, f"not parseable XML ({_e})")
                    if not _fdelimiter:
                        return [_flatten_one(root)]
                    found = [el for el in root.iter() if isinstance(el.tag, str) and _local(el.tag) == _fdelimiter]
                    if not found:
                        return _flatten_error(i, f"no <{_fdelimiter}> record-delimiter element")
                    return [_flatten_one(el) for el in found]

                _per_doc = [_flatten_doc(i, x) for i, x in enumerate(df[xml_column])]
                if _fdelimiter:
                    _pos = [i for i, recs in enumerate(_per_doc) for _ in recs]
                    df = df.iloc[_pos].reset_index(drop=True)
                    _flat_rows = [r for recs in _per_doc for r in recs]
                else:
                    if any(not recs for recs in _per_doc):  # flatten_on_error: drop
                        df = df.iloc[[i for i, recs in enumerate(_per_doc) if recs]]
                    _flat_rows = [recs[0] for recs in _per_doc if recs]
                _flat_cols: List[str] = []
                for _r in _flat_rows:
                    for _k in _r:
                        if _k not in _flat_cols:
                            _flat_cols.append(_k)
                for _k in _flat_cols:
                    df[_k] = [_r.get(_k) for _r in _flat_rows]

            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
            }
            # Use explicit lineage, or auto-infer passthrough columns at runtime
            _effective_lineage = column_lineage
            if not _effective_lineage:
                try:
                    _upstream_cols = set(upstream.columns)
                    _effective_lineage = {
                        col.name: [col.name] for col in _col_schema.columns
                        if col.name in _upstream_cols
                    }
                except Exception:
                    pass
            if _effective_lineage:
                _upstream_key = AssetKey.from_user_string(upstream_asset_key) if upstream_asset_key else None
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
            context.add_output_metadata(_metadata)

            return df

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
