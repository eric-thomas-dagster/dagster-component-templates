"""Subscription Metrics Component.

Calculate key SaaS metrics from Stripe subscription data including MRR, ARR,
churn rate, and customer lifetime value (LTV).
"""

from typing import Any, Dict, List, Literal, Optional, Union
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from dagster import (
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    Resolvable,
    Model,
    Output,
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


# --- backfill_policy support -------------------------------------------------
# A single_run backfill hands the asset a whole partition RANGE, on which
# `context.partition_key` raises. The compute below was written against one
# key at a time, so a range is run key-by-key through a thin context proxy and
# the per-partition frames are concatenated.
from typing import Literal  # noqa: E402,F401


class _SinglePartitionContext:
    """Presents ONE partition key of a range run to compute code that reads
    ``context.partition_key``; everything else delegates to the real context.
    ``add_output_metadata`` is captured (the real context only accepts one call
    per output) and merged by ``_run_per_partition``."""

    def __init__(self, context, partition_key):
        self._ctx = context
        self._key = partition_key
        self.captured_metadata = {}

    @property
    def has_partition_key(self):
        return self._key is not None

    @property
    def has_partition_key_range(self):
        return False

    @property
    def partition_key(self):
        if self._key is None:
            raise AttributeError("no partition key on this run")
        return self._key

    @property
    def partition_keys(self):
        return [] if self._key is None else [self._key]

    def add_output_metadata(self, metadata, output_name=None, mapping_key=None):
        self.captured_metadata.update(metadata or {})

    def __getattr__(self, name):
        return getattr(self._ctx, name)


def _run_per_partition(context, compute, partitions_def, loop, args, kwargs):
    """Run ``compute(context, *args, **kwargs)``; for a multi-partition range
    run it once per key (when ``loop``) and concatenate the DataFrames."""
    import pandas as pd
    from dagster import MetadataValue, Output

    if not (context.has_partition_key or context.has_partition_key_range):
        return compute(context, *args, **kwargs)
    keys = list(context.partition_keys)
    if len(keys) <= 1 and context.has_partition_key:
        return compute(context, *args, **kwargs)  # ordinary single-partition run

    if not loop:
        # Partition key does not change the computation: run once.
        proxy = _SinglePartitionContext(context, None)
        result = compute(proxy, *args, **kwargs)
        if isinstance(result, Output):
            proxy.captured_metadata.update(result.metadata or {})
            result = result.value
        if proxy.captured_metadata:
            context.add_output_metadata(proxy.captured_metadata)
        return result

    frames, merged = [], {}
    for key in keys:
        if hasattr(partitions_def, "partitions_defs") and not hasattr(key, "keys_by_dimension"):
            key = partitions_def.get_partition_key_from_str(key)
        proxy = _SinglePartitionContext(context, key)
        result = compute(proxy, *args, **kwargs)
        merged.update(proxy.captured_metadata)
        if isinstance(result, Output):
            merged.update(result.metadata or {})
            result = result.value
        if not isinstance(result, pd.DataFrame):
            raise TypeError(
                f"backfill_policy='single_run' needs a DataFrame result per partition; "
                f"got {type(result).__name__} for partition {key!r}"
            )
        result = result.copy()
        if "_partition_key" not in result.columns:
            result["_partition_key"] = str(key)
        frames.append(result)
    merged["partition_keys"] = MetadataValue.json([str(k) for k in keys])
    context.add_output_metadata(merged)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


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


class SubscriptionMetricsComponent(Component, Model, Resolvable):
    """Component for calculating subscription and revenue metrics.

    Analyzes Stripe subscription data to calculate key SaaS metrics including:
    - MRR (Monthly Recurring Revenue): Current monthly recurring revenue
    - ARR (Annual Recurring Revenue): MRR * 12
    - Churn Rate: Percentage of customers who cancelled
    - Customer Lifetime Value (LTV): Average revenue per customer over lifetime
    - New MRR: Revenue from new subscriptions
    - Expansion MRR: Revenue from upgrades
    - Contraction MRR: Revenue lost from downgrades
    - Net MRR Growth Rate: Overall MRR growth percentage
    - ARPU (Average Revenue Per User): MRR / Active Customers

    The component expects Stripe data with subscriptions and optionally customers.
    It can also accept revenue_data for more comprehensive LTV calculations.

    Output columns:
    - metric_date: Date of the metric snapshot
    - mrr: Monthly recurring revenue
    - arr: Annual recurring revenue
    - active_subscriptions: Number of active subscriptions
    - new_subscriptions: New subscriptions this period
    - churned_subscriptions: Cancelled subscriptions
    - churn_rate: Percentage of customers who cancelled
    - new_mrr: MRR from new subscriptions
    - expansion_mrr: MRR from upgrades
    - contraction_mrr: MRR from downgrades
    - net_mrr_growth_rate: Overall MRR growth percentage
    - arpu: Average revenue per user
    - ltv: Customer lifetime value

    Example:
        ```yaml
        type: dagster_community_components.SubscriptionMetricsComponent
        attributes:
          asset_name: subscription_metrics
          stripe_data_asset: "stripe_data"
          calculation_period: "monthly"
          ltv_method: "historical"
        ```
    """

    asset_name: str = Field(
        description="Name of the subscription metrics output asset"
    )

    stripe_data_asset_key: Optional[str] = Field(
        default=None,
        description="Stripe data asset with subscriptions (automatically set via lineage)",
    )

    revenue_data_asset_key: Optional[str] = Field(
        default=None,
        description="Revenue data for enhanced LTV calculations (optional)",
    )

    calculation_period: Literal["daily", "weekly", "monthly"] = Field(
        default="monthly",
        description="Time period for metrics calculation"
    )

    ltv_method: Literal["historical", "predictive"] = Field(
        default="historical",
        description="Method for calculating LTV (historical average or predictive)"
    )

    lookback_months: int = Field(
        default=12,
        description="Months to look back for historical calculations"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
    )

    group_name: Optional[str] = Field(
        default="subscription_analytics",
        description="Asset group for organization"
    )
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
        default=True,
        description="Include sample data preview in metadata"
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

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run: the analysis runs once per partition in the range, each on the upstream rows filtered to that partition (via partition_date_column / partition_static_column), and the per-partition outputs are concatenated with a '_partition_key' column added. 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, uncapped). Ignored when partition_type is not set. 'single_run' requires a partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set) -- a generic filesystem/default IO manager cannot persist a single_run output spanning multiple partitions and will raise a clear error at materialization time. If neither partition_date_column nor partition_static_column is set the partition key does not change the computation, so a range runs the analysis once. Components that persist side effects (e.g. model files) write them once per partition, so the last partition in the range wins."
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

    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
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
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Subscription Metrics', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        stripe_asset = self.stripe_data_asset_key
        revenue_asset = self.revenue_data_asset_key
        calculation_period = self.calculation_period
        ltv_method = self.ltv_method
        lookback_months = self.lookback_months
        description = self.description or "Subscription and revenue metrics (MRR, ARR, churn, LTV)"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        upstream_keys = []
        if stripe_asset:
            upstream_keys.append(stripe_asset)
        if revenue_asset:
            upstream_keys.append(revenue_asset)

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
        _comp_name = "subscription_metrics"  # component directory name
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



        # Build ins= so Dagster's IO manager loads upstreams in the right order.
        # Each named role maps to a kwarg name we'll look up below.
        from dagster import AssetIn
        _ins: dict = {}
        if stripe_asset:
            _ins["stripe"] = AssetIn(key=AssetKey.from_user_string(stripe_asset))
        if revenue_asset:
            _ins["revenue"] = AssetIn(key=AssetKey.from_user_string(revenue_asset))

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        _deco_subscription_metrics_asset = asset(retry_policy=_retry_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            ins=_ins or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def subscription_metrics_asset_compute(context: AssetExecutionContext, **kwargs) -> pd.DataFrame:
            """Asset that calculates subscription metrics from Stripe data."""

            context.log.info(f"Calculating subscription metrics with {calculation_period} granularity")

            # Upstreams arrive as kwargs via Dagster's IO manager (see ins= above).
            stripe_data = kwargs.get("stripe")
            revenue_data = kwargs.get("revenue")
            if stripe_data is not None:
                context.log.info(f"Loaded stripe: {len(stripe_data)} rows")
            if revenue_data is not None:
                context.log.info(f"Loaded revenue: {len(revenue_data)} rows")

            # Filter each connected input to current partition if partitioned
            if context.has_partition_key:
                _pk = context.partition_key
                _is_multi = hasattr(_pk, "keys_by_dimension")
                _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None

                def _filter_partition(_frame):
                    if _frame is None:
                        return _frame
                    if partition_date_column and partition_date_column in _frame.columns and _date_key:
                        _in_dates = _in_partition_dates(context, _frame[partition_date_column], _date_key)
                        _frame = _frame[_in_dates]
                    if partition_static_column and partition_static_column in _frame.columns and _static_key:
                        _frame = _frame[_frame[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in _frame.columns and not _is_multi:
                        _frame = _frame[_frame[partition_static_column].astype(str) == str(_pk)]
                    return _frame

                stripe_data = _filter_partition(stripe_data)
                revenue_data = _filter_partition(revenue_data)

            if stripe_data is None or len(stripe_data) == 0:
                raise ValueError("Stripe data is required for subscription metrics")

            # Filter for subscriptions
            subscriptions_df = stripe_data.copy()
            if '_resource_type' in subscriptions_df.columns:
                subscriptions_df = subscriptions_df[subscriptions_df['_resource_type'] == 'subscriptions']

            if len(subscriptions_df) == 0:
                context.log.warning("No subscription data found in Stripe data")
                return pd.DataFrame()

            context.log.info(f"Analyzing {len(subscriptions_df)} subscriptions")

            # Prepare datetime columns
            date_columns = ['created', 'current_period_start', 'current_period_end', 'canceled_at', 'ended_at']
            for col in date_columns:
                if col in subscriptions_df.columns:
                    subscriptions_df[col] = pd.to_datetime(subscriptions_df[col], unit='s', errors='coerce')

            # Get current active subscriptions
            current_date = pd.Timestamp.now()
            active_subs = subscriptions_df[
                (subscriptions_df['status'].isin(['active', 'trialing'])) |
                ((subscriptions_df['status'] == 'canceled') &
                 (subscriptions_df['current_period_end'] > current_date))
            ]

            # Calculate MRR from active subscriptions
            # Note: Stripe stores amounts in cents
            if 'plan_amount' in subscriptions_df.columns:
                amount_col = 'plan_amount'
            elif 'items_data_0_price_unit_amount' in subscriptions_df.columns:
                amount_col = 'items_data_0_price_unit_amount'
            else:
                context.log.warning("No amount column found, using default")
                amount_col = None
                active_subs['monthly_amount'] = 0

            if amount_col is not None and amount_col in active_subs.columns:
                # Convert cents to dollars
                active_subs['monthly_amount'] = active_subs[amount_col] / 100

                # Normalize to monthly (handle annual plans)
                if 'plan_interval' in active_subs.columns:
                    active_subs['monthly_amount'] = active_subs.apply(
                        lambda row: row['monthly_amount'] / 12 if row.get('plan_interval') == 'year'
                        else row['monthly_amount'],
                        axis=1
                    )

            # Calculate current metrics
            current_mrr = active_subs['monthly_amount'].sum()
            current_arr = current_mrr * 12
            active_subscription_count = len(active_subs)

            # Calculate churn metrics
            lookback_date = current_date - pd.DateOffset(months=lookback_months)

            # Subscriptions that were active at start of period
            active_at_start = subscriptions_df[
                (subscriptions_df['created'] < lookback_date) &
                ((subscriptions_df['canceled_at'].isna()) | (subscriptions_df['canceled_at'] > lookback_date))
            ]

            # Subscriptions that churned during period
            churned = subscriptions_df[
                (subscriptions_df['canceled_at'] >= lookback_date) &
                (subscriptions_df['canceled_at'] <= current_date)
            ]

            # New subscriptions in period
            new_subs = subscriptions_df[
                (subscriptions_df['created'] >= lookback_date) &
                (subscriptions_df['created'] <= current_date)
            ]

            churn_count = len(churned)
            new_count = len(new_subs)

            # Calculate churn rate
            if len(active_at_start) > 0:
                churn_rate = (churn_count / len(active_at_start)) * 100
            else:
                churn_rate = 0

            # Calculate MRR changes
            if 'monthly_amount' in new_subs.columns:
                new_mrr = new_subs['monthly_amount'].sum()
            else:
                new_mrr = 0

            # For expansion/contraction, we'd need historical subscription changes
            # This is simplified - in production you'd track plan changes
            expansion_mrr = 0
            contraction_mrr = 0

            # Calculate net MRR growth
            churned_mrr = 0
            if 'monthly_amount' in churned.columns:
                churned_mrr = churned['monthly_amount'].sum()

            net_mrr_change = new_mrr + expansion_mrr - contraction_mrr - churned_mrr
            if current_mrr > 0:
                net_mrr_growth_rate = (net_mrr_change / current_mrr) * 100
            else:
                net_mrr_growth_rate = 0

            # Calculate ARPU
            if active_subscription_count > 0:
                arpu = current_mrr / active_subscription_count
            else:
                arpu = 0

            # Calculate LTV
            monthly_churn_rate = churn_rate / lookback_months / 100
            if ltv_method == "historical":
                # LTV = ARPU / Churn Rate (monthly)
                monthly_churn_rate = churn_rate / lookback_months / 100
                if monthly_churn_rate > 0:
                    ltv = arpu / monthly_churn_rate
                else:
                    ltv = 0
            else:
                # Predictive LTV could use more sophisticated models
                # For now, use simple average customer lifetime
                avg_lifetime_months = 1 / (monthly_churn_rate if monthly_churn_rate > 0 else 0.01)
                ltv = arpu * avg_lifetime_months

            # Create metrics DataFrame
            metrics_df = pd.DataFrame([{
                'metric_date': current_date.date(),
                'mrr': float(current_mrr),
                'arr': float(current_arr),
                'active_subscriptions': int(active_subscription_count),
                'new_subscriptions': int(new_count),
                'churned_subscriptions': int(churn_count),
                'churn_rate': float(churn_rate),
                'new_mrr': float(new_mrr),
                'expansion_mrr': float(expansion_mrr),
                'contraction_mrr': float(contraction_mrr),
                'net_mrr_growth_rate': float(net_mrr_growth_rate),
                'arpu': float(arpu),
                'ltv': float(ltv),
            }])

            context.log.info(
                f"Metrics calculated - MRR: ${current_mrr:,.2f}, "
                f"Active subs: {active_subscription_count}, "
                f"Churn rate: {churn_rate:.2f}%"
            )

            # Add output metadata
            metadata = {
                "mrr": f"${current_mrr:,.2f}",
                "arr": f"${current_arr:,.2f}",
                "active_subscriptions": active_subscription_count,
                "churn_rate": f"{churn_rate:.2f}%",
                "ltv": f"${ltv:,.2f}",
                "calculation_period": calculation_period,
                "lookback_months": lookback_months,
            }

            context.add_output_metadata(metadata)

            # Return DataFrame
            if include_preview:
                context.add_output_metadata({
                    "row_count": len(metrics_df),
                    "mrr": f"${current_mrr:,.2f}",
                    "arr": f"${current_arr:,.2f}",
                    "preview": MetadataValue.md(metrics_df.to_markdown())
                })
                return metrics_df
            else:
                # Build column schema metadata
                from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
                _col_schema = TableSchema(columns=[
                    TableColumn(name=str(col), type=str(metrics_df.dtypes[col]))
                    for col in metrics_df.columns
                ])
                _metadata = {
                    "dagster/row_count": MetadataValue.int(len(metrics_df)),
                    "dagster/column_schema": MetadataValue.table_schema(_col_schema),
                }
                # Use explicit lineage, or auto-infer passthrough columns at runtime
                _effective_lineage = column_lineage
                if not _effective_lineage:
                    try:
                        _upstream_cols = set(stripe_data.columns)
                        if revenue_data is not None:
                            _upstream_cols |= set(revenue_data.columns)
                        _effective_lineage = {
                            col.name: [col.name] for col in _col_schema.columns
                            if col.name in _upstream_cols
                        }
                    except Exception:
                        pass
                if _effective_lineage:
                    _upstream_key = AssetKey.from_user_string(upstream_keys[0]) if len(upstream_keys) == 1 else None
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
                context.add_output_metadata(_metadata)
                return metrics_df
        @_deco_subscription_metrics_asset
        def subscription_metrics_asset(context: AssetExecutionContext, **kwargs) -> pd.DataFrame:
            return _run_per_partition(context, subscription_metrics_asset_compute, partitions_def, bool(partition_date_column or partition_static_column), [], kwargs)


        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[subscription_metrics_asset])


        return Definitions(assets=[subscription_metrics_asset], asset_checks=list(_schema_checks))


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
