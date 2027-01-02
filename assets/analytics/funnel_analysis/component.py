"""Funnel Analysis Component.

Analyzes user progression through defined funnel stages to identify conversion rates,
drop-off points, and optimization opportunities across the customer journey.
"""

from typing import Any, Dict, List, Optional, Union

import pandas as pd
import numpy as np
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    OpExecutionContext,
    asset,
    MetadataValue,
    Component,
    Model,
    Resolvable,
    ComponentLoadContext,
)
from dagster._core.definitions.definitions_class import Definitions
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


class FunnelAnalysisComponent(Component, Model, Resolvable):
    """Component that analyzes user progression through conversion funnels."""

    asset_name: str = Field(
        ...,
        description="Name of the funnel analysis asset to create",
    )

    # Input asset references (set via lineage)
    event_data_asset_key: Optional[str] = Field(
        default="",
        description="Event/activity data with user actions and timestamps",
    )

    user_data_asset_key: Optional[str] = Field(
        default="",
        description="User/customer data for segmentation (optional)",
    )

    # Funnel configuration
    funnel_type: str = Field(
        default="linear",
        description="Funnel type: linear (sequential) or flexible (any order)",
    )

    stage_1_event: str = Field(
        default="page_view",
        description="Event name for first funnel stage",
    )

    stage_1_name: str = Field(
        default="Awareness",
        description="Display name for first stage",
    )

    stage_2_event: str = Field(
        default="signup",
        description="Event name for second funnel stage",
    )

    stage_2_name: str = Field(
        default="Signup",
        description="Display name for second stage",
    )

    stage_3_event: str = Field(
        default="",
        description="Event name for third funnel stage (optional)",
    )

    stage_3_name: str = Field(
        default="",
        description="Display name for third stage",
    )

    stage_4_event: str = Field(
        default="",
        description="Event name for fourth funnel stage (optional)",
    )

    stage_4_name: str = Field(
        default="",
        description="Display name for fourth stage",
    )

    stage_5_event: str = Field(
        default="",
        description="Event name for fifth funnel stage (optional)",
    )

    stage_5_name: str = Field(
        default="",
        description="Display name for fifth stage",
    )

    # Time window configuration
    funnel_window_days: int = Field(
        default=30,
        description="Maximum days between first and last stage to count as conversion",
    )

    analysis_period_days: int = Field(
        default=90,
        description="Number of days of data to analyze",
    )

    # Cohort analysis
    group_by_cohort: bool = Field(
        default=True,
        description="Group results by weekly/monthly cohorts",
    )

    cohort_period: str = Field(
        default="weekly",
        description="Cohort period: daily, weekly, or monthly",
    )

    # Segmentation
    segment_by_source: bool = Field(
        default=True,
        description="Segment funnel by traffic source/campaign",
    )

    segment_by_attribute: str = Field(
        default="",
        description="Additional attribute to segment by (e.g., plan_type, country)",
    )

    # Output options
    calculate_time_to_convert: bool = Field(
        default=True,
        description="Calculate median time between stages",
    )

    identify_drop_offs: bool = Field(
        default=True,
        description="Flag high drop-off stages",
    )

    drop_off_threshold: float = Field(
        default=0.5,
        description="Drop-off rate threshold to flag (e.g., 0.5 = 50% drop)",
    )

    include_user_level_data: bool = Field(
        default=False,
        description="Include individual user progression (large output)",
    )

    # Asset properties
    description: str = Field(
        default="",
        description="Asset description",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a preview of the output DataFrame in metadata (for builder UIs).",
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description="Rows in the preview when include_preview_metadata=True.",
    )

    group_name: str = Field(
        default="analytics",
        description="Asset group name",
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
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    def _get_funnel_stages(self) -> List[tuple]:
        """Get configured funnel stages as (event, name) tuples."""
        stages = []

        if self.stage_1_event:
            stages.append((self.stage_1_event, self.stage_1_name or "Stage 1"))

        if self.stage_2_event:
            stages.append((self.stage_2_event, self.stage_2_name or "Stage 2"))

        if self.stage_3_event:
            stages.append((self.stage_3_event, self.stage_3_name or "Stage 3"))

        if self.stage_4_event:
            stages.append((self.stage_4_event, self.stage_4_name or "Stage 4"))

        if self.stage_5_event:
            stages.append((self.stage_5_event, self.stage_5_name or "Stage 5"))

        return stages

    def _prepare_event_data(self, event_data: pd.DataFrame) -> pd.DataFrame:
        """Prepare and validate event data."""
        if event_data is None or event_data.empty:
            return pd.DataFrame()

        # Standardize column names
        df = event_data.copy()

        # Map common column name variations
        column_mappings = {
            'user_id': ['user_id', 'customer_id', 'id', 'userid'],
            'event_name': ['event_name', 'event', 'event_type', 'action'],
            'timestamp': ['timestamp', 'event_timestamp', 'created_at', 'event_time'],
        }

        for target_col, possible_names in column_mappings.items():
            for col in possible_names:
                if col in df.columns and target_col not in df.columns:
                    df[target_col] = df[col]
                    break

        # Validate required columns
        if 'user_id' not in df.columns:
            raise ValueError("Event data must have user_id column")
        if 'event_name' not in df.columns:
            raise ValueError("Event data must have event_name column")
        if 'timestamp' not in df.columns:
            raise ValueError("Event data must have timestamp column")

        # Ensure timestamp is datetime
        df['timestamp'] = pd.to_datetime(df['timestamp'])

        # Filter to analysis period
        cutoff_date = pd.Timestamp.now() - pd.Timedelta(days=self.analysis_period_days)
        df = df[df['timestamp'] >= cutoff_date]

        # Add optional fields if not present
        if 'source' not in df.columns:
            df['source'] = 'unknown'

        return df

    def _calculate_linear_funnel(self, event_data: pd.DataFrame, stages: List[tuple]) -> pd.DataFrame:
        """Calculate conversion rates for linear (sequential) funnel."""
        results = []

        # Get all users who entered the funnel
        stage_events = [event for event, name in stages]
        funnel_data = event_data[event_data['event_name'].isin(stage_events)].copy()

        if funnel_data.empty:
            return pd.DataFrame()

        # Sort by user and timestamp
        funnel_data = funnel_data.sort_values(['user_id', 'timestamp'])

        # For each user, find their progression through stages
        user_progressions = []

        for user_id, user_events in funnel_data.groupby('user_id'):
            progression = {}
            progression['user_id'] = user_id

            # Find first occurrence of each stage
            for i, (event, stage_name) in enumerate(stages):
                stage_key = f"stage_{i+1}"
                stage_events_df = user_events[user_events['event_name'] == event]

                if not stage_events_df.empty:
                    first_event = stage_events_df.iloc[0]
                    progression[f"{stage_key}_timestamp"] = first_event['timestamp']
                    progression[f"{stage_key}_completed"] = True

                    # Capture source from first stage
                    if i == 0 and 'source' in first_event:
                        progression['source'] = first_event.get('source', 'unknown')
                else:
                    progression[f"{stage_key}_completed"] = False

            user_progressions.append(progression)

        if not user_progressions:
            return pd.DataFrame()

        df = pd.DataFrame(user_progressions)

        # Validate sequential progression within time window
        for i in range(len(stages) - 1):
            current_stage = f"stage_{i+1}"
            next_stage = f"stage_{i+2}"

            if f"{current_stage}_timestamp" in df.columns and f"{next_stage}_timestamp" in df.columns:
                # Check if next stage happened after current stage
                valid_sequence = df[f"{next_stage}_timestamp"] > df[f"{current_stage}_timestamp"]

                # Check if within time window
                time_diff = (df[f"{next_stage}_timestamp"] - df[f"{current_stage}_timestamp"]).dt.days
                within_window = time_diff <= self.funnel_window_days

                # Mark next stage as incomplete if invalid
                df.loc[~(valid_sequence & within_window), f"{next_stage}_completed"] = False

        return df

    def _aggregate_funnel_metrics(self, user_progressions: pd.DataFrame, stages: List[tuple]) -> pd.DataFrame:
        """Aggregate user-level progressions into funnel metrics."""
        if user_progressions.empty:
            return pd.DataFrame()

        metrics = []

        # Overall funnel metrics
        overall = {'segment': 'overall', 'cohort': 'all'}

        for i, (event, stage_name) in enumerate(stages):
            stage_key = f"stage_{i+1}"
            completed_col = f"{stage_key}_completed"

            if completed_col in user_progressions.columns:
                reached = user_progressions[completed_col].sum()
                overall[f"{stage_name}_count"] = reached

                if i > 0:
                    prev_stage = stages[i-1][1]
                    prev_count = overall[f"{prev_stage}_count"]

                    if prev_count > 0:
                        conversion_rate = reached / prev_count
                        drop_off_rate = 1 - conversion_rate
                        overall[f"{stage_name}_conversion_rate"] = conversion_rate
                        overall[f"{stage_name}_drop_off_rate"] = drop_off_rate

                        # Calculate time to convert if enabled
                        if self.calculate_time_to_convert:
                            prev_stage_key = f"stage_{i}"
                            if f"{prev_stage_key}_timestamp" in user_progressions.columns and f"{stage_key}_timestamp" in user_progressions.columns:
                                completed_users = user_progressions[user_progressions[completed_col] == True]
                                if not completed_users.empty:
                                    time_diffs = (
                                        completed_users[f"{stage_key}_timestamp"] -
                                        completed_users[f"{prev_stage_key}_timestamp"]
                                    ).dt.total_seconds() / 3600  # Convert to hours

                                    overall[f"{stage_name}_median_hours"] = time_diffs.median()

        metrics.append(overall)

        # Segment by source if enabled
        if self.segment_by_source and 'source' in user_progressions.columns:
            for source in user_progressions['source'].unique():
                if pd.isna(source):
                    continue

                source_data = user_progressions[user_progressions['source'] == source]
                segment = {'segment': source, 'cohort': 'all'}

                for i, (event, stage_name) in enumerate(stages):
                    stage_key = f"stage_{i+1}"
                    completed_col = f"{stage_key}_completed"

                    if completed_col in source_data.columns:
                        reached = source_data[completed_col].sum()
                        segment[f"{stage_name}_count"] = reached

                        if i > 0:
                            prev_stage = stages[i-1][1]
                            prev_count = segment.get(f"{prev_stage}_count", 0)

                            if prev_count > 0:
                                conversion_rate = reached / prev_count
                                segment[f"{stage_name}_conversion_rate"] = conversion_rate
                                segment[f"{stage_name}_drop_off_rate"] = 1 - conversion_rate

                metrics.append(segment)

        # Cohort analysis if enabled
        if self.group_by_cohort and 'stage_1_timestamp' in user_progressions.columns:
            user_progressions['cohort_date'] = user_progressions['stage_1_timestamp']

            if self.cohort_period == 'daily':
                user_progressions['cohort'] = user_progressions['cohort_date'].dt.date
            elif self.cohort_period == 'weekly':
                user_progressions['cohort'] = user_progressions['cohort_date'].dt.to_period('W').dt.start_time
            else:  # monthly
                user_progressions['cohort'] = user_progressions['cohort_date'].dt.to_period('M').dt.start_time

            for cohort in user_progressions['cohort'].unique():
                if pd.isna(cohort):
                    continue

                cohort_data = user_progressions[user_progressions['cohort'] == cohort]
                cohort_metric = {'segment': 'overall', 'cohort': str(cohort)}

                for i, (event, stage_name) in enumerate(stages):
                    stage_key = f"stage_{i+1}"
                    completed_col = f"{stage_key}_completed"

                    if completed_col in cohort_data.columns:
                        reached = cohort_data[completed_col].sum()
                        cohort_metric[f"{stage_name}_count"] = reached

                        if i > 0:
                            prev_stage = stages[i-1][1]
                            prev_count = cohort_metric.get(f"{prev_stage}_count", 0)

                            if prev_count > 0:
                                conversion_rate = reached / prev_count
                                cohort_metric[f"{stage_name}_conversion_rate"] = conversion_rate

                metrics.append(cohort_metric)

        result_df = pd.DataFrame(metrics)

        # Identify drop-off stages if enabled
        if self.identify_drop_offs:
            for i in range(1, len(stages)):
                stage_name = stages[i][1]
                drop_off_col = f"{stage_name}_drop_off_rate"

                if drop_off_col in result_df.columns:
                    result_df[f"{stage_name}_high_drop_off"] = result_df[drop_off_col] > self.drop_off_threshold

        return result_df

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


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Funnel Analysis', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build asset definitions."""
        _column_lineage_md = _column_lineage_metadata(self)
        _include_preview = self.include_preview_metadata
        _preview_rows = self.preview_rows
        asset_name = self.asset_name

        # Require event data
        if not self.event_data_asset_key:
            raise ValueError("Event data asset is required for funnel analysis")

        asset_ins = {
            "event_data": AssetIn(key=AssetKey.from_user_string(self.event_data_asset_key))
        }

        # Optional user data for segmentation
        if self.user_data_asset_key:
            asset_ins["user_data"] = AssetIn(key=AssetKey.from_user_string(self.user_data_asset_key))

        component = self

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
        _comp_name = "funnel_analysis"  # component directory name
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



        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        _deco_funnel_analysis_asset = asset(retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            ins=asset_ins,
            description=self.description or "Funnel analysis with conversion rates and drop-off identification",
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=self.group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def funnel_analysis_asset_compute(context: AssetExecutionContext, **inputs) -> pd.DataFrame:
            """Analyze user progression through conversion funnel."""

            stages = component._get_funnel_stages()

            if len(stages) < 2:
                raise ValueError("Funnel must have at least 2 stages configured")

            context.log.info(f"Analyzing {len(stages)}-stage funnel: {' → '.join([name for _, name in stages])}")

            # Prepare event data
            event_data = inputs.get('event_data')
            # Filter to current partition if partitioned
            if context.has_partition_key and event_data is not None:
                _pk = context.partition_key
                _is_multi = hasattr(_pk, "keys_by_dimension")
                _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                if partition_date_column and partition_date_column in event_data.columns and _date_key:
                    _in_dates = _in_partition_dates(context, event_data[partition_date_column], _date_key)
                    event_data = event_data[_in_dates]
                if partition_static_column and partition_static_column in event_data.columns and _static_key:
                    event_data = event_data[event_data[partition_static_column].astype(str) == _static_key]
                elif partition_static_column and partition_static_column in event_data.columns and not _is_multi:
                    event_data = event_data[event_data[partition_static_column].astype(str) == str(_pk)]

            prepared_data = component._prepare_event_data(event_data)

            if prepared_data.empty:
                context.log.warning("No event data available for analysis")
                return pd.DataFrame()

            context.log.info(f"Processing {len(prepared_data)} events from {prepared_data['user_id'].nunique()} users")

            # Calculate funnel based on type
            if component.funnel_type == 'linear':
                context.log.info("Calculating linear (sequential) funnel...")
                user_progressions = component._calculate_linear_funnel(prepared_data, stages)
            else:
                # Flexible funnel not implemented in this version
                context.log.warning("Flexible funnel not yet implemented, using linear")
                user_progressions = component._calculate_linear_funnel(prepared_data, stages)

            if user_progressions.empty:
                context.log.warning("No user progressions found")
                return pd.DataFrame()

            # Aggregate into metrics
            context.log.info("Aggregating funnel metrics...")
            funnel_metrics = component._aggregate_funnel_metrics(user_progressions, stages)

            # Log summary
            overall = funnel_metrics[funnel_metrics['segment'] == 'overall'].iloc[0]
            for i, (event, stage_name) in enumerate(stages):
                count = overall.get(f"{stage_name}_count", 0)
                context.log.info(f"  {stage_name}: {count} users")

                if i > 0:
                    conversion = overall.get(f"{stage_name}_conversion_rate", 0)
                    context.log.info(f"    Conversion: {conversion*100:.1f}%")

            return funnel_metrics
        @_deco_funnel_analysis_asset
        def funnel_analysis_asset(context: AssetExecutionContext, **inputs) -> pd.DataFrame:
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            _out = _run_per_partition(context, funnel_analysis_asset_compute, partitions_def, bool(partition_date_column or partition_static_column), [], inputs)
            _emit_preview(context, _out, _include_preview, _preview_rows)
            return _out


        return Definitions(assets=[funnel_analysis_asset])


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

# BEGIN output-preview helper (inlined per component; keep copies identical, see tests/test_output_preview.py)
def _emit_preview(context, df, enabled, n):
    """Attach a markdown preview of up to `n` rows to the asset's output metadata when `enabled`."""
    if not enabled or df is None or not hasattr(df, "head") or len(df) == 0:
        return
    try:
        import dagster as _dg

        if hasattr(df, "to_pandas"):
            df = df.to_pandas()
        sample = df.sample(min(n, len(df)), random_state=0) if len(df) > n * 10 else df.head(n)
        try:
            text = sample.to_markdown(index=False)
        except ImportError:
            text = "```\n" + sample.to_string(index=False) + "\n```"
        context.add_output_metadata({"preview": _dg.MetadataValue.md(text)})
    except Exception as exc:
        context.log.warning(f"preview emission failed: {exc}")
# END output-preview helper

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
