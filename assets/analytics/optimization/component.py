"""Optimization Component.

Solve linear programming and mixed-integer optimization problems using SciPy,
reading problem definitions (coefficients, bounds, constraints) from a DataFrame.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Union
import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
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


_DIR_ALIASES = {
    "<=": "<=", "=<": "<=", "<": "<=", "le": "<=", "lte": "<=",
    ">=": ">=", "=>": ">=", ">": ">=", "ge": ">=", "gte": ">=",
    "=": "=", "==": "=", "eq": "=",
}


def _var_kind(value):
    """Variable type text -> 'C' / 'I' / 'B' (C / I / B shorthand accepted)."""
    t = str(value).strip().lower() if value is not None else ""
    if t in ("", "nan", "none", "c", "continuous", "real", "float"):
        return "C"
    if t in ("i", "int", "integer"):
        return "I"
    if t in ("b", "bin", "binary", "bool", "boolean"):
        return "B"
    raise ValueError(f"optimization: unknown variable type {value!r} (use continuous, integer or binary)")


def _constraint_matrix(cons, var_names, fmt, name_col, dir_col, rhs_col, var_col, coef_col):
    """Constraints frame -> (A, directions, rhs, names); one row of A per constraint, one
    column per variable, so the constraint count is independent of the variable count."""
    import numpy as np

    index = {str(v): i for i, v in enumerate(var_names)}
    for col in (dir_col, rhs_col):
        if col not in cons.columns:
            raise ValueError(f"optimization: constraints frame needs a {col!r} column (have {list(cons.columns)})")
    if fmt == "long":
        for col in (name_col, var_col, coef_col):
            if col not in cons.columns:
                raise ValueError(f"optimization: long constraints need a {col!r} column (have {list(cons.columns)})")
        names = list(dict.fromkeys(cons[name_col].tolist()))
        pos = {n: i for i, n in enumerate(names)}
        A = np.zeros((len(names), len(var_names)))
        dirs = [None] * len(names)
        rhs = [None] * len(names)
        for _, r in cons.iterrows():
            v = str(r[var_col])
            if v not in index:
                raise ValueError(f"optimization: constraint {r[name_col]!r} names unknown variable {v!r}")
            i = pos[r[name_col]]
            A[i, index[v]] += float(r[coef_col])
            d = _DIR_ALIASES.get(str(r[dir_col]).strip().lower())
            if d is None:
                raise ValueError(f"optimization: unknown constraint direction {r[dir_col]!r}")
            if dirs[i] not in (None, d) or (rhs[i] is not None and float(r[rhs_col]) != rhs[i]):
                raise ValueError(f"optimization: constraint {r[name_col]!r} has conflicting dir/rhs rows")
            dirs[i], rhs[i] = d, float(r[rhs_col])
        return A, dirs, np.array(rhs, dtype=float), [str(n) for n in names]
    coef_cols = [c for c in cons.columns if str(c) in index]
    if not coef_cols:
        raise ValueError(
            "optimization: matrix constraints need one column per variable named like the "
            f"variable_name_column values {list(index)[:10]} (have {list(cons.columns)})"
        )
    A = np.zeros((len(cons), len(var_names)))
    for c in coef_cols:
        A[:, index[str(c)]] = cons[c].fillna(0).astype(float).to_numpy()
    dirs = []
    for d in cons[dir_col].tolist():
        dd = _DIR_ALIASES.get(str(d).strip().lower())
        if dd is None:
            raise ValueError(f"optimization: unknown constraint direction {d!r}")
        dirs.append(dd)
    names = (
        [str(n) for n in cons[name_col].tolist()] if name_col in cons.columns
        else [f"c{i}" for i in range(len(cons))]
    )
    return A, dirs, cons[rhs_col].astype(float).to_numpy(), names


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


class OptimizationComponent(Component, Model, Resolvable):
    """Component for solving linear programming optimization problems.

    Reads a problem definition DataFrame (coefficients, bounds, constraints) from
    an upstream asset and solves it using SciPy's linprog (HiGHS solver).

    Example:
        ```yaml
        type: dagster_community_components.OptimizationComponent
        attributes:
          asset_name: portfolio_optimization
          upstream_asset_key: portfolio_problem
          objective_column: expected_return
          bounds_lower_column: min_weight
          bounds_upper_column: max_weight
          maximize: true
          group_name: analytics
        ```
    """

    asset_name: str = Field(description="Name of the asset to create")

    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream asset key providing a DataFrame defining the optimization problem"
    )

    objective_column: Union[str, int] = Field(
        description="Column with objective function coefficients"
    )

    constraint_columns: Optional[List[str]] = Field(
        default=None,
        description="Columns for constraint coefficients (each column is one constraint row)"
    )

    constraint_rhs_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column with constraint right-hand side values"
    )

    bounds_lower_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column with lower bounds per variable"
    )

    bounds_upper_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column with upper bounds per variable"
    )

    method: str = Field(
        default="linprog",
        description=(
            "Solver method: 'linprog' (scipy.optimize.linprog, HiGHS; integer variables "
            "from variable_type_column are honored through its integrality option) or "
            "'milp' (scipy.optimize.milp, mixed-integer)."
        )
    )

    variable_name_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column naming each decision variable (one row per variable). Needed with "
            "constraints_asset_key: matrix constraint columns and long-form variable "
            "values refer to these names."
        ),
    )

    variable_type_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column with each variable's type: continuous (C), integer (I) or binary (B). "
            "Passed to the solver as integrality; binary "
            "variables are also bounded to 0..1. Unset: all continuous."
        ),
    )

    constraints_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional second upstream asset holding the constraints, one row per "
            "constraint (matrix form) or per constraint-variable pair (long form), each "
            "with a direction (<=, >=, =) and right-hand side, so the number of "
            "constraints is independent of the number of variables. Requires "
            "variable_name_column. Not filtered by partition. When set, "
            "constraint_columns / constraint_rhs_column are ignored."
        ),
    )

    constraints_format: Literal["matrix", "long"] = Field(
        default="matrix",
        description=(
            "Shape of the constraints frame: matrix (one row per constraint, one "
            "coefficient column per variable named like the variable_name_column values; "
            "missing coefficients are 0) or long (one row per constraint/variable pair "
            "with constraints_variable_column and constraints_coefficient_column)."
        ),
    )

    constraints_name_column: str = Field(
        default="constraint",
        description="Constraints frame column naming each constraint (optional in matrix form).",
    )

    constraints_direction_column: str = Field(
        default="dir",
        description="Constraints frame column with the direction: <=, >= or = (also le / ge / eq).",
    )

    constraints_rhs_column: str = Field(
        default="rhs",
        description="Constraints frame column with the right-hand side value.",
    )

    constraints_variable_column: str = Field(
        default="variable",
        description="Long-form constraints: column with the variable name.",
    )

    constraints_coefficient_column: str = Field(
        default="coefficient",
        description="Long-form constraints: column with the coefficient.",
    )

    objective_value_column: Optional[str] = Field(
        default=None,
        description=(
            "Name of a column to receive the optimal objective value (same on every row; "
            "null when not solved). The value is also always emitted as the "
            "objective_value metadata entry. Unset: no column."
        ),
    )

    maximize: bool = Field(
        default=False,
        description="If True, maximize the objective (default is minimize)"
    )

    group_name: Optional[str] = Field(
        default=None,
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Optimization', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        objective_column = self.objective_column
        constraint_columns = self.constraint_columns
        constraint_rhs_column = self.constraint_rhs_column
        bounds_lower_column = self.bounds_lower_column
        bounds_upper_column = self.bounds_upper_column
        method = self.method
        maximize = self.maximize
        group_name = self.group_name
        variable_name_column = self.variable_name_column
        variable_type_column = self.variable_type_column
        constraints_asset_key = self.constraints_asset_key
        constraints_format = self.constraints_format
        constraints_name_column = self.constraints_name_column
        constraints_direction_column = self.constraints_direction_column
        constraints_rhs_column = self.constraints_rhs_column
        constraints_variable_column = self.constraints_variable_column
        constraints_coefficient_column = self.constraints_coefficient_column
        objective_value_column = self.objective_value_column
        if constraints_asset_key and variable_name_column is None:
            raise ValueError("optimization: constraints_asset_key requires variable_name_column.")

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
        _comp_name = "optimization"  # component directory name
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
        _ins = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}
        if constraints_asset_key:
            _ins["constraints"] = AssetIn(key=AssetKey.from_user_string(constraints_asset_key))
        _deco_optimization_asset = asset(retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            description=self.description or (f"Optimization results ({method})"),
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            ins=_ins,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def optimization_asset_compute(context: AssetExecutionContext, upstream: pd.DataFrame, constraints_df=None) -> pd.DataFrame:
            # Filter to current partition if partitioned
            if context.has_partition_key:
                _pk = context.partition_key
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
            """Solve optimization problem defined in the upstream DataFrame."""
            try:
                from scipy.optimize import linprog
                import numpy as np
            except ImportError:
                raise ImportError("scipy and numpy are required: pip install scipy numpy")

            df = upstream.copy()
            context.log.info(f"Solving optimization problem with {len(df)} variables")

            c = df[objective_column].values.astype(float)
            if maximize:
                c = -c
            n = len(c)

            bounds = None
            if bounds_lower_column and bounds_upper_column:
                bounds = list(zip(
                    df[bounds_lower_column].values.astype(float),
                    df[bounds_upper_column].values.astype(float)
                ))

            integrality = None
            if variable_type_column is not None:
                kinds = [_var_kind(v) for v in df[variable_type_column].tolist()]
                integrality = np.array([0 if k == "C" else 1 for k in kinds])
                if "B" in kinds:
                    base = bounds or [(0.0, np.inf)] * n
                    bounds = [
                        (max(lo, 0.0), min(hi, 1.0)) if k == "B" else (lo, hi)
                        for (lo, hi), k in zip(base, kinds)
                    ]

            A_ub = b_ub = A_eq = b_eq = None
            if constraints_df is not None:
                if hasattr(constraints_df, "value") and hasattr(constraints_df, "metadata"):
                    constraints_df = constraints_df.value
                A, dirs, rhs, _names = _constraint_matrix(
                    constraints_df, df[variable_name_column].tolist(), constraints_format,
                    constraints_name_column, constraints_direction_column,
                    constraints_rhs_column, constraints_variable_column,
                    constraints_coefficient_column,
                )
                ub_rows = [i for i, d in enumerate(dirs) if d != "="]
                eq_rows = [i for i, d in enumerate(dirs) if d == "="]
                if ub_rows:
                    sign = np.array([1.0 if dirs[i] == "<=" else -1.0 for i in ub_rows])
                    A_ub = A[ub_rows] * sign[:, None]
                    b_ub = rhs[ub_rows] * sign
                if eq_rows:
                    A_eq, b_eq = A[eq_rows], rhs[eq_rows]
                context.log.info(f"{len(dirs)} constraint(s) from {constraints_asset_key}")
            elif constraint_columns and constraint_rhs_column:
                # Legacy per-variable shape (kept for backward compatibility).
                A_ub = df[constraint_columns].values.astype(float).T
                b_ub = df[constraint_rhs_column].values.astype(float)

            if method == "milp":
                from scipy.optimize import Bounds, LinearConstraint, milp

                lin = []
                if A_ub is not None:
                    lin.append(LinearConstraint(A_ub, -np.inf, b_ub))
                if A_eq is not None:
                    lin.append(LinearConstraint(A_eq, b_eq, b_eq))
                if bounds is None:
                    lo, hi = np.zeros(n), np.full(n, np.inf)
                else:
                    lo = np.array([(-np.inf if b[0] is None else b[0]) for b in bounds], dtype=float)
                    hi = np.array([(np.inf if b[1] is None else b[1]) for b in bounds], dtype=float)
                result = milp(
                    c, constraints=lin or None,
                    integrality=integrality if integrality is not None else np.zeros(n),
                    bounds=Bounds(lo, hi),
                )
            else:
                _kw = {}
                if integrality is not None and integrality.any():
                    _kw["integrality"] = integrality
                result = linprog(
                    c, A_ub=A_ub, b_ub=b_ub, A_eq=A_eq, b_eq=b_eq, bounds=bounds,
                    method="highs", **_kw,
                )

            result_df = df.copy()
            result_df["optimal_value"] = result.x if result.success else None
            result_df["status"] = result.message

            obj_val = float(-result.fun if maximize else result.fun) if result.success else 0.0
            if objective_value_column:
                result_df[objective_value_column] = obj_val if result.success else None
            context.log.info(f"Optimization status: {result.message}")
            context.log.info(f"Objective value: {obj_val}")

            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(result_df.dtypes[col]))
                for col in result_df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(result_df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
                "objective_value": MetadataValue.float(obj_val) if result.success else MetadataValue.text("not solved"),
                "solver_success": MetadataValue.bool(bool(result.success)),
                "solver_status": MetadataValue.text(str(result.message)),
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
            if include_preview and len(result_df) > 0:
                try:
                    _prev = result_df.sample(min(preview_rows, len(result_df))) if len(result_df) > preview_rows * 10 else result_df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            context.add_output_metadata(_metadata)
            return result_df
        @_deco_optimization_asset
        def optimization_asset(context: AssetExecutionContext, upstream: pd.DataFrame, **kwargs) -> pd.DataFrame:
            return _run_per_partition(context, optimization_asset_compute, partitions_def, bool(partition_date_column or partition_static_column), [upstream], {"constraints_df": kwargs.get("constraints")})


        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[optimization_asset])


        return Definitions(assets=[optimization_asset], asset_checks=list(_schema_checks))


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
