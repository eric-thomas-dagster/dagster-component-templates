"""Enhanced Data Quality Checks with Automatic Processing Mode Selection.

Simplified API:
- data_source_type: "database" or "dataframe" (WHERE data comes from)
- Auto-detects whether to use SQL or fetch-to-dataframe (HOW to process)
- Auto-selects pandas/polars based on data size (IMPLEMENTATION DETAIL)
"""

from typing import Optional, List, Dict, Any, Union, Literal
import dagster as dg
from dagster import AssetKey, asset_check, AssetCheckResult, AssetCheckExecutionContext, MetadataValue, DagsterEventType, EventRecordsFilter
from pydantic import BaseModel, ConfigDict, Field, model_validator, ValidationError
import pandas as pd
import numpy as np
import os

import re
from enum import Enum

# scipy is NOT a hard dependency -- only the checks that actually do a real
# statistical test (Benford's law chi-square, distribution_change's KS-test,
# correlation's significance p-value) need it. A module-level `from scipy
# import stats` here used to make the WHOLE component -- including row
# count and null checks that have nothing to do with scipy -- fail to import
# when scipy wasn't installed. Each of those three methods imports it
# locally instead.


# ═══════════════════════════════════════════════════════════════
# ENUMS FOR TYPE SAFETY AND BETTER DOCUMENTATION
# ═══════════════════════════════════════════════════════════════

# BEGIN sibling defs (skip self)
def _build_sibling_defs(context, search_path):
    """Build the components in `search_path` except the one being built now (and any folder that
    contains it). `context.build_defs(parent)` would build this component again from inside its
    own build and recurse until RecursionError, which surfaced only as "matched no assets"."""
    from pathlib import Path as _P
    import dagster as _dg
    import logging as _logging
    search_path = _P(search_path)
    if not search_path.is_dir():
        return context.build_defs(search_path)
    own = _P(context.path).resolve()
    # Components that look around them build each other. Dagster keeps what it has built, but not what it is still building, so
    # those are left out; the list is on the project's own tree, where every component of this kind sees it.
    tree = getattr(context, "component_tree", None)
    building = vars(tree).setdefault("_looking_at_siblings", []) if hasattr(tree, "__dict__") else []
    parts = []
    for child in sorted(search_path.iterdir()):
        if child.name.startswith(("_", ".")) or child.name in ("defs.yaml", "component.yaml"):
            continue
        if not (child.is_dir() or child.suffix in (".py", ".yaml", ".yml")):
            continue
        r = child.resolve()
        if any(r == one or r in one.parents for one in (own, *building)):
            continue
        building.append(own)
        try:
            d = context.build_defs(child)
        except Exception as _exc:  # one broken sibling must not hide the others
            _logging.getLogger(__name__).warning(f"Skipping sibling {child.name} during asset discovery ({type(_exc).__name__}: {_exc})")
            continue
        finally:
            building.pop()
        if d is not None:
            parts.append(d)
    return _dg.Definitions.merge(*parts) if parts else None
# END sibling defs (skip self)


class ComparisonOperator(str, Enum):
    """Comparison operators for validation checks."""
    EQUALS = "equals"
    NOT_EQUALS = "not_equals"
    GREATER_THAN = "greater_than"
    LESS_THAN = "less_than"
    GREATER_THAN_OR_EQUAL = "greater_than_or_equal"
    LESS_THAN_OR_EQUAL = "less_than_or_equal"
    CONTAINS = "contains"
    NOT_CONTAINS = "not_contains"
    IS_NULL = "is_null"
    IS_NOT_NULL = "is_not_null"


class CheckSeverity(str, Enum):
    """Severity levels for asset checks."""
    WARN = "WARN"
    ERROR = "ERROR"


class CorrelationMethod(str, Enum):
    """Statistical correlation methods."""
    PEARSON = "pearson"
    SPEARMAN = "spearman"
    KENDALL = "kendall"


class PredictionMethod(str, Enum):
    """Methods for time series prediction."""
    MOVING_AVERAGE = "moving_average"
    LINEAR_REGRESSION = "linear_regression"
    EXPONENTIAL_SMOOTHING = "exponential_smoothing"
    ARIMA = "arima"


class StatisticalTestMethod(str, Enum):
    """Statistical test methods for distribution analysis."""
    KS_TEST = "ks_test"
    CHI_SQUARE = "chi_square"


class AnomalyDetectionMethod(str, Enum):
    """Methods for anomaly detection."""
    Z_SCORE = "z_score"
    IQR = "iqr"
    ISOLATION_FOREST = "isolation_forest"


class ValidationType(str, Enum):
    """Types of cross-table validation."""
    ROW_COUNT = "row_count"
    COLUMN_VALUES = "column_values"
    AGGREGATE = "aggregate"


class AggregateFunction(str, Enum):
    """SQL aggregate functions."""
    SUM = "sum"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    COUNT = "count"


class DataSourceType(str, Enum):
    """Data source types for processing mode selection."""
    DATABASE = "database"
    DATAFRAME = "dataframe"


class SampleMethod(str, Enum):
    """Data sampling methods."""
    RANDOM = "random"
    TOP = "top"


# ═══════════════════════════════════════════════════════════════
# DATAFRAME HELPER METHODS (Unified Pandas/Polars operations)
# ═══════════════════════════════════════════════════════════════

def _is_polars(df) -> bool:
    """Check if dataframe is a Polars DataFrame.

    Pandas DataFrames are checked for explicitly first: pandas 3.1+ added its own
    `DataFrame.select`, so a bare `hasattr(df, 'select')` duck-type check (the previous
    implementation) misidentifies every pandas>=3.1 DataFrame as polars."""
    if isinstance(df, pd.DataFrame):
        return False
    try:
        import polars as pl
    except ImportError:
        return hasattr(df, 'select')
    return isinstance(df, pl.DataFrame)


def _said(what: str, description: str) -> str:
    """`what: description`, unless the description already begins with it."""
    return description if description.lower().startswith(what.lower()) else f"{what}: {description}"


def _get_unique_values(df, column: str) -> list:
    """Get unique values from a column, works with both Pandas and Polars."""
    # Get actual column name with case-insensitive matching
    actual_column = _get_actual_column_name(df, column)
    
    if _is_polars(df):
        return df.select(actual_column).unique().to_numpy().flatten().tolist()
    else:
        return df[actual_column].unique().tolist()


def _get_groups(df, group_by: str) -> list:
    """Get unique groups from group_by column."""
    return _get_unique_values(df, group_by)


def _get_column_values(df, column: str) -> list:
    """Get all values from a column as a list."""
    return _convert_to_numpy(df, column).tolist()


def _derive_range_bounds_from_tolerance(min_value, max_value, column_config: Dict[str, Any]):
    """range_check per-column tolerance shortcut: `target_value` + `tolerance_pct` (a percentage
    of target_value's own magnitude) derives `min_value`/`max_value` so callers don't have to
    hand-compute them -- matches Airflow's SQLColumnCheckOperator `equal_to`/`geq_to`/`leq_to`
    + `tolerance` semantics. `tolerance_check_type` picks which (default `equal_to`, both bounds):
      - `equal_to` -- derives BOTH min_value and max_value (target_value +/- tolerance_amount)
      - `geq_to`   -- derives ONLY min_value (target_value - tolerance_amount); no upper bound
      - `leq_to`   -- derives ONLY max_value (target_value + tolerance_amount); no lower bound
    An explicitly-set `min_value`/`max_value` always wins over a derived one. Returns the
    (possibly unchanged) `(min_value, max_value)` pair; raises ValueError on an unknown
    `tolerance_check_type` (caught by each caller's own broad except, surfaced as a failed
    check with a clear message -- never a silent pass-through or a bare crash)."""
    target_value = column_config.get("target_value")
    tolerance_pct = column_config.get("tolerance_pct")
    if target_value is None or tolerance_pct is None:
        return min_value, max_value
    # `.get(key, default)` only falls back when the KEY IS ABSENT -- but
    # RangeCheckColumnSpec (a typed Pydantic model) always includes this key, explicitly set to
    # None when the user didn't configure it. `or` catches both "absent" and "present but None".
    tolerance_check_type = column_config.get("tolerance_check_type") or "equal_to"
    tolerance_amount = abs(target_value) * (tolerance_pct / 100.0)
    if tolerance_check_type == "equal_to":
        if min_value is None:
            min_value = target_value - tolerance_amount
        if max_value is None:
            max_value = target_value + tolerance_amount
    elif tolerance_check_type == "geq_to":
        if min_value is None:
            min_value = target_value - tolerance_amount
    elif tolerance_check_type == "leq_to":
        if max_value is None:
            max_value = target_value + tolerance_amount
    else:
        raise ValueError(
            f"range_check: tolerance_check_type must be equal_to|geq_to|leq_to; "
            f"got {tolerance_check_type!r}"
        )
    return min_value, max_value


def _get_dataframe_shape(df) -> tuple:
    """Get dataframe shape (rows, columns)."""
    if _is_polars(df):
        return df.shape
    else:
        return df.shape


def _get_dataframe_columns(df) -> list:
    """Get list of column names."""
    if _is_polars(df):
        return df.columns
    else:
        return df.columns.tolist()

def _get_actual_column_name(df, column_name: str) -> str:
    """Get the actual column name from DataFrame with case-insensitive matching."""
    available_columns = _get_dataframe_columns(df)
    
    # First try exact match
    if column_name in available_columns:
        return column_name
    
    # Fall back to case-insensitive match
    for col in available_columns:
        if col.lower() == column_name.lower():
            return col
    
    # If no match found, raise error with helpful message
    raise ValueError(f"Column '{column_name}' not found in dataframe. Available columns: {available_columns}")


def _get_dataframe_dtypes(df) -> dict:
    """Get column data types."""
    if _is_polars(df):
        return {col: str(dtype) for col, dtype in df.schema.items()}
    else:
        return {col: str(dtype) for col, dtype in df.dtypes.items()}


def _filter_dataframe_by_condition(df, condition) -> Any:
    """Filter dataframe by condition, works with both Pandas and Polars."""
    if _is_polars(df):
        return df.filter(condition)
    else:
        return df[condition]


def _group_dataframe(df, group_by: str) -> Any:
    """Group dataframe by column with case-insensitive matching."""
    # Get available columns
    available_columns = _get_dataframe_columns(df)
    
    # First try exact match
    if group_by in available_columns:
        actual_column = group_by
    else:
        # Fall back to case-insensitive match
        actual_column = None
        for col in available_columns:
            if col.lower() == group_by.lower():
                actual_column = col
                break
        
        if actual_column is None:
            raise ValueError(f"Column '{group_by}' not found in dataframe. Available columns: {available_columns}")
    
    # Group by the actual column name
    if _is_polars(df):
        return df.group_by(actual_column)
    else:
        return df.groupby(actual_column)


def _aggregate_grouped(df, agg_dict: dict) -> Any:
    """Aggregate grouped dataframe."""
    if _is_polars(df):
        return df.agg(agg_dict)
    else:
        return df.agg(agg_dict)


def _count_rows(df) -> int:
    """Count total rows in dataframe."""
    if _is_polars(df):
        return df.height
    else:
        return len(df)


def _count_null_values(df, column: str) -> int:
    """Count null values in a column."""
    if _is_polars(df):
        return df.select(column).null_count().item()
    else:
        # pandas' .sum() on a boolean Series returns numpy.int64, not a plain
        # int -- `numpy.int64(0) == 0` is `numpy.bool_`, not a Python bool,
        # which Dagster's AssetCheckResult(passed=...) rejects outright
        # (ParameterCheckError: "not a bool"). Cast at the source so every
        # caller gets a real int, matching this function's own annotation.
        return int(df[column].isnull().sum())


def _get_column_statistics(df, column: str) -> dict:
    """Get basic statistics for a column."""
    if _is_polars(df):
        stats = df.select(column).describe()
        return {
            'count': stats['count'].item(),
            'mean': stats['mean'].item(),
            'std': stats['std'].item(),
            'min': stats['min'].item(),
            'max': stats['max'].item()
        }
    else:
        desc = df[column].describe()
        return {
            'count': desc['count'],
            'mean': desc['mean'],
            'std': desc['std'],
            'min': desc['min'],
            'max': desc['max']
        }


def _sample_dataframe(df, n: int, method: str = "random") -> Any:
    """Sample dataframe rows."""
    if _is_polars(df):
        if method == "random":
            return df.sample(n=n)
        else:  # top
            return df.head(n)
    else:
        if method == "random":
            return df.sample(n=min(n, len(df)))
        else:  # top
            return df.head(n)


def _select_columns(df, columns: list) -> Any:
    """Select specific columns from dataframe."""
    if _is_polars(df):
        return df.select(columns)
    else:
        return df[columns]


def _sort_dataframe(df, by: str, ascending: bool = True) -> Any:
    """Sort dataframe by column."""
    if _is_polars(df):
        return df.sort(by, descending=not ascending)
    else:
        return df.sort_values(by=by, ascending=ascending)


def _drop_duplicates(df, subset: list = None) -> Any:
    """Drop duplicate rows."""
    if _is_polars(df):
        return df.unique(subset=subset)
    else:
        return df.drop_duplicates(subset=subset)


def _convert_to_numpy(df, column: str) -> np.ndarray:
    """Convert column to numpy array."""
    if _is_polars(df):
        return df.select(column).to_numpy().flatten()
    else:
        return df[column].to_numpy()


def _get_correlation(df, col1: str, col2: str) -> float:
    """Calculate correlation between two columns."""
    if _is_polars(df):
        return df.select([col1, col2]).corr().item()
    else:
        return df[col1].corr(df[col2])


def _apply_regex_filter(df, column: str, pattern: str) -> Any:
    """Apply regex filter to column."""
    if _is_polars(df):
        return df.filter(df[column].str.contains(pattern))
    else:
        return df[df[column].str.contains(pattern, na=False)]


def _get_value_counts(df, column: str) -> dict:
    """Get value counts for a column."""
    if _is_polars(df):
        counts = df.select(column).value_counts()
        return dict(zip(counts[column].to_list(), counts['count'].to_list()))
    else:
        return df[column].value_counts().to_dict()


def _is_numeric_column(df, column: str) -> bool:
    """Check if column contains numeric data."""
    dtypes = _get_dataframe_dtypes(df)
    column_dtype = dtypes.get(column, '').lower()
    
    # Check for numeric types
    numeric_types = ['int64', 'int32', 'int16', 'int8', 'float64', 'float32', 'float16']
    return column_dtype in numeric_types


def _get_column_min_max(df, column: str) -> tuple:
    """Get min and max values for a column."""
    if _is_polars(df):
        stats = df.select(column).describe()
        return stats['min'].item(), stats['max'].item()
    else:
        return df[column].min(), df[column].max()


def _get_column_mean(df, column: str) -> float:
    """Get mean value for a column."""
    if _is_polars(df):
        return df.select(column).mean().item()
    else:
        return df[column].mean()


def _get_column_sum(df, column: str) -> float:
    """Get sum value for a column."""
    if _is_polars(df):
        return df.select(column).sum().item()
    else:
        return df[column].sum()


def _get_column_max(df, column: str) -> float:
    """Get max value for a column."""
    if _is_polars(df):
        return df.select(column).max().item()
    else:
        return df[column].max()


def _get_column_min(df, column: str) -> float:
    """Get min value for a column."""
    if _is_polars(df):
        return df.select(column).min().item()
    else:
        return df[column].min()


def _get_column_std(df, column: str) -> float:
    """Get standard deviation for a column."""
    if _is_polars(df):
        return df.select(column).std().item()
    else:
        return df[column].std()


def _get_column_var(df, column: str) -> float:
    """Get variance for a column."""
    if _is_polars(df):
        return df.select(column).var().item()
    else:
        return df[column].var()


def _get_column_median(df, column: str) -> float:
    """Get median value for a column."""
    if _is_polars(df):
        return df.select(column).median().item()
    else:
        return df[column].median()


def _get_column_mode(df, column: str) -> float:
    """Get mode value for a column."""
    if _is_polars(df):
        # Polars doesn't have mode, use pandas logic
        mode_values = df[column].mode()
        return float(mode_values[0]) if len(mode_values) > 0 else 0.0
    else:
        mode_values = df[column].mode()
        return float(mode_values[0]) if len(mode_values) > 0 else 0.0


def _get_column_range(df, column: str) -> float:
    """Get range (max - min) for a column."""
    min_val, max_val = _get_column_min_max(df, column)
    return float(max_val - min_val) if max_val is not None and min_val is not None else 0.0


def _get_column_iqr(df, column: str) -> float:
    """Get interquartile range for a column."""
    if _is_polars(df):
        q75 = df.select(column).quantile(0.75).item()
        q25 = df.select(column).quantile(0.25).item()
    else:
        q75 = df[column].quantile(0.75)
        q25 = df[column].quantile(0.25)
    return float(q75 - q25) if q75 is not None and q25 is not None else 0.0


def _get_grouped_metric_values(df, metric: str, group_by: str) -> dict:
    """Get metric values grouped by a column using helper methods."""
    values = {}
    
    # Get the actual column name for grouping (handles case sensitivity)
    available_columns = _get_dataframe_columns(df)
    actual_group_column = None
    
    # First try exact match
    if group_by in available_columns:
        actual_group_column = group_by
    else:
        # Fall back to case-insensitive match
        for col in available_columns:
            if col.lower() == group_by.lower():
                actual_group_column = col
                break
        
        if actual_group_column is None:
            raise ValueError(f"Column '{group_by}' not found in dataframe. Available columns: {available_columns}")
    
    if metric == "num_rows":
        # Count rows per group
        grouped_df = _group_dataframe(df, group_by)  # This now handles case sensitivity internally
        if _is_polars(df):
            import polars as pl
            result = grouped_df.agg(pl.count().alias("count"))
            for row in result.iter_rows(named=True):
                values[str(row[actual_group_column])] = float(row["count"])
        else:
            result = grouped_df.size()
            values = {str(k): float(v) for k, v in result.items()}
    elif ":" in metric:
        metric_type, column = metric.split(":", 1)
        grouped_df = _group_dataframe(df, group_by)  # This now handles case sensitivity internally
        
        if _is_polars(df):
            import polars as pl
            
            if metric_type == "mean":
                result = grouped_df.agg(pl.col(column).mean().alias("mean_val"))
                for row in result.iter_rows(named=True):
                    values[str(row[actual_group_column])] = float(row["mean_val"])
            elif metric_type == "sum":
                result = grouped_df.agg(pl.col(column).sum().alias("sum_val"))
                for row in result.iter_rows(named=True):
                    values[str(row[actual_group_column])] = float(row["sum_val"])
            elif metric_type == "max":
                result = grouped_df.agg(pl.col(column).max().alias("max_val"))
                for row in result.iter_rows(named=True):
                    values[str(row[actual_group_column])] = float(row["max_val"])
            elif metric_type == "min":
                result = grouped_df.agg(pl.col(column).min().alias("min_val"))
                for row in result.iter_rows(named=True):
                    values[str(row[actual_group_column])] = float(row["min_val"])
            elif metric_type == "distinct_count":
                result = grouped_df.agg(pl.col(column).n_unique().alias("distinct_count"))
                for row in result.iter_rows(named=True):
                    values[str(row[actual_group_column])] = float(row["distinct_count"])
            elif metric_type == "null_count":
                result = grouped_df.agg(pl.col(column).null_count().alias("null_count"))
                for row in result.iter_rows(named=True):
                    values[str(row[actual_group_column])] = float(row["null_count"])
            elif metric_type == "null_pct":
                result = grouped_df.agg([
                    pl.col(column).null_count().alias("nulls"),
                    pl.count().alias("total")
                ])
                for row in result.iter_rows(named=True):
                    pct = (row["nulls"] / row["total"] * 100) if row["total"] > 0 else 0
                    values[str(row[actual_group_column])] = float(pct)
        else:
            # Pandas implementation
            if metric_type == "mean":
                result = grouped_df[column].mean()
                values = {str(k): float(v) for k, v in result.items()}
            elif metric_type == "sum":
                result = grouped_df[column].sum()
                values = {str(k): float(v) for k, v in result.items()}
            elif metric_type == "max":
                result = grouped_df[column].max()
                values = {str(k): float(v) for k, v in result.items()}
            elif metric_type == "min":
                result = grouped_df[column].min()
                values = {str(k): float(v) for k, v in result.items()}
            elif metric_type == "distinct_count":
                result = grouped_df[column].nunique()
                values = {str(k): float(v) for k, v in result.items()}
            elif metric_type == "null_count":
                result = grouped_df[column].isnull().sum()
                values = {str(k): float(v) for k, v in result.items()}
            elif metric_type == "null_pct":
                result = grouped_df[column].apply(lambda x: (x.isnull().sum() / len(x) * 100) if len(x) > 0 else 0)
                values = {str(k): float(v) for k, v in result.items()}
    
    return values


# ═══════════════════════════════════════════════════════════════
# DATAFRAME ADAPTER CLASS
# ═══════════════════════════════════════════════════════════════

class DataFrameAdapter:
    """Adapter class to handle both Pandas and Polars dataframes uniformly.
    
    This class encapsulates the differences between Pandas and Polars dataframes,
    providing a unified interface for common operations.
    """
    
    def __init__(self, df):
        """Initialize the adapter with a dataframe."""
        self.df = df
        self.is_polars = _is_polars(df)
    
    def get_groups(self, col):
        """Get unique values from a column."""
        if self.is_polars:
            return self.df.select(col).unique().to_numpy().flatten()
        else:
            return self.df[col].unique()
    
    def filter(self, col, val):
        """Filter dataframe by column value."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return self.df.filter(self.df[actual_column] == val)
        else:
            return self.df[self.df[actual_column] == val]
    
    def group_by(self, col):
        """Group dataframe by column."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return self.df.group_by(actual_column)
        else:
            return self.df.groupby(actual_column)
    
    def select_columns(self, cols):
        """Select specific columns."""
        if self.is_polars:
            return self.df.select(cols)
        else:
            return self.df[cols]
    
    def count_rows(self):
        """Count total rows."""
        if self.is_polars:
            return self.df.height
        else:
            return len(self.df)
    
    def get_shape(self):
        """Get dataframe shape."""
        if self.is_polars:
            return (self.df.height, len(self.df.columns))
        else:
            return self.df.shape
    
    def get_columns(self):
        """Get column names."""
        if self.is_polars:
            return self.df.columns
        else:
            return list(self.df.columns)
    
    def get_dtypes(self):
        """Get column data types."""
        if self.is_polars:
            return {col: str(dtype) for col, dtype in self.df.schema.items()}
        else:
            return {col: str(dtype) for col, dtype in self.df.dtypes.items()}
    
    def count_nulls(self, col):
        """Count null values in a column."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return self.df.select(actual_column).null_count().item()
        else:
            return self.df[actual_column].isnull().sum()
    
    def get_column_values(self, col):
        """Get all values from a column."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return self.df.select(actual_column).to_numpy().flatten()
        else:
            return self.df[actual_column].values
    
    def get_column_statistics(self, col):
        """Get basic statistics for a column."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            stats = self.df.select(actual_column).describe()
            return {
                'mean': stats.select('mean').item(),
                'count': stats.select('count').item(),
                'std': stats.select('std').item(),
                'min': stats.select('min').item(),
                'max': stats.select('max').item()
            }
        else:
            # Cast pandas/numpy scalars to Python natives — Dagster's metadata
            # serializer can't handle numpy.float64/int64 directly.
            return {
                'mean': float(self.df[actual_column].mean()),
                'std': float(self.df[actual_column].std()),
                'min': float(self.df[actual_column].min()),
                'max': float(self.df[actual_column].max()),
                'count': int(self.df[actual_column].count()),
            }
    
    def sample(self, n, method="random"):
        """Sample rows from dataframe."""
        if self.is_polars:
            if method == "random":
                return self.df.sample(n=n)
            else:  # top
                return self.df.head(n)
        else:
            if method == "random":
                return self.df.sample(n=n)
            else:  # top
                return self.df.head(n)
    
    def sort(self, by, ascending=True):
        """Sort dataframe by column."""
        if self.is_polars:
            return self.df.sort(by, descending=not ascending)
        else:
            return self.df.sort_values(by, ascending=ascending)
    
    def drop_duplicates(self, subset=None):
        """Drop duplicate rows."""
        if self.is_polars:
            return self.df.unique(subset=subset)
        else:
            return self.df.drop_duplicates(subset=subset)
    
    def to_numpy(self, col):
        """Convert column to numpy array."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return self.df.select(actual_column).to_numpy().flatten()
        else:
            return self.df[actual_column].to_numpy()
    
    def apply_condition(self, condition):
        """Apply a boolean condition to filter dataframe."""
        if self.is_polars:
            return self.df.filter(condition)
        else:
            return self.df[condition]
    
    def aggregate(self, group_col, agg_dict):
        """Aggregate dataframe by group."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, group_col)
        
        if self.is_polars:
            return self.df.group_by(actual_column).agg(agg_dict)
        else:
            return self.df.groupby(actual_column).agg(agg_dict)
    
    def get_value_counts(self, col):
        """Get value counts for a column."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return self.df.select(actual_column).value_counts().to_dict()
        else:
            return self.df[actual_column].value_counts().to_dict()
    
    def is_numeric_column(self, col):
        """Check if column is numeric."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(self.df, col)
        
        if self.is_polars:
            return str(self.df.schema[actual_column]) in ['Int64', 'Float64', 'Int32', 'Float32']
        else:
            return pd.api.types.is_numeric_dtype(self.df[actual_column])
    
    def get_correlation(self, col1, col2):
        """Get correlation between two columns."""
        # Get actual column names with case-insensitive matching
        actual_col1 = _get_actual_column_name(self.df, col1)
        actual_col2 = _get_actual_column_name(self.df, col2)
        
        if self.is_polars:
            return self.df.select(actual_col1, actual_col2).corr().item()
        else:
            return self.df[actual_col1].corr(self.df[actual_col2])
    
    def is_duplicated(self, df, subset=None):
        """Check for duplicated rows."""
        if self.is_polars:
            if subset:
                return df.select(subset).is_duplicated()
            else:
                return df.is_duplicated()
        else:
            return df.duplicated(subset=subset, keep=False)

# ═══════════════════════════════════════════════════════════════
# METADATA HELPER UTILITIES
# ═══════════════════════════════════════════════════════════════

def build_metadata(query, query_result, expected=None, comparison=None, df=None, group_by=None, groups=None, failed_groups=None, allowed_failures=0,
                  additional_metadata=None, error=None, processing_mode=None, metric=None, metric_value=None, failure_reasons=None,
                  total_nulls=None, null_counts=None, total_columns=None, validation_results=None, 
                  correlation=None, p_value=None, entropy_value=None, benford_results=None, pattern_results=None,
                  anomaly_score=None, threshold=None, method=None, confidence=None, significance_level=None):
    """Build standardized metadata for AssetCheckResult objects.
    
    Args:
        query: The query that was executed
        query_result: The result of the query
        expected: Expected result for comparison
        comparison: Comparison operator used
        df: Dataframe that was processed
        group_by: Column used for grouping
        groups: Dictionary of group results
        failed_groups: List of failed groups
        allowed_failures: Number of allowed failures
        additional_metadata: Additional metadata dictionary to merge
        error: Error message if check failed
        processing_mode: Processing mode (sql, dataframe, etc.)
        metric: Metric being checked
        metric_value: Value of the metric
        failure_reasons: List of failure reasons
        total_nulls: Total number of null values
        null_counts: Dictionary of null counts by column
        total_columns: Total number of columns checked
        validation_results: Validation results dictionary
        correlation: Correlation coefficient
        p_value: P-value for statistical tests
        entropy_value: Entropy value
        benford_results: Benford's Law results
        pattern_results: Pattern matching results
        anomaly_score: Anomaly detection score
        threshold: Threshold value used
        method: Method used for analysis
        confidence: Confidence level
        significance_level: Significance level for tests
    
    Returns:
        dict: Standardized metadata dictionary
    """
    # query_result carries whatever a check computed (a row count, a failed-row
    # count, a correlation, a group->value dict, or the literal string "ERROR")
    # -- stringifying every shape unconditionally meant numeric results (e.g.
    # row_count, failed_count, entropy) rendered as text metadata in the UI
    # instead of int/float, losing numeric formatting/sorting/plotting there.
    if isinstance(query_result, bool):
        query_result_metadata = MetadataValue.bool(query_result)
    elif isinstance(query_result, int):
        query_result_metadata = MetadataValue.int(query_result)
    elif isinstance(query_result, float):
        query_result_metadata = MetadataValue.float(query_result)
    elif isinstance(query_result, dict):
        query_result_metadata = MetadataValue.json(query_result)
    else:
        query_result_metadata = MetadataValue.text(str(query_result) if query_result is not None else "None")

    metadata = {
        "query": MetadataValue.text(query),
        "query_result": query_result_metadata,
    }
    
    # Add error if provided
    if error:
        metadata["error"] = MetadataValue.text(str(error))
    
    # Add dataframe information if provided
    if df is not None:
        metadata.update({
            "dataframe_type": MetadataValue.text(type(df).__module__.split('.')[0]),
            "filtered": MetadataValue.bool(df is not None)
        })
    
    # Add processing mode if provided
    if processing_mode:
        metadata["processing_mode"] = MetadataValue.text(processing_mode)
    
    # Add comparison information if provided
    if expected is not None:
        metadata.update({
            "expected_result": MetadataValue.text(str(expected)),
            "comparison": MetadataValue.text(str(comparison))
        })
    
    # Add metric information if provided
    if metric:
        metadata["metric"] = MetadataValue.text(metric)
    if metric_value is not None:
        metadata["metric_value"] = MetadataValue.float(float(metric_value))
    
    # Add failure reasons if provided
    if failure_reasons:
        metadata["failure_reasons"] = MetadataValue.json(failure_reasons)
    
    # Add null check information if provided
    if total_nulls is not None:
        metadata["total_nulls"] = MetadataValue.int(total_nulls)
    if null_counts:
        metadata["null_counts"] = MetadataValue.json(null_counts)
    
    # Add validation information if provided
    if total_columns is not None:
        metadata["total_columns"] = MetadataValue.int(total_columns)
    if validation_results:
        metadata["validation_results"] = MetadataValue.json(validation_results)
    
    # Add statistical test information if provided
    if correlation is not None:
        metadata["correlation"] = MetadataValue.float(float(correlation))
    if p_value is not None:
        metadata["p_value"] = MetadataValue.float(float(p_value))
    
    # Add entropy information if provided
    if entropy_value is not None:
        metadata["entropy_value"] = MetadataValue.float(float(entropy_value))
    
    # Add Benford's Law results if provided
    if benford_results:
        metadata["benford_results"] = MetadataValue.json(benford_results)
    
    # Add pattern matching results if provided
    if pattern_results:
        metadata["pattern_results"] = MetadataValue.json(pattern_results)
    
    # Add anomaly detection information if provided
    if anomaly_score is not None:
        metadata["anomaly_score"] = MetadataValue.float(float(anomaly_score))
    if threshold is not None:
        metadata["threshold"] = MetadataValue.float(float(threshold))
    
    # Add method information if provided
    if method:
        metadata["method"] = MetadataValue.text(str(method))
    if confidence is not None:
        metadata["confidence"] = MetadataValue.float(float(confidence))
    if significance_level is not None:
        metadata["significance_level"] = MetadataValue.float(float(significance_level))
    
    # Add grouping information if provided
    if group_by:
        metadata.update({
            "group_by": MetadataValue.text(group_by),
            "total_groups": MetadataValue.int(len(groups) if groups else 0),
            "failed_groups_count": MetadataValue.int(len(failed_groups) if failed_groups else 0),
            "allowed_failures": MetadataValue.int(allowed_failures)
        })
        
        # Add group results if available
        if groups:
            metadata["group_results"] = MetadataValue.json({str(k): float(v) for k, v in groups.items()})
        
        # Add failed groups details if available
        if failed_groups:
            metadata["failed_groups"] = MetadataValue.json(failed_groups)
    
    # Add any additional metadata if provided
    if additional_metadata:
        metadata.update(additional_metadata)
    
    return metadata

# ═══════════════════════════════════════════════════════════════
# SHARED CHECK EXECUTOR UTILITY
# ═══════════════════════════════════════════════════════════════

def _range_says(result: Dict[str, Any]) -> str:
    """What a range check found, in rows: a person (or an AI) reading only this line shouldn't take a count of columns for one."""
    def plain(v):
        return str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)

    said = []
    for column, r in result.get("range_validation_results", {}).items():
        if r["passed"]:
            continue
        lo, hi = (None if v is None else plain(v) for v in (r["min_value"], r["max_value"]))
        limit = f"below {lo}" if hi is None else f"above {hi}" if lo is None else f"outside {lo} to {hi}"
        n = int(r["outlier_count"])
        shown = [plain(v) for v in r.get("outliers", [])[:5]]
        values = f" ({', '.join(shown)}{', ...' if n > len(shown) else ''})" if shown else ""
        said.append(f"{n} of {int(r['total_values'])} values in {column} {'is' if n == 1 else 'are'} {limit}{values}")
    return f"Range validation: {'; '.join(said)}" if said else result.get("description", "Range validation")


class SharedCheckExecutor:
    """Utility class for executing data quality checks with common patterns.
    
    This class abstracts the logic of:
    - Fetching and filtering data
    - Handling grouped vs non-grouped queries
    - Executing code safely (exec + local vars)
    - Comparing results via _compare_values
    """
    
    def __init__(self, component):
        """Initialize with the component instance for access to configuration."""
        self.component = component
    
    def execute_dataframe_check(
        self,
        context: AssetCheckExecutionContext,
        df: Any,
        query: str,
        expected_result: Optional[Any] = None,
        comparison: Union[str, ComparisonOperator] = ComparisonOperator.EQUALS,
        group_by: Optional[str] = None,
        allowed_failures: int = 0,
        description: str = "Dataframe check"
    ) -> AssetCheckResult:
        """Execute a dataframe check with support for grouped and non-grouped scenarios.
        
        Args:
            context: Asset check execution context
            df: Input dataframe (Pandas or Polars)
            query: Query to execute (Python code or dataframe expression)
            expected_result: Expected result for comparison
            comparison: Comparison operator
            group_by: Column to group by (None for non-grouped)
            allowed_failures: Number of groups allowed to fail
            description: Description for the check
            
        Returns:
            AssetCheckResult with check results
        """
        try:
            # Apply filtering
            filtered_df = self.component._filter_dataframe(df)
            
            if group_by:
                return self._execute_grouped_dataframe_check(
                    context, filtered_df, query, expected_result, 
                    comparison, group_by, allowed_failures, description
                )
            else:
                return self._execute_non_grouped_dataframe_check(
                    context, filtered_df, query, expected_result, 
                    comparison, description
                )
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"{description} failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )
    
    def _execute_grouped_dataframe_check(
        self,
        context: AssetCheckExecutionContext,
        df: Any,
        query: str,
        expected_result: Optional[Any],
        comparison: Union[str, ComparisonOperator],
        group_by: str,
        allowed_failures: int,
        description: str
    ) -> AssetCheckResult:
        """Execute dataframe check with grouping."""
        group_results = {}
        failed_groups = []
        total_groups = 0
        
        # Get unique groups using helper method
        groups = _get_groups(df, group_by)
        total_groups = len(groups)
        
        for group_name in groups:
            # Filter data for this group
            if _is_polars(df):
                group_df = df.filter(df[group_by] == group_name)
            else:
                group_df = df[df[group_by] == group_name]
            
            # Execute query for this group
            try:
                metric_value = self._execute_safe_query(group_df, query)
                group_results[str(group_name)] = metric_value
                
                # Check if this group passes validation
                if expected_result is not None:
                    if not self.component._compare_values(str(metric_value), str(expected_result), comparison):
                        failed_groups.append({
                            "group": str(group_name),
                            "actual": metric_value,
                            "expected": expected_result
                        })
            except Exception as e:
                failed_groups.append({
                    "group": str(group_name),
                    "error": str(e)
                })
        
        # Determine overall pass/fail
        passed = len(failed_groups) <= allowed_failures
        
        return AssetCheckResult(
            passed=passed,
            description=f"{description} grouped by {group_by}: {total_groups - len(failed_groups)}/{total_groups} groups passed",
            metadata=build_metadata(
                query=query,
                query_result=group_results,
                df=df,
                group_by=group_by,
                groups=group_results,
                failed_groups=failed_groups,
                allowed_failures=allowed_failures
            )
        )
    
    def _execute_non_grouped_dataframe_check(
        self,
        context: AssetCheckExecutionContext,
        df: Any,
        query: str,
        expected_result: Optional[Any],
        comparison: Union[str, ComparisonOperator],
        description: str
    ) -> AssetCheckResult:
        """Execute dataframe check without grouping."""
        return self._run_dataframe_query(
            df=df,
            query=query,
            expected_result=expected_result,
            comparison=comparison,
            description=description
        )
    
    def _execute_safe_query(self, df: Any, query: str) -> Any:
        """Execute query safely with fallback mechanisms.
        
        Args:
            df: Dataframe to execute query on
            query: Query to execute (Python code or dataframe expression)
            
        Returns:
            Query result
        """
        import pandas as pd
        import numpy as np
        
        try:
            # First attempt: Execute as Python code with df available
            local_vars = {'df': df, 'pd': pd, 'np': np, 'self': self.component}
            
            # Check if query contains multiple lines or comments (complex code)
            if '\n' in query or '#' in query:
                # For complex code, modify the query to capture the result
                lines = query.strip().split('\n')
                # Find the last non-comment line
                last_line = None
                for line in reversed(lines):
                    line = line.strip()
                    if line and not line.startswith('#'):
                        last_line = line
                        break
                
                if last_line:
                    # Modify the query to capture the result
                    modified_query = query + f"\nquery_result = {last_line}"
                    exec(modified_query, {}, local_vars)
                    return local_vars.get('query_result')
                else:
                    # If no non-comment lines found, execute as-is
                    exec(query, {}, local_vars)
                    return local_vars.get('result', None)
            else:
                # For simple expressions, try eval first
                try:
                    return eval(query, {}, local_vars)
                except Exception:
                    # If eval fails, try exec
                    exec(f"result = {query}", {}, local_vars)
                    return local_vars['result']
                    
        except Exception as e:
            # Fallback: Try dataframe-specific methods
            try:
                if _is_polars(df):
                    # For Polars, try select() method
                    result = df.select(query).to_numpy()
                    # Return first value if it's a single value
                    if len(result) == 1 and len(result[0]) == 1:
                        return result[0][0]
                    return result
                else:
                    # For Pandas, try eval() method
                    return df.eval(query)
            except Exception as eval_error:
                # Final fallback: Try direct column access
                try:
                    if query in df.columns:
                        return df[query].iloc[0] if len(df) > 0 else None
                    else:
                        raise eval_error
                except Exception:
                    raise Exception(f"Query execution failed: {str(e)} (eval also failed: {str(eval_error)})")

    def _run_dataframe_query(
        self,
        df: Any,
        query: str,
        expected_result: Optional[Any] = None,
        comparison: Union[str, ComparisonOperator] = ComparisonOperator.EQUALS,
        description: str = "Dataframe query"
    ) -> AssetCheckResult:
        """Unified method to run dataframe queries with error handling and result comparison.
        
        This method encapsulates the common logic for:
        - Safe query execution
        - Error handling
        - Result comparison
        - Metadata creation
        
        Args:
            df: Input dataframe (Pandas or Polars)
            query: Python code to execute
            expected_result: Expected result for comparison
            comparison: Comparison operator
            description: Description for the check
            
        Returns:
            AssetCheckResult with check results
        """
        try:
            # Execute the query safely
            query_result = self._execute_safe_query(df, query)
            
            # Handle detailed result structure for data type validation
            if isinstance(query_result, dict) and 'failed_count' in query_result:
                # This is a detailed result from data type validation
                failed_count = query_result['failed_count']
                passed = True
                if expected_result is not None:
                    passed = self.component._compare_values(
                        str(failed_count), str(expected_result), comparison
                    )
                
                # Create metadata with detailed information (exclude verbose query for data type validation)
                metadata = build_metadata(
                    query="Data type validation check",  # Simplified query description
                    query_result=failed_count,  # Use count for comparison
                    expected=expected_result,
                    comparison=comparison,
                    df=df,
                    total_columns=query_result.get('total_columns'),
                    validation_results=query_result.get('type_validation_results'),
                    additional_metadata={
                        'failed_columns': query_result.get('failed_columns', []),
                        'description': query_result.get('description', ''),
                        'detailed_results': query_result
                    }
                )
            else:
                # Standard result handling
                passed = True
                if expected_result is not None:
                    passed = self.component._compare_values(
                        str(query_result), str(expected_result), comparison
                    )
                
                # Create metadata
                metadata = build_metadata(
                    query=query,
                    query_result=query_result,
                    expected=expected_result,
                    comparison=comparison,
                    df=df
                )
            
            return AssetCheckResult(
                passed=passed,
                description=f"{description}: {query_result}",
                metadata=metadata
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"{description} failed: {str(e)}",
                metadata=build_metadata(
                    query=query,
                    query_result="ERROR",
                    error=str(e)
                )
            )
    
    def execute_database_check(
        self,
        context: AssetCheckExecutionContext,
        query: str,
        expected_result: Optional[Any] = None,
        comparison: Union[str, ComparisonOperator] = ComparisonOperator.EQUALS,
        group_by: Optional[str] = None,
        allowed_failures: int = 0,
        description: str = "Database check"
    ) -> AssetCheckResult:
        """Execute a database check with support for grouped and non-grouped scenarios.
        
        Args:
            context: Asset check execution context
            query: SQL query to execute
            expected_result: Expected result for comparison
            comparison: Comparison operator
            group_by: Column to group by (None for non-grouped)
            allowed_failures: Number of groups allowed to fail
            description: Description for the check
            
        Returns:
            AssetCheckResult with check results
        """
        try:
            # Get database resource
            database_resource = getattr(context.resources, self.component.database_resource_key)
            
            # Execute query
            result = self.component._execute_database_query(database_resource, query)
            
            if group_by:
                return self._execute_grouped_database_check(
                    context, result, expected_result, comparison, 
                    group_by, allowed_failures, description
                )
            else:
                return self._execute_non_grouped_database_check(
                    context, result, expected_result, comparison, description
                )
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"{description} failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )
    
    def _execute_grouped_database_check(
        self,
        context: AssetCheckExecutionContext,
        result: list,
        expected_result: Optional[Any],
        comparison: Union[str, ComparisonOperator],
        group_by: str,
        allowed_failures: int,
        description: str
    ) -> AssetCheckResult:
        """Execute a grouped database check.

        `_execute_database_query` returns raw DB-API rows with no column-name
        metadata attached, so there's no way to locate an arbitrary
        `group_by`-named column within them -- the query is expected to
        already do its own grouping in SQL (e.g. `SELECT region, COUNT(*)
        FROM orders GROUP BY region`) and return exactly one `(group,
        metric)` row per group; that's the only row shape that can be
        interpreted without guessing at column identity.
        """
        if not result:
            return AssetCheckResult(
                passed=False,
                description=f"{description}: No data returned",
                metadata={"error": MetadataValue.text("No data returned from query")}
            )

        group_results = {}
        failed_groups = []

        for row in result:
            if not isinstance(row, (list, tuple)) or len(row) != 2:
                return AssetCheckResult(
                    passed=False,
                    description=f"{description}: grouped query must return exactly (group, metric) per row, got {row!r}",
                    metadata={"error": MetadataValue.text(
                        "A grouped database check's query must already GROUP BY in SQL and "
                        "SELECT exactly two columns: the group value, then the metric to compare."
                    )}
                )
            group_name, metric_value = row
            group_results[str(group_name)] = metric_value

            if expected_result is not None:
                if not self.component._compare_values(str(metric_value), str(expected_result), comparison):
                    failed_groups.append({
                        "group": str(group_name),
                        "actual": metric_value,
                        "expected": expected_result
                    })

        total_groups = len(group_results)
        passed = len(failed_groups) <= allowed_failures

        return AssetCheckResult(
            passed=passed,
            description=f"{description} grouped by {group_by}: {total_groups - len(failed_groups)}/{total_groups} groups passed",
            metadata=build_metadata(
                query=f"grouped by {group_by}",
                query_result=group_results,
                group_by=group_by,
                groups=group_results,
                failed_groups=failed_groups,
                allowed_failures=allowed_failures
            )
        )
    
    def _execute_non_grouped_database_check(
        self,
        context: AssetCheckExecutionContext,
        result: list,
        expected_result: Optional[Any],
        comparison: Union[str, ComparisonOperator],
        description: str
    ) -> AssetCheckResult:
        """Execute database check without grouping."""
        try:
            # Convert result to string for comparison
            if isinstance(result, list):
                if len(result) == 1:
                    # Handle single value results (like COUNT queries)
                    single_result = result[0]
                    if isinstance(single_result, (list, tuple)):
                        # If it's a tuple/list with multiple values, handle intelligently
                        if len(single_result) == 1:
                            query_result = str(single_result[0])
                        elif len(single_result) == 2:
                            # For queries like "SELECT COUNT(*), COUNT(DISTINCT col) FROM table"
                            # Check if this looks like a uniqueness check (total vs unique)
                            if isinstance(single_result[0], (int, float)) and isinstance(single_result[1], (int, float)):
                                total_count = single_result[0]
                                unique_count = single_result[1]
                                # Calculate the difference (duplicates)
                                duplicates = total_count - unique_count
                                query_result = str(duplicates)
                            else:
                                query_result = str(single_result)
                        else:
                            query_result = str(single_result)
                    else:
                        query_result = str(single_result)
                else:
                    query_result = str(result)
            else:
                query_result = str(result)
            
            # If no expected result specified, just return the query result
            if expected_result is None:
                return AssetCheckResult(
                    passed=True,
                    description=f"{description}: {query_result}",
                    metadata=build_metadata(
                        query="database_query",
                        query_result=query_result
                    )
                )
            
            # Perform comparison if expected result is specified
            passed = self.component._compare_values(query_result, str(expected_result), comparison)
            
            return AssetCheckResult(
                passed=passed,
                description=f"{description}: {query_result} (expected: {expected_result})",
                metadata=build_metadata(
                    query="database_query",
                    query_result=query_result,
                    expected=expected_result,
                    comparison=comparison
                )
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"{description} failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

# ═══════════════════════════════════════════════════════════════
# CHECK CONFIGURATION MODELS (Pydantic models for type safety)
# ═══════════════════════════════════════════════════════════════

class BaseCheckConfig(BaseModel):
    """Base configuration for all checks."""
    group_by: Optional[str] = Field(None, description="Column to group by for analysis")
    allowed_failures: int = Field(0, description="Number of groups allowed to fail")
    blocking: bool = Field(False, description="Whether this check is blocking (fails the pipeline)")
    name: Optional[str] = Field(None, description="Custom name for this check")
    severity: Optional[CheckSeverity] = Field(
        CheckSeverity.WARN,
        description="Severity level for the check: 'WARN' or 'ERROR' (case-insensitive -- 'warn'/'Warn'/'WARN' all accepted).",
    )

    @model_validator(mode="before")
    @classmethod
    def _normalize_severity_case(cls, data):
        """severity is case-insensitive: 'warn'/'Warn'/'WARN' (and 'error'/'Error'/'ERROR') all
        resolve to the same CheckSeverity member. Normalizes to upper-case before the Enum field
        validates, rather than widening the Enum itself, so CheckSeverity.WARN/.ERROR stay the
        single canonical pair every executor already compares against."""
        if isinstance(data, dict) and isinstance(data.get("severity"), str):
            out = dict(data)
            out["severity"] = out["severity"].upper()
            return out
        return data


class RowCountCheckConfig(BaseCheckConfig):
    """Configuration for row count checks."""
    min_rows: int = Field(1, description="Minimum number of rows expected")
    max_rows: Optional[int] = Field(None, description="Maximum number of rows expected")


def _allow_flat_column_shorthand(schema: dict) -> None:
    """JSON-schema counterpart of the `_coerce_shapes` validators on NullCheckConfig,
    RangeCheckConfig and UniquenessCheckConfig. Those validators accept a flat
    `column: x` entry as sugar for `columns: [...]`, but `columns` stays `required`
    in the generated JSON schema, and `dg check defs` validates the YAML against that
    schema BEFORE pydantic runs -- so the documented flat shape was rejected with
    "is not valid under any of the given schemas". Here: an entry must set
    `columns` OR `column` (anyOf), and `column` is declared as a property."""
    required = [r for r in (schema.get("required") or []) if r != "columns"]
    if required:
        schema["required"] = required
    else:
        schema.pop("required", None)
    schema.setdefault("properties", {}).setdefault(
        "column",
        {
            "anyOf": [{"type": "string"}, {"type": "integer"}],
            "description": "Single-column shorthand for `columns: [...]` (auto-wrapped into a one-element list).",
        },
    )
    schema["anyOf"] = [{"required": ["columns"]}, {"required": ["column"]}]


class NullCheckConfig(BaseCheckConfig):
    """Configuration for null value checks."""
    model_config = ConfigDict(json_schema_extra=_allow_flat_column_shorthand)
    columns: List[Union[str, int]] = Field(
        ...,
        description=(
            "Columns to check for null values. Also accepts the singular-sugar shapes a flat "
            "`column: <name>` entry (instead of `columns: [<name>]`), or a bare `columns: <name>` "
            "string/int (instead of a one-element list) -- both are auto-wrapped into a list."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_shapes(cls, data):
        """Tolerant singular-to-list coercion (this repo's `_coerce_shapes` convention, e.g.
        TriggerSpec in sensors/slack_run_request_sensor/component.py): a flat `column: x` (the
        shape most callers -- and LLM-generated plans -- naturally produce) is treated as sugar
        for `columns: [x]`, and a bare `columns: x` string/int is wrapped into a one-element list."""
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if "columns" not in out and "column" in out:
            out["columns"] = out.pop("column")
        v = out.get("columns")
        if isinstance(v, (str, int)) and not isinstance(v, bool):
            out["columns"] = [v]
        return out


class StaticThresholdConfig(BaseCheckConfig):
    """Configuration for static threshold checks."""
    metric: str = Field(
        "num_rows",
        description=(
            "Either the literal 'num_rows', or 'type:column' (e.g. 'mean:price', 'sum:amount') "
            "where type is one of: null_count, null_pct, distinct_count, mean, sum, min, max, "
            "std, var, median, mode, range, iqr, skew, kurt, cv, zscore, outlier_count. "
            "There is no 'avg' -- use 'mean'. A bare 'sum' (no ':column') is invalid, since sum "
            "needs a column to sum. On data_source_type='database', mode/skew/kurt are not "
            "supported (they raise a clear error directing you to dataframe processing instead)."
        ),
    )
    min_value: Optional[float] = Field(None, description="Minimum expected value")
    max_value: Optional[float] = Field(None, description="Maximum expected value")


class BenfordLawConfig(BaseCheckConfig):
    """Configuration for Benford's Law checks."""
    column: Union[str, int] = Field(..., description="Column to analyze for Benford's Law")
    threshold: float = Field(0.05, description="Significance threshold for the test")
    digit_position: int = Field(1, description="Digit position to analyze (1=first, 2=second, 12=first two)")
    min_samples: int = Field(100, description="Minimum samples required for reliable test")


class EntropyAnalysisConfig(BaseCheckConfig):
    """Configuration for entropy analysis checks."""
    column: Union[str, int] = Field(..., description="Column to analyze for entropy")
    min_entropy: Optional[float] = Field(None, description="Minimum expected entropy")
    max_entropy: Optional[float] = Field(None, description="Maximum expected entropy")


class CorrelationCheckConfig(BaseCheckConfig):
    """Configuration for correlation checks."""
    column_x: Union[str, int] = Field(..., description="First column for correlation analysis")
    column_y: Union[str, int] = Field(..., description="Second column for correlation analysis")
    min_correlation: Optional[float] = Field(None, description="Minimum expected correlation")
    max_correlation: Optional[float] = Field(None, description="Maximum expected correlation")
    method: CorrelationMethod = Field(CorrelationMethod.PEARSON, description="Correlation method")


class ValueSetValidationConfig(BaseCheckConfig):
    """Configuration for value set validation checks."""
    column: Union[str, int] = Field(..., description="Column to validate")
    allowed_values: List[str] = Field(..., description="Allowed values for the column")
    min_pct: float = Field(95.0, description="Minimum percentage of values that should be in allowed set")


class PatternMatchingConfig(BaseCheckConfig):
    """Configuration for pattern matching checks."""
    column: Union[str, int] = Field(..., description="Column to check for patterns")
    regex_pattern: Optional[str] = Field(None, description="Custom regex pattern")
    preset: Optional[str] = Field(None, description="Preset pattern (email, phone, etc.)")
    match_percentage: float = Field(95.0, description="Minimum percentage of values that should match")


class DataTypeCheckColumnSpec(BaseModel):
    """One column/expected-type pair for data_type_check. A typed model (rather than a bare
    dict) so schema.json carries the real, closed set of expected_type values instead of an
    opaque Dict[str, str] a UI wizard would have to reverse-engineer from the execution code."""
    column: str = Field(..., description="Column name to validate")
    expected_type: Literal["integer", "float", "string", "boolean", "datetime"] = Field(
        ..., description="Expected data type for this column"
    )


class DataTypeCheckConfig(BaseCheckConfig):
    """Configuration for data type validation checks."""
    columns: List[DataTypeCheckColumnSpec] = Field(..., description="Column name and expected data type pairs")


class RangeCheckColumnSpec(BaseModel):
    """One column's range-check configuration. Either set min_value/max_value directly, or use
    the tolerance-based shortcut (target_value + tolerance_pct [+ tolerance_check_type]) --
    matching Airflow's SQLColumnCheckOperator equal_to/geq_to/leq_to + tolerance convention.
    min_value/max_value are derived from target_value +/- abs(target_value)*tolerance_pct/100
    when not set explicitly; an explicitly-set min_value/max_value always wins over a derived
    one."""
    column: str = Field(..., description="Column to range-check")
    min_value: Optional[float] = Field(None, description="Minimum allowed value (explicit, or derived from target_value/tolerance_pct if unset)")
    max_value: Optional[float] = Field(None, description="Maximum allowed value (explicit, or derived from target_value/tolerance_pct if unset)")
    target_value: Optional[float] = Field(None, description="Center value for the tolerance-based shortcut")
    tolerance_pct: Optional[float] = Field(None, description="Tolerance as a percentage of target_value, for the tolerance-based shortcut")
    tolerance_check_type: Optional[Literal["equal_to", "geq_to", "leq_to"]] = Field(
        None,
        description=(
            "How tolerance_pct derives bounds from target_value: 'equal_to' (default, derives "
            "both min_value and max_value), 'geq_to' (derives only min_value), 'leq_to' (derives "
            "only max_value)."
        ),
    )


_RANGE_CHECK_SPEC_KEYS = ("column", "min_value", "max_value", "target_value", "tolerance_pct", "tolerance_check_type")


class RangeCheckConfig(BaseCheckConfig):
    """Configuration for range validation checks."""
    model_config = ConfigDict(json_schema_extra=_allow_flat_column_shorthand)
    columns: List[RangeCheckColumnSpec] = Field(..., description=(
        "Column configurations with min/max values. Each entry: {column, min_value?, "
        "max_value?}. As a tolerance-based shortcut, set {column, target_value, tolerance_pct, "
        "tolerance_check_type?} instead -- min_value/max_value are derived from target_value +/- "
        "abs(target_value)*tolerance_pct/100. tolerance_check_type is 'equal_to' (default, "
        "derives both bounds), 'geq_to' (only min_value), or 'leq_to' (only max_value). An "
        "explicitly-set min_value/max_value always wins over a derived one. Also accepts a flat "
        "single-column shorthand at this check's top level -- {column, min_value?, max_value?, "
        "target_value?, tolerance_pct?, tolerance_check_type?} without the `columns: [...]` "
        "wrapper, or a bare `columns: {...}` single dict instead of a one-element list -- both "
        "auto-wrapped."
    ))

    @model_validator(mode="before")
    @classmethod
    def _coerce_shapes(cls, data):
        """Tolerant singular-to-list coercion (this repo's `_coerce_shapes` convention): a flat
        `column: x` (+ min_value/max_value/target_value/tolerance_pct/tolerance_check_type) at
        this check's top level is sugar for a one-element `columns: [{...}]`, matching the shape
        most callers -- and LLM-generated plans -- naturally produce. A bare `columns: {...}`
        single dict is likewise wrapped into a one-element list."""
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if "columns" not in out and "column" in out:
            spec = {k: out.pop(k) for k in list(out.keys()) if k in _RANGE_CHECK_SPEC_KEYS}
            out["columns"] = [spec]
        elif isinstance(out.get("columns"), dict):
            out["columns"] = [out["columns"]]
        return out

    @model_validator(mode="after")
    def _validate_tolerance_check_type(self):
        # Validated HERE (component-load time), not inside the per-column execution path:
        # _analyze_range_validation's own try/except wraps its WHOLE per-column loop and, on
        # any exception, returns failed_column_names=[] (empty) -- which the caller compares
        # via len(...) == 0, i.e. a raised exception there is read as "0 failures" and the
        # check silently PASSES rather than failing. A bad tolerance_check_type must therefore
        # never reach that code path at all -- it's rejected while the component itself is
        # still loading, same as this repo's other config-shape validators. Now also enforced
        # directly by RangeCheckColumnSpec.tolerance_check_type's own Literal type (so an
        # invalid value is rejected even earlier, at field parse time) -- this validator stays
        # as a defensive backstop and still has to handle a plain dict too, since callers can
        # construct this config directly from YAML/dict data as well as from the typed model.
        valid = {"equal_to", "geq_to", "leq_to"}
        for col in (self.columns or []):
            check_type = col.get("tolerance_check_type") if isinstance(col, dict) else getattr(col, "tolerance_check_type", None)
            column_name = col.get("column") if isinstance(col, dict) else getattr(col, "column", None)
            if check_type is not None and check_type not in valid:
                raise ValueError(
                    f"range_check: tolerance_check_type must be one of {sorted(valid)}; "
                    f"got {check_type!r} for column {column_name!r}"
                )
        return self


class UniquenessCheckColumnSpec(BaseModel):
    """One uniqueness-check entry: EITHER a single column (set `column`) OR a column
    combination checked for joint uniqueness, e.g. (region, amount) together (set `columns`,
    a list of 2+ column names) -- set exactly one of the two, never both."""
    column: Optional[str] = Field(None, description="Single column to check for duplicate values. Set this OR `columns`, not both.")
    columns: Optional[List[str]] = Field(None, description="2+ columns checked for joint/combination uniqueness (e.g. ['region', 'amount']). Set this OR `column`, not both.")
    max_duplicates: int = Field(0, description="Number of duplicate values to tolerate before failing (0 = require zero duplicates)")
    max_duplicate_pct: Optional[float] = Field(None, description="Percentage of duplicate values to tolerate (0-100), as an alternative to max_duplicates")

    @model_validator(mode="after")
    def _validate_exactly_one_of_column_or_columns(self):
        if bool(self.column) == bool(self.columns):
            raise ValueError(
                "uniqueness_check: each entry must set exactly one of 'column' (single-column "
                "uniqueness) or 'columns' (multi-column combination uniqueness), not both/neither."
            )
        return self


_UNIQUENESS_CHECK_SPEC_KEYS = ("column", "max_duplicates", "max_duplicate_pct")


class UniquenessCheckConfig(BaseCheckConfig):
    """Configuration for uniqueness validation checks."""
    model_config = ConfigDict(json_schema_extra=_allow_flat_column_shorthand)
    columns: List[UniquenessCheckColumnSpec] = Field(
        ...,
        description=(
            "Column configurations for uniqueness checks. Each entry may set 'max_duplicates' "
            "(int, default 0) and/or 'max_duplicate_pct' (float 0-100, default None) to tolerate "
            "some duplication instead of requiring zero duplicates. Also accepts a flat "
            "single-column shorthand at this check's top level -- {column, max_duplicates?, "
            "max_duplicate_pct?} without the `columns: [...]` wrapper, or a bare `columns: {...}` "
            "single dict instead of a one-element list -- both auto-wrapped."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_shapes(cls, data):
        """Tolerant singular-to-list coercion (this repo's `_coerce_shapes` convention): a flat
        `column: x` (+ max_duplicates/max_duplicate_pct) at this check's top level is sugar for a
        one-element `columns: [{column: x, ...}]`, matching the shape most callers -- and
        LLM-generated plans -- naturally produce. A bare `columns: {...}` single dict is likewise
        wrapped into a one-element list. (Does not touch a top-level `columns: [...]` that is
        already a list -- that shape is ambiguous with UniquenessCheckColumnSpec's own `columns`
        joint-uniqueness field and is left for the caller to spell out explicitly.)"""
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if "columns" not in out and "column" in out:
            spec = {k: out.pop(k) for k in list(out.keys()) if k in _UNIQUENESS_CHECK_SPEC_KEYS}
            out["columns"] = [spec]
        elif isinstance(out.get("columns"), dict):
            out["columns"] = [out["columns"]]
        return out


class DistinctCheckConfig(BaseCheckConfig):
    """Configuration for distinct-value-count/ratio checks (asserts how many/what proportion of
    distinct values a column has, as opposed to uniqueness_check's strict zero-duplicates check)."""
    column: Union[str, int] = Field(..., description="Column to analyze for distinct value count/ratio")
    min_distinct_count: Optional[int] = Field(None, description="Minimum number of distinct values expected")
    max_distinct_count: Optional[int] = Field(None, description="Maximum number of distinct values expected")
    min_distinct_pct: Optional[float] = Field(None, description="Minimum distinct-value ratio expected, as a percentage of total (non-null) rows (0-100)")
    max_distinct_pct: Optional[float] = Field(None, description="Maximum distinct-value ratio expected, as a percentage of total (non-null) rows (0-100)")


class PredictedRangeConfig(BaseCheckConfig):
    """Configuration for predicted range checks."""
    metric: str = Field(..., description="Metric to predict. Same 'num_rows' or 'type:column' format as static_threshold's own metric field (see StaticThresholdConfig.metric for the full list of accepted types -- null_count, null_pct, distinct_count, mean, sum, min, max, std, var, median, mode, range, iqr, skew, kurt, etc.).")
    method: PredictionMethod = Field(PredictionMethod.MOVING_AVERAGE, description="Prediction method")
    confidence: float = Field(0.95, description="Confidence level for prediction")
    history: int = Field(10, description="Number of historical data points to use")


class PercentDeltaConfig(BaseCheckConfig):
    """Configuration for percent delta checks."""
    metric: str = Field(..., description="Metric to compare. Same 'num_rows' or 'type:column' format as static_threshold's own metric field (see StaticThresholdConfig.metric for the full list of accepted types -- null_count, null_pct, distinct_count, mean, sum, min, max, std, var, median, mode, range, iqr, skew, kurt, etc.).")
    max_delta: float = Field(..., description="Maximum allowed percent change")
    history: int = Field(10, description="Number of historical data points to use")
    exclude_failed_from_history: bool = Field(
        False,
        description="Build the baseline only from evaluations of this check that passed, so one bad load does not drag the historical average toward itself. Off by default (every past evaluation counts). With it on, a genuine level shift keeps failing until max_delta is raised or the history ages out.",
    )


class DistributionChangeConfig(BaseCheckConfig):
    """Configuration for distribution change checks."""
    metric: str = Field(..., description="Metric to analyze. Same 'num_rows' or 'type:column' format as static_threshold's own metric field (see StaticThresholdConfig.metric for the full list of accepted types -- null_count, null_pct, distinct_count, mean, sum, min, max, std, var, median, mode, range, iqr, skew, kurt, etc.).")
    method: StatisticalTestMethod = Field(StatisticalTestMethod.KS_TEST, description="Statistical test method")
    significance_level: float = Field(0.05, description="Significance level for the test")


class AnomalyDetectionConfig(BaseCheckConfig):
    """Configuration for anomaly detection checks."""
    metric: str = Field(..., description="Metric to analyze for anomalies. Same 'num_rows' or 'type:column' format as static_threshold's own metric field (see StaticThresholdConfig.metric for the full list of accepted types -- null_count, null_pct, distinct_count, mean, sum, min, max, std, var, median, mode, range, iqr, skew, kurt, etc.).")
    method: AnomalyDetectionMethod = Field(AnomalyDetectionMethod.Z_SCORE, description="Anomaly detection method")
    threshold: float = Field(2.0, description="Threshold for anomaly detection")
    history: int = Field(10, description="Number of historical data points to use")


class CrossTableValidationConfig(BaseCheckConfig):
    """Configuration for cross-table validation checks."""
    source_table: str = Field(..., description="Source table name")
    source_database: Optional[str] = Field(None, description="Source database resource key")
    join_columns: List[Union[str, int]] = Field(..., description="Columns to join on between source and destination")
    validation_type: ValidationType = Field(ValidationType.ROW_COUNT, description="Type of validation")
    aggregate_column: Optional[Union[str, int]] = Field(None, description="Column to aggregate (for aggregate validation)")
    aggregate_function: AggregateFunction = Field(AggregateFunction.SUM, description="Aggregate function")


class CustomSqlCheckConfig(BaseCheckConfig):
    """Configuration for custom SQL checks."""
    sql_query: str = Field(..., description="SQL query to execute")
    expected_result: Optional[Any] = Field(None, description="Expected result from the query")
    comparison: ComparisonOperator = Field(ComparisonOperator.EQUALS, description="Comparison operator")
    name: Optional[str] = Field(None, description="Custom name for this check")
    severity: Optional[CheckSeverity] = Field(CheckSeverity.WARN, description="Severity level for the check")


class DataframeQueryCheckConfig(BaseCheckConfig):
    """Configuration for dataframe query checks."""
    query: str = Field(..., description="Dataframe query to execute")
    expected_result: Optional[Any] = Field(None, description="Expected result from the query")
    comparison: ComparisonOperator = Field(ComparisonOperator.EQUALS, description="Comparison operator")
    name: Optional[str] = Field(None, description="Custom name for this check")
    severity: Optional[CheckSeverity] = Field(CheckSeverity.WARN, description="Severity level for the check")


class CustomDataframeCheckConfig(BaseCheckConfig):
    """Configuration for custom dataframe checks."""
    python_code: str = Field(..., description="Python code to execute on the dataframe")
    expected_result: Optional[Any] = Field(None, description="Expected result from the code")
    comparison: ComparisonOperator = Field(ComparisonOperator.EQUALS, description="Comparison operator")
    name: Optional[str] = Field(None, description="Custom name for this check")
    severity: Optional[CheckSeverity] = Field(CheckSeverity.WARN, description="Severity level for the check")


class DurationAnomalyCheckConfig(BaseCheckConfig):
    """Configuration for asset materialization duration anomaly checks.

    Queries historical materialization durations from the Dagster instance
    event log, builds a statistical baseline, and flags the most recent
    materialization if it took significantly longer (or shorter) than normal.
    """
    name: Optional[str] = Field(None, description="Custom name for this check")
    method: str = Field("z_score", description="Anomaly detection method: 'z_score' or 'iqr'")
    threshold: float = Field(2.0, description="For z_score: number of std deviations. For iqr: IQR multiplier.")
    history: int = Field(20, description="Number of recent materializations to build the baseline from")
    min_history: int = Field(3, description="Minimum materializations required before the check runs (skip if fewer)")
    direction: str = Field("slow_only", description="'slow_only' (flag only slower than normal), 'fast_only', or 'both'")
    severity: Optional[CheckSeverity] = Field(CheckSeverity.WARN, description="Severity level for the check")


class SelectionCheckConfig(BaseModel):
    """A set of checks to apply across a selection of assets.

    The ``target`` field accepts:
    - A list of explicit asset keys: ``["marts/mart_account_health", "marts/mart_data_product_readiness"]``
    - A single glob pattern:  ``"marts/*"``
    - A group selector:  ``"group:dbt_marts"``
    - All assets:  ``"*"``

    The remaining fields are check configs (same as per-asset configs)
    that will be applied to every asset matched by the target.
    """
    target: Union[List[str], str] = Field(..., description="Asset selection: list of keys, glob pattern, or 'group:<name>'")
    data_source_type: Optional[str] = Field(None, description="Override data source type for matched assets")
    database_resource_key: Optional[str] = Field(None, description="Override database resource key for matched assets")
    table_name: Optional[str] = Field(None, description="Override table name (use '{asset_key}' as placeholder)")


class EnhancedDataQualityChecks(dg.Component, dg.Model, dg.Resolvable):
    """Enhanced data quality component with automatic processing mode selection.

    Key Design Principles:
    1. data_source_type only indicates WHERE data comes from
    2. Component automatically chooses SQL vs dataframe processing
    3. Pandas/Polars selection is automatic (never in YAML)
    4. Same YAML works for both simple and complex checks
    5. Uses nested YAML structure for clean, intuitive configuration
    6. Selections apply the same checks across multiple assets at once
    """

    # Basic configuration - ONLY about data location
    assets: Optional[Dict[str, Any]] = Field(None, description="Multi-asset configuration dictionary")
    selections: Optional[List[Dict[str, Any]]] = Field(None, description="List of selection-based check configs that apply checks across multiple assets")
    data_source_type: Optional[DataSourceType] = Field(None, description="Source of data: 'database' for SQL queries or 'dataframe' for pandas/polars dataframes")
    
    # Database-specific (when data_source_type="database")
    table_name: Optional[str] = Field(None, description="Database table name to query (e.g., 'schema.table_name')")
    database_resource_key: Optional[str] = Field(None, description="Dagster resource key for database connection (e.g., 'duckdb', 'postgres')")
    
    # Environment-aware configuration (optional - overrides table_name and database_resource_key)
    table_name_targets: Optional[Dict[str, str]] = Field(None, description="Environment-specific table names (e.g., {'dev': 'dev_table', 'prod': 'prod_table'})")
    database_resource_key_targets: Optional[Dict[str, str]] = Field(None, description="Environment-specific database resource keys (e.g., {'dev': 'dev_db', 'prod': 'prod_db'})")
    
    # Data sampling (for performance on large datasets)
    sample_size: Optional[int] = Field(None, description="Number of rows to sample for analysis (improves performance on large datasets)")
    sample_method: SampleMethod = Field(SampleMethod.RANDOM, description="Sampling method: 'random' for random sampling or 'top' for first N rows")
    
    # ═══════════════════════════════════════════════════════════════
    # WHERE CLAUSE FILTERING (Applied to all checks when possible)
    # ═══════════════════════════════════════════════════════════════
    where_clause: Optional[str] = Field(None, description="Custom SQL WHERE clause to filter data before analysis")
    time_filter_column: Optional[Union[str, int]] = Field(None, description="Column name for time-based filtering (used with hours_back/days_back)")
    hours_back: Optional[int] = Field(None, description="Filter data to last N hours (requires time_filter_column)")
    days_back: Optional[int] = Field(None, description="Filter data to last N days (requires time_filter_column)")

    # ═══════════════════════════════════════════════════════════════
    # NESTED CHECK CONFIGURATIONS (Support for multiple checks)
    # ═══════════════════════════════════════════════════════════════
    # Support for multiple custom SQL and dataframe query checks
    custom_sql_check: Optional[List[CustomSqlCheckConfig]] = Field(None, description="List of custom SQL checks to execute against the database")
    dataframe_query_check: Optional[List[DataframeQueryCheckConfig]] = Field(None, description="List of dataframe query checks to execute on pandas/polars dataframes")
    custom_dataframe_check: Optional[List[CustomDataframeCheckConfig]] = Field(None, description="List of custom Python code checks to execute on dataframes")
    
    # Nested check configurations for all check types
    row_count_check: Optional[List[RowCountCheckConfig]] = Field(None, description="List of row count validation checks (min/max rows, grouping)")
    null_check: Optional[List[NullCheckConfig]] = Field(None, description="List of null value checks for specified columns")
    static_threshold: Optional[List[StaticThresholdConfig]] = Field(None, description="List of static threshold checks for metrics (min/max values)")
    benford_law: Optional[List[BenfordLawConfig]] = Field(None, description="List of Benford's Law analysis checks for numerical distributions")
    entropy_analysis: Optional[List[EntropyAnalysisConfig]] = Field(None, description="List of Shannon entropy analysis checks for data diversity")
    correlation_check: Optional[List[CorrelationCheckConfig]] = Field(None, description="List of correlation analysis checks between column pairs")
    value_set_validation: Optional[List[ValueSetValidationConfig]] = Field(None, description="List of value set validation checks (allowed values for columns)")
    pattern_matching: Optional[List[PatternMatchingConfig]] = Field(None, description="List of regex pattern matching checks for text columns")
    data_type_check: Optional[List[DataTypeCheckConfig]] = Field(None, description="List of data type validation checks for columns")
    range_check: Optional[List[RangeCheckConfig]] = Field(None, description="List of range validation checks (min/max values for columns)")
    uniqueness_check: Optional[List[UniquenessCheckConfig]] = Field(None, description="List of uniqueness validation checks for column combinations")
    distinct_check: Optional[List[DistinctCheckConfig]] = Field(None, description="List of distinct-value-count/ratio checks (how many/what proportion of distinct values a column has)")
    predicted_range: Optional[List[PredictedRangeConfig]] = Field(None, description="List of predicted range checks using historical data")
    percent_delta: Optional[List[PercentDeltaConfig]] = Field(None, description="List of percent delta checks comparing current vs historical values")
    distribution_change: Optional[List[DistributionChangeConfig]] = Field(None, description="List of distribution change checks using statistical tests")
    anomaly_detection: Optional[List[AnomalyDetectionConfig]] = Field(None, description="List of anomaly detection checks using various algorithms")
    cross_table_validation: Optional[List[CrossTableValidationConfig]] = Field(None, description="List of cross-table validation checks between source and destination tables")
    duration_anomaly_check: Optional[List[DurationAnomalyCheckConfig]] = Field(None, description="List of materialization duration anomaly checks — flags assets whose step took significantly longer than historical baseline")

    def __init__(self, **kwargs):
        """Initialize the component and resolve environment configuration."""
        # Call parent __init__ if it exists
        super().__init__(**kwargs)
        
        # Resolve environment-aware configuration
        self._resolve_environment_config()

    def __post_init__(self):
        """Post-initialization processing."""
        print(f"__post_init__ called for component with asset_key: {getattr(self, '_asset_name', 'N/A')}")
        
        # Apply intelligent defaults for table_name if asset_key follows schema.table pattern
        if hasattr(self, '_asset_name') and self._asset_name and '.' in self._asset_name and not self.table_name:
            self.table_name = self._asset_name
        

        
        # Set default data_source_type if not provided
        if self.data_source_type is None:
            # If no database resource is specified, default to dataframe mode
            if not self.database_resource_key_targets and self.database_resource_key == "duckdb":
                self.data_source_type = "dataframe"
            else:
                self.data_source_type = "database"
        
        # Validate configuration (but allow intelligent defaults to handle table_name)
        if self.data_source_type == "database" and not self.table_name and not getattr(self, '_asset_name', None):
            raise ValueError("table_name is required when data_source_type is 'database' and no asset_key is provided")

    def _resolve_environment_config(self):
        """Resolve environment-aware configuration based on deployment environment."""
        deployment_name = os.getenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "")
        is_branch_depl = os.getenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1"
        
        # Determine the target environment with explicit logic
        if is_branch_depl:
            # Branch deployment (takes precedence over deployment name)
            target = "branch"
        elif deployment_name:
            # All other deployments use their actual deployment name as target
            target = deployment_name
        else:
            # No deployment name and not a branch deployment = local development
            target = "local"
        
                # Resolve table_name from targets if available
        if self.table_name_targets and target in self.table_name_targets:
            self.table_name = self.table_name_targets[target]
        # If no table_name_targets or target not found, preserve the intelligent default
        # (table_name should already be set from __post_init__ if asset key follows schema.table pattern)
        
        # Resolve database_resource_key from targets if available
        if self.database_resource_key_targets and target in self.database_resource_key_targets:
            self.database_resource_key = self.database_resource_key_targets[target]

    def _discover_sibling_assets(
        self, context: dg.ComponentLoadContext
    ) -> tuple[List[str], Dict[str, str], Optional[dg.Definitions]]:
        """Discover asset keys and their groups from sibling components.

        Returns (list_of_key_strings, dict_of_key_to_group_name, sibling_defs).
        The sibling_defs is returned so `_resolve_selection_targets` can call
        `resolve_asset_graph()` for the full Dagster selection language
        (`AssetSelection.from_string`). Also populates `self._key_to_partitions_def`
        so checks can auto-inherit `partitions_def` from their target asset.
        """
        keys: List[str] = []
        key_to_group: Dict[str, str] = {}
        # Auto-inheritance: check picks up its target asset's partitions_def
        # unless explicitly overridden in the check config.
        self._key_to_partitions_def: Dict[str, Any] = {}
        sibling_defs: Optional[dg.Definitions] = None
        try:
            parent_path = context.path.parent if hasattr(context.path, 'parent') else None
            if parent_path:
                sibling_defs = _build_sibling_defs(context, parent_path)
                if sibling_defs and sibling_defs.assets:
                    for assets_def in sibling_defs.assets:
                        for key in assets_def.keys:
                            key_str = key.to_user_string()
                            keys.append(key_str)
                            spec = assets_def.get_asset_spec(key)
                            if spec and spec.group_name:
                                key_to_group[key_str] = spec.group_name
                            if spec and spec.partitions_def is not None:
                                self._key_to_partitions_def[key_str] = spec.partitions_def
        except Exception:
            pass
        return keys, key_to_group, sibling_defs

    def _resolve_selection_targets(
        self,
        target: Union[List[str], str],
        discovered_keys: List[str],
        key_to_group: Dict[str, str],
        sibling_defs: Optional[dg.Definitions] = None,
    ) -> List[str]:
        """Resolve a selection target into a list of asset key strings.

        Supports the full Dagster asset-selection language via
        `AssetSelection.from_string()`, plus a fnmatch fallback for bare
        glob patterns that aren't valid selection syntax.

        - Explicit list:         ["marts/a", "marts/b"]
        - All assets:            "*"
        - Group (exact):         "group:dbt_marts"
        - Group (hierarchical):  'group:"marketing/*"'  (needs quotes)
        - Asset type filter:     "is:external", "is:materializable"
        - Tag:                   "tag:tier=gold"
        - Kind:                  "kind:dbt"
        - Boolean composition:   "group:silver and tag:critical"
        - Bare fnmatch glob:     "marts/*" (backward compat — falls through)
        """
        import fnmatch

        # Explicit list — return as-is
        if isinstance(target, list):
            return target

        if not discovered_keys:
            # Can't discover siblings — bail out on any selector syntax
            # (glob, group:, tag:, kind:, is:, boolean composition). Only a
            # bare asset-key-shaped string is safe to treat as literal.
            if (
                target == "*"
                or "*" in target
                or ":" in target
                or " and " in target
                or " or " in target
                or " not " in target
            ):
                return []
            return [target]

        # "*" — return everything the caller discovered (including sources).
        # AssetSelection.all() defaults to include_sources=False on recent
        # dagster, so we handle this ourselves to preserve backward compat.
        if target == "*":
            return list(discovered_keys)

        # Try the full Dagster selection language first — this unlocks
        # hierarchical groups, `is:` filters, tag/kind selectors, and boolean
        # composition (all added in dagster 1.13.9+).
        if sibling_defs is not None:
            try:
                graph = sibling_defs.resolve_asset_graph()
                matched = dg.AssetSelection.from_string(target).resolve(graph)
                if matched:
                    return sorted(k.to_user_string() for k in matched)
            except Exception:
                # Not valid selection syntax — fall through to the legacy
                # fnmatch path so bare globs like "marts/*" still work.
                pass

        # Legacy fnmatch fallback — bare glob patterns like "marts/*"
        # (which aren't valid AssetSelection syntax but are handy shortcuts).
        return [k for k in discovered_keys if fnmatch.fnmatch(k, target)]

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Enhanced Data Quality Checks', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build asset check definitions with automatic processing mode selection."""

        # Start with explicitly declared assets
        merged_assets: Dict[str, Any] = dict(self.assets) if self.assets else {}

        # Expand selections into the assets dict
        if self.selections:
            # Discover sibling assets once for all selections
            discovered_keys, key_to_group, sibling_defs = self._discover_sibling_assets(context)

            for selection in self.selections:
                selection = dict(selection)  # copy so we can pop
                target = selection.pop("target")
                # Everything left in the selection dict is check config
                check_config = selection

                resolved_keys = self._resolve_selection_targets(
                    target, discovered_keys, key_to_group, sibling_defs
                )
                for asset_key_str in resolved_keys:
                    if asset_key_str in merged_assets:
                        # Merge: selection checks are added alongside per-asset checks
                        existing = merged_assets[asset_key_str]
                        for check_type, check_list in check_config.items():
                            if check_type in existing:
                                # Append to existing check list
                                if isinstance(existing[check_type], list) and isinstance(check_list, list):
                                    existing[check_type].extend(check_list)
                            else:
                                existing[check_type] = check_list
                    else:
                        # New asset entry from selection
                        merged_assets[asset_key_str] = dict(check_config)

        elif merged_assets and any(
            not (isinstance(cfg, dict) and 'partitions_def' in cfg)
            for cfg in merged_assets.values()
        ):
            # Partition auto-inheritance needs the sibling discovery that `selections` runs.
            # With only `assets:` it never ran, so every check came out unpartitioned unless
            # `partitions_def` was set by hand -- despite the README promising inheritance with
            # nothing to configure. Discover here too, but only when some asset actually relies
            # on inheritance (no `partitions_def` key of its own).
            self._discover_sibling_assets(context)

        # Process all assets (explicit + expanded from selections)
        all_asset_checks = []
        for asset_name, asset_config in merged_assets.items():
            temp_component = self._create_asset_component(asset_name, asset_config)
            asset_checks = temp_component._build_single_asset_checks()
            all_asset_checks.extend(asset_checks)
        return dg.Definitions(asset_checks=all_asset_checks)

    def _resolve_check_partitions_def(self, asset_name: str, check_pdef_config: Any) -> Optional[Any]:
        """Resolve the effective `partitions_def` for checks on a single asset.

        Precedence (highest wins):
        1. `partitions_def: false` in check YAML  → None (force unpartitioned check
           on a partitioned asset — for anomaly detection, rolling history, etc.).
        2. `partitions_def: {type: daily, start_date: ...}` in check YAML → resolve
           via `_partitions_def_from_meta` (same shape as
           DbtDocsEnrichedProjectComponent v0.10.49).
        3. Field absent → inherit from the target asset's partitions_def
           (discovered via `_discover_sibling_assets`).
        4. Asset unpartitioned + no config → None.

        Raises ValueError if user provides a dict override on an unpartitioned
        asset — Dagster forbids that.
        """
        # Explicit False → force unpartitioned
        if check_pdef_config is False:
            return None

        # Explicit dict → resolve + verify target asset is partitioned
        if isinstance(check_pdef_config, dict) and check_pdef_config:
            pdef = self._partitions_def_from_check_meta(check_pdef_config)
            if pdef is None:
                raise ValueError(
                    f"partitions_def for asset {asset_name!r} has invalid shape: {check_pdef_config!r}. "
                    "Expected {type: daily|hourly|weekly|monthly|static|dynamic, ...}."
                )
            # Sanity — Dagster rejects partitioned checks on unpartitioned assets.
            inherited = getattr(self, "_key_to_partitions_def", {}).get(asset_name)
            if inherited is None:
                # The target asset was discovered but has no partitions_def, OR
                # it wasn't discovered at all — either way, warn and let Dagster
                # decide at runtime (some setups check external / not-yet-built
                # assets).
                pass
            return pdef

        # Absent → inherit from target asset (default). Discovery keys are slash-joined
        # (`schema/table`); an `assets:` entry may spell the same key with dots.
        known = getattr(self, "_key_to_partitions_def", {})
        if asset_name in known:
            return known[asset_name]
        return known.get(asset_name.replace('.', '/'))

    @staticmethod
    def _partitions_def_from_check_meta(meta: Dict[str, Any]) -> Optional[Any]:
        """Convert a check-YAML `partitions_def` dict into a PartitionsDefinition.

        Inline helper (no cross-component import per repo convention).
        Supports the same six shapes as DbtDocsEnrichedProjectComponent v0.10.49.
        """
        ptype = meta.get("type")
        if not ptype:
            return None
        try:
            if ptype == "daily":
                return dg.DailyPartitionsDefinition(
                    start_date=meta["start_date"],
                    end_date=meta.get("end_date"),
                    timezone=meta.get("timezone"),
                    minute_offset=meta.get("minute_offset", 0),
                    hour_offset=meta.get("hour_offset", 0),
                )
            if ptype == "hourly":
                return dg.HourlyPartitionsDefinition(
                    start_date=meta["start_date"],
                    end_date=meta.get("end_date"),
                    timezone=meta.get("timezone"),
                    minute_offset=meta.get("minute_offset", 0),
                )
            if ptype == "weekly":
                return dg.WeeklyPartitionsDefinition(
                    start_date=meta["start_date"],
                    end_date=meta.get("end_date"),
                    timezone=meta.get("timezone"),
                    day_offset=meta.get("day_offset", 0),
                )
            if ptype == "monthly":
                return dg.MonthlyPartitionsDefinition(
                    start_date=meta["start_date"],
                    end_date=meta.get("end_date"),
                    timezone=meta.get("timezone"),
                    day_offset=meta.get("day_offset", 1),
                )
            if ptype == "static":
                values = meta.get("values") or []
                return dg.StaticPartitionsDefinition(list(values)) if values else None
            if ptype == "dynamic":
                name = meta.get("name")
                return dg.DynamicPartitionsDefinition(name=name) if name else None
        except (KeyError, TypeError, ValueError):
            return None
        return None

    @staticmethod
    def _describe_check_config_error(asset_name: str, error: ValidationError) -> str:
        """Turn a pydantic ValidationError from constructing a per-asset check component into a
        message naming the asset, the check TYPE, and the FIELD that was the problem -- so a bad
        entry among many assets/check-types doesn't read as an opaque "uniqueness_check.0.columns"
        path with no indication which YAML block it came from. Does not change fail-loud-at-load
        behavior; only improves what the raised message says."""
        lines = []
        for err in error.errors():
            loc = err.get("loc", ())
            check_type = loc[0] if loc else "<unknown check type>"
            # loc shape is (check_type, entry_index, *field_path) for a list-of-configs field
            # (e.g. ("uniqueness_check", 0, "columns")), or just (check_type,) for a
            # component-level field with no per-entry index.
            entry_index = loc[1] if len(loc) > 1 and isinstance(loc[1], int) else None
            field_path = ".".join(str(p) for p in loc[2:]) if len(loc) > 2 else (
                ".".join(str(p) for p in loc[1:]) if entry_index is None and len(loc) > 1 else None
            )
            where = f"check type {check_type!r}"
            if entry_index is not None:
                where += f" (entry #{entry_index + 1})"
            if field_path:
                where += f", field {field_path!r}"
            lines.append(f"asset {asset_name!r}, {where}: {err.get('msg', 'invalid value')}")
        detail = "; ".join(lines) if lines else str(error)
        return f"enhanced_data_quality_checks: invalid check config -- {detail}"

    def _create_asset_component(self, asset_name: str, asset_config: dict):
        """Create a temporary component instance for a single asset."""

        # Get configuration values
        data_source_type = asset_config.get('data_source_type', 'database')
        table_name = asset_config.get('table_name')
        
        # Apply intelligent defaults for table_name if asset_name follows schema.table pattern
        if asset_name and '.' in asset_name and not table_name:
            table_name = asset_name
        
        # Per-asset database_resource_key, falling back to the component-level
        # default (self.database_resource_key) so it doesn't have to be
        # repeated on every asset block.
        resolved_database_resource_key = asset_config.get('database_resource_key') or self.database_resource_key

        # Set default data_source_type if not provided
        if data_source_type is None:
            # If no database resource is specified (per-asset or inherited), default to dataframe mode
            if not resolved_database_resource_key and not asset_config.get('database_resource_key_targets'):
                data_source_type = "dataframe"
            else:
                data_source_type = "database"

        # Create a new instance with the asset configuration
        component_data = {
            'data_source_type': data_source_type,
            'table_name': table_name,
            'sample_size': asset_config.get('sample_size'),
            'sample_method': asset_config.get('sample_method', 'random'),
            'where_clause': asset_config.get('where_clause'),
            'time_filter_column': asset_config.get('time_filter_column'),
            'hours_back': asset_config.get('hours_back'),
            'days_back': asset_config.get('days_back'),
            # Environment-aware configuration
            'table_name_targets': asset_config.get('table_name_targets'),
            'database_resource_key_targets': asset_config.get('database_resource_key_targets'),
        }

        # Add database_resource_key if explicitly provided per-asset, or inherited from the component-level default
        if resolved_database_resource_key:
            component_data['database_resource_key'] = resolved_database_resource_key
        
        # Process nested check configurations
        for check_name, check_config in asset_config.items():
            if check_name not in ['data_source_type', 'table_name', 'database_resource_key',
                                'sample_size', 'sample_method', 'where_clause', 'time_filter_column',
                                'hours_back', 'days_back', 'table_name_targets', 'database_resource_key_targets',
                                'partitions_def']:
                # This is a nested check configuration, apply directly
                if isinstance(check_config, dict):
                    self._apply_nested_check_config(component_data, check_name, check_config)
                else:
                    # Direct field assignment (for backward compatibility)
                    component_data[check_name] = check_config
        
        # Create a new instance with this data. A malformed check entry here fails the WHOLE
        # code location at load time (by design -- a genuinely malformed config should be loud,
        # not silently skipped) but pydantic's own ValidationError on `type(self)(**component_data)`
        # names only the bare field path (e.g. "uniqueness_check.0.columns"), with no indication
        # of WHICH asset's YAML block it came from. Re-raise with that context prepended instead.
        try:
            new_component = type(self)(**component_data)
        except ValidationError as e:
            raise ValueError(
                self._describe_check_config_error(asset_name, e)
            ) from e

        # Store the asset name and asset key for use in creating asset checks.
        # Split on both '.' (schema.table style) and '/' (hierarchical group)
        # since Dagster asset keys must be `[A-Za-z0-9_]+` per segment.
        new_component._asset_name = asset_name
        if '/' in asset_name:
            new_component._asset_key = AssetKey(asset_name.split('/'))
        elif '.' in asset_name:
            new_component._asset_key = AssetKey(asset_name.split('.'))
        else:
            new_component._asset_key = AssetKey([asset_name])

        # Resolve the effective partitions_def for checks on this asset:
        # (1) `partitions_def: false` in YAML → force unpartitioned check.
        # (2) `partitions_def: {type: daily, ...}` → resolve to that PartitionsDefinition.
        # (3) Absent → auto-inherit from target asset (see _discover_sibling_assets).
        new_component._partitions_def_for_checks = self._resolve_check_partitions_def(
            asset_name,
            asset_config.get('partitions_def'),
        )
        
        # Set flat field names as attributes for backward compatibility
        for key, value in component_data.items():
            if hasattr(new_component, key):
                # If the field exists in the model, it's already set
                continue
            else:
                # Set as attribute for backward compatibility
                setattr(new_component, key, value)
        
        # Ensure environment resolution happens for the new component
        new_component._resolve_environment_config()
        
        return new_component

    def _apply_nested_check_config(self, component_data: dict, check_name: str, check_config: dict):
        """Apply nested check configuration directly to component fields."""
        # Handle special cases for custom_sql_check, dataframe_query_check, and custom_dataframe_check that support lists
        if check_name in ['custom_sql_check', 'dataframe_query_check', 'custom_dataframe_check']:
            # Support both single dict and list of dicts
            if check_name not in component_data:
                component_data[check_name] = []
            if isinstance(check_config, list):
                component_data[check_name].extend(check_config)
            else:
                component_data[check_name].append(check_config)
            return
            
        # Enable the check by default if not specified
        enable_key = f'enable_{check_name}'
        component_data[enable_key] = check_config.get('enable', True)

        # `severity` (a BaseCheckConfig field every check type inherits) was never forwarded
        # here for 17 of 18 check types -- only duration_anomaly_check's generic field-tuple
        # loop happened to include it. Every executor reads it back via
        # `_get_check_config_value('severity', 'WARN')`, whose fallback is a suffix match
        # (`_flat_config` keys ending in `_severity`) -- so as long as it's stored under
        # `{check_name}_severity` here, that lookup finds it regardless of whether the check's
        # OTHER fields happen to be stored bare (row_count_check) or prefixed (everything
        # else). A configured `severity: ERROR` was silently discarded and every check always
        # fell back to WARN (or, for the handful of executors missing a `severity=` kwarg
        # entirely, whatever AssetCheckResult's own framework default is) regardless of what
        # was actually configured, for every check type except duration_anomaly_check.
        if 'severity' in check_config:
            component_data[f'{check_name}_severity'] = check_config['severity']

        # Map fields based on check type
        if check_name == 'row_count_check':
            if 'min_rows' in check_config:
                component_data['min_rows'] = check_config['min_rows']
            if 'max_rows' in check_config:
                component_data['max_rows'] = check_config['max_rows']
            if 'group_by' in check_config:
                component_data['row_count_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['row_count_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['row_count_blocking'] = check_config['blocking']
                
        elif check_name == 'null_check':
            if 'columns' in check_config:
                component_data['null_check_columns'] = check_config['columns']
            if 'group_by' in check_config:
                component_data['null_check_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['null_check_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['null_check_blocking'] = check_config['blocking']
                
        elif check_name == 'static_threshold':
            if 'metric' in check_config:
                component_data['static_threshold_metric'] = check_config['metric']
            if 'min_value' in check_config:
                component_data['static_threshold_min_value'] = check_config['min_value']
            if 'max_value' in check_config:
                component_data['static_threshold_max_value'] = check_config['max_value']
            if 'group_by' in check_config:
                component_data['static_threshold_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['static_threshold_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['static_threshold_blocking'] = check_config['blocking']
                
        elif check_name == 'pattern_matching':
            if 'column' in check_config:
                component_data['pattern_column'] = check_config['column']
            if 'regex_pattern' in check_config:
                component_data['pattern_regex'] = check_config['regex_pattern']
            elif 'regex' in check_config:
                component_data['pattern_regex'] = check_config['regex']
            if 'preset' in check_config:
                component_data['pattern_preset'] = check_config['preset']
            if 'match_percentage' in check_config:
                component_data['pattern_min_pct'] = check_config['match_percentage']
            if 'group_by' in check_config:
                component_data['pattern_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['pattern_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['pattern_blocking'] = check_config['blocking']
                
        elif check_name == 'data_type_check':
            if 'columns' in check_config:
                component_data['data_type_columns'] = check_config['columns']
            if 'group_by' in check_config:
                component_data['data_type_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['data_type_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['data_type_blocking'] = check_config['blocking']
                
        elif check_name == 'range_check':
            if 'columns' in check_config:
                component_data['range_columns'] = check_config['columns']
            if 'group_by' in check_config:
                component_data['range_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['range_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['range_blocking'] = check_config['blocking']
                
        elif check_name == 'percent_delta':
            if 'metric' in check_config:
                component_data['percent_delta_metric'] = check_config['metric']
            if 'threshold' in check_config:
                component_data['percent_delta_threshold'] = check_config['threshold']
            # `max_delta` is the documented (and required) PercentDeltaConfig field, but only
            # the undeclared `threshold` key used to be forwarded -- so a configured
            # `max_delta: 30` was silently dropped and every check compared against the
            # executor's 20% fallback. `max_delta` wins when both are given.
            if check_config.get('max_delta') is not None:
                component_data['percent_delta_threshold'] = check_config['max_delta']
            if 'exclude_failed_from_history' in check_config:
                component_data['percent_delta_exclude_failed_from_history'] = check_config['exclude_failed_from_history']
            if 'history' in check_config:
                component_data['percent_delta_history'] = check_config['history']
            if 'group_by' in check_config:
                component_data['percent_delta_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['percent_delta_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['percent_delta_blocking'] = check_config['blocking']
                
        elif check_name == 'anomaly_detection':
            if 'metric' in check_config:
                component_data['anomaly_detection_metric'] = check_config['metric']
            if 'method' in check_config:
                component_data['anomaly_detection_method'] = check_config['method']
            if 'threshold' in check_config:
                component_data['anomaly_detection_threshold'] = check_config['threshold']
            if 'history' in check_config:
                component_data['anomaly_detection_history'] = check_config['history']
            if 'group_by' in check_config:
                component_data['anomaly_detection_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['anomaly_detection_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['anomaly_detection_blocking'] = check_config['blocking']
                
        elif check_name == 'value_set_validation':
            if 'column' in check_config:
                component_data['value_set_column'] = check_config['column']
            if 'allowed_values' in check_config:
                component_data['value_set_allowed_values'] = check_config['allowed_values']
            if 'min_pct' in check_config:
                component_data['value_set_min_pct'] = check_config['min_pct']
            if 'group_by' in check_config:
                component_data['value_set_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['value_set_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['value_set_blocking'] = check_config['blocking']
                
        elif check_name == 'uniqueness_check':
            if 'columns' in check_config:
                component_data['uniqueness_columns'] = check_config['columns']
            if 'group_by' in check_config:
                component_data['uniqueness_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['uniqueness_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['uniqueness_blocking'] = check_config['blocking']

        elif check_name == 'distinct_check':
            if 'column' in check_config:
                component_data['distinct_column'] = check_config['column']
            if 'min_distinct_count' in check_config:
                component_data['distinct_min_distinct_count'] = check_config['min_distinct_count']
            if 'max_distinct_count' in check_config:
                component_data['distinct_max_distinct_count'] = check_config['max_distinct_count']
            if 'min_distinct_pct' in check_config:
                component_data['distinct_min_distinct_pct'] = check_config['min_distinct_pct']
            if 'max_distinct_pct' in check_config:
                component_data['distinct_max_distinct_pct'] = check_config['max_distinct_pct']
            if 'group_by' in check_config:
                component_data['distinct_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['distinct_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['distinct_blocking'] = check_config['blocking']
                
        elif check_name == 'duration_anomaly_check':
            # Duration anomaly reads config from _current_check_config at execution time.
            # Store the fields for consistency with the flat-config pattern.
            for field in ('method', 'threshold', 'history', 'min_history', 'direction', 'severity'):
                if field in check_config:
                    component_data[f'duration_{field}'] = check_config[field]

        elif check_name == 'cross_table_validation':
            if 'source_table' in check_config:
                component_data['cross_table_source_table'] = check_config['source_table']
            if 'source_database' in check_config:
                component_data['cross_table_source_database'] = check_config['source_database']
            if 'join_columns' in check_config:
                component_data['cross_table_join_columns'] = check_config['join_columns']
            if 'validation_type' in check_config:
                component_data['cross_table_validation_type'] = check_config['validation_type']
            if 'aggregate_column' in check_config:
                component_data['cross_table_aggregate_column'] = check_config['aggregate_column']
            if 'aggregate_function' in check_config:
                component_data['cross_table_aggregate_function'] = check_config['aggregate_function']
            if 'tolerance' in check_config:
                component_data['cross_table_tolerance'] = check_config['tolerance']
            if 'group_by' in check_config:
                component_data['cross_table_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['cross_table_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['cross_table_blocking'] = check_config['blocking']
            if 'description' in check_config:
                component_data['cross_table_description'] = check_config['description']
                
        elif check_name == 'benford_law':
            if 'column' in check_config:
                component_data['benford_column'] = check_config['column']
            if 'threshold' in check_config:
                component_data['benford_threshold'] = check_config['threshold']
            if 'digit_position' in check_config:
                component_data['benford_digit_position'] = check_config['digit_position']
            if 'min_samples' in check_config:
                component_data['benford_min_samples'] = check_config['min_samples']
            if 'group_by' in check_config:
                component_data['benford_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['benford_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['benford_law_blocking'] = check_config['blocking']
                
        elif check_name == 'entropy_analysis':
            if 'column' in check_config:
                component_data['entropy_column'] = check_config['column']
            if 'min_entropy' in check_config:
                component_data['entropy_min'] = check_config['min_entropy']
            if 'max_entropy' in check_config:
                component_data['entropy_max'] = check_config['max_entropy']
            if 'group_by' in check_config:
                component_data['entropy_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['entropy_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['entropy_analysis_blocking'] = check_config['blocking']
                
        elif check_name == 'correlation_check':
            if 'column_x' in check_config:
                component_data['correlation_column_x'] = check_config['column_x']
            if 'column_y' in check_config:
                component_data['correlation_column_y'] = check_config['column_y']
            if 'min_correlation' in check_config:
                component_data['correlation_min'] = check_config['min_correlation']
            if 'max_correlation' in check_config:
                component_data['correlation_max'] = check_config['max_correlation']
            if 'method' in check_config:
                component_data['correlation_method'] = check_config['method']
            if 'group_by' in check_config:
                component_data['correlation_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['correlation_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['correlation_blocking'] = check_config['blocking']
                
        elif check_name == 'predicted_range':
            if 'metric' in check_config:
                component_data['predicted_range_metric'] = check_config['metric']
            if 'confidence' in check_config:
                component_data['predicted_range_confidence'] = check_config['confidence']
            if 'history' in check_config:
                component_data['predicted_range_history'] = check_config['history']
            if 'method' in check_config:
                component_data['predicted_range_method'] = check_config['method']
            if 'group_by' in check_config:
                component_data['predicted_range_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['predicted_range_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['predicted_range_blocking'] = check_config['blocking']
                
        elif check_name == 'distribution_change':
            # DistributionChangeConfig's real fields are metric/method/
            # significance_level (confirmed by reading the Pydantic class) --
            # 'column'/'threshold'/'history' aren't fields on it at all, so
            # those never fired; _analyze_distribution_change didn't even
            # exist until it was added alongside this fix.
            if 'metric' in check_config:
                component_data['distribution_change_metric'] = check_config['metric']
            if 'significance_level' in check_config:
                component_data['distribution_change_significance_level'] = check_config['significance_level']
            if 'method' in check_config:
                component_data['distribution_change_method'] = check_config['method']
            if 'group_by' in check_config:
                component_data['distribution_change_group_by'] = check_config['group_by']
            if 'allowed_failures' in check_config:
                component_data['distribution_change_allowed_failures'] = check_config['allowed_failures']
            if 'blocking' in check_config:
                component_data['distribution_change_blocking'] = check_config['blocking']

    def _build_single_asset_checks(self):
        """Build checks for a single asset (used by _create_asset_component)."""
        # Match _create_asset_component: split hierarchical (`/`) keys first,
        # then schema.table (`.`) style. Otherwise a raw `marts/foo` string
        # becomes a single-element AssetKey and fails Dagster's name regex.
        if "/" in self._asset_name:
            parsed_asset_key = AssetKey(self._asset_name.split("/"))
        elif "." in self._asset_name:
            parsed_asset_key = AssetKey(self._asset_name.split("."))
        else:
            parsed_asset_key = AssetKey([self._asset_name])
        
        # Set default data_source_type if not provided
        if self.data_source_type is None:
            self.data_source_type = "database"
        
        asset_checks = []
        
        # Process all nested check configurations
        check_types = [
            ('row_count_check', self._create_row_count_check),
            ('null_check', self._create_null_check),
            ('static_threshold', self._create_static_threshold_check),
            ('benford_law', self._create_benford_law_check),
            ('entropy_analysis', self._create_entropy_check),
            ('correlation_check', self._create_correlation_check),
            ('value_set_validation', self._create_value_set_validation_check),
            ('pattern_matching', self._create_pattern_matching_check),
            ('data_type_check', self._create_data_type_check),
            ('range_check', self._create_range_check),
            ('uniqueness_check', self._create_uniqueness_check),
            ('distinct_check', self._create_distinct_check),
            ('predicted_range', self._create_predicted_range_check),
            ('percent_delta', self._create_percent_delta_check),
            ('distribution_change', self._create_distribution_change_check),
            ('anomaly_detection', self._create_anomaly_detection_check),
            ('cross_table_validation', self._create_cross_table_validation_check),
            ('duration_anomaly_check', self._create_duration_anomaly_check),
        ]
        
        for check_type, create_method in check_types:
            checks = getattr(self, check_type, None)
            if checks:
                for idx, check_cfg in enumerate(checks):
                    # Create a temporary component with the check configuration
                    temp_component, check_config = self._create_check_component(check_cfg)
                    
                    # Apply the check configuration to the temporary component
                    if isinstance(check_config, dict):
                        # Create a component_data dictionary and apply the nested check config
                        component_data = {}
                        self._apply_nested_check_config(component_data, check_type, check_config)
                        # Store flat field names in a separate dictionary for backward compatibility
                        temp_component._flat_config = component_data
                    elif hasattr(check_config, '__dict__'):
                        # Handle Pydantic models by converting to dict
                        check_config_dict = check_config.dict() if hasattr(check_config, 'dict') else check_config.__dict__
                        component_data = {}
                        self._apply_nested_check_config(component_data, check_type, check_config_dict)
                        # Store flat field names in a separate dictionary for backward compatibility
                        temp_component._flat_config = component_data
                    
                    # Set the check configuration on the temp component for execution methods to access
                    temp_component._current_check_config = check_config
                    asset_checks.append(create_method(parsed_asset_key, temp_component))
        
        # Custom SQL Checks (Database-only) - support multiple checks
        custom_sql_checks = getattr(self, 'custom_sql_check', None)
        if custom_sql_checks:
            for idx, check_cfg in enumerate(custom_sql_checks):
                asset_checks.append(self._create_custom_sql_check(parsed_asset_key, check_cfg, idx))
                
        # Dataframe Query Checks (Dataframe-only) - support multiple checks
        dataframe_query_checks = getattr(self, 'dataframe_query_check', None)
        if dataframe_query_checks:
            for idx, check_cfg in enumerate(dataframe_query_checks):
                asset_checks.append(self._create_dataframe_query_check(parsed_asset_key, check_cfg, idx))
                
        # Custom Dataframe Checks (Dataframe-only) - support multiple checks
        custom_dataframe_checks = getattr(self, 'custom_dataframe_check', None)
        if custom_dataframe_checks:
            for idx, check_cfg in enumerate(custom_dataframe_checks):
                asset_checks.append(self._create_custom_dataframe_check(parsed_asset_key, check_cfg, idx))
        
        return asset_checks



    def _sanitize_asset_key_name(self, asset_key: AssetKey) -> str:
        """Sanitize asset key name for use in check names.
        
        Converts asset keys like 'RAW_DATA.users' to 'RAW_DATA_users' for valid Dagster names.
        """
        # Convert the asset key to a string and replace invalid characters
        asset_name = asset_key.to_user_string()
        # Replace forward slashes with underscores
        sanitized_name = asset_name.replace("/", "_")
        # Replace any other invalid characters with underscores
        sanitized_name = re.sub(r'[^A-Za-z0-9_]', '_', sanitized_name)
        # Remove consecutive underscores
        sanitized_name = re.sub(r'_+', '_', sanitized_name)
        # Remove leading/trailing underscores
        sanitized_name = sanitized_name.strip('_')
        return sanitized_name

    # ═══════════════════════════════════════════════════════════════
    # CHECK CREATION METHODS - Auto-detect processing mode
    # ═══════════════════════════════════════════════════════════════

    def _create_check_component(self, check_cfg: Union[dict, BaseModel]):
        """Create a temporary component with basic configuration and return the check config."""
        # Create a temporary component instance with basic configuration
        temp_component = type(self)()
        
        # Copy basic configuration from self to temp_component
        for attr in ['table_name', 'database_resource_key', 'data_source_type', 'where_clause', 
                    'time_filter_column', 'hours_back', 'days_back', 'sample_size', 'sample_method']:
            if hasattr(self, attr):
                setattr(temp_component, attr, getattr(self, attr))
        
        # Copy the asset name for historical data loading
        if hasattr(self, '_asset_name'):
            temp_component._asset_name = self._asset_name

        # Carry the resolved partitions_def for checks (v0.10.54+) — threaded
        # into every @asset_check decorator so partitioned assets get
        # partitioned checks by default.
        if hasattr(self, '_partitions_def_for_checks'):
            temp_component._partitions_def_for_checks = self._partitions_def_for_checks

        # Return both the temp component (for basic config) and the check config
        return temp_component, check_cfg
    
    def _get_check_config_value(self, field_name: str, default=None):
        """Helper method to get configuration values from component attributes.

        `_apply_nested_check_config` stores most per-check-type fields under a
        check-type-prefixed key (e.g. `null_check_columns`, not `columns`) --
        needed to avoid collisions when multiple check types' config gets
        merged into one shared dict (the legacy multi-asset nested-shorthand
        path, `_create_asset_component`). But every check executor calls this
        method with the bare field name, and in the modern per-check dispatch
        path (`_build_single_asset_checks`) `_flat_config` always holds
        exactly one check's own fields -- so the prefix served no purpose
        there and a bare-only lookup just silently missed almost everything.
        Confirmed real via a dedicated test sweep (not guessed): null_check,
        static_threshold, and uniqueness_check always passed vacuously (their
        `columns`/`metric`/etc. silently stayed at the empty/None default),
        row_count_check's `group_by` was silently ignored, and
        anomaly_detection silently fell back to hardcoded defaults regardless
        of the configured metric. row_count_check's `min_rows`/`max_rows` are
        the one case actually stored bare, which is why those two kept
        working.
        """
        # Enum values (e.g. AnomalyDetectionMethod) come back as their plain value: they end up in
        # check metadata, and Dagster refuses to serialize enums it doesn't know ("Can only serialize
        # whitelisted Enums"), which failed every anomaly_detection check. They're str enums, so
        # comparisons such as method == "z_score" behave the same.
        from enum import Enum as _Enum
        value = self._get_check_config_value_raw(field_name, default)
        return value.value if isinstance(value, _Enum) else value

    def _get_check_config_value_raw(self, field_name: str, default=None):
        # First try to get the value from the component's attributes
        if hasattr(self, field_name):
            return getattr(self, field_name, default)
        # If not found, try the flat config dict -- bare name first (the one
        # case that's genuinely stored bare: row_count_check's min_rows/max_rows).
        if hasattr(self, '_flat_config') and self._flat_config:
            if field_name in self._flat_config:
                return self._flat_config[field_name]
            # Fall back to the check-type-prefixed form every other check
            # type actually uses. _flat_config holds exactly one check's
            # fields in the modern per-check dispatch path, so a suffix
            # match is unambiguous here.
            suffix = f'_{field_name}'
            matches = [v for k, v in self._flat_config.items() if k.endswith(suffix)]
            if len(matches) == 1:
                return matches[0]
        return default

    @staticmethod
    def _get_check_blocking(check_config) -> bool:
        """Read `blocking` off a per-check config object (BaseCheckConfig subclass
        or raw dict) for threading into `@asset_check(blocking=...)`.

        `blocking` was declared on every check config with a clear "fails the
        pipeline" intent (BaseCheckConfig.blocking, plus CustomSqlCheckConfig /
        DataframeQueryCheckConfig / CustomDataframeCheckConfig once they gained
        it) but was never actually read anywhere -- none of this component's
        ~50 `@asset_check(...)` call sites passed Dagster's own `blocking`
        param, so the field had zero effect regardless of what a user set it
        to. This is the single read site all of them now share.
        """
        if check_config is None:
            return False
        if isinstance(check_config, dict):
            return bool(check_config.get('blocking', False))
        return bool(getattr(check_config, 'blocking', False))

    def _get_check_severity(self, check_config: dict):
        """Get severity level from check configuration, defaulting to WARN.

        Returns a Dagster AssetCheckSeverity enum (required by AssetCheckResult,
        not a plain string).
        """
        from dagster import AssetCheckSeverity
        raw = check_config.get("severity", CheckSeverity.WARN)
        # Resolve to a string value first
        if isinstance(raw, CheckSeverity):
            level = raw.value
        elif isinstance(raw, str):
            try:
                level = CheckSeverity(raw.upper()).value
            except ValueError:
                print(f"Warning: Invalid severity '{raw}', defaulting to 'WARN'")
                level = CheckSeverity.WARN.value
        else:
            level = CheckSeverity.WARN.value
        # Map to Dagster's AssetCheckSeverity enum (required by AssetCheckResult)
        return AssetCheckSeverity.WARN if level.upper() == "WARN" else AssetCheckSeverity.ERROR

    def _get_check_name(self, asset_key: AssetKey, component, default_suffix: str) -> str:
        """Get check name from config or generate default.

        Args:
            asset_key: The asset key
            component: The component with _current_check_config
            default_suffix: Suffix for auto-generated name (e.g., 'row_count', 'null_check')

        Returns:
            Check name (custom or auto-generated)
        """
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        custom_name = (getattr(component, '_current_check_config', None) and
                      getattr(component._current_check_config, 'name', None))
        return custom_name or f"{sanitized_name}_{default_suffix}"

    def _create_row_count_check(self, asset_key: AssetKey, component=None):
        """Create row count check - can use SQL or dataframe."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))

        check_name = self._get_check_name(asset_key, component, "row_count")

        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_row_count_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_row_count(context, df)
            return dataframe_row_count_check
        else:
            # Database mode - only include required_resource_keys if database_resource_key is not None
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_row_count_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_row_count(context)
                return database_row_count_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_row_count_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_row_count(context, df)
                return dataframe_row_count_check

    def _create_null_check(self, asset_key: AssetKey, component=None):
        """Create null check - can use SQL or dataframe."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "null_check")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_null_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_null_check(context, df)
            return dataframe_null_check
        else:
            # Database mode - only include required_resource_keys if database_resource_key is not None
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_null_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_null_check(context)
                return database_null_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_null_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_null_check(context, df)
                return dataframe_null_check

    def _create_static_threshold_check(self, asset_key: AssetKey, component=None):
        """Create static threshold check - can use SQL or dataframe."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "static_threshold")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_static_threshold_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_static_threshold(context, df)
            return dataframe_static_threshold_check
        else:
            # Database mode - only include required_resource_keys if database_resource_key is not None
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_static_threshold_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_static_threshold(context)
                return database_static_threshold_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_static_threshold_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_static_threshold(context, df)
                return dataframe_static_threshold_check

    def _create_benford_law_check(self, asset_key: AssetKey, component=None):
        """Create Benford's Law check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "benford_law")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_benford_law_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_benford_law(context, df)
            return dataframe_benford_law_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_benford_law_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_benford_law(context)
                return database_benford_law_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_benford_law_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_benford_law(context, df)
                return dataframe_benford_law_check

    def _create_entropy_check(self, asset_key: AssetKey, component=None):
        """Create entropy check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "entropy_analysis")
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=f"{sanitized_name}_entropy", blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_entropy_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_entropy(context, df)
            return dataframe_entropy_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=f"{sanitized_name}_entropy", required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_entropy_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_entropy(context)
                return database_entropy_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=f"{sanitized_name}_entropy", blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_entropy_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_entropy(context, df)
                return dataframe_entropy_check

    def _create_correlation_check(self, asset_key: AssetKey, component=None):
        """Create correlation check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "correlation_check")
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=f"{sanitized_name}_correlation", blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_correlation_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_correlation(context, df)
            return dataframe_correlation_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=f"{sanitized_name}_correlation", required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_correlation_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_correlation(context)
                return database_correlation_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=f"{sanitized_name}_correlation", blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_correlation_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_correlation(context, df)
                return dataframe_correlation_check

    def _create_value_set_validation_check(self, asset_key: AssetKey, component=None):
        """Create value set validation check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "value_set_validation")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_value_set_validation_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_value_set_validation(context, df)
            return dataframe_value_set_validation_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_value_set_validation_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_value_set_validation(context)
                return database_value_set_validation_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_value_set_validation_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_value_set_validation(context, df)
                return dataframe_value_set_validation_check

    def _create_pattern_matching_check(self, asset_key: AssetKey, component=None):
        """Create pattern matching check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "pattern_matching")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_pattern_matching_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_pattern_matching(context, df)
            return dataframe_pattern_matching_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_pattern_matching_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_pattern_matching(context)
                return database_pattern_matching_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_pattern_matching_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_pattern_matching(context, df)
                return dataframe_pattern_matching_check

    def _create_predicted_range_check(self, asset_key: AssetKey, component=None):
        """Create predicted range check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "predicted_range")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_predicted_range_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_predicted_range(context, df)
            return dataframe_predicted_range_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_predicted_range_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_predicted_range(context)
                return database_predicted_range_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_predicted_range_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_predicted_range(context, df)
                return dataframe_predicted_range_check

    def _create_percent_delta_check(self, asset_key: AssetKey, component=None):
        """Create percent delta check - can use SQL or dataframe."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "percent_delta")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_percent_delta_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_percent_delta(context, df)
            return dataframe_percent_delta_check
        else:
            # Database mode - only include required_resource_keys if database_resource_key is not None
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_percent_delta_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_percent_delta(context)
                return database_percent_delta_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_percent_delta_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_percent_delta(context, df)
                return dataframe_percent_delta_check

    def _create_distribution_change_check(self, asset_key: AssetKey, component=None):
        """Create distribution change check - can use SQL or dataframe."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "distribution_change")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_distribution_change_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_distribution_change(context, df)
            return dataframe_distribution_change_check
        else:
            # Database mode - only include required_resource_keys if database_resource_key is not None
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_distribution_change_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_distribution_change(context)
                return database_distribution_change_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_distribution_change_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_distribution_change(context, df)
                return dataframe_distribution_change_check

    def _create_anomaly_detection_check(self, asset_key: AssetKey, component=None):
        """Create anomaly detection check - can use SQL or dataframe."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))

        check_name = self._get_check_name(asset_key, component, "anomaly_detection")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_anomaly_detection_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_anomaly_detection(context, df)
            return dataframe_anomaly_detection_check
        else:
            # Database mode - only include required_resource_keys if database_resource_key is not None
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_anomaly_detection_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_anomaly_detection(context)
                return database_anomaly_detection_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_anomaly_detection_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_anomaly_detection(context, df)
                return dataframe_anomaly_detection_check

    def _create_data_type_check(self, asset_key: AssetKey, component=None):
        """Create data type check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "predicted_range")
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=f"{sanitized_name}_data_type", blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_data_type_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_data_type(context, df)
            return dataframe_data_type_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=f"{sanitized_name}_data_type", required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_data_type_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_data_type(context)
                return database_data_type_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=f"{sanitized_name}_data_type", blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_data_type_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_data_type(context, df)
                return dataframe_data_type_check

    def _create_range_check(self, asset_key: AssetKey, component=None):
        """Create range check - can use SQL or dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "range_check")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_range_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_range_check(context, df)
            return dataframe_range_check
        else:
            # Database source - can use SQL for simple range checks
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_range_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_range_check(context)
                return database_range_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_range_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_range_check(context, df)
                return dataframe_range_check

    def _create_uniqueness_check(self, asset_key: AssetKey, component=None):
        """Create uniqueness check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "uniqueness_check")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_uniqueness_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_uniqueness_check(context, df)
            return dataframe_uniqueness_check
        else:
            # Database source but complex check → fetch data and process as dataframe
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_uniqueness_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_uniqueness_check(context)
                return database_uniqueness_check
            else:
                # Fallback to dataframe mode if no database resource is available
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_uniqueness_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_uniqueness_check(context, df)
                return dataframe_uniqueness_check

    def _create_distinct_check(self, asset_key: AssetKey, component=None):
        """Create distinct-value-count/ratio check - ALWAYS requires dataframe processing."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))

        check_name = self._get_check_name(asset_key, component, "distinct_check")
        if component.data_source_type == "dataframe" or (component.data_source_type != "database" and not component.database_resource_key):
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def dataframe_distinct_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                return component._execute_dataframe_distinct_check(context, df)
            return dataframe_distinct_check
        else:
            if component.database_resource_key:
                @asset_check(asset=asset_key, name=check_name, required_resource_keys={component.database_resource_key}, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def database_distinct_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                    return component._execute_database_to_dataframe_distinct_check(context)
                return database_distinct_check
            else:
                @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
                def dataframe_distinct_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
                    return component._execute_dataframe_distinct_check(context, df)
                return dataframe_distinct_check

    def _create_custom_sql_check(self, asset_key: AssetKey, check_cfg: Union[dict, CustomSqlCheckConfig], idx: int):
        """Create a custom SQL check (database-only)."""
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        
        if isinstance(check_cfg, CustomSqlCheckConfig):
            check_name = check_cfg.name or f"{sanitized_name}_custom_sql_check_{idx+1}"
            db_key = self.database_resource_key
        else:
            check_name = f"{sanitized_name}_custom_sql_check_{idx+1}"
            db_key = check_cfg.get('database_resource_key', self.database_resource_key)
            
        if not db_key:
            raise ValueError("custom_sql_check requires a database_resource_key.")

        blocking = self._get_check_blocking(check_cfg)
        @asset_check(asset=asset_key, name=check_name, required_resource_keys={db_key}, blocking=blocking, partitions_def=self._partitions_def_for_checks)
        def custom_sql_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
            return self._execute_custom_sql_check(context, check_cfg, db_key)
        return custom_sql_check

    def _create_dataframe_query_check(self, asset_key: AssetKey, check_cfg: Union[dict, DataframeQueryCheckConfig], idx: int):
        """Create a dataframe query check (dataframe-only)."""
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        
        if isinstance(check_cfg, DataframeQueryCheckConfig):
            check_name = check_cfg.name or f"{sanitized_name}_dataframe_query_check_{idx+1}"
        else:
            check_name = f"{sanitized_name}_dataframe_query_check_{idx+1}"
        
        # Dataframe query checks are always dataframe-only (no database fallback)
        blocking = self._get_check_blocking(check_cfg)
        @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=self._partitions_def_for_checks)
        def dataframe_query_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
            return self._execute_dataframe_query_check(context, df, check_cfg)
        return dataframe_query_check
        
    def _create_custom_dataframe_check(self, asset_key: AssetKey, check_cfg: Union[dict, CustomDataframeCheckConfig], idx: int):
        """Create a custom dataframe check (dataframe-only)."""
        sanitized_name = self._sanitize_asset_key_name(asset_key)
        
        if isinstance(check_cfg, CustomDataframeCheckConfig):
            check_name = check_cfg.name or f"{sanitized_name}_custom_dataframe_check_{idx+1}"
        else:
            check_name = f"{sanitized_name}_custom_dataframe_check_{idx+1}"
        
        # Custom dataframe checks are always dataframe-only (no database fallback)
        blocking = self._get_check_blocking(check_cfg)
        @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=self._partitions_def_for_checks)
        def custom_dataframe_check(context: AssetCheckExecutionContext, df) -> AssetCheckResult:
            return self._execute_custom_dataframe_check(context, df, check_cfg)
        return custom_dataframe_check
            
    def _create_cross_table_validation_check(self, asset_key: AssetKey, component=None):
        """Create cross-table validation check."""
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))
            
        check_name = self._get_check_name(asset_key, component, "cross_table_validation")
        # Cross-table validation is database-only
        required_resource_keys = set()
        if component.database_resource_key:
            required_resource_keys.add(component.database_resource_key)
        
        # Get source database from current check config
        source_database = component._get_check_config_value('source_database')
        if source_database:
            required_resource_keys.add(source_database)
            
        if required_resource_keys:
            @asset_check(asset=asset_key, name=check_name, required_resource_keys=required_resource_keys, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def cross_table_validation_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                return component._execute_cross_table_validation(context)
            return cross_table_validation_check
        else:
            @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
            def cross_table_validation_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
                return component._execute_cross_table_validation(context)
            return cross_table_validation_check

    def _create_duration_anomaly_check(self, asset_key: AssetKey, component=None):
        """Create a materialization duration anomaly check.

        This check queries the Dagster instance event log for historical
        STEP_START / STEP_SUCCESS events to build a duration baseline,
        then flags the most recent materialization if it deviates
        significantly from the norm.
        """
        if component is None:
            component = self
        blocking = self._get_check_blocking(getattr(component, '_current_check_config', None))

        check_name = self._get_check_name(asset_key, component, "duration_anomaly")

        @asset_check(asset=asset_key, name=check_name, blocking=blocking, partitions_def=component._partitions_def_for_checks)
        def duration_anomaly_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
            return component._execute_duration_anomaly_check(context, asset_key)
        return duration_anomaly_check

    def _execute_duration_anomaly_check(
        self, context: AssetCheckExecutionContext, asset_key: AssetKey
    ) -> AssetCheckResult:
        """Execute the duration anomaly check by querying historical step durations."""
        from dagster import DagsterEventType, EventRecordsFilter, MetadataValue

        config = self._current_check_config if hasattr(self, '_current_check_config') else None
        if config and hasattr(config, 'dict'):
            cfg = config.dict() if hasattr(config, 'dict') else {}
        elif config and isinstance(config, dict):
            cfg = config
        else:
            cfg = {}

        method = cfg.get('method', 'z_score')
        method = getattr(method, 'value', method)  # plain value, not the enum (see _get_check_config_value)
        threshold = cfg.get('threshold', 2.0)
        history_limit = cfg.get('history', 20)
        min_history = cfg.get('min_history', 3)
        direction = cfg.get('direction', 'slow_only')

        instance = context.instance

        # ── Fetch recent materialization events for this asset ─────
        mat_result = instance.fetch_materializations(asset_key, limit=history_limit + 1)
        mat_records = mat_result.records if hasattr(mat_result, 'records') else []

        if len(mat_records) < min_history:
            return AssetCheckResult(
                passed=True,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={
                    "status": MetadataValue.text("SKIPPED — insufficient history"),
                    "materializations_found": MetadataValue.int(len(mat_records)),
                    "min_required": MetadataValue.int(min_history),
                },
            )

        # ── Compute step durations from event log ─────────────────
        # For each materialization, find STEP_START and STEP_SUCCESS
        # in the same run to compute the step's wall-clock duration.
        durations: list[float] = []
        run_ids_seen: list[str] = []

        for record in mat_records:
            entry = record.event_log_entry
            run_id = entry.run_id
            if run_id in run_ids_seen:
                continue
            run_ids_seen.append(run_id)

            try:
                run_events = instance.get_records_for_run(
                    run_id,
                    of_type={DagsterEventType.STEP_START, DagsterEventType.STEP_SUCCESS},
                )
                # Find matching step_key events
                step_key = entry.step_key
                if not step_key:
                    continue

                start_ts = None
                end_ts = None
                for evt in run_events.records if hasattr(run_events, 'records') else run_events:
                    evt_entry = evt.event_log_entry if hasattr(evt, 'event_log_entry') else evt
                    if evt_entry.step_key == step_key:
                        if evt_entry.dagster_event_type == DagsterEventType.STEP_START:
                            start_ts = evt_entry.timestamp
                        elif evt_entry.dagster_event_type == DagsterEventType.STEP_SUCCESS:
                            end_ts = evt_entry.timestamp

                if start_ts is not None and end_ts is not None:
                    durations.append(end_ts - start_ts)
            except Exception:
                continue

        if len(durations) < min_history:
            return AssetCheckResult(
                passed=True,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={
                    "status": MetadataValue.text("SKIPPED — not enough duration data"),
                    "durations_computed": MetadataValue.int(len(durations)),
                    "min_required": MetadataValue.int(min_history),
                },
            )

        # ── Separate current vs historical ────────────────────────
        current_duration = durations[0]  # most recent
        historical = durations[1:]       # baseline

        # ── Detect anomaly ────────────────────────────────────────
        is_anomaly = False
        detail = {}

        if method == "z_score":
            mean_dur = sum(historical) / len(historical)
            variance = sum((d - mean_dur) ** 2 for d in historical) / len(historical)
            std_dur = variance ** 0.5

            if std_dur > 0:
                z_score = (current_duration - mean_dur) / std_dur
            else:
                z_score = 0.0

            if direction == "slow_only":
                is_anomaly = z_score > threshold
            elif direction == "fast_only":
                is_anomaly = z_score < -threshold
            else:  # both
                is_anomaly = abs(z_score) > threshold

            detail = {
                "z_score": round(z_score, 3),
                "mean_duration_s": round(mean_dur, 2),
                "std_duration_s": round(std_dur, 2),
                "threshold": threshold,
            }

        elif method == "iqr":
            sorted_hist = sorted(historical)
            q1_idx = len(sorted_hist) // 4
            q3_idx = (3 * len(sorted_hist)) // 4
            q1 = sorted_hist[q1_idx]
            q3 = sorted_hist[q3_idx]
            iqr = q3 - q1

            lower_bound = q1 - threshold * iqr
            upper_bound = q3 + threshold * iqr

            if direction == "slow_only":
                is_anomaly = current_duration > upper_bound
            elif direction == "fast_only":
                is_anomaly = current_duration < lower_bound
            else:
                is_anomaly = current_duration < lower_bound or current_duration > upper_bound

            detail = {
                "q1_s": round(q1, 2),
                "q3_s": round(q3, 2),
                "iqr_s": round(iqr, 2),
                "lower_bound_s": round(lower_bound, 2),
                "upper_bound_s": round(upper_bound, 2),
                "threshold_multiplier": threshold,
            }

        severity_level = cfg.get('severity', 'WARN')
        severity = (
            dg.AssetCheckSeverity.ERROR
            if severity_level == "ERROR"
            else dg.AssetCheckSeverity.WARN
        )

        metadata = {
            "current_duration_s": MetadataValue.float(round(current_duration, 2)),
            "historical_count": MetadataValue.int(len(historical)),
            "method": MetadataValue.text(method),
            "direction": MetadataValue.text(direction),
            "is_anomaly": MetadataValue.bool(is_anomaly),
            **{k: MetadataValue.float(v) if isinstance(v, float) else MetadataValue.text(str(v)) for k, v in detail.items()},
        }

        if is_anomaly:
            return AssetCheckResult(
                passed=False,
                severity=severity,
                metadata={
                    "status": MetadataValue.text(
                        f"ANOMALY: {current_duration:.1f}s vs historical mean "
                        f"{detail.get('mean_duration_s', 'N/A')}s"
                    ),
                    **metadata,
                },
            )

        return AssetCheckResult(
            passed=True,
            severity=severity,
            metadata={
                "status": MetadataValue.text(
                    f"OK: {current_duration:.1f}s within normal range"
                ),
                **metadata,
            },
        )

    # ═══════════════════════════════════════════════════════════════
    # EXECUTION METHODS - Simple checks
    # ═══════════════════════════════════════════════════════════════

    def _execute_dataframe_row_count(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute row count check on dataframe."""
        # Get configuration using helper method
        min_rows = self._get_check_config_value('min_rows', 1)
        max_rows = self._get_check_config_value('max_rows')
        group_by = self._get_check_config_value('group_by')
        
        # Apply WHERE clause filtering
        filtered_df = self._filter_dataframe(df)
        
        # Check if we need to group by
        if group_by:
            # Get current metric values grouped by the specified column
            current_values = self._get_current_metric_values(filtered_df, "num_rows", group_by)
            
            # Check each group against thresholds
            failed_groups = []
            total_groups = len(current_values)
            
            for group_name, row_count in current_values.items():
                if not (min_rows <= row_count <= (max_rows if max_rows else float('inf'))):
                    failed_groups.append({
                        "group": group_name,
                        "row_count": row_count,
                        "expected_min": min_rows,
                        "expected_max": max_rows or "∞"
                    })
            
            passed = len(failed_groups) == 0
            
            return AssetCheckResult(
                passed=passed,
                description=f"Row count check: {len(failed_groups)}/{total_groups} groups failed",
                metadata=build_metadata(
                    query="row_count",
                    query_result=len(failed_groups),
                    df=filtered_df,
                    group_by=group_by,
                    groups={},
                    failed_groups=failed_groups,
                    allowed_failures=0
                )
            )
        else:
            # Original non-grouped logic
            # Use helper method for consistent dataframe operations
            row_count = _count_rows(filtered_df)
            
            passed = min_rows <= row_count <= (max_rows if max_rows else float('inf'))
            
            return AssetCheckResult(
                passed=passed,
                description=f"Row count: {row_count} (expected: {min_rows}-{max_rows or '∞'})",
                metadata=build_metadata(
                    query="row_count",
                    query_result=row_count,
                    df=filtered_df
                )
            )

    def _execute_database_row_count(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute row count check on database."""
        # Get configuration using helper method
        min_rows = self._get_check_config_value('min_rows', 1)
        max_rows = self._get_check_config_value('max_rows')
        group_by = self._get_check_config_value('group_by')
        allowed_failures = self._get_check_config_value('allowed_failures', 0)
        
        database_resource = getattr(context.resources, self.database_resource_key)
        
        # Build WHERE clause for filtering
        where_conditions = self._build_where_clause()
        where_sql = f" WHERE {where_conditions}" if where_conditions else ""
        
        # Check if we need to group by
        if group_by:
            # Get current metric values grouped by the specified column
            current_values = self._get_current_metric_values_database(database_resource, "num_rows", group_by)
            
            # Check each group against thresholds
            failed_groups = []
            total_groups = len(current_values)
            
            for group_name, row_count in current_values.items():
                if not (min_rows <= row_count <= (max_rows if max_rows else float('inf'))):
                    failed_groups.append({
                        "group": group_name,
                        "row_count": row_count,
                        "expected_min": min_rows,
                        "expected_max": max_rows or "∞"
                    })
            
            # Check if we're within allowed failures
            passed = len(failed_groups) <= allowed_failures
            
            return AssetCheckResult(
                passed=passed,
                description=f"Row count check: {len(failed_groups)}/{total_groups} groups failed (allowed: {allowed_failures})",
                metadata=build_metadata(
                    query="row_count",
                    query_result=len(failed_groups),
                    group_by=group_by,
                    groups={},
                    failed_groups=failed_groups,
                    allowed_failures=allowed_failures
                )
            )
        else:
            # Original non-grouped logic
            result = self._execute_database_query(database_resource, f"SELECT COUNT(*) FROM {self.table_name}{where_sql}")
            row_count = result if isinstance(result, (int, float)) else result[0] if result else 0
            
            passed = min_rows <= row_count <= (max_rows if max_rows else float('inf'))
        
        return AssetCheckResult(
            passed=passed,
            description=f"Row count: {row_count} (expected: {min_rows}-{max_rows or '∞'})",
            metadata=build_metadata(
                query="row_count",
                query_result=row_count
            )
        )

    def _execute_database_range_check(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute range check on database using SQL."""
        # Get configuration using helper method
        range_columns = self._get_check_config_value('range_columns', [])
        
        database_resource = getattr(context.resources, self.database_resource_key)
        
        # Build WHERE clause for filtering
        where_conditions = self._build_where_clause()
        where_sql = f" WHERE {where_conditions}" if where_conditions else ""
        
        range_validation_results = {}
        failed_columns = []
        
        for column_config in range_columns:
            column_name = column_config["column"]
            min_value = column_config.get("min_value")
            max_value = column_config.get("max_value")
            min_value, max_value = _derive_range_bounds_from_tolerance(min_value, max_value, column_config)

            # Build range conditions for SQL
            range_conditions = []
            if min_value is not None:
                range_conditions.append(f"{column_name} >= {min_value}")
            if max_value is not None:
                range_conditions.append(f"{column_name} <= {max_value}")
            
            # Count total non-null values
            null_condition = f"{column_name} IS NOT NULL"
            if where_sql:
                total_query = f"SELECT COUNT(*) FROM {self.table_name}{where_sql} AND {null_condition}"
            else:
                total_query = f"SELECT COUNT(*) FROM {self.table_name} WHERE {null_condition}"
            total_result = self._execute_database_query(database_resource, total_query)
            total_values = total_result if isinstance(total_result, (int, float)) else total_result[0] if total_result else 0
            
            if total_values == 0:
                # No data to analyze
                range_validation_results[column_name] = {
                    "passed": True,
                    "min_value": min_value,
                    "max_value": max_value,
                    "outlier_count": 0,
                    "total_values": 0,
                    "description": "Range validation: No data to analyze"
                }
                continue
            
            # Count outliers (values outside the range)
            outlier_conditions = []
            if min_value is not None:
                outlier_conditions.append(f"{column_name} < {min_value}")
            if max_value is not None:
                outlier_conditions.append(f"{column_name} > {max_value}")
            
            if outlier_conditions:
                outlier_condition = f"({' OR '.join(outlier_conditions)})"
                if where_sql:
                    outlier_query = f"SELECT COUNT(*) FROM {self.table_name}{where_sql} AND {outlier_condition}"
                else:
                    outlier_query = f"SELECT COUNT(*) FROM {self.table_name} WHERE {outlier_condition}"
                outlier_result = self._execute_database_query(database_resource, outlier_query)
                outlier_count = outlier_result if isinstance(outlier_result, (int, float)) else outlier_result[0] if outlier_result else 0
            else:
                outlier_count = 0
            
            # Check if validation passed (no outliers)
            passed = outlier_count == 0
            
            range_validation_results[column_name] = {
                "passed": passed,
                "min_value": min_value,
                "max_value": max_value,
                "outlier_count": outlier_count,
                "total_values": total_values,
                "description": f"Range validation: {outlier_count} outliers found"
            }
            
            if not passed:
                failed_columns.append(column_name)
        
        # Overall result
        total_columns = len(range_columns)
        overall_passed = len(failed_columns) == 0
        
        return AssetCheckResult(
            passed=overall_passed,
            description=_range_says({
                "range_validation_results": range_validation_results,
                "description": f"Range validation: {total_columns - len(failed_columns)}/{total_columns} columns passed",
            }),
            metadata=build_metadata(
                query="range_validation",
                query_result=len(failed_columns),
                total_columns=total_columns,
                validation_results=range_validation_results,
                processing_mode="sql",
                additional_metadata={"failed_column_names": MetadataValue.json(failed_columns)}
            )
        )

    def _execute_dataframe_null_check(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute null check on dataframe."""
        # Get configuration using helper method
        columns = self._get_check_config_value('columns', [])
        group_by = self._get_check_config_value('group_by')
        
        # Apply WHERE clause filtering
        filtered_df = self._filter_dataframe(df)
        
        # Check if we need to group by
        if group_by:
            allowed_failures = self._get_check_config_value('allowed_failures', 0)

            # Check each group independently
            failed_groups = []
            group_null_totals = {}

            # Get unique groups using helper method
            groups = _get_unique_values(filtered_df, group_by)

            total_groups = len(groups)

            for group in groups:
                # Filter data for this group
                if _is_polars(filtered_df):
                    group_df = filtered_df.filter(filtered_df[group_by] == group)
                else:  # Pandas
                    group_df = filtered_df[filtered_df[group_by] == group]

                # Check nulls for this group
                group_null_counts = {}
                group_total_nulls = 0

                for column in columns:
                    null_count = _count_null_values(group_df, column)
                    group_null_counts[column] = null_count
                    group_total_nulls += null_count

                group_null_totals[str(group)] = group_total_nulls

                # If this group has any nulls, it's a failure
                if group_total_nulls > 0:
                    failed_groups.append({
                        "group": str(group),
                        "null_counts": group_null_counts,
                        "total_nulls": group_total_nulls
                    })

            # allowed_failures was previously hardcoded to 0 here, ignoring
            # the real configured value (same bug class fixed elsewhere in
            # this component). groups={} was also hardcoded, which made
            # build_metadata's derived "total_groups" always report 0 --
            # passing the real per-group null totals fixes both.
            passed = len(failed_groups) <= allowed_failures

            return AssetCheckResult(
                passed=passed,
                description=f"Null check: {len(failed_groups)}/{total_groups} groups failed",
                severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Was missing entirely -- fell back to AssetCheckResult's own framework default regardless of configured severity
                metadata=build_metadata(
                    query="null_check",
                    query_result=len(failed_groups),
                    df=filtered_df,
                    group_by=group_by,
                    groups=group_null_totals,
                    failed_groups=failed_groups,
                    allowed_failures=allowed_failures
                )
            )
        else:
            # Original non-grouped logic
            null_counts = {}
            
            for column in columns:
                null_count = _count_null_values(filtered_df, column)
                null_counts[column] = null_count
            
            total_nulls = sum(null_counts.values())
            passed = total_nulls == 0
            
            return AssetCheckResult(
                passed=passed,
                description=f"Null check: {total_nulls} null values found",
                severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Honors the configured severity; WARN only if unset
                metadata=build_metadata(
                    query="null_check",
                    query_result=total_nulls,
                    df=filtered_df
                )
            )

    def _execute_database_null_check(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute null check on database."""
        # Get configuration using helper method
        columns = self._get_check_config_value('columns', [])
        
        database_resource = getattr(context.resources, self.database_resource_key)
        null_counts = {}
        
        for column in columns:
            result = self._execute_database_query(database_resource, f"SELECT COUNT(*) FROM {self.table_name} WHERE {column} IS NULL")
            null_counts[column] = result if isinstance(result, (int, float)) else result[0] if result else 0
        
        total_nulls = sum(null_counts.values())
        passed = total_nulls == 0
        
        return AssetCheckResult(
            passed=passed,
            description=f"Null check: {total_nulls} null values found across {len(columns)} columns",
            severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Honors the configured severity; WARN only if unset
            metadata={
                "total_nulls": MetadataValue.int(total_nulls),
                "null_counts": MetadataValue.json(null_counts),
                "total_columns": MetadataValue.int(len(columns)),
                "processing_mode": MetadataValue.text("sql"),
            }
        )

    def _execute_dataframe_static_threshold(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute static threshold check on dataframe."""
        # Get configuration using helper method
        metric = self._get_check_config_value('metric', 'num_rows')
        group_by = self._get_check_config_value('group_by')
        min_value = self._get_check_config_value('min_value')
        max_value = self._get_check_config_value('max_value')
        
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Check if we need to group by
            if group_by:
                # Get current metric values grouped by the specified column
                current_values = self._get_current_metric_values(filtered_df, metric, group_by)
                
                # Check each group against thresholds
                failed_groups = []
                total_groups = len(current_values)
                
                for group_name, metric_value in current_values.items():
                    group_passed = True
                    failure_reasons = []
                    
                    if min_value is not None and metric_value < min_value:
                        group_passed = False
                        failure_reasons.append(f"value {metric_value} < min {min_value}")
                    
                    if max_value is not None and metric_value > max_value:
                        group_passed = False
                        failure_reasons.append(f"value {metric_value} > max {max_value}")
                    
                    if not group_passed:
                        failed_groups.append({
                            "group": str(group_name),
                            "metric_value": float(metric_value),
                            "failure_reasons": failure_reasons
                        })
                
                passed = len(failed_groups) == 0
                
                return AssetCheckResult(
                    passed=passed,
                    description=f"Static threshold check: {len(failed_groups)}/{total_groups} groups failed",
                    severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Honors the configured severity; WARN only if unset
                    metadata=build_metadata(
                        query=f"static_threshold_{metric}",
                        query_result=len(failed_groups),
                        df=filtered_df,
                        group_by=group_by,
                        groups={},
                        failed_groups=failed_groups,
                        allowed_failures=0
                    )
                )
            else:
                # Original non-grouped logic
                # Compute metric value
                metric_value = self._compute_dataframe_metric(filtered_df, metric)
                
                # Check against thresholds
                passed = True
                failure_reasons = []
                
                if min_value is not None and metric_value < min_value:
                    passed = False
                    failure_reasons.append(f"value {metric_value} < min {min_value}")
                
                if max_value is not None and metric_value > max_value:
                    passed = False
                    failure_reasons.append(f"value {metric_value} > max {max_value}")
                
                return AssetCheckResult(
                    passed=passed,
                    description=f"Static threshold check ({'PASSED' if passed else 'FAILED'})",
                    severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Was missing entirely -- fell back to AssetCheckResult's own framework default regardless of configured severity
                    metadata=build_metadata(
                        query=f"static_threshold_{metric}",
                        query_result=metric_value,
                        df=filtered_df
                    )
                )

        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Static threshold check failed: {str(e)}",
                metadata=build_metadata(
                    query="static_threshold",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_database_static_threshold(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute static threshold check on database."""
        # Get configuration using helper method
        metric = self._get_check_config_value('metric', 'num_rows')
        min_value = self._get_check_config_value('min_value')
        max_value = self._get_check_config_value('max_value')
        
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Debug: Log configuration
            context.log.info(f"Static threshold - Metric: {metric}")
            context.log.info(f"Static threshold - Table name: {self.table_name}")
            context.log.info(f"Static threshold - Database resource key: {self.database_resource_key}")
            context.log.info(f"Static threshold - Min value: {min_value}")
            context.log.info(f"Static threshold - Max value: {max_value}")
            
            # Compute metric value
            metric_value = self._compute_database_metric(metric, database_resource, context)
            
            # Debug: Log result
            context.log.info(f"Static threshold - Computed metric value: {metric_value}")
            
            # Check against thresholds
            passed = True
            failure_reasons = []
            
            if min_value is not None and metric_value < min_value:
                passed = False
                failure_reasons.append(f"value {metric_value} < min {min_value}")
            
            if max_value is not None and metric_value > max_value:
                passed = False
                failure_reasons.append(f"value {metric_value} > max {max_value}")
            
            return AssetCheckResult(
                passed=passed,
                description=f"Static threshold check ({'PASSED' if passed else 'FAILED'})",
                severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Honors the configured severity; WARN only if unset
                metadata=build_metadata(
                    query=f"static_threshold_{metric}",
                    query_result=metric_value
                )
            )
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Static threshold check failed: {str(e)}",
                severity=self._get_check_severity({"severity": self._get_check_config_value('severity', 'WARN')}),  # Honors the configured severity; WARN only if unset
                metadata=build_metadata(
                    query="static_threshold",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    # ═══════════════════════════════════════════════════════════════
    # EXECUTION METHODS - Complex checks (always dataframe)
    # ═══════════════════════════════════════════════════════════════

    def _execute_dataframe_benford_law(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute Benford's Law check on dataframe."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            result = self._analyze_benford_law(filtered_df, self._get_check_config_value('benford_column', 'column'))
            
            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Benford's Law check", result['description']),
                metadata=build_metadata(
                    query="benford_law",
                    query_result=result["max_deviation"],
                    df=filtered_df,
                    threshold=self._get_check_config_value('benford_threshold'),
                    processing_mode="dataframe",
                    benford_results=result
                )
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Benford's Law check failed: {str(e)}",
                metadata=build_metadata(
                    query="benford_law",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_database_to_dataframe_benford_law(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute Benford's Law check: database → dataframe → analysis."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Fetch data as dataframe (auto-select pandas/polars)
            df = self._fetch_data_as_dataframe(database_resource)
            
            # Run the same dataframe analysis
            result = self._analyze_benford_law(df, self._get_check_config_value('benford_column', 'column'))
            
            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Benford's Law check", result['description']),
                metadata=build_metadata(
                    query="benford_law",
                    query_result=result["max_deviation"],
                    df=df,
                    threshold=self._get_check_config_value('benford_threshold', 0.05),
                    processing_mode="database_to_dataframe",
                    benford_results=result,
                    additional_metadata={"data_size": MetadataValue.int(len(df))}
                )
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Benford's Law check failed: {str(e)}",
                metadata=build_metadata(
                    query="benford_law",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_dataframe_entropy(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute entropy analysis on dataframe."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Get configuration
            column = self._get_check_config_value('entropy_column', 'column')
            min_entropy = self._get_check_config_value('entropy_min', None)
            max_entropy = self._get_check_config_value('entropy_max', None)
            group_by = self._get_check_config_value('entropy_group_by', None)
            allowed_failures = self._get_check_config_value('entropy_allowed_failures', 0)
            
            # Add debugging
            context.log.info(f"Entropy analysis - column: {column}")
            context.log.info(f"Entropy analysis - group_by: {group_by}")
            context.log.info(f"Entropy analysis - min_entropy: {min_entropy}")
            context.log.info(f"Entropy analysis - max_entropy: {max_entropy}")
            context.log.info(f"Entropy analysis - allowed_failures: {allowed_failures}")
            
            if group_by:
                # Grouped entropy analysis
                group_results = {}
                failed_groups = []
                
                # Group by the specified column using helper method
                groups = _group_dataframe(filtered_df, group_by)
                
                for group_name, group_df in groups:
                    group_entropy = self._calculate_shannon_entropy(group_df, column)
                    group_results[str(group_name)] = group_entropy
                    
                    # Check if this group's entropy is within bounds
                    group_passed = True
                    if min_entropy is not None and group_entropy < min_entropy:
                        group_passed = False
                    if max_entropy is not None and group_entropy > max_entropy:
                        group_passed = False
                    
                    if not group_passed:
                        failed_groups.append(str(group_name))
                
                # Overall result based on allowed failures
                total_groups = len(group_results)
                passed = len(failed_groups) <= allowed_failures
                
                description = f"Entropy analysis by {group_by}: {total_groups - len(failed_groups)}/{total_groups} groups passed"
                if not passed:
                    description += f". Failed groups: {failed_groups}"
                
                return AssetCheckResult(
                    passed=passed,
                    description=description,
                    metadata={
                        "group_results": MetadataValue.text(str(group_results)),
                        "failed_groups": MetadataValue.text(str(failed_groups)),
                        "total_groups": MetadataValue.int(total_groups),
                        "allowed_failures": MetadataValue.int(allowed_failures),
                        "min_entropy": MetadataValue.float(min_entropy) if min_entropy else MetadataValue.null(),
                        "max_entropy": MetadataValue.float(max_entropy) if max_entropy else MetadataValue.null(),
                        "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                        "filtered": MetadataValue.bool(filtered_df is not df),
                    }
                )
            else:
                # Simple entropy analysis (no grouping)
                entropy_value = self._calculate_shannon_entropy(filtered_df, column)
            
            # Check against thresholds
            passed = True
            failure_reasons = []
            
            if min_entropy is not None and entropy_value < min_entropy:
                passed = False
                failure_reasons.append(f"entropy {entropy_value:.3f} < min {min_entropy}")
            
            if max_entropy is not None and entropy_value > max_entropy:
                passed = False
                failure_reasons.append(f"entropy {entropy_value:.3f} > max {max_entropy}")
            
            return AssetCheckResult(
                passed=passed,
                description=f"Entropy analysis: {entropy_value:.3f} ({'PASSED' if passed else 'FAILED'})",
                metadata={
                    "entropy_value": MetadataValue.float(float(entropy_value)),
                    "failure_reasons": MetadataValue.json(failure_reasons),
                    "min_entropy": MetadataValue.float(min_entropy) if min_entropy else MetadataValue.null(),
                    "max_entropy": MetadataValue.float(max_entropy) if max_entropy else MetadataValue.null(),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                }
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Entropy analysis failed: {str(e)}",
                metadata=build_metadata(
                    query="entropy_analysis",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_database_to_dataframe_entropy(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute entropy analysis: database → dataframe → analysis."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Fetch data as dataframe (auto-select pandas/polars)
            df = self._fetch_data_as_dataframe(database_resource)
            
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Get configuration
            column = self._get_check_config_value('entropy_column', 'column')
            min_entropy = self._get_check_config_value('entropy_min', None)
            max_entropy = self._get_check_config_value('entropy_max', None)
            group_by = self._get_check_config_value('entropy_group_by', None)
            allowed_failures = self._get_check_config_value('entropy_allowed_failures', 0)
            
            # Add debugging
            context.log.info(f"Database entropy analysis - column: {column}")
            context.log.info(f"Database entropy analysis - group_by: {group_by}")
            context.log.info(f"Database entropy analysis - min_entropy: {min_entropy}")
            context.log.info(f"Database entropy analysis - max_entropy: {max_entropy}")
            context.log.info(f"Database entropy analysis - allowed_failures: {allowed_failures}")
            
            if group_by:
                # Grouped entropy analysis
                group_results = {}
                failed_groups = []
                
                # Group by the specified column using DataFrameAdapter
                adapter = DataFrameAdapter(filtered_df)
                groups = adapter.group_by(group_by)
                
                for group_name, group_df in groups:
                    group_entropy = self._calculate_shannon_entropy(group_df, column)
                    group_results[str(group_name)] = group_entropy
                    
                    # Check if this group's entropy is within bounds
                    group_passed = True
                    if min_entropy is not None and group_entropy < min_entropy:
                        group_passed = False
                    if max_entropy is not None and group_entropy > max_entropy:
                        group_passed = False
                    
                    if not group_passed:
                        failed_groups.append(str(group_name))
                
                # Overall result based on allowed failures
                total_groups = len(group_results)
                passed = len(failed_groups) <= allowed_failures
                
                description = f"Entropy analysis by {group_by}: {total_groups - len(failed_groups)}/{total_groups} groups passed"
                if not passed:
                    description += f". Failed groups: {failed_groups}"
                
                return AssetCheckResult(
                    passed=passed,
                    description=description,
                    metadata=build_metadata(
                        query="entropy_analysis",
                        query_result=group_results,
                        df=filtered_df,
                        group_by=group_by,
                        groups=group_results,
                        failed_groups=failed_groups,
                        allowed_failures=allowed_failures,
                        processing_mode="database_to_dataframe",
                        additional_metadata={
                            "min_entropy": MetadataValue.float(min_entropy) if min_entropy else MetadataValue.null(),
                            "max_entropy": MetadataValue.float(max_entropy) if max_entropy else MetadataValue.null(),
                            "data_size": MetadataValue.int(len(filtered_df))
                        }
                    )
                )
            else:
                # Simple entropy analysis (no grouping)
                entropy = self._calculate_shannon_entropy(filtered_df, column)
            
            # Check against bounds
            passed = True
            if min_entropy is not None and entropy < min_entropy:
                passed = False
            if max_entropy is not None and entropy > max_entropy:
                passed = False
            
            return AssetCheckResult(
                passed=passed,
                description=f"Entropy analysis: {entropy:.4f}",
                metadata=build_metadata(
                    query="entropy_analysis",
                    query_result=entropy,
                    df=filtered_df,
                    processing_mode="database_to_dataframe",
                    entropy_value=entropy,
                    additional_metadata={
                        "min_entropy": MetadataValue.float(min_entropy) if min_entropy else MetadataValue.null(),
                        "max_entropy": MetadataValue.float(max_entropy) if max_entropy else MetadataValue.null(),
                        "data_size": MetadataValue.int(len(filtered_df))
                    }
                )
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Entropy check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_dataframe_correlation(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute correlation analysis on dataframe."""
        # Get configuration from the current check config
        check_config = getattr(self, '_current_check_config', None)
        if check_config is None:
            # Fallback to direct attributes for backward compatibility
            column_x = self._get_check_config_value('correlation_column_x', 'column1')
            column_y = self._get_check_config_value('correlation_column_y', 'column2')
            method = self._get_check_config_value('correlation_method', 'pearson')
        else:
            # Access configuration from the Pydantic model
            column_x = check_config.column_x
            column_y = check_config.column_y
            method = check_config.method
        
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            result = self._analyze_correlation(filtered_df, column_x, column_y)

            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Correlation analysis", result['description']),
                metadata={
                    # _analyze_correlation returns "correlation", not
                    # "correlation_value" -- this read the wrong key and
                    # raised KeyError on every single run, caught below and
                    # reported as a plain fail regardless of real data.
                    "correlation_value": MetadataValue.float(float(result["correlation"])),
                    "correlation_method": MetadataValue.text(method),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                }
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Correlation analysis failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_correlation(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute correlation check: database → dataframe → analysis."""
        # Get configuration from the current check config
        check_config = getattr(self, '_current_check_config', None)
        if check_config is None:
            # Fallback to direct attributes for backward compatibility
            column_x = self._get_check_config_value('correlation_column_x', 'column1')
            column_y = self._get_check_config_value('correlation_column_y', 'column2')
        else:
            # Access configuration from the Pydantic model
            column_x = check_config.column_x
            column_y = check_config.column_y
        
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Fetch data as dataframe (auto-select pandas/polars)
            df = self._fetch_data_as_dataframe(database_resource)
            
            # Run the same dataframe analysis
            result = self._analyze_correlation(df, column_x, column_y)
            
            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Correlation check", result['description']),
                metadata=build_metadata(
                    query="correlation_analysis",
                    query_result=result["correlation"],
                    df=df,
                    correlation=result["correlation"],
                    p_value=result["p_value"],
                    method=result["method"],
                    processing_mode="database_to_dataframe",
                    additional_metadata={"data_size": MetadataValue.int(len(df))}
                )
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Correlation check failed: {str(e)}",
                metadata=build_metadata(
                    query="correlation_check",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_dataframe_value_set_validation(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute value set validation on dataframe."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Check if we need to group by
            if self._get_check_config_value('value_set_group_by', None):
                # Check each group independently
                failed_groups = []
                total_groups = 0
                
                # Get unique groups
                groups = _get_unique_values(filtered_df, self._get_check_config_value('value_set_group_by', 'group_by'))
                
                total_groups = len(groups)
                
                for group in groups:
                    # Filter data for this group using helper method
                    group_df = _filter_dataframe_by_condition(filtered_df, filtered_df[self._get_check_config_value('value_set_group_by', 'group_by')] == group)
                    
                    # Run value set validation analysis for this group
                    result = self._analyze_value_set_validation(group_df, self._get_check_config_value('value_set_column', 'column'), self._get_check_config_value('value_set_allowed_values', []))
                    
                    # If this group fails the validation, add it to failed groups
                    if not result["passed"]:
                        failed_groups.append({
                            "group": str(group),
                            "valid_percentage": float(result["valid_percentage"]),
                            "required_percentage": self._get_check_config_value('value_set_min_pct', 95.0),
                            "valid_values": int(result["valid_values"]),
                            "total_values": int(result["total_values"])
                        })
                
                # allowed_failures was hardcoded to 0 here, ignoring the
                # real, documented value_set_allowed_failures config field --
                # a grouped value_set_validation check could never tolerate
                # any group failing no matter what allowed_failures was set to.
                allowed_failures = self._get_check_config_value('value_set_allowed_failures', 0)
                passed = len(failed_groups) <= allowed_failures

                return AssetCheckResult(
                    passed=passed,
                    description=f"Value set validation: {len(failed_groups)}/{total_groups} groups failed",
                    metadata=build_metadata(
                        query="value_set_validation",
                        query_result=len(failed_groups),
                        df=filtered_df,
                        group_by=self._get_check_config_value('value_set_group_by', None),
                        groups=None,  # We don't have group_results here
                        failed_groups=failed_groups,
                        allowed_failures=allowed_failures,
                        additional_metadata={
                            "total_groups": MetadataValue.int(total_groups)
                        }
                    )
                )
            else:
                # Original non-grouped logic
                result = self._analyze_value_set_validation(filtered_df, self._get_check_config_value('value_set_column', 'column'), self._get_check_config_value('value_set_allowed_values', []))
                
                return AssetCheckResult(
                    passed=bool(result["passed"]),
                    description=_said("Value set validation", result['description']),
                    metadata={
                        "valid_percentage": MetadataValue.float(result["valid_percentage"]),
                        "required_percentage": MetadataValue.float(self._get_check_config_value('value_set_min_pct', 95.0)),
                        "valid_values": MetadataValue.int(int(result["valid_values"])),
                        "total_values": MetadataValue.int(int(result["total_values"])),
                        "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                        "filtered": MetadataValue.bool(filtered_df is not df),
                    }
                )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Value set validation failed: {str(e)}",
                metadata=build_metadata(
                    query="value_set_validation",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_database_to_dataframe_value_set_validation(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute value set validation check: database → dataframe → analysis."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Fetch data as dataframe (auto-select pandas/polars)
            df = self._fetch_data_as_dataframe(database_resource)
            
            # Run the same dataframe analysis
            result = self._analyze_value_set_validation(df, self._get_check_config_value('value_set_column', 'column'), self._get_check_config_value('value_set_allowed_values', []))
            
            return AssetCheckResult(
                passed=bool(result["passed"]),
                description=_said("Value set validation", result['description']),
                metadata={
                    "valid_percentage": MetadataValue.float(float(result["valid_percentage"])),
                    "required_percentage": MetadataValue.float(self._get_check_config_value('value_set_min_pct', 95.0)),
                    "valid_values": MetadataValue.int(int(result["valid_values"])),
                    "total_values": MetadataValue.int(int(result["total_values"])),
                    "data_size": MetadataValue.int(len(df)),
                    "dataframe_type": MetadataValue.text(type(df).__module__.split('.')[0]),
                    "processing_mode": MetadataValue.text("database_to_dataframe"),
                }
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Value set validation failed: {str(e)}",
                metadata=build_metadata(
                    query="value_set_validation",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    def _execute_dataframe_pattern_matching(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute pattern matching validation on dataframe using unified logic."""
        # Get configuration from the current check config
        check_config = getattr(self, '_current_check_config', None)
        if check_config is None:
            # Fallback to direct attributes for backward compatibility
            column = self._get_check_config_value('pattern_column', 'column')
            group_by = self._get_check_config_value('pattern_group_by', None)
            min_pct = self._get_check_config_value('pattern_min_pct', 95.0)
            allowed_failures = self._get_check_config_value('pattern_allowed_failures', 0)
        else:
            # Access configuration from the Pydantic model
            column = check_config.column
            group_by = check_config.group_by
            min_pct = check_config.match_percentage
            allowed_failures = check_config.allowed_failures
        
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Debug: Log dataframe info
            context.log.info(f"Pattern matching - Original df shape: {_get_dataframe_shape(df)}")
            context.log.info(f"Pattern matching - Filtered df shape: {_get_dataframe_shape(filtered_df)}")
            context.log.info(f"Pattern matching - Column to check: {column}")
            context.log.info(f"Pattern matching - Available columns: {_get_dataframe_columns(filtered_df)}")
            
            # Check if column exists
            if column not in _get_dataframe_columns(filtered_df):
                return AssetCheckResult(
                    passed=False,
                    description=f"Pattern matching failed: Column '{column}' not found in dataframe",
                    metadata=build_metadata(
                        query="pattern_matching",
                        query_result=0,
                        df=filtered_df,
                        error=f"Column '{column}' not found. Available columns: {_get_dataframe_columns(filtered_df)}",
                        # _get_pattern_info() returns a dict of already-
                        # MetadataValue-wrapped values, meant for direct use
                        # in a metadata dict -- passing it to build_metadata's
                        # pattern_results kwarg double-wraps it in
                        # MetadataValue.json(...), which crashes
                        # ("Iteration is not allowed on @record
                        # TextMetadataValue"). The error message above
                        # already names the missing column; nothing of value
                        # is lost by dropping this.
                        additional_metadata={
                            "total_count": MetadataValue.int(0),
                            "match_count": MetadataValue.int(0),
                            "match_percentage": MetadataValue.float(0.0),
                            "required_percentage": MetadataValue.float(min_pct)
                        }
                    )
                )
            
            # Create a custom query that performs pattern matching analysis
            regex_pattern = self._get_pattern_regex()

            # Build the analysis query -- `column`/`regex_pattern` used to be
            # interpolated as naive single-quoted string literals ('{x}'), so
            # a regex containing a single quote (e.g. matching names with
            # apostrophes like "O'Brien", an entirely ordinary pattern) broke
            # the generated Python source with an unterminated string
            # literal, and backslash escapes (\d, \., etc.) were silently
            # re-interpreted as Python string escapes once the source
            # compiled. `!r` uses Python's own repr() to produce a correctly
            # escaped string literal for arbitrary content.
            analysis_query = f"""
# Pattern matching analysis for column {column!r} with regex {regex_pattern!r}
# Expected minimum percentage: {min_pct}%

# Get the pattern matching result
result = self._analyze_pattern_matching(df, {column!r}, {regex_pattern!r}, {min_pct})

# Return the match percentage for comparison
result['match_percentage']
"""

            # Use SharedCheckExecutor for unified grouped/non-grouped execution
            executor = SharedCheckExecutor(self)
            return executor.execute_dataframe_check(
                context=context,
                df=filtered_df,
                query=analysis_query,
                expected_result=min_pct,
                comparison="greater_than_or_equal",
                group_by=group_by,
                allowed_failures=allowed_failures,
                description="Pattern matching validation"
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Pattern matching failed: {str(e)}",
                metadata=build_metadata(
                    query="pattern_matching",
                    query_result=0,
                    error=str(e)
                )
            )

    def _execute_dataframe_predicted_range(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute predicted range check on dataframe."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # These used to be read as bare instance attributes
            # (self.predicted_range_metric etc.), which were never actually
            # set anywhere -- AttributeError on every single run, caught by
            # this method's own except clause below.
            result = self._analyze_predicted_range(
                context, filtered_df,
                self._get_check_config_value('predicted_range_metric', None),
                self._get_check_config_value('predicted_range_group_by', None),
            )

            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Predicted range check", result['description']),
                metadata={
                    "failed_groups": MetadataValue.json(result["failed_groups"]),
                    "total_groups": MetadataValue.int(int(result["total_groups"])),
                    "allowed_failures": MetadataValue.int(self._get_check_config_value('predicted_range_allowed_failures', 0)),
                    "prediction_method": MetadataValue.text(str(self._get_check_config_value('predicted_range_method', 'moving_average'))),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                    **({"expected_min": MetadataValue.float(result["expected_min"])} if result.get("expected_min") is not None else {}),
                    **({"expected_max": MetadataValue.float(result["expected_max"])} if result.get("expected_max") is not None else {}),
                }
            )

        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Predicted range check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_dataframe_percent_delta(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute percent delta check on dataframe."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            result = self._analyze_percent_delta(
                context, filtered_df, self._get_check_config_value('percent_delta_metric', 'num_rows'), self._get_check_config_value('percent_delta_group_by', None)
            )
            
            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Percent delta check", result['description']),
                metadata={
                    "failed_groups": MetadataValue.json(result["failed_groups"] if isinstance(result["failed_groups"], (list, dict)) else []),
                    "total_groups": MetadataValue.int(int(result["total_groups"])),
                    "allowed_failures": MetadataValue.int(self._get_check_config_value('percent_delta_allowed_failures', 0)),
                    "max_delta": MetadataValue.float(float(result["max_delta"])),
                    "historical_data": MetadataValue.json(result["current_values_for_storage"]),
                    "loaded_history": MetadataValue.json(result.get("loaded_history", {})),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                    **({"expected_min": MetadataValue.float(result["expected_min"])} if result.get("expected_min") is not None else {}),
                    **({"expected_max": MetadataValue.float(result["expected_max"])} if result.get("expected_max") is not None else {}),
                }
            )

        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Percent delta check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_dataframe_distribution_change(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute distribution change check on dataframe."""
        # These used to be read as bare instance attributes
        # (self.distribution_change_column etc.), which were never actually
        # set anywhere, AND didn't match DistributionChangeConfig's real
        # fields (metric/method/significance_level, confirmed by reading the
        # Pydantic class) -- AttributeError on every single run.
        metric = self._get_check_config_value('distribution_change_metric', None)
        group_by = self._get_check_config_value('distribution_change_group_by', None)
        method = self._get_check_config_value('distribution_change_method', 'ks_test')
        significance_level = self._get_check_config_value('distribution_change_significance_level', 0.05)
        allowed_failures = self._get_check_config_value('distribution_change_allowed_failures', 0)

        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)

            result = self._analyze_distribution_change(
                context, filtered_df, metric, group_by, method, significance_level, allowed_failures
            )

            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Distribution change check", result['description']),
                metadata={
                    "failed_groups": MetadataValue.json(result["failed_groups"]),
                    "total_groups": MetadataValue.int(result["total_groups"]),
                    "allowed_failures": MetadataValue.int(allowed_failures),
                    "max_distance": MetadataValue.float(float(result["max_distance"])),
                    "method": MetadataValue.text(method),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                }
            )

        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Distribution change check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_dataframe_anomaly_detection(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute anomaly detection check on dataframe."""
        # Get configuration using helper method
        metric = self._get_check_config_value('metric', 'num_rows')
        group_by = self._get_check_config_value('group_by')
        allowed_failures = self._get_check_config_value('allowed_failures', 0)
        method = self._get_check_config_value('method', 'z_score')
        
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            result = self._analyze_anomaly_detection(
                context, filtered_df, metric, group_by,
                threshold=self._get_check_config_value('threshold', 2.0),
                method=method,
                history=self._get_check_config_value('history', 10),
                allowed_failures=allowed_failures
            )
            
            return AssetCheckResult(
                passed=result["passed"],
                description=_said("Anomaly detection", result['description']),
                metadata={
                    "anomalous_groups": MetadataValue.json(result["anomalous_groups"] if isinstance(result["anomalous_groups"], (list, dict)) else []),
                    "total_groups": MetadataValue.int(result["total_groups"]),
                    "allowed_failures": MetadataValue.int(allowed_failures),
                    "max_anomaly_score": MetadataValue.float(float(result["max_anomaly_score"])),
                    "historical_data": MetadataValue.json(result["current_values_for_storage"]),
                    "loaded_history": MetadataValue.json(result.get("loaded_history", {})),
                    "method": MetadataValue.text(method),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                    **({"expected_min": MetadataValue.float(result["expected_min"])} if result.get("expected_min") is not None else {}),
                    **({"expected_max": MetadataValue.float(result["expected_max"])} if result.get("expected_max") is not None else {}),
                }
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Anomaly detection failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_dataframe_data_type(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute data type validation on dataframe using unified logic."""
        # Get configuration using helper method
        columns = self._get_check_config_value('data_type_columns', [])
        group_by = self._get_check_config_value('data_type_group_by')
        
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Debug: Log the data_type_columns configuration (removed sensitive data logging)
            context.log.info(f"Data type validation - data_type_columns: {columns}")
            context.log.info(f"Data type validation - available columns: {_get_dataframe_columns(filtered_df)}")
            context.log.info(f"Data type validation - dataframe shape: {_get_dataframe_shape(filtered_df)}")
            
            # Build the analysis query
            analysis_query = f"""
# Data type validation analysis for columns: {columns}
# Expected: All columns should have correct data types

# Get the data type validation result
result = self._analyze_data_type_validation(df, {columns})

# Create detailed result with both count and detailed information
detailed_result = {{
    'failed_count': len(result['failed_column_names']),
    'failed_columns': result['failed_column_names'],
    'type_validation_results': result['type_validation_results'],
    'total_columns': result['total_columns'],
    'description': result['description']
}}

# Return the detailed result for comparison (failed_count = 0 means passed)
detailed_result
"""
            
            # Use SharedCheckExecutor for unified grouped/non-grouped execution
            executor = SharedCheckExecutor(self)
            return executor.execute_dataframe_check(
                context=context,
                df=filtered_df,
                query=analysis_query,
                expected_result=0,
                comparison="equals",
                group_by=group_by,
                allowed_failures=0,
                description="Data type validation"
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Data type validation failed: {str(e)}",
                metadata=build_metadata(
                    query="data_type_validation",
                    query_result=0,
                    error=str(e)
                )
            )

    def _execute_dataframe_range_check(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute range validation on dataframe using unified logic."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)
            
            # Get configuration using helper method
            range_columns = self._get_check_config_value('range_columns', [])
            group_by = self._get_check_config_value('range_group_by')
            allowed_failures = self._get_check_config_value('range_allowed_failures', 0)
            
            # Debug: Log the range_columns configuration
            context.log.info(f"Range validation - range_columns: {range_columns}")
            context.log.info(f"Range validation - asset_key: {getattr(self, '_asset_name', 'N/A')}")
            context.log.info(f"Range validation - dataframe shape: {_get_dataframe_shape(filtered_df)}")
            
            # Build the analysis query
            analysis_query = f"""
# Range validation analysis for columns: {range_columns}
# Expected: All columns should be within their specified ranges

# Get the range validation result
result = self._analyze_range_validation(df, {range_columns})

# Return the number of failed columns for comparison (0 = passed)
len(result['failed_column_names'])
"""
            
            # Use SharedCheckExecutor for unified grouped/non-grouped execution
            executor = SharedCheckExecutor(self)
            result = executor.execute_dataframe_check(
                context=context,
                df=filtered_df,
                query=analysis_query,
                expected_result=0,
                comparison="equals",
                group_by=group_by,
                allowed_failures=allowed_failures,
                description="Range validation"
            )
            if group_by or not range_columns:
                return result
            return result._replace(description=_range_says(self._analyze_range_validation(filtered_df, range_columns)))
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Range validation failed: {str(e)}",
                metadata=build_metadata(
                    query="range_validation",
                    query_result=0,
                    error=str(e)
                )
            )

    def _execute_dataframe_uniqueness_check(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute uniqueness validation on dataframe."""
        try:
            # Apply WHERE clause filtering
            filtered_df = self._filter_dataframe(df)

            # Get configuration using helper method
            uniqueness_columns = self._get_check_config_value('columns', [])
            group_by = self._get_check_config_value('group_by')
            allowed_failures = self._get_check_config_value('allowed_failures', 0)

            # group_by/allowed_failures were accepted and stored but never
            # read here -- uniqueness was always validated across the whole
            # dataframe regardless of group_by. Mirrors the grouped-branch
            # pattern used by _execute_dataframe_null_check: one validation
            # per group, aggregated with allowed_failures.
            if group_by:
                groups = _get_unique_values(filtered_df, group_by)
                total_groups = len(groups)
                failed_groups = []
                group_results = {}

                for group in groups:
                    if _is_polars(filtered_df):
                        group_df = filtered_df.filter(filtered_df[group_by] == group)
                    else:  # Pandas
                        group_df = filtered_df[filtered_df[group_by] == group]

                    group_result = self._analyze_uniqueness_validation(group_df, uniqueness_columns)
                    group_results[str(group)] = group_result
                    if not group_result["passed"]:
                        failed_groups.append(str(group))

                passed = len(failed_groups) <= allowed_failures

                return AssetCheckResult(
                    passed=passed,
                    description=f"Uniqueness validation grouped by {group_by}: {total_groups - len(failed_groups)}/{total_groups} groups passed",
                    metadata={
                        "group_by": MetadataValue.text(group_by),
                        "total_groups": MetadataValue.int(total_groups),
                        "failed_groups_count": MetadataValue.int(len(failed_groups)),
                        "allowed_failures": MetadataValue.int(allowed_failures),
                        "failed_groups": MetadataValue.json(failed_groups),
                        "group_results": MetadataValue.json(group_results),
                        "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                        "filtered": MetadataValue.bool(filtered_df is not df),
                    }
                )

            result = self._analyze_uniqueness_validation(filtered_df, uniqueness_columns)

            return AssetCheckResult(
                passed=bool(result["passed"]),
                description=_said("Uniqueness validation", result['description']),
                metadata={
                    "failed_checks": MetadataValue.json(result["failed_check_names"]),
                    "total_checks": MetadataValue.int(int(result["total_checks"])),
                    "validation_results": MetadataValue.json(result["uniqueness_validation_results"]),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                }
            )

        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Uniqueness validation failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_dataframe_distinct_check(self, context: AssetCheckExecutionContext, df) -> AssetCheckResult:
        """Execute distinct-value-count/ratio validation on dataframe."""
        try:
            filtered_df = self._filter_dataframe(df)

            column = self._get_check_config_value('column')
            min_distinct_count = self._get_check_config_value('min_distinct_count')
            max_distinct_count = self._get_check_config_value('max_distinct_count')
            min_distinct_pct = self._get_check_config_value('min_distinct_pct')
            max_distinct_pct = self._get_check_config_value('max_distinct_pct')

            actual_column = _get_actual_column_name(filtered_df, column)
            total_rows = len(filtered_df)
            if _is_polars(filtered_df):
                distinct_count = int(filtered_df[actual_column].n_unique())
            else:
                distinct_count = int(filtered_df[actual_column].nunique(dropna=True))
            distinct_pct = (distinct_count / total_rows * 100.0) if total_rows else 0.0

            failure_reasons = []
            if min_distinct_count is not None and distinct_count < min_distinct_count:
                failure_reasons.append(f"distinct_count {distinct_count} < min {min_distinct_count}")
            if max_distinct_count is not None and distinct_count > max_distinct_count:
                failure_reasons.append(f"distinct_count {distinct_count} > max {max_distinct_count}")
            if min_distinct_pct is not None and distinct_pct < min_distinct_pct:
                failure_reasons.append(f"distinct_pct {distinct_pct:.2f} < min {min_distinct_pct}")
            if max_distinct_pct is not None and distinct_pct > max_distinct_pct:
                failure_reasons.append(f"distinct_pct {distinct_pct:.2f} > max {max_distinct_pct}")

            passed = len(failure_reasons) == 0

            return AssetCheckResult(
                passed=passed,
                description=f"Distinct check on {column!r}: {distinct_count} distinct values ({distinct_pct:.2f}%) ({'PASSED' if passed else 'FAILED'})",
                metadata={
                    "column": MetadataValue.text(str(column)),
                    "distinct_count": MetadataValue.int(distinct_count),
                    "distinct_pct": MetadataValue.float(float(distinct_pct)),
                    "total_rows": MetadataValue.int(int(total_rows)),
                    "failure_reasons": MetadataValue.json(failure_reasons),
                    "min_distinct_count": MetadataValue.int(min_distinct_count) if min_distinct_count is not None else MetadataValue.null(),
                    "max_distinct_count": MetadataValue.int(max_distinct_count) if max_distinct_count is not None else MetadataValue.null(),
                    "min_distinct_pct": MetadataValue.float(min_distinct_pct) if min_distinct_pct is not None else MetadataValue.null(),
                    "max_distinct_pct": MetadataValue.float(max_distinct_pct) if max_distinct_pct is not None else MetadataValue.null(),
                    "dataframe_type": MetadataValue.text(type(filtered_df).__module__.split('.')[0]),
                    "filtered": MetadataValue.bool(filtered_df is not df),
                }
            )
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Distinct check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_distinct_check(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute distinct check by fetching data from database and processing as dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_distinct_check(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Database distinct check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    # ═══════════════════════════════════════════════════════════════
    # EXECUTION METHODS - Complex checks (always dataframe)
    # ═══════════════════════════════════════════════════════════════

    def _execute_custom_dataframe_check(self, context: AssetCheckExecutionContext, df, check_cfg: dict) -> AssetCheckResult:
        """Execute custom dataframe check from configuration using unified query execution."""
        try:
            # Extract configuration from check_cfg
            # Handle both dict and Pydantic model
            if isinstance(check_cfg, CustomDataframeCheckConfig):
                query = check_cfg.python_code
                expected_result = check_cfg.expected_result
                comparison = check_cfg.comparison
                description = check_cfg.name or 'Custom dataframe check'
                group_by = check_cfg.group_by if hasattr(check_cfg, 'group_by') else None
                allowed_failures = check_cfg.allowed_failures if hasattr(check_cfg, 'allowed_failures') else 0
                severity = check_cfg.severity
            else:
                query = check_cfg.get('python_code')
                expected_result = check_cfg.get('expected_result')
                comparison = check_cfg.get('comparison', 'equals')
                description = check_cfg.get('name', 'Custom dataframe check')
                group_by = check_cfg.get('group_by')
                allowed_failures = check_cfg.get('allowed_failures', 0)
                severity = check_cfg.get('severity')

            # Use unified query execution
            if group_by:
                # For grouped checks, use the existing executor
                executor = SharedCheckExecutor(self)
                result = executor.execute_dataframe_check(
                    context=context,
                    df=df,
                    query=query,
                    expected_result=expected_result,
                    comparison=comparison,
                    group_by=group_by,
                    allowed_failures=allowed_failures,
                    description=description
                )
            else:
                # For non-grouped checks, use the unified method
                executor = SharedCheckExecutor(self)
                result = executor._run_dataframe_query(
                    df=df,
                    query=query,
                    expected_result=expected_result,
                    comparison=comparison,
                    description=description
                )
            # severity was declared but never read here -- see
            # _execute_custom_sql_check's identical fix.
            return AssetCheckResult(
                passed=result.passed,
                description=result.description,
                metadata=result.metadata,
                severity=self._get_check_severity({"severity": severity}),
            )
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Custom dataframe check failed: {str(e)}",
                metadata=build_metadata(
                    query="custom_dataframe_check",
                    query_result="ERROR",
                    error=str(e)
                )
            )

    # ═══════════════════════════════════════════════════════════════
    # HELPER METHODS
    # ═══════════════════════════════════════════════════════════════

    def _fetch_data_as_dataframe(self, database_resource):
        """Fetch data from database as dataframe with optional filtering using adapter pattern."""
        try:
            # Build WHERE clause for filtering
            where_conditions = self._build_where_clause()
            where_sql = f" WHERE {where_conditions}" if where_conditions else ""
            
            # Construct query with optional sampling
            if self.sample_size:
                if self.sample_method == "random":
                    query = f"SELECT * FROM {self.table_name}{where_sql} ORDER BY RANDOM() LIMIT {self.sample_size}"
                else:  # top
                    query = f"SELECT * FROM {self.table_name}{where_sql} LIMIT {self.sample_size}"
            else:
                query = f"SELECT * FROM {self.table_name}{where_sql}"
            
            # Execute query using database adapter
            result = self._execute_database_query(database_resource, query)
            
            # Debug: Log query and result info (removed sensitive data logging)
            print(f"DEBUG: Query executed: {query}")
            print(f"DEBUG: Result type: {type(result)}")
            print(f"DEBUG: Result length: {len(result) if isinstance(result, list) else 'N/A'}")
            
            # Convert result to dataframe
            import pandas as pd
            
            if isinstance(result, list) and len(result) > 0:
                if isinstance(result[0], (list, tuple)):
                    # Multiple columns - try to get column names from database
                    try:
                        # Try different schema query approaches for different databases
                        columns = None
                        
                        # Try Snowflake-style information schema query first
                        try:
                            # Extract table name without schema prefix for Snowflake
                            table_name_only = self.table_name.split('.')[-1] if '.' in self.table_name else self.table_name
                            schema_name = self.table_name.split('.')[0] if '.' in self.table_name else 'PUBLIC'
                            
                            # Try multiple Snowflake schema query approaches
                            snowflake_queries = [
                                # Try DESCRIBE command first (most reliable for Snowflake)
                                f"DESCRIBE TABLE {self.table_name}",
                                # Try SHOW COLUMNS command
                                f"SHOW COLUMNS IN {self.table_name}",
                                # Standard INFORMATION_SCHEMA approach
                                f"""
                                SELECT COLUMN_NAME 
                                FROM INFORMATION_SCHEMA.COLUMNS 
                                WHERE TABLE_NAME = '{table_name_only}' 
                                AND TABLE_SCHEMA = '{schema_name}'
                                ORDER BY ORDINAL_POSITION
                                """,
                                # Alternative with case-insensitive matching
                                f"""
                                SELECT COLUMN_NAME 
                                FROM INFORMATION_SCHEMA.COLUMNS 
                                WHERE UPPER(TABLE_NAME) = UPPER('{table_name_only}') 
                                AND UPPER(TABLE_SCHEMA) = UPPER('{schema_name}')
                                ORDER BY ORDINAL_POSITION
                                """,
                                # Try without schema constraint
                                f"""
                                SELECT COLUMN_NAME 
                                FROM INFORMATION_SCHEMA.COLUMNS 
                                WHERE TABLE_NAME = '{table_name_only}' 
                                ORDER BY ORDINAL_POSITION
                                """,
                                # Try with just the table name as-is
                                f"""
                                SELECT COLUMN_NAME 
                                FROM INFORMATION_SCHEMA.COLUMNS 
                                WHERE TABLE_NAME = '{self.table_name}' 
                                ORDER BY ORDINAL_POSITION
                                """
                            ]
                            
                            columns = None
                            for i, schema_query in enumerate(snowflake_queries):
                                try:
                                    print(f"DEBUG: Trying Snowflake schema query {i+1}: {schema_query.strip()}")
                                    schema_result = self._execute_database_query(database_resource, schema_query)
                                    
                                    print(f"DEBUG: Snowflake schema query {i+1} result: {schema_result}")
                                    print(f"DEBUG: Result type: {type(schema_result)}")
                                    print(f"DEBUG: Result length: {len(schema_result) if isinstance(schema_result, (list, tuple)) else 'N/A'}")
                                    
                                    if schema_result and len(schema_result) > 0:
                                        # Extract column names from Snowflake schema result
                                        if isinstance(schema_result[0], (list, tuple)):
                                            # Handle different result formats
                                            if i == 0:  # DESCRIBE TABLE result
                                                # DESCRIBE returns: [column_name, type, null, key, default, extra]
                                                columns = [row[0] for row in schema_result if row[0] and not row[0].startswith('-')]
                                            elif i == 1:  # SHOW COLUMNS result
                                                # SHOW COLUMNS returns: [column_name, type, null, key, default, extra]
                                                columns = [row[0] for row in schema_result if row[0] and not row[0].startswith('-')]
                                            else:  # INFORMATION_SCHEMA result
                                                # INFORMATION_SCHEMA returns: [column_name]
                                                columns = [row[0] for row in schema_result]
                                        else:
                                            columns = [schema_result[0]]  # Single column result
                                        
                                        # Filter out any empty or separator rows
                                        columns = [col for col in columns if col and not col.startswith('-') and col.strip()]
                                        
                                        if columns:
                                            print(f"DEBUG: Successfully extracted Snowflake columns: {columns}")
                                            break
                                        else:
                                            print(f"DEBUG: Snowflake schema query {i+1} returned no valid columns")
                                    else:
                                        print(f"DEBUG: Snowflake schema query {i+1} returned empty result")
                                except Exception as e:
                                    print(f"DEBUG: Snowflake schema query {i+1} failed: {e}")
                                    continue
                            
                            if not columns:
                                print("DEBUG: All Snowflake schema queries failed or returned no results")
                                
                        except Exception as e:
                            print(f"DEBUG: Snowflake schema query setup failed: {e}")
                        
                        # If Snowflake approach failed, try DuckDB approach
                        if not columns:
                            try:
                                schema_query = f"PRAGMA table_info({self.table_name})"
                                schema_result = self._execute_database_query(database_resource, schema_query)
                                
                                print(f"DEBUG: DuckDB schema query: {schema_query}")
                                print(f"DEBUG: DuckDB schema result: {schema_result}")
                                
                                if schema_result and len(schema_result) > 0:
                                    # Extract column names from DuckDB schema result
                                    if isinstance(schema_result[0], (list, tuple)):
                                        columns = [row[1] for row in schema_result]  # Column name is at index 1
                                    else:
                                        columns = [schema_result[1]]  # Single column result
                                    print(f"DEBUG: Extracted DuckDB columns: {columns}")
                            except Exception as e:
                                print(f"DEBUG: DuckDB schema query failed: {e}")
                        
                        # If both approaches failed, try to infer column names from data patterns
                        if not columns:
                            print("DEBUG: Trying to infer column names from data patterns...")
                            try:
                                # Look at first few rows to see if we can detect column name patterns
                                sample_rows = result[:min(5, len(result))]
                                potential_columns = []
                                
                                for col_idx in range(len(result[0])):
                                    col_values = [row[col_idx] for row in sample_rows if len(row) > col_idx]
                                    
                                    # Check if this looks like a user_id column (integers, mostly positive)
                                    if all(isinstance(v, (int, float)) and v > 0 for v in col_values if v is not None):
                                        if col_idx == 0:  # First column is often user_id
                                            potential_columns.append('user_id')
                                        else:
                                            potential_columns.append(f'id_{col_idx}')
                                    # Check if this looks like a quantity column (small integers)
                                    elif all(isinstance(v, (int, float)) and 0 <= v <= 1000 for v in col_values if v is not None):
                                        potential_columns.append('quantity')
                                    # Check if this looks like a price column (floats with decimals)
                                    elif all(isinstance(v, (int, float)) and v > 0 and (v % 1 != 0 or v > 100) for v in col_values if v is not None):
                                        if 'purchase_price' not in potential_columns:
                                            potential_columns.append('purchase_price')
                                        else:
                                            potential_columns.append('order_total')
                                    # Check if this looks like a SKU column (strings, alphanumeric)
                                    elif all(isinstance(v, str) and len(v) > 0 for v in col_values if v is not None):
                                        potential_columns.append('sku')
                                    # Check if this looks like a date column (strings that might be dates)
                                    elif all(isinstance(v, str) and ('-' in v or '/' in v) for v in col_values if v is not None):
                                        if 'dt' not in potential_columns:
                                            potential_columns.append('dt')
                                        else:
                                            potential_columns.append('order_date')
                                    else:
                                        potential_columns.append(f'col_{col_idx}')
                                
                                # Ensure we have the right number of columns
                                while len(potential_columns) < len(result[0]):
                                    potential_columns.append(f'col_{len(potential_columns)}')
                                
                                columns = potential_columns[:len(result[0])]
                                print(f"DEBUG: Inferred columns from data patterns: {columns}")
                                
                            except Exception as e:
                                print(f"DEBUG: Column inference failed: {e}")
                                columns = [f"col_{i}" for i in range(len(result[0]))]
                                print(f"DEBUG: Using fallback columns: {columns}")
                        else:
                            # Ensure we have the right number of columns
                            if len(columns) != len(result[0]):
                                print(f"DEBUG: Column count mismatch. Expected: {len(result[0])}, Got: {len(columns)}")
                                columns = [f"col_{i}" for i in range(len(result[0]))]
                                print(f"DEBUG: Using fallback columns due to count mismatch: {columns}")
                                
                    except Exception as e:
                        # Fallback to generic column names if all schema queries fail
                        columns = [f"col_{i}" for i in range(len(result[0]))]
                        print(f"DEBUG: All schema queries failed: {e}, using fallback columns: {columns}")
                    
                    df = pd.DataFrame(result, columns=columns)
                    print(f"DEBUG: Created DataFrame with shape: {df.shape}")
                    print(f"DEBUG: DataFrame columns: {list(df.columns)}")
                else:
                    # Single column
                    df = pd.DataFrame(result, columns=['value'])
                    print(f"DEBUG: Created single-column DataFrame with shape: {df.shape}")
            else:
                # Empty result - try to get column names from schema
                try:
                    columns = None
                    
                    # Try Snowflake-style information schema query first
                    try:
                        # Extract table name without schema prefix for Snowflake
                        table_name_only = self.table_name.split('.')[-1] if '.' in self.table_name else self.table_name
                        schema_name = self.table_name.split('.')[0] if '.' in self.table_name else 'PUBLIC'
                        
                        schema_query = f"""
                        SELECT COLUMN_NAME 
                        FROM INFORMATION_SCHEMA.COLUMNS 
                        WHERE TABLE_NAME = '{table_name_only}' 
                        AND TABLE_SCHEMA = '{schema_name}'
                        ORDER BY ORDINAL_POSITION
                        """
                        schema_result = self._execute_database_query(database_resource, schema_query)
                        
                        print(f"DEBUG: Empty result, Snowflake schema query: {schema_query}")
                        print(f"DEBUG: Empty result, Snowflake schema result: {schema_result}")
                        
                        if schema_result and len(schema_result) > 0:
                            # Extract column names from Snowflake schema result
                            if isinstance(schema_result[0], (list, tuple)):
                                columns = [row[0] for row in schema_result]  # Column name is at index 0
                            else:
                                columns = [schema_result[0]]  # Single column result
                            print(f"DEBUG: Empty result, extracted Snowflake columns: {columns}")
                    except Exception as e:
                        print(f"DEBUG: Empty result, Snowflake schema query failed: {e}")
                    
                    # If Snowflake approach failed, try DuckDB approach
                    if not columns:
                        try:
                            schema_query = f"PRAGMA table_info({self.table_name})"
                            schema_result = self._execute_database_query(database_resource, schema_query)
                            
                            print(f"DEBUG: Empty result, DuckDB schema query: {schema_query}")
                            print(f"DEBUG: Empty result, DuckDB schema result: {schema_result}")
                            
                            if schema_result and len(schema_result) > 0:
                                # Extract column names from DuckDB schema result
                                if isinstance(schema_result[0], (list, tuple)):
                                    columns = [row[1] for row in schema_result]  # Column name is at index 1
                                else:
                                    columns = [schema_result[1]]  # Single column result
                                print(f"DEBUG: Empty result, extracted DuckDB columns: {columns}")
                        except Exception as e:
                            print(f"DEBUG: Empty result, DuckDB schema query failed: {e}")
                    
                    # Create DataFrame with extracted columns or empty
                    if columns:
                        df = pd.DataFrame(columns=columns)
                        print(f"DEBUG: Created empty DataFrame with columns: {list(df.columns)}")
                    else:
                        df = pd.DataFrame()
                        print("DEBUG: Created empty DataFrame with no columns")
                        
                except Exception as e:
                    df = pd.DataFrame()
                    print(f"DEBUG: All schema queries failed for empty result: {e}, created empty DataFrame")
            
            return df
            
        except Exception as e:
            raise Exception(f"Failed to fetch data from {self.table_name}: {str(e)}")

    def _build_where_clause(self) -> str:
        """Build WHERE clause for time-based filtering and custom conditions."""
        conditions = []
        
        # Custom WHERE clause
        if self.where_clause:
            conditions.append(f"({self.where_clause})")
        
        # Time-based filtering
        if self.time_filter_column and (self.hours_back or self.days_back):
            if self.hours_back:
                conditions.append(f"{self.time_filter_column} >= datetime('now', '-{self.hours_back} hours')")
            elif self.days_back:
                conditions.append(f"{self.time_filter_column} >= datetime('now', '-{self.days_back} days')")
        
        # Combine conditions with AND
        return " AND ".join(conditions) if conditions else ""

    def _filter_dataframe(self, df) -> Any:
        """Apply WHERE clause filtering and sampling to dataframe."""
        # If no filtering is needed, return original dataframe
        if not self.where_clause and not (self.time_filter_column and (self.hours_back or self.days_back)):
            # Apply sampling if configured
            if self.sample_size:
                return _sample_dataframe(df, self.sample_size, self.sample_method.value)
            return df
        
        # For dataframe filtering, we need to convert WHERE clause to dataframe operations
        # This is a simplified implementation - in practice, you might want more sophisticated parsing
        filtered_df = df
        
        # Handle time-based filtering
        if self.time_filter_column and (self.hours_back or self.days_back):
            from datetime import datetime, timedelta
            
            # Calculate cutoff time
            if self.hours_back:
                cutoff_time = datetime.now() - timedelta(hours=self.hours_back)
            else:  # days_back
                cutoff_time = datetime.now() - timedelta(days=self.days_back)
            
            # Filter dataframe -- pandas DataFrames also have a `.filter()`
            # method (column/row selection by label pattern, unrelated to
            # boolean masking), so `hasattr(df, 'filter')` always matched
            # pandas too and ran `DataFrame.filter(<boolean Series>)`, which
            # silently produced a frame with every row but zero columns
            # instead of actually filtering by time. `_is_polars` (which
            # checks for `.select()`, a method pandas DataFrames don't have)
            # is the correct discriminator already used elsewhere in this file.
            if _is_polars(df):
                filtered_df = filtered_df.filter(df[self.time_filter_column] >= cutoff_time)
            else:  # Pandas
                filtered_df = filtered_df[filtered_df[self.time_filter_column] >= cutoff_time]
        
        # Handle custom WHERE clause (simplified - would need more sophisticated parsing)
        if self.where_clause:
            # For dataframe, we'd need to parse the WHERE clause and convert to dataframe operations
            # This is a placeholder - in practice, you'd want a proper SQL-to-dataframe parser
            # For now, we'll skip custom WHERE clauses for dataframe filtering
            pass
        
        # Apply sampling if configured
        if self.sample_size:
            filtered_df = _sample_dataframe(filtered_df, self.sample_size, self.sample_method.value)
        
        return filtered_df

    def _compute_dataframe_metric(self, df, metric: str) -> float:
        """Compute metric value for dataframe (pandas or polars)."""
        if metric == "num_rows":
            return float(_count_rows(df))
                
        elif ":" in metric:
            metric_type, column = metric.split(":", 1)
            
            # NULL-related metrics
            if metric_type == "null_count":
                return float(_count_null_values(df, column))
                    
            elif metric_type == "null_pct":
                null_count = _count_null_values(df, column)
                total = _count_rows(df)
                return float((null_count / total * 100) if total > 0 else 0)
                
            # DISTINCT metrics
            elif metric_type == "distinct_count":
                return float(len(_get_unique_values(df, column)))
                    
            # AGGREGATION metrics
            elif metric_type == "mean":
                return float(_get_column_mean(df, column))
                
            elif metric_type == "sum":
                return float(_get_column_sum(df, column))
                
            elif metric_type == "max":
                return float(_get_column_max(df, column))
                
            elif metric_type == "min":
                return float(_get_column_min(df, column))
                    
            # STATISTICAL metrics
            elif metric_type == "std":
                return float(_get_column_std(df, column))
                
            elif metric_type == "var":
                return float(_get_column_var(df, column))
                
            elif metric_type == "median":
                return float(_get_column_median(df, column))
                
            elif metric_type == "mode":
                return float(_get_column_mode(df, column))
                
            elif metric_type == "range":
                return float(_get_column_range(df, column))
                
            elif metric_type == "iqr":
                return float(_get_column_iqr(df, column))
                    
            elif metric_type == "skew":
                if hasattr(df, 'select'):  # Polars
                    return float(df.select(df[column].skew()).to_numpy()[0][0])
                else:  # Pandas
                    return float(df[column].skew())
                    
            elif metric_type == "kurt":
                if hasattr(df, 'select'):  # Polars
                    return float(df.select(df[column].kurtosis()).to_numpy()[0][0])
                else:  # Pandas
                    return float(df[column].kurtosis())
                    
            elif metric_type == "cv":
                # Coefficient of variation = std / mean
                if hasattr(df, 'select'):  # Polars
                    std_val = df.select(df[column].std()).to_numpy()[0][0]
                    mean_val = df.select(df[column].mean()).to_numpy()[0][0]
                else:  # Pandas
                    std_val = df[column].std()
                    mean_val = df[column].mean()
                return float(std_val / mean_val) if mean_val != 0 and mean_val is not None and std_val is not None else 0.0
                    
            elif metric_type == "zscore":
                # Z-score of the mean (how many std devs from 0)
                if hasattr(df, 'select'):  # Polars
                    mean_val = df.select(df[column].mean()).to_numpy()[0][0]
                    std_val = df.select(df[column].std()).to_numpy()[0][0]
                else:  # Pandas
                    mean_val = df[column].mean()
                    std_val = df[column].std()
                return float(mean_val / std_val) if std_val != 0 and std_val is not None and mean_val is not None else 0.0
                    
            elif metric_type == "outlier_count":
                # Count values beyond 3 standard deviations
                if hasattr(df, 'select'):  # Polars
                    mean_val = df.select(df[column].mean()).to_numpy()[0][0]
                    std_val = df.select(df[column].std()).to_numpy()[0][0]
                    if mean_val is not None and std_val is not None and std_val != 0:
                        lower_bound = mean_val - 3 * std_val
                        upper_bound = mean_val + 3 * std_val
                        outlier_count = df.select(
                            ((df[column] < lower_bound) | (df[column] > upper_bound)).sum()
                        ).to_numpy()[0][0]
                        return float(outlier_count)
                else:  # Pandas
                    mean_val = df[column].mean()
                    std_val = df[column].std()
                    if mean_val is not None and std_val is not None and std_val != 0:
                        lower_bound = mean_val - 3 * std_val
                        upper_bound = mean_val + 3 * std_val
                        outlier_count = ((df[column] < lower_bound) | (df[column] > upper_bound)).sum()
                        return float(outlier_count)
                return 0.0
                    
            # PERCENTILE metrics
            elif metric_type.startswith("p") and metric_type[1:].isdigit():
                percentile = int(metric_type[1:])
                if 0 <= percentile <= 100:
                    if hasattr(df, 'select'):  # Polars
                        return float(df.select(df[column].quantile(percentile / 100.0)).to_numpy()[0][0])
                    else:  # Pandas
                        return float(df[column].quantile(percentile / 100.0))
                    
        raise ValueError(f"Unsupported metric: {metric}")

    def _compute_database_metric(self, metric: str, database_resource, context=None) -> float:
        """Compute metric value for database using SQL with adapter pattern."""
        try:
            # Build WHERE clause for filtering
            where_conditions = self._build_where_clause()
            where_sql = f" WHERE {where_conditions}" if where_conditions else ""
            
            if metric == "num_rows":
                query = f"SELECT COUNT(*) FROM {self.table_name}{where_sql}"
                # Debug: Log the SQL query if context is available
                if context:
                    context.log.info(f"Database metric - SQL query: {query}")
                    context.log.info(f"Database metric - Table name: {self.table_name}")
                    context.log.info(f"Database metric - Where conditions: {where_conditions}")
            elif ":" in metric:
                metric_type, column = metric.split(":", 1)
                if metric_type == "null_count":
                    query = f"SELECT COUNT(*) - COUNT({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "null_pct":
                    query = f"SELECT ((COUNT(*) - COUNT({column})) * 100.0 / COUNT(*)) FROM {self.table_name}{where_sql}"
                elif metric_type == "distinct_count":
                    query = f"SELECT COUNT(DISTINCT {column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "mean":
                    query = f"SELECT AVG({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "sum":
                    query = f"SELECT SUM({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "max":
                    query = f"SELECT MAX({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "min":
                    query = f"SELECT MIN({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "std":
                    query = f"SELECT STDDEV({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "var":
                    query = f"SELECT VAR({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "median":
                    query = f"SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "mode":
                    # Most frequent value - complex SQL, use dataframe processing
                    raise ValueError("Mode metric not supported in database mode - use dataframe processing")
                elif metric_type == "range":
                    query = f"SELECT MAX({column}) - MIN({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "iqr":
                    query = f"SELECT PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY {column}) - PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "skew":
                    # Skewness - complex SQL, use dataframe processing
                    raise ValueError("Skewness metric not supported in database mode - use dataframe processing")
                elif metric_type == "kurt":
                    # Kurtosis - complex SQL, use dataframe processing
                    raise ValueError("Kurtosis metric not supported in database mode - use dataframe processing")
                elif metric_type == "cv":
                    # Coefficient of variation = std / mean
                    query = f"SELECT STDDEV({column}) / AVG({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "zscore":
                    # Z-score of the mean
                    query = f"SELECT AVG({column}) / STDDEV({column}) FROM {self.table_name}{where_sql}"
                elif metric_type == "outlier_count":
                    # Count values beyond 3 standard deviations
                    query = f"""
                    SELECT COUNT(*) FROM {self.table_name}{where_sql}
                    WHERE {column} < (AVG({column}) - 3 * STDDEV({column})) 
                       OR {column} > (AVG({column}) + 3 * STDDEV({column}))
                    """
                elif metric_type.startswith("p") and metric_type[1:].isdigit():
                    percentile = int(metric_type[1:])
                    if 0 <= percentile <= 100:
                        query = f"SELECT PERCENTILE_CONT({percentile / 100.0}) WITHIN GROUP (ORDER BY {column}) FROM {self.table_name}{where_sql}"
                    else:
                        raise ValueError(f"Invalid percentile: {percentile}")
                else:
                    raise ValueError(f"Unsupported metric type: {metric_type}")
            else:
                raise ValueError(f"Unsupported metric format: {metric}")
            
            # Execute query using database adapter
            result = self._execute_database_query(database_resource, query)
            
            # Handle different result formats
            if result is None:
                return 0.0
            elif isinstance(result, (int, float)):
                # Direct numeric result (e.g., COUNT queries)
                return float(result) if result is not None else 0.0
            elif isinstance(result, list) and len(result) > 0:
                if isinstance(result[0], (list, tuple)) and len(result[0]) > 0:
                    # Nested result format: [[value]]
                    return float(result[0][0]) if result[0][0] is not None else 0.0
                elif isinstance(result[0], (int, float)):
                    # Flat result format: [value]
                    return float(result[0]) if result[0] is not None else 0.0
                else:
                    return 0.0
            else:
                return 0.0
            
        except Exception as e:
            raise Exception(f"Database metric computation failed: {str(e)}")

    def _execute_database_query(self, database_resource, query: str) -> list:
        """Execute database query using adapter pattern for different database resources."""
        try:
            # Try different database resource patterns
            if hasattr(database_resource, 'get_connection'):
                # Pattern: database_resource.get_connection() -> connection
                with database_resource.get_connection() as conn:
                    # Try different connection patterns
                    if hasattr(conn, 'execute'):
                        # Standard execute pattern (DuckDB, PostgreSQL, etc.)
                        result = conn.execute(query)
                        if hasattr(result, 'fetchall'):
                            # DuckDB's result object has BOTH fetchall and
                            # fetchone, so this branch always wins over the
                            # elif below -- meaning a single-value query (e.g.
                            # SELECT COUNT(*)) always came back as [(n,)], a
                            # list containing one 1-tuple, never as the bare
                            # scalar `n` the `fetchone` branch below returns
                            # for drivers that lack `fetchall`. Callers
                            # throughout this component only unwrap ONE level
                            # (`result[0]`), so they got the tuple `(n,)`
                            # itself back and crashed with a TypeError the
                            # first time they compared or summed it against a
                            # plain int. Apply the same single-value unwrap
                            # here that the `fetchone` branch already does,
                            # so both branches return the same shape for the
                            # same kind of query.
                            rows = result.fetchall()
                            if rows and len(rows) == 1 and isinstance(rows[0], (list, tuple)) and len(rows[0]) == 1:
                                return rows[0][0]
                            return rows
                        elif hasattr(result, 'fetchone'):
                            # For single-row results (like COUNT queries)
                            row = result.fetchone()
                            if row:
                                # If it's a single value (like COUNT(*)), extract it
                                if len(row) == 1:
                                    return row[0]  # Return the actual value, not a tuple
                                else:
                                    return row  # Return the tuple for multi-column results
                            else:
                                return None
                        elif hasattr(result, 'df'):
                            # DuckDB with pandas
                            df = result.df()
                            if df.empty:
                                return []
                            elif len(df.columns) == 1:
                                return df.iloc[:, 0].tolist()
                            else:
                                return df.values.tolist()
                        else:
                            return list(result)
                    elif hasattr(conn, 'cursor'):
                        # Snowflake pattern - connection has cursor method
                        cursor = conn.cursor()
                        cursor.execute(query)
                        result = cursor.fetchall()
                        cursor.close()
                        if result and len(result) == 1 and len(result[0]) == 1:
                            # Single value result (like COUNT(*))
                            return result[0][0]
                        return result
                    elif hasattr(conn, 'query'):
                        # Direct query method (some Snowflake adapters)
                        result = conn.query(query)
                        if hasattr(result, 'fetchall'):
                            return result.fetchall()
                        elif hasattr(result, 'fetchone'):
                            row = result.fetchone()
                            if row and len(row) == 1:
                                return row[0]
                            return row
                        else:
                            return list(result)
                    else:
                        # Try to find any method that might execute queries
                        for method_name in ['execute', 'query', 'run', 'sql']:
                            if hasattr(conn, method_name):
                                method = getattr(conn, method_name)
                                if callable(method):
                                    try:
                                        result = method(query)
                                        if hasattr(result, 'fetchall'):
                                            return result.fetchall()
                                        elif hasattr(result, 'fetchone'):
                                            row = result.fetchone()
                                            if row and len(row) == 1:
                                                return row[0]
                                            return row
                                        else:
                                            return list(result)
                                    except Exception:
                                        continue
                        
                        # If we get here, we couldn't find a working method
                        raise ValueError(
                            f"Connection object {type(conn)} doesn't have any supported query execution methods. "
                            f"Available methods: {[m for m in dir(conn) if not m.startswith('_')]}"
                        )
                        
            elif hasattr(database_resource, 'get_client'):
                # Pattern: database_resource.get_client() -> client
                with database_resource.get_client() as client:
                    if hasattr(client, 'query'):
                        # BigQuery pattern
                        result = client.query(query).result()
                        return [row[0] for row in result]
                    elif hasattr(client, 'execute_query'):
                        # Redshift/Athena pattern
                        result = client.execute_query(query, fetch_results=True)
                        return [row[0] for row in result]
                    else:
                        raise ValueError("Client object must have query() or execute_query() method")
                        
            elif hasattr(database_resource, 'execute'):
                # Pattern: database_resource.execute() directly
                result = database_resource.execute(query)
                if hasattr(result, 'fetchone'):
                    return result.fetchone()
                else:
                    return list(result)
                    
            else:
                # Try to detect the pattern automatically
                if hasattr(database_resource, 'cursor'):
                    # MySQL pattern
                    with database_resource.cursor() as cursor:
                        cursor.execute(query)
                        return cursor.fetchone()
                else:
                    raise ValueError(
                        f"Unsupported database resource type: {type(database_resource)}. "
                        "Resource must implement one of these patterns:\n"
                        "1. get_connection() -> connection with execute() or cursor()\n"
                        "2. get_client() -> client with query() or execute_query()\n"
                        "3. execute() method directly\n"
                        "4. cursor() method (MySQL-style)"
                    )
                    
        except Exception as e:
            raise Exception(f"Database query execution failed: {str(e)}")

    def _analyze_benford_law(self, df, column: str) -> dict:
        """Enhanced Benford's Law analysis with statistical rigor."""
        
        # Benford's Law expected distributions
        BENFORD_DISTRIBUTIONS = {
            1: {  # First digit (1-9)
                1: 0.301, 2: 0.176, 3: 0.125, 4: 0.097, 5: 0.079,
                6: 0.067, 7: 0.058, 8: 0.051, 9: 0.046
            },
            2: {  # Second digit (0-9)
                0: 0.1197, 1: 0.1139, 2: 0.1088, 3: 0.1043, 4: 0.1003,
                5: 0.0967, 6: 0.0934, 7: 0.0904, 8: 0.0876, 9: 0.0850
            },
            12: {  # First two digits (10-99)
                **{i: np.log10(1 + 1/i) for i in range(10, 100)}
            }
        }
        
        try:
            # Step 1: Data preprocessing and cleaning
            clean_data = self._preprocess_benford_data(df, column)
            
            if len(clean_data) < self._get_check_config_value('benford_min_samples', 100):
                return {
                    "passed": False,
                    "description": f"Insufficient data: {len(clean_data)} < {self._get_check_config_value('benford_min_samples', 100)} required",
                    "max_deviation": 1.0,
                    "sample_size": len(clean_data),
                    "chi_square_p_value": None,
                    "distribution_details": {}
                }
            
            # Step 2: Extract digits based on position
            digits_data = self._extract_benford_digits(clean_data, self._get_check_config_value('benford_digit_position', 1))
            
            if len(digits_data) == 0:
                return {
                    "passed": False,
                    "description": "No valid digits found after preprocessing",
                    "max_deviation": 1.0,
                    "sample_size": 0,
                    "chi_square_p_value": None,
                    "distribution_details": {}
                }
            
            # Step 3: Calculate actual distribution
            expected_dist = BENFORD_DISTRIBUTIONS[self._get_check_config_value('benford_digit_position', 1)]
            actual_dist = self._calculate_digit_distribution(digits_data, expected_dist.keys())
            
            # Step 4: Statistical analysis
            max_deviation = max(abs(actual_dist.get(digit, 0) - expected_dist[digit]) 
                              for digit in expected_dist.keys())
            
            # Step 5: Chi-square goodness of fit test
            chi_square_stat, chi_square_p = self._chi_square_test(digits_data, expected_dist)
            
            # Step 6: Determine if test passes
            # Use both max deviation and chi-square test
            deviation_passed = max_deviation <= self._get_check_config_value('benford_threshold')
            chi_square_passed = chi_square_p > 0.05 if chi_square_p is not None else True
            overall_passed = deviation_passed and chi_square_passed
            
            # Step 7: Detailed results
            distribution_details = {}
            for digit in expected_dist.keys():
                expected = expected_dist[digit]
                actual = actual_dist.get(digit, 0)
                deviation = abs(actual - expected)
                distribution_details[str(digit)] = {
                    "expected": expected,
                    "actual": actual,
                    "deviation": deviation,
                    "count": digits_data.count(digit) if hasattr(digits_data, 'count') else sum(1 for x in digits_data if x == digit)
                }
            
            return {
                "passed": overall_passed,
                "description": self._create_benford_description(overall_passed, max_deviation, chi_square_p),
                "max_deviation": max_deviation,
                "sample_size": len(digits_data),
                "chi_square_statistic": chi_square_stat,
                "chi_square_p_value": chi_square_p,
                                    "digit_position": self._get_check_config_value('benford_digit_position', 1),
                "distribution_details": distribution_details,
                "deviation_test_passed": deviation_passed,
                "chi_square_test_passed": chi_square_passed,
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Benford's Law analysis failed: {str(e)}",
                "max_deviation": 1.0,
                "sample_size": 0,
                "chi_square_p_value": None,
                "distribution_details": {},
                "error": str(e)
            }

    def _preprocess_benford_data(self, df, column: str) -> list:
        """Clean and preprocess data for Benford's Law analysis."""
        
        # Handle both pandas and polars
        if hasattr(df, 'select'):  # Polars
            import polars as pl
            # Get non-null values as strings
            series = df.select(pl.col(column).cast(pl.Utf8)).to_pandas().iloc[:, 0]
        else:  # Pandas
            series = df[column].astype(str)
        
        clean_values = []
        
        for value in series:
            if pd.isna(value) or value in ['', 'nan', 'None', 'null']:
                continue
                
            # Convert to string and clean
            str_value = str(value).strip()
            
            # Remove common prefixes/suffixes (currency symbols, etc.)
            str_value = str_value.replace('$', '').replace(',', '').replace(' ', '')
            str_value = str_value.replace('€', '').replace('£', '').replace('¥', '')
            
            # Handle negative numbers (use absolute value)
            if str_value.startswith('-'):
                str_value = str_value[1:]
            
            # Handle decimal numbers (use integer part)
            if '.' in str_value:
                str_value = str_value.split('.')[0]
            
            # Must be numeric and positive
            try:
                numeric_value = float(str_value)
                if numeric_value > 0:  # Benford's Law applies to positive numbers
                    clean_values.append(str_value)
            except (ValueError, TypeError):
                continue
        
        return clean_values

    def _extract_benford_digits(self, clean_data: list, digit_position: int) -> list:
        """Extract specific digits for Benford's Law analysis."""
        
        digits = []
        
        for value_str in clean_data:
            # Remove leading zeros
            value_str = value_str.lstrip('0')
            
            if len(value_str) == 0:
                continue
                
            try:
                if digit_position == 1:  # First digit
                    digit = int(value_str[0])
                    if 1 <= digit <= 9:  # First digit must be 1-9
                        digits.append(digit)
                        
                elif digit_position == 2:  # Second digit
                    if len(value_str) >= 2:
                        digit = int(value_str[1])
                        if 0 <= digit <= 9:  # Second digit can be 0-9
                            digits.append(digit)
                            
                elif digit_position == 12:  # First two digits
                    if len(value_str) >= 2:
                        first_two = int(value_str[:2])
                        if 10 <= first_two <= 99:  # First two digits: 10-99
                            digits.append(first_two)
                            
            except (ValueError, IndexError):
                continue
        
        return digits

    def _calculate_digit_distribution(self, digits: list, expected_keys) -> dict:
        """Calculate the actual distribution of digits."""
        
        if len(digits) == 0:
            return {}
        
        # Count occurrences
        digit_counts = {}
        for digit in digits:
            digit_counts[digit] = digit_counts.get(digit, 0) + 1
        
        # Convert to proportions
        total_count = len(digits)
        distribution = {}
        for key in expected_keys:
            distribution[key] = digit_counts.get(key, 0) / total_count
            
        return distribution

    def _chi_square_test(self, digits: list, expected_dist: dict):
        """Perform chi-square goodness of fit test."""
        
        try:
            from scipy import stats
            
            # Observed frequencies
            observed = []
            expected = []
            
            total_count = len(digits)
            
            for digit in sorted(expected_dist.keys()):
                observed_count = digits.count(digit) if hasattr(digits, 'count') else sum(1 for x in digits if x == digit)
                expected_count = expected_dist[digit] * total_count
                
                observed.append(observed_count)
                expected.append(expected_count)
            
            # Perform chi-square test
            chi2_stat, p_value = stats.chisquare(observed, expected)
            
            return float(chi2_stat), float(p_value)
            
        except ImportError:
            # Fallback if scipy not available
            return None, None
        except Exception:
            return None, None

    def _create_benford_description(self, passed: bool, max_deviation: float, chi_square_p: float) -> str:
        """Create a descriptive result message."""
        
        status = "PASSED" if passed else "FAILED"
        description = f"Benford's Law check {status}"
        
        if self._get_check_config_value('benford_digit_position', 1) == 1:
            position_desc = "first digit"
        elif self._get_check_config_value('benford_digit_position', 1) == 2:
            position_desc = "second digit"
        elif self._get_check_config_value('benford_digit_position', 1) == 12:
            position_desc = "first two digits"
        else:
            position_desc = f"digit position {self._get_check_config_value('benford_digit_position', 1)}"
        
        description += f" ({position_desc})"
        description += f" - Max deviation: {max_deviation:.4f}"
        
        if chi_square_p is not None:
            description += f", χ² p-value: {chi_square_p:.4f}"
        else:
            description += ", χ² p-value: N/A"
        
        return description

    def _calculate_shannon_entropy(self, df, column: str) -> float:
        """Calculate Shannon entropy (same for pandas/polars)."""
        # Get actual column name with case-insensitive matching
        actual_column = _get_actual_column_name(df, column)
        
        # Get value counts
        if hasattr(df, 'select'):  # Polars
            value_counts = df[actual_column].value_counts().to_pandas()['count'].values
        else:  # Pandas
            value_counts = df[actual_column].value_counts().values
        
        # Calculate probabilities
        probabilities = value_counts / value_counts.sum()
        
        # Shannon entropy: H = -Σ(p * log2(p))
        entropy = -np.sum(probabilities * np.log2(probabilities + 1e-10))
        
        return entropy

    def _analyze_predicted_range(self, context: AssetCheckExecutionContext, df, metric: str, group_by: Optional[str] = None) -> dict:
        """Analyze predicted range using time series forecasting."""
        # These used to be read as bare instance attributes
        # (self.predicted_range_history etc.), never actually set anywhere --
        # AttributeError on every single run, caught below and reported as a
        # plain failure regardless of real data.
        history = self._get_check_config_value('predicted_range_history', 10)
        method = self._get_check_config_value('predicted_range_method', 'moving_average')
        confidence = self._get_check_config_value('predicted_range_confidence', 0.95)
        allowed_failures = self._get_check_config_value('predicted_range_allowed_failures', 0)

        try:
            # Step 1: Get current metric values
            current_values = self._get_current_metric_values(df, metric, group_by)

            # Step 2: Load historical data
            historical_data = self._load_historical_data(context, "predicted_range", metric, group_by, history)

            # Step 3: Generate predictions for each group
            predictions = {}
            group_results = {}

            for group_key, current_value in current_values.items():
                # Get historical values for this group
                group_history = historical_data.get(group_key, [])

                if len(group_history) < 3:  # Need minimum history for prediction
                    predictions[group_key] = {
                        "passed": False,
                        "reason": f"Insufficient history: {len(group_history)} values (need 3+)",
                        "current_value": current_value,
                        "predicted_range": None,
                        "confidence": None
                    }
                    continue

                # Generate prediction
                prediction_result = self._generate_prediction(
                    group_history,
                    method=method,
                    confidence=confidence
                )

                # Check if current value is within predicted range
                in_range = (prediction_result["lower_bound"] <= current_value <= prediction_result["upper_bound"])

                predictions[group_key] = {
                    "passed": in_range,
                    "reason": "Within predicted range" if in_range else "Outside predicted range",
                    "current_value": current_value,
                    "predicted_value": prediction_result["predicted_value"],
                    "predicted_range": (prediction_result["lower_bound"], prediction_result["upper_bound"]),
                    "confidence": confidence,
                    "deviation": abs(current_value - prediction_result["predicted_value"]),
                    "history_count": len(group_history)
                }

                group_results[group_key] = prediction_result

            # Step 4: Apply allowed failures logic
            failed_groups = [k for k, v in predictions.items() if not v["passed"]]
            total_groups = len(predictions)

            overall_passed = len(failed_groups) <= allowed_failures

            # Step 5: Calculate summary statistics
            if predictions:
                deviations = [v["deviation"] for v in predictions.values() if v["deviation"] is not None]
                max_deviation = max(deviations) if deviations else 0.0
            else:
                max_deviation = 0.0

            # expected_min/expected_max: the predicted range this check already computes per
            # group, surfaced at the top level so a UI can shade an expected-value band without
            # reaching into group_predictions itself. Single group (the common, non-grouped
            # case): exactly that group's (lower_bound, upper_bound). Multiple groups: the
            # envelope across all of them (min of all lower bounds, max of all upper bounds) --
            # a reasonable single pair, not a precise per-group band.
            ranges = [v["predicted_range"] for v in predictions.values() if v.get("predicted_range")]
            expected_min = min(r[0] for r in ranges) if ranges else None
            expected_max = max(r[1] for r in ranges) if ranges else None

            # Step 6: Store current values for future predictions
            # Note: Current values are now stored in metadata, not files

            return {
                "passed": overall_passed,
                "description": self._create_predicted_range_description(overall_passed, failed_groups, total_groups, allowed_failures),
                "max_deviation": max_deviation,
                "total_groups": total_groups,
                "failed_groups": len(failed_groups),
                "allowed_failures": allowed_failures,
                "expected_min": expected_min,
                "expected_max": expected_max,
                "group_predictions": predictions,
                "method": method,
                "confidence": confidence,
                "current_values_for_storage": current_values,
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Predicted range analysis failed: {str(e)}",
                "max_deviation": 0.0,
                "total_groups": 0,
                "failed_groups": 0,
                "allowed_failures": 0,
                "group_predictions": {},
                "error": str(e)
            }

    def _analyze_distribution_change(self, context: AssetCheckExecutionContext, df, metric: str, group_by: Optional[str], method: str, significance_level: float, allowed_failures: int) -> dict:
        """Detect whether a column's current distribution has significantly
        shifted from its historical distribution, via scipy's real two-sample
        Kolmogorov-Smirnov test. This method didn't exist at all before --
        _execute_dataframe_distribution_change called it unconditionally, so
        every distribution_change check failed on every run with
        AttributeError.

        Always runs a KS-test regardless of the configured `method`:
        StatisticalTestMethod declares other options, but those compare
        against a full historical dataframe, while this component's existing
        historical-data store (_load_historical_data, shared with
        percent_delta/anomaly_detection/predicted_range) only ever holds one
        scalar value per past run -- comparing the current column's raw
        values against that list of past scalars via ks_2samp is the one
        test that fits the data actually available, without inventing a new
        storage mechanism.
        """
        try:
            from scipy import stats

            history = self._get_check_config_value('distribution_change_history', 10)
            historical_data = self._load_historical_data(context, "distribution_change", metric, group_by, history)

            if group_by:
                groups = _get_unique_values(df, group_by)
            else:
                groups = ["__total__"]

            total_groups = len(groups)
            group_results = {}
            failed_groups = []
            distances = []

            for group in groups:
                if group_by:
                    if _is_polars(df):
                        group_df = df.filter(df[group_by] == group)
                    else:
                        group_df = df[df[group_by] == group]
                else:
                    group_df = df

                current_sample = [v for v in _get_column_values(group_df, metric) if v is not None and not pd.isna(v)]

                group_key = str(group)
                historical_sample = historical_data.get(group_key, [])

                if len(current_sample) < 2 or len(historical_sample) < 2:
                    group_results[group_key] = {
                        "passed": True,
                        "reason": f"Insufficient data for a KS-test: {len(current_sample)} current, {len(historical_sample)} historical values (need 2+ each)",
                        "statistic": None,
                        "p_value": None,
                    }
                    continue

                ks_result = stats.ks_2samp(current_sample, historical_sample)
                statistic, p_value = float(ks_result.statistic), float(ks_result.pvalue)
                passed = p_value >= significance_level
                distances.append(statistic)

                group_results[group_key] = {
                    "passed": passed,
                    "reason": "No significant distribution change" if passed else f"Significant distribution change (p={p_value:.4f} < significance_level={significance_level})",
                    "statistic": statistic,
                    "p_value": p_value,
                    "current_count": len(current_sample),
                    "historical_count": len(historical_sample),
                }
                if not passed:
                    failed_groups.append(group_key)

            overall_passed = len(failed_groups) <= allowed_failures
            max_distance = max(distances) if distances else 0.0
            tested_groups = sum(1 for v in group_results.values() if v["statistic"] is not None)

            return {
                "passed": overall_passed,
                "description": f"{tested_groups - len(failed_groups)}/{tested_groups} tested groups passed (max KS statistic: {max_distance:.4f})" if tested_groups else "No groups had enough data for a KS-test",
                "max_distance": max_distance,
                "total_groups": total_groups,
                "failed_groups": failed_groups,
                "allowed_failures": allowed_failures,
                "group_results": group_results,
            }

        except Exception as e:
            return {
                "passed": False,
                "description": f"Distribution change analysis failed: {str(e)}",
                "max_distance": 0.0,
                "total_groups": 0,
                "failed_groups": [],
                "allowed_failures": allowed_failures,
                "error": str(e)
            }

    def _get_current_metric_values(self, df, metric: str, group_by: Optional[str] = None) -> dict:
        """Get current metric values, optionally grouped."""
        
        if group_by is None:
            # No grouping - single value
            value = self._compute_dataframe_metric(df, metric)
            return {"__total__": float(value)}
        else:
            # Group by specified column using helper method
            return _get_grouped_metric_values(df, metric, group_by)

    def _load_historical_data(self, context: AssetCheckExecutionContext, check_name: str, metric: str, group_by: Optional[str] = None, history: int = 10, skip_failed: bool = False) -> dict:
        """Load historical data for all checks from Dagster asset check metadata."""
        
        try:
            # Get historical asset check evaluation events (where check metadata is stored)
            # Get asset key from the component's stored asset key or construct from asset name
            if hasattr(self, '_asset_key'):
                asset_key_for_filter = self._asset_key
            elif hasattr(self, '_asset_name'):
                asset_key_for_filter = AssetKey(self._asset_name.split('.')) if '.' in self._asset_name else AssetKey([self._asset_name])
            else:
                # Fallback: try to get from context if available
                try:
                    asset_key_for_filter = context.asset_check_spec.asset_key
                except Exception:
                    # Last resort: construct from the check name itself
                    check_name = str(context.asset_check_spec.name)
                    if '_' in check_name:
                        asset_part = check_name.split('_')[0]
                        asset_key_for_filter = AssetKey([asset_part])
                    else:
                        asset_key_for_filter = AssetKey(['unknown'])
            
            context.log.info(f"Historical data - Using asset key for filter: {asset_key_for_filter}")
            
            # Strategy 1: Try asset key filter first (most efficient) - may fail due to Dagster bug
            context.log.info(f"Historical data - Strategy 1: Filtering by asset_key={asset_key_for_filter}")
            records = context.instance.get_event_records(
                EventRecordsFilter(
                    event_type=DagsterEventType.ASSET_CHECK_EVALUATION, 
                    asset_key=asset_key_for_filter
                ),
                limit=history * 3,  # Get extra records to find relevant ones
            )
            
            context.log.info(f"Historical data - Strategy 1 (asset_key filter): Found {len(records)} records")
            
            # Strategy 2: If no records found, try with larger limit but still filtered by asset
            if len(records) == 0:
                context.log.info("Historical data - Strategy 1 failed, trying Strategy 2 (larger asset_key filter)")
                records = context.instance.get_event_records(
                    EventRecordsFilter(
                        event_type=DagsterEventType.ASSET_CHECK_EVALUATION, 
                        asset_key=asset_key_for_filter
                    ),
                    limit=history * 20,  # Much larger limit for infrequently run checks
                )
                context.log.info(f"Historical data - Strategy 2: Found {len(records)} records")
            
            # Strategy 3: If still no records, try broader search but with precise filtering
            # This is the most reliable approach due to Dagster's asset_key filtering bug for check events
            if len(records) == 0:
                context.log.info("Historical data - Strategy 2 failed, trying Strategy 3 (broader search with precise filtering)")
                
                # Get all check events with much larger limit
                all_check_events = context.instance.get_event_records(
                    EventRecordsFilter(event_type=DagsterEventType.ASSET_CHECK_EVALUATION),
                    limit=history * 100,  # Much larger limit to handle many assets
                )
                
                # Filter for events that match our exact asset and check name
                matching_events = []
                
                # Get the correct check name - it should be the full check name, not just the type.
                # Prefer the REAL, already-resolved name of the check currently executing: a
                # custom `name:` override (BaseCheckConfig.name) means the actual emitted
                # check_name does NOT necessarily follow the "{asset}_{check_type}" convention
                # this reconstruction assumes. Confirmed live this silently broke historical-
                # data lookup entirely for any check configured with a custom name -- Strategy
                # 1/2's asset_key filter is separately broken (see comment above), so this was
                # the only remaining path, and a wrong expected_check_name here means it just
                # finds nothing instead of erroring.
                #
                # `context.asset_check_spec` does not exist on AssetCheckExecutionContext
                # (confirmed against the installed dagster version -- an earlier version of
                # this fix relied on it and silently fell through to the broken reconstruction
                # below via this very except clause, with no visible error). The real,
                # per-execution attribute is `selected_asset_check_keys` -- exactly the
                # check(s) targeted by the current step, each check running as its own step.
                try:
                    selected_keys = context.selected_asset_check_keys
                    matching_key = next(
                        k for k in selected_keys if k.asset_key == asset_key_for_filter
                    )
                    expected_check_name = str(matching_key.name)
                except Exception:
                    sanitized_name = self._sanitize_asset_key_name(asset_key_for_filter)
                    expected_check_name = f"{sanitized_name}_{check_name}"

                context.log.info(f"Historical data - Looking for asset: {asset_key_for_filter}, check_name: {expected_check_name}")
                
                for event in all_check_events:
                    if (hasattr(event, 'event_log_entry') and 
                        event.event_log_entry and 
                        event.event_log_entry.dagster_event and
                        event.event_log_entry.dagster_event.event_specific_data):
                        
                        check_eval = event.event_log_entry.dagster_event.event_specific_data
                        
                        # Check if this event matches our asset and check name exactly
                        if (hasattr(check_eval, 'asset_key') and 
                            hasattr(check_eval, 'check_name')):
                            
                            actual_asset_key = check_eval.asset_key
                            actual_check_name = check_eval.check_name
                            
                            # Check if this is our exact target (only log matches, not every record)
                            if (actual_asset_key == asset_key_for_filter and 
                                actual_check_name == expected_check_name):
                                context.log.info(f"Historical data - ✅ EXACT MATCH: {actual_asset_key} / {actual_check_name}")
                                matching_events.append(event)
                
                context.log.info(f"Historical data - Strategy 3: Found {len(matching_events)} matching records")
                records = matching_events


            
            historical_data = {}
            
            for record in records:
                # Access metadata through the correct path as per Dagster docs
                if record.event_log_entry and record.event_log_entry.dagster_event and record.event_log_entry.dagster_event.event_specific_data:
                    if skip_failed and getattr(record.event_log_entry.dagster_event.event_specific_data, 'passed', True) is False:
                        continue
                    metadata = record.event_log_entry.dagster_event.event_specific_data.metadata
                    
                    # Look for historical data in the metadata
                    if metadata and 'historical_data' in metadata:
                        historical_values = metadata['historical_data'].value
                    
                    if group_by:
                        # Group-by case: historical_values is a dict {group_key: value}
                        for group_key, value in historical_values.items():
                            if group_key not in historical_data:
                                historical_data[group_key] = []
                            historical_data[group_key].append(float(value))
                    else:
                        # Non-grouped case: single value
                        if '__total__' not in historical_data:
                            historical_data['__total__'] = []
                        if isinstance(historical_values, dict) and '__total__' in historical_values:
                            historical_data['__total__'].append(float(historical_values['__total__']))
                        elif isinstance(historical_values, (int, float)):
                            historical_data['__total__'].append(float(historical_values))

                
                # Stop when we have enough history for all groups
                if historical_data:
                    min_history_length = min(len(values) for values in historical_data.values())
                    if min_history_length >= history:
                        break
            
            # Keep only the most recent N values for each group
            for group_key in historical_data:
                historical_data[group_key] = historical_data[group_key][-history:]
            
            return historical_data
            
        except Exception as e:
            # Log error and return empty data - no file fallback
            context.log.error(f"Failed to load historical data for {check_name}: {e}")
            return {}

    def _generate_prediction(self, historical_values: list, method: str, confidence: float) -> dict:
        """Generate prediction using specified method."""
        
        if method == "moving_average":
            return self._predict_moving_average(historical_values, confidence)
        elif method == "linear_regression":
            return self._predict_linear_regression(historical_values, confidence)
        elif method == "exponential_smoothing":
            return self._predict_exponential_smoothing(historical_values, confidence)
        elif method == "arima":
            return self._predict_arima(historical_values, confidence)
        else:
            raise ValueError(f"Unknown prediction method: {method}")

    def _predict_moving_average(self, values: list, confidence: float) -> dict:
        """Simple moving average prediction."""
        
        # Use last N values for prediction (default: half of available data, min 3)
        window_size = max(3, len(values) // 2)
        recent_values = values[-window_size:]
        
        # Predicted value is the mean of recent values
        predicted_value = np.mean(recent_values)
        
        # Standard deviation for confidence interval
        std_dev = np.std(recent_values, ddof=1) if len(recent_values) > 1 else 0
        
        # Calculate confidence interval
        z_score = 1.96 if confidence >= 0.95 else 1.64  # 95% or 90% confidence
        margin_of_error = z_score * std_dev
        
        return {
            "predicted_value": predicted_value,
            "lower_bound": predicted_value - margin_of_error,
            "upper_bound": predicted_value + margin_of_error,
            "method": "moving_average",
            "window_size": window_size,
            "std_dev": std_dev
        }

    def _predict_linear_regression(self, values: list, confidence: float) -> dict:
        """Linear regression prediction."""
        
        try:
            # Create time series (x = time, y = values)
            x = np.arange(len(values))
            y = np.array(values)
            
            # Fit linear regression
            coeffs = np.polyfit(x, y, 1)  # degree 1 = linear
            slope, intercept = coeffs
            
            # Predict next value
            next_x = len(values)
            predicted_value = slope * next_x + intercept
            
            # Calculate residuals for confidence interval
            y_pred = np.polyval(coeffs, x)
            residuals = y - y_pred
            mse = np.mean(residuals ** 2)
            std_error = np.sqrt(mse)
            
            # Calculate confidence interval
            z_score = 1.96 if confidence >= 0.95 else 1.64
            margin_of_error = z_score * std_error
            
            return {
                "predicted_value": float(predicted_value),
                "lower_bound": float(predicted_value - margin_of_error),
                "upper_bound": float(predicted_value + margin_of_error),
                "method": "linear_regression",
                "slope": float(slope),
                "intercept": float(intercept),
                "std_error": float(std_error),
                "r_squared": float(1 - (np.sum(residuals ** 2) / np.sum((y - np.mean(y)) ** 2))),
            }
            
        except Exception:
            # Fallback to moving average if linear regression fails
            return self._predict_moving_average(values, confidence)

    def _predict_exponential_smoothing(self, values: list, confidence: float) -> dict:
        """Exponential smoothing prediction."""
        
        try:
            # Simple exponential smoothing
            alpha = 0.3  # Smoothing parameter
            
            # Initialize with first value
            smoothed = [values[0]]
            
            # Apply exponential smoothing
            for i in range(1, len(values)):
                smoothed_value = alpha * values[i] + (1 - alpha) * smoothed[-1]
                smoothed.append(smoothed_value)
            
            # Predicted value is the next smoothed value
            predicted_value = smoothed[-1]
            
            # Calculate residuals for confidence interval
            residuals = np.array(values[1:]) - np.array(smoothed[1:])
            std_error = np.std(residuals, ddof=1) if len(residuals) > 1 else 0
            
            # Calculate confidence interval
            z_score = 1.96 if confidence >= 0.95 else 1.64
            margin_of_error = z_score * std_error
            
            return {
                "predicted_value": predicted_value,
                "lower_bound": predicted_value - margin_of_error,
                "upper_bound": predicted_value + margin_of_error,
                "method": "exponential_smoothing",
                "alpha": alpha,
                "std_error": std_error
            }
            
        except Exception:
            # Fallback to moving average if exponential smoothing fails
            return self._predict_moving_average(values, confidence)

    def _predict_arima(self, values: list, confidence: float) -> dict:
        """ARIMA prediction (simplified implementation)."""
        
        try:
            # For simplicity, use a basic ARIMA(1,1,1) model
            # In practice, you'd use statsmodels or similar library
            
            # First difference to make series stationary
            if len(values) > 1:
                diff_values = np.diff(values)
                
                # Simple autoregressive prediction on differenced series
                if len(diff_values) > 1:
                    # Predict next difference as mean of recent differences
                    predicted_diff = np.mean(diff_values[-3:])  # Use last 3 differences
                    predicted_value = values[-1] + predicted_diff
                    
                    # Standard deviation of differences for confidence interval
                    std_diff = np.std(diff_values, ddof=1) if len(diff_values) > 1 else 0
                    
                    # Calculate confidence interval
                    z_score = 1.96 if confidence >= 0.95 else 1.64
                    margin_of_error = z_score * std_diff
                    
                    return {
                        "predicted_value": predicted_value,
                        "lower_bound": predicted_value - margin_of_error,
                        "upper_bound": predicted_value + margin_of_error,
                        "method": "arima_simple",
                        "predicted_diff": predicted_diff,
                        "std_diff": std_diff
                    }
            
            # Fallback to moving average if ARIMA fails
            return self._predict_moving_average(values, confidence)
            
        except Exception:
            # Fallback to moving average if ARIMA fails
            return self._predict_moving_average(values, confidence)

    def _create_predicted_range_description(self, passed: bool, failed_groups: list, total_groups: int, allowed_failures: int) -> str:
        """Create a descriptive result message for predicted range check."""
        
        if passed:
            if total_groups == 1:
                return "Current value is within predicted range"
            else:
                return f"Predicted range check PASSED: {total_groups - len(failed_groups)}/{total_groups} groups within range (allowed failures: {allowed_failures})"
        else:
            if total_groups == 1:
                return "Current value is outside predicted range"
            else:
                return f"Predicted range check FAILED: {len(failed_groups)}/{total_groups} groups outside range (allowed failures: {allowed_failures})"

    def _analyze_percent_delta(self, context: AssetCheckExecutionContext, df, metric: str, group_by: Optional[str] = None) -> dict:
        """Analyze percent delta using dataframe processing."""
        
        try:
            # Step 1: Get current metric values
            current_values = self._get_current_metric_values(df, metric, group_by)
            context.log.info(f"Percent delta - Current values: {current_values}")
            context.log.info(f"Percent delta - Current values type: {type(current_values)}")
            context.log.info(f"Percent delta - Current values empty: {not current_values}")
            context.log.info(f"Percent delta - Metric: {metric}")
            context.log.info(f"Percent delta - Group by: {group_by}")
            context.log.info(f"Percent delta - DataFrame shape: {_get_dataframe_shape(df)}")
            
            # Step 2: Load historical data
            historical_data = self._load_historical_data(context, "percent_delta", metric, group_by, self._get_check_config_value('percent_delta_history', 10), skip_failed=bool(self._get_check_config_value('percent_delta_exclude_failed_from_history', False)))
            context.log.info(f"Percent delta - Historical data: {historical_data}")
            
            # Step 3: Calculate percent deltas for each group
            group_deltas = {}
            
            for group_key, current_value in current_values.items():
                # Get historical values for this group
                group_history = historical_data.get(group_key, [])
                
                if len(group_history) == 0:
                    group_deltas[group_key] = {
                        "passed": True,  # No history to compare against
                        "reason": "No historical data available",
                        "current_value": current_value,
                        "historical_average": None,
                        "percent_delta": None,
                        "threshold": self._get_check_config_value('percent_delta_threshold', 10.0)
                    }
                    continue
                
                # Calculate historical average
                historical_avg = sum(group_history) / len(group_history)
                
                # Calculate percent delta
                if historical_avg == 0:
                    if current_value == 0:
                        percent_delta = 0.0
                    else:
                        percent_delta = 100.0  # Changed from 0 to non-zero
                else:
                    percent_delta = abs((current_value - historical_avg) / historical_avg * 100)
                
                # Check against threshold
                passed = percent_delta <= self._get_check_config_value('percent_delta_threshold', 20.0)
                
                
                threshold_pct = self._get_check_config_value('percent_delta_threshold', 20.0)
                expected_min_group = historical_avg * (1 - threshold_pct / 100)
                expected_max_group = historical_avg * (1 + threshold_pct / 100)
                if expected_min_group > expected_max_group:
                    expected_min_group, expected_max_group = expected_max_group, expected_min_group

                group_deltas[group_key] = {
                    "passed": passed,
                    "reason": "Delta within threshold" if passed else "Delta exceeds threshold",
                    "current_value": current_value,
                    "historical_average": historical_avg,
                    "percent_delta": percent_delta,
                    "threshold": threshold_pct,
                    "history_count": len(group_history),
                    "expected_min": expected_min_group,
                    "expected_max": expected_max_group,
                }
            
            # Step 4: Apply allowed failures logic
            failed_groups = [k for k, v in group_deltas.items() if not v["passed"]]
            total_groups = len(group_deltas)
            allowed_failures = self._get_check_config_value("percent_delta_allowed_failures", 0)
            
            overall_passed = len(failed_groups) <= allowed_failures
            
            # Step 5: Calculate summary statistics
            if group_deltas:
                deltas = [v["percent_delta"] for v in group_deltas.values() if v["percent_delta"] is not None]
                max_delta = max(deltas) if deltas else 0.0
            else:
                max_delta = 0.0

            expected_mins = [v["expected_min"] for v in group_deltas.values() if "expected_min" in v]
            expected_maxs = [v["expected_max"] for v in group_deltas.values() if "expected_max" in v]
            expected_min = min(expected_mins) if expected_mins else None
            expected_max = max(expected_maxs) if expected_maxs else None
            
            return {
                "passed": overall_passed,
                "description": self._create_percent_delta_description(overall_passed, failed_groups, total_groups, allowed_failures, max_delta),
                "max_delta": max_delta,
                "threshold": self._get_check_config_value('percent_delta_threshold', 20.0),
                "total_groups": total_groups,
                "failed_groups": failed_groups,
                "allowed_failures": allowed_failures,
                "group_deltas": group_deltas,
                "expected_min": expected_min,
                "expected_max": expected_max,
                "current_values_for_storage": current_values if isinstance(current_values, dict) else {"__total__": float(current_values) if isinstance(current_values, (int, float)) else 0.0},
                "loaded_history": historical_data,
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Percent delta analysis failed: {str(e)}",
                "max_delta": 0.0,
                "threshold": self._get_check_config_value('percent_delta_threshold', 20.0),
                "total_groups": 0,
                "failed_groups": 0,
                "allowed_failures": 0,
                "group_deltas": {},
                "current_values_for_storage": {},
                "error": str(e)
            }

    def _analyze_percent_delta_database(self, context: AssetCheckExecutionContext, metric: str, group_by: Optional[str] = None) -> dict:
        """Analyze percent delta using database processing."""
        
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Step 1: Get current metric values
            current_values = self._get_current_metric_values_database(database_resource, metric, group_by)
            
            # Step 2: Load historical data
            historical_data = self._load_historical_data(context, "percent_delta", metric, group_by, self._get_check_config_value('percent_delta_history', 10), skip_failed=bool(self._get_check_config_value('percent_delta_exclude_failed_from_history', False)))
            
            # Step 3: Calculate percent deltas for each group
            group_deltas = {}
            
            for group_key, current_value in current_values.items():
                # Get historical values for this group
                group_history = historical_data.get(group_key, [])
                
                if len(group_history) == 0:
                    group_deltas[group_key] = {
                        "passed": True,  # No history to compare against
                        "reason": "No historical data available",
                        "current_value": current_value,
                        "historical_average": None,
                        "percent_delta": None,
                        "threshold": self._get_check_config_value('percent_delta_threshold', 20.0)
                    }
                    continue
                
                # Calculate historical average
                historical_avg = sum(group_history) / len(group_history)
                
                # Calculate percent delta
                if historical_avg == 0:
                    if current_value == 0:
                        percent_delta = 0.0
                    else:
                        percent_delta = 100.0  # Changed from 0 to non-zero
                else:
                    percent_delta = abs((current_value - historical_avg) / historical_avg * 100)
                
                # Check against threshold
                passed = percent_delta <= self._get_check_config_value('percent_delta_threshold', 20.0)
                
                threshold_pct = self._get_check_config_value('percent_delta_threshold', 20.0)
                expected_min_group = historical_avg * (1 - threshold_pct / 100)
                expected_max_group = historical_avg * (1 + threshold_pct / 100)
                if expected_min_group > expected_max_group:
                    expected_min_group, expected_max_group = expected_max_group, expected_min_group

                group_deltas[group_key] = {
                    "passed": passed,
                    "reason": "Delta within threshold" if passed else "Delta exceeds threshold",
                    "current_value": current_value,
                    "historical_average": historical_avg,
                    "percent_delta": percent_delta,
                    "threshold": threshold_pct,
                    "history_count": len(group_history),
                    "expected_min": expected_min_group,
                    "expected_max": expected_max_group,
                }
            
            # Step 4: Apply allowed failures logic
            failed_groups = [k for k, v in group_deltas.items() if not v["passed"]]
            total_groups = len(group_deltas)
            allowed_failures = self._get_check_config_value("percent_delta_allowed_failures", 0)
            
            overall_passed = len(failed_groups) <= allowed_failures
            
            # Step 5: Calculate summary statistics
            if group_deltas:
                deltas = [v["percent_delta"] for v in group_deltas.values() if v["percent_delta"] is not None]
                max_delta = max(deltas) if deltas else 0.0
            else:
                max_delta = 0.0

            expected_mins = [v["expected_min"] for v in group_deltas.values() if "expected_min" in v]
            expected_maxs = [v["expected_max"] for v in group_deltas.values() if "expected_max" in v]
            expected_min = min(expected_mins) if expected_mins else None
            expected_max = max(expected_maxs) if expected_maxs else None
            
            return {
                "passed": overall_passed,
                "description": self._create_percent_delta_description(overall_passed, failed_groups, total_groups, allowed_failures, max_delta),
                "max_delta": max_delta,
                "threshold": self._get_check_config_value('percent_delta_threshold', 20.0),
                "total_groups": total_groups,
                "failed_groups": failed_groups,
                "allowed_failures": allowed_failures,
                "group_deltas": group_deltas,
                "expected_min": expected_min,
                "expected_max": expected_max,
                "current_values_for_storage": current_values if isinstance(current_values, dict) else {"__total__": float(current_values) if isinstance(current_values, (int, float)) else 0.0},
                "loaded_history": historical_data,
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Percent delta analysis failed: {str(e)}",
                "max_delta": 0.0,
                "threshold": self._get_check_config_value('percent_delta_threshold', 20.0),
                "total_groups": 0,
                "failed_groups": 0,
                "allowed_failures": 0,
                "group_deltas": {},
                "current_values_for_storage": {},
                "error": str(e)
            }

    def _get_current_metric_values_database(self, database_resource, metric: str, group_by: Optional[str] = None) -> dict:
        """Get current metric values from database, optionally grouped."""
        
        if group_by is None:
            # No grouping - single value
            value = self._compute_database_metric(metric, database_resource)
            return {"__total__": float(value)}
        else:
            # Group by specified column
            values = {}
            
            if metric == "num_rows":
                # Count rows per group
                query = f"SELECT {group_by}, COUNT(*) as count FROM {self.table_name} GROUP BY {group_by}"
                result = self._execute_database_query(database_resource, query)
                for row in result:
                    values[str(row[0])] = float(row[1])
                    
            elif ":" in metric:
                metric_type, column = metric.split(":", 1)
                
                if metric_type == "mean":
                    query = f"SELECT {group_by}, AVG({column}) as mean_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "sum":
                    query = f"SELECT {group_by}, SUM({column}) as sum_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "max":
                    query = f"SELECT {group_by}, MAX({column}) as max_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "min":
                    query = f"SELECT {group_by}, MIN({column}) as min_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "distinct_count":
                    query = f"SELECT {group_by}, COUNT(DISTINCT {column}) as distinct_count FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "null_count":
                    query = f"SELECT {group_by}, COUNT(*) - COUNT({column}) as null_count FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "null_pct":
                    query = f"SELECT {group_by}, ((COUNT(*) - COUNT({column})) * 100.0 / COUNT(*)) as null_pct FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "std":
                    query = f"SELECT {group_by}, STDDEV({column}) as std_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "var":
                    query = f"SELECT {group_by}, VAR({column}) as var_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "median":
                    query = f"SELECT {group_by}, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {column}) as median_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "mode":
                    # Mode not supported in database mode
                    raise ValueError("Mode metric not supported in database mode - use dataframe processing")
                elif metric_type == "range":
                    query = f"SELECT {group_by}, MAX({column}) - MIN({column}) as range_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "iqr":
                    query = f"SELECT {group_by}, PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY {column}) - PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {column}) as iqr_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "skew":
                    # Skewness not supported in database mode
                    raise ValueError("Skewness metric not supported in database mode - use dataframe processing")
                elif metric_type == "kurt":
                    # Kurtosis not supported in database mode
                    raise ValueError("Kurtosis metric not supported in database mode - use dataframe processing")
                elif metric_type == "cv":
                    query = f"SELECT {group_by}, STDDEV({column}) / AVG({column}) as cv_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "zscore":
                    query = f"SELECT {group_by}, AVG({column}) / STDDEV({column}) as zscore_val FROM {self.table_name} GROUP BY {group_by}"
                elif metric_type == "outlier_count":
                    query = f"""
                    SELECT {group_by}, COUNT(*) as outlier_count FROM {self.table_name} 
                    WHERE {column} < (AVG({column}) OVER (PARTITION BY {group_by}) - 3 * STDDEV({column}) OVER (PARTITION BY {group_by}))
                       OR {column} > (AVG({column}) OVER (PARTITION BY {group_by}) + 3 * STDDEV({column}) OVER (PARTITION BY {group_by}))
                    GROUP BY {group_by}
                    """
                elif metric_type.startswith("p") and metric_type[1:].isdigit():
                    percentile = int(metric_type[1:])
                    if 0 <= percentile <= 100:
                        query = f"SELECT {group_by}, PERCENTILE_CONT({percentile / 100.0}) WITHIN GROUP (ORDER BY {column}) as p{percentile}_val FROM {self.table_name} GROUP BY {group_by}"
                    else:
                        raise ValueError(f"Invalid percentile: {percentile}")
                else:
                    raise ValueError(f"Unsupported metric type: {metric_type}")
                
                result = self._execute_database_query(database_resource, query)
                for row in result:
                    values[str(row[0])] = float(row[1]) if row[1] is not None else 0.0
                        
            return values

    def _create_percent_delta_description(self, passed: bool, failed_groups: list, total_groups: int, allowed_failures: int, max_delta: float) -> str:
        """Create a descriptive result message for percent delta check."""
        
        if passed:
            if total_groups == 1:
                return f"Percent delta within threshold: {max_delta:.2f}%"
            else:
                return f"Percent delta check PASSED: {total_groups - len(failed_groups)}/{total_groups} groups within threshold (max: {max_delta:.2f}%, allowed failures: {allowed_failures})"
        else:
            if total_groups == 1:
                return f"Percent delta exceeds threshold: {max_delta:.2f}%"
            else:
                return f"Percent delta check FAILED: {len(failed_groups)}/{total_groups} groups exceed threshold (max: {max_delta:.2f}%, allowed failures: {allowed_failures})"

    # ═══════════════════════════════════════════════════════════════
    # CORRELATION ANALYSIS METHODS
    # ═══════════════════════════════════════════════════════════════

    def _analyze_correlation(self, df, column_x: str, column_y: str) -> dict:
        """Analyze correlation between two columns."""
        try:
            # Calculate correlation
            correlation, p_value = self._calculate_correlation(df, column_x, column_y)
            
            # Check against thresholds
            passed = True
            failure_reasons = []
            min_correlation = self._get_check_config_value('correlation_min', None)
            max_correlation = self._get_check_config_value('correlation_max', None)
            if min_correlation is not None and correlation < min_correlation:
                passed = False
                failure_reasons.append(f"{correlation:.4f} is below the minimum {min_correlation}")
            if max_correlation is not None and correlation > max_correlation:
                passed = False
                failure_reasons.append(f"{correlation:.4f} is above the maximum {max_correlation}")

            description = f"Correlation: {correlation:.4f} (p-value: {p_value:.4f})"
            if failure_reasons:
                description += " -- " + "; ".join(failure_reasons)

            return {
                "passed": passed,
                "description": description,
                "correlation": correlation,
                "p_value": p_value,
                "method": self._get_check_config_value('correlation_method', 'pearson'),
                "column_x": column_x,
                "column_y": column_y
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Correlation analysis failed: {str(e)}",
                "correlation": 0.0,
                "p_value": 1.0,
                "method": self._get_check_config_value('correlation_method', 'pearson'),
                "error": str(e)
            }

    def _calculate_correlation(self, df, column_x: str, column_y: str) -> tuple:
        """Calculate correlation between two columns using specified method."""
        try:
            from scipy import stats

            # Use helper method to select columns
            selected_df = _select_columns(df, [column_x, column_y])
            
            # Handle different dataframe types
            if hasattr(df, 'select'):  # Polars
                # Convert to pandas for correlation calculation
                df_pandas = selected_df.to_pandas()
                x_values = df_pandas[column_x].dropna()
                y_values = df_pandas[column_y].dropna()
            else:  # Pandas
                x_values = selected_df[column_x].dropna()
                y_values = selected_df[column_y].dropna()
            
            # Align the series (same length)
            common_index = x_values.index.intersection(y_values.index)
            if len(common_index) < 3:  # Need at least 3 points for correlation
                return 0.0, 1.0
            
            x_aligned = x_values.loc[common_index]
            y_aligned = y_values.loc[common_index]
            
            # Calculate correlation based on method
            method = self._get_check_config_value('correlation_method', 'pearson')
            if method == "pearson":
                correlation = x_aligned.corr(y_aligned, method='pearson')
            elif method == "spearman":
                correlation = x_aligned.corr(y_aligned, method='spearman')
            elif method == "kendall":
                correlation = x_aligned.corr(y_aligned, method='kendall')
            else:
                correlation = x_aligned.corr(y_aligned, method='pearson')
            
            # Calculate p-value (simplified)
            if len(common_index) > 3:
                # Simple t-test for correlation significance
                t_stat = correlation * np.sqrt((len(common_index) - 2) / (1 - correlation**2))
                p_value = 2 * (1 - stats.t.cdf(abs(t_stat), len(common_index) - 2))
            else:
                p_value = 1.0
            
            return float(correlation) if not np.isnan(correlation) else 0.0, float(p_value)
            
        except Exception:
            return 0.0, 1.0

    def _create_correlation_description(self, passed: bool, failed_groups: list, total_groups: int, allowed_failures: int, max_correlation: float) -> str:
        """Create a descriptive result message for correlation check."""
        
        if passed:
            if total_groups == 1:
                return f"Correlation within expected range: {max_correlation:.4f}"
            else:
                return f"Correlation check PASSED: {total_groups - len(failed_groups)}/{total_groups} groups within range (max: {max_correlation:.4f}, allowed failures: {allowed_failures})"
        else:
            if total_groups == 1:
                return f"Correlation outside expected range: {max_correlation:.4f}"
            else:
                return f"Correlation check FAILED: {len(failed_groups)}/{total_groups} groups outside range (max: {max_correlation:.4f}, allowed failures: {allowed_failures})"

    # ═══════════════════════════════════════════════════════════════
    # VALUE SET VALIDATION METHODS
    # ═══════════════════════════════════════════════════════════════

    def _analyze_value_set_validation(self, df, column: str, allowed_values: List[str]) -> dict:
        """Analyze value set validation for a column."""
        try:
            # Get actual column name with case-insensitive matching
            actual_column = _get_actual_column_name(df, column)
            
            # Get unique values in the column using helper methods
            unique_values = _get_unique_values(df, actual_column)
            total_values = _count_rows(df)
            
            # Count valid and invalid values
            valid_values = 0
            invalid_values = []
            
            for value in unique_values:
                if str(value) in allowed_values:
                    # Count occurrences of this valid value
                    count = _count_rows(_filter_dataframe_by_condition(df, df[actual_column] == value))
                    valid_values += count
                else:
                    # Count occurrences of this invalid value
                    count = _count_rows(_filter_dataframe_by_condition(df, df[actual_column] == value))
                    invalid_values.append({"value": str(value), "count": int(count)})
            
            # Calculate percentage of valid values
            valid_percentage = (valid_values / total_values * 100) if total_values > 0 else 0.0
            
            # Check against minimum required percentage
            passed = valid_percentage >= self._get_check_config_value('value_set_min_pct', 95.0)
            
            return {
                "passed": passed,
                "description": f"Value set validation: {valid_percentage:.2f}% valid (required: {self._get_check_config_value('value_set_min_pct', 95.0):.2f}%)",
                "valid_percentage": valid_percentage,
                "min_required_pct": self._get_check_config_value('value_set_min_pct', 95.0),
                "invalid_values": invalid_values,
                "total_values": total_values,
                "valid_values": valid_values,
                "allowed_values": allowed_values
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Value set validation failed: {str(e)}",
                "valid_percentage": 0.0,
                "min_required_pct": self._get_check_config_value('value_set_min_pct', 95.0),
                "invalid_values": [],
                "total_values": 0,
                "valid_values": 0,
                "error": str(e)
            }

    # ═══════════════════════════════════════════════════════════════
    # ANOMALY DETECTION METHODS
    # ═══════════════════════════════════════════════════════════════

    def _analyze_anomaly_detection(self, context: AssetCheckExecutionContext, df, metric: str, group_by: Optional[str] = None, threshold: float = 2.0, method: str = "z_score", history: int = 10, allowed_failures: int = 0) -> dict:
        """Analyze anomaly detection using dataframe processing."""
        
        try:
            # Step 1: Get current metric values
            current_values = self._get_current_metric_values(df, metric, group_by)
            context.log.info(f"Anomaly detection - Current values: {current_values}")
            
            # Step 2: Load historical data
            historical_data = self._load_historical_data(context, "anomaly_detection", metric, group_by, history)
            context.log.info(f"Anomaly detection - Historical data: {historical_data}")
            
            # Step 3: Calculate anomaly scores for each group
            group_anomalies = {}
            
            for group_key, current_value in current_values.items():
                # Get historical values for this group
                group_history = historical_data.get(group_key, [])
                
                if len(group_history) < 3:  # Need minimum history for anomaly detection
                    group_anomalies[group_key] = {
                        "passed": True,  # No history to compare against
                        "reason": f"Insufficient history: {len(group_history)} values (need 3+)",
                        "current_value": current_value,
                        "anomaly_score": None,
                        "history_count": len(group_history)
                    }
                    continue
                
                # Calculate anomaly score using specified method
                anomaly_score = self._calculate_anomaly_score(group_history, current_value, method)
                expected_min_group, expected_max_group = self._calculate_anomaly_expected_range(group_history, method, threshold)
                
                # Check against threshold
                passed = anomaly_score <= threshold
                
                group_anomalies[group_key] = {
                    "passed": passed,
                    "reason": "Anomaly score within threshold" if passed else "Anomaly score exceeds threshold",
                    "current_value": current_value,
                    "anomaly_score": anomaly_score,
                    "threshold": threshold,
                    "history_count": len(group_history),
                    "method": method,
                    "expected_min": expected_min_group,
                    "expected_max": expected_max_group,
                }
            
            # Step 4: Apply allowed failures logic
            anomalous_groups = [k for k, v in group_anomalies.items() if not v["passed"]]
            total_groups = len(group_anomalies)
            
            overall_passed = len(anomalous_groups) <= allowed_failures
            
            # Step 5: Calculate summary statistics
            if group_anomalies:
                scores = [v["anomaly_score"] for v in group_anomalies.values() if v["anomaly_score"] is not None]
                max_anomaly_score = max(scores) if scores else 0.0
            else:
                max_anomaly_score = 0.0

            expected_mins = [v["expected_min"] for v in group_anomalies.values() if v.get("expected_min") is not None]
            expected_maxs = [v["expected_max"] for v in group_anomalies.values() if v.get("expected_max") is not None]
            expected_min = min(expected_mins) if expected_mins else None
            expected_max = max(expected_maxs) if expected_maxs else None
            
            return {
                "passed": overall_passed,
                "description": self._create_anomaly_detection_description(overall_passed, anomalous_groups, total_groups, allowed_failures, max_anomaly_score),
                "max_anomaly_score": max_anomaly_score,
                "threshold": self._get_check_config_value('anomaly_detection_threshold', 2.0),
                "total_groups": total_groups,
                "anomalous_groups": anomalous_groups,
                "allowed_failures": allowed_failures,
                "group_anomalies": group_anomalies,
                "expected_min": expected_min,
                "expected_max": expected_max,
                "current_values_for_storage": current_values if isinstance(current_values, dict) else {"__total__": float(current_values) if isinstance(current_values, (int, float)) else 0.0},
                "method": self._get_check_config_value('anomaly_detection_method', 'z_score'),
                "loaded_history": historical_data,
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Anomaly detection analysis failed: {str(e)}",
                "max_anomaly_score": 0.0,
                "threshold": self._get_check_config_value('anomaly_detection_threshold', 2.0),
                "total_groups": 0,
                "anomalous_groups": 0,
                "allowed_failures": 0,
                "group_anomalies": {},
                "current_values_for_storage": {},
                "method": self._get_check_config_value('anomaly_detection_method', 'z_score'),
                "error": str(e)
            }

    def _analyze_anomaly_detection_database(self, context: AssetCheckExecutionContext, metric: str, group_by: Optional[str] = None, threshold: float = 2.0, method: str = "z_score", history: int = 10, allowed_failures: int = 0) -> dict:
        """Analyze anomaly detection using database processing."""
        
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Step 1: Get current metric values
            current_values = self._get_current_metric_values_database(database_resource, metric, group_by)
            
            # Step 2: Load historical data
            historical_data = self._load_historical_data(context, "anomaly_detection", metric, group_by, history)
            
            # Step 3: Calculate anomaly scores for each group
            group_anomalies = {}
            
            for group_key, current_value in current_values.items():
                # Get historical values for this group
                group_history = historical_data.get(group_key, [])
                
                if len(group_history) < 3:  # Need minimum history for anomaly detection
                    group_anomalies[group_key] = {
                        "passed": True,  # No history to compare against
                        "reason": f"Insufficient history: {len(group_history)} values (need 3+)",
                        "current_value": current_value,
                        "anomaly_score": None,
                        "history_count": len(group_history)
                    }
                    continue
                
                # Calculate anomaly score using specified method
                anomaly_score = self._calculate_anomaly_score(group_history, current_value, method)
                
                # Check against threshold
                passed = anomaly_score <= threshold
                
                group_anomalies[group_key] = {
                    "passed": passed,
                    "reason": "Anomaly score within threshold" if passed else "Anomaly score exceeds threshold",
                    "current_value": current_value,
                    "anomaly_score": anomaly_score,
                    "threshold": threshold,
                    "history_count": len(group_history),
                    "method": method
                }
            
            # Step 4: Apply allowed failures logic
            anomalous_groups = [k for k, v in group_anomalies.items() if not v["passed"]]
            total_groups = len(group_anomalies)
            
            overall_passed = len(anomalous_groups) <= allowed_failures
            
            # Step 5: Calculate summary statistics
            if group_anomalies:
                scores = [v["anomaly_score"] for v in group_anomalies.values() if v["anomaly_score"] is not None]
                max_anomaly_score = max(scores) if scores else 0.0
            else:
                max_anomaly_score = 0.0
            
            return {
                "passed": overall_passed,
                "description": self._create_anomaly_detection_description(overall_passed, anomalous_groups, total_groups, allowed_failures, max_anomaly_score),
                "max_anomaly_score": max_anomaly_score,
                "threshold": threshold,
                "total_groups": total_groups,
                "anomalous_groups": anomalous_groups,
                "allowed_failures": allowed_failures,
                "group_anomalies": group_anomalies,
                "current_values_for_storage": current_values if isinstance(current_values, dict) else {"__total__": float(current_values) if isinstance(current_values, (int, float)) else 0.0},
                "method": method,
                "loaded_history": historical_data,
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Anomaly detection analysis failed: {str(e)}",
                "max_anomaly_score": 0.0,
                "threshold": threshold,
                "total_groups": 0,
                "anomalous_groups": 0,
                "allowed_failures": allowed_failures,
                "group_anomalies": {},
                "current_values_for_storage": {},
                "method": method,
                "error": str(e)
            }

    def _calculate_anomaly_score(self, historical_values: list, current_value: float, method: str) -> float:
        """Calculate anomaly score using specified method."""

        if method == "z_score":
            return self._calculate_z_score_anomaly(historical_values, current_value)
        elif method == "iqr":
            return self._calculate_iqr_anomaly(historical_values, current_value)
        elif method == "isolation_forest":
            return self._calculate_isolation_forest_anomaly(historical_values, current_value)
        else:
            # Default to z-score
            return self._calculate_z_score_anomaly(historical_values, current_value)

    def _calculate_anomaly_expected_range(self, historical_values: list, method: str, threshold: float):
        """The "not anomalous" value range this check's threshold implies, so a UI can shade an
        expected band next to the current value (same idea as predicted_range's predicted_range
        and percent_delta's expected_min/expected_max). Only z_score and iqr have a value-space
        bound that falls directly out of the method's own math; isolation_forest's score isn't a
        simple distance from a center, so it returns (None, None) rather than a fabricated range.
        """
        if method == "z_score":
            if len(historical_values) < 2:
                return None, None
            mean_val = float(np.mean(historical_values))
            std_val = float(np.std(historical_values, ddof=1))
            if std_val == 0:
                return mean_val, mean_val
            return mean_val - threshold * std_val, mean_val + threshold * std_val
        elif method == "iqr":
            if len(historical_values) < 4:
                return None, None
            sorted_values = sorted(historical_values)
            q1 = float(np.percentile(sorted_values, 25))
            q3 = float(np.percentile(sorted_values, 75))
            iqr = q3 - q1
            if iqr == 0:
                return q1, q3
            return q1 - threshold * iqr, q3 + threshold * iqr
        else:
            return None, None

    def _calculate_z_score_anomaly(self, historical_values: list, current_value: float) -> float:
        """Calculate anomaly score using z-score method."""
        
        if len(historical_values) < 2:
            return 0.0  # Not enough data for z-score
        
        # Calculate mean and standard deviation
        mean_val = np.mean(historical_values)
        std_val = np.std(historical_values, ddof=1)  # Sample standard deviation
        
        if std_val == 0:
            return 0.0  # No variation in historical data
        
        # Calculate z-score
        z_score = abs((current_value - mean_val) / std_val)
        
        return z_score

    def _calculate_iqr_anomaly(self, historical_values: list, current_value: float) -> float:
        """Calculate anomaly score using IQR method."""
        
        if len(historical_values) < 4:
            return 0.0  # Need at least 4 values for IQR
        
        # Calculate quartiles
        sorted_values = sorted(historical_values)
        q1 = np.percentile(sorted_values, 25)
        q3 = np.percentile(sorted_values, 75)
        iqr = q3 - q1
        
        if iqr == 0:
            return 0.0  # No variation in historical data
        
        # Calculate how many IQRs away the current value is
        if current_value < q1:
            # Below Q1
            distance = (q1 - current_value) / iqr
        elif current_value > q3:
            # Above Q3
            distance = (current_value - q3) / iqr
        else:
            # Within IQR range
            distance = 0.0
        
        return distance

    def _calculate_isolation_forest_anomaly(self, historical_values: list, current_value: float) -> float:
        """Calculate anomaly score using simplified isolation forest method."""
        
        if len(historical_values) < 3:
            return 0.0  # Need at least 3 values
        
        # Simplified isolation forest: calculate how "isolated" the current value is
        # This is a simplified version - in practice you'd use sklearn's IsolationForest
        
        # Calculate the range of historical values
        min_val = min(historical_values)
        max_val = max(historical_values)
        range_val = max_val - min_val
        
        if range_val == 0:
            return 0.0  # No variation in historical data
        
        # Calculate how far the current value is from the center of the range
        center = (min_val + max_val) / 2
        distance_from_center = abs(current_value - center)
        
        # Normalize by the range
        normalized_distance = distance_from_center / range_val
        
        # Convert to anomaly score (higher = more anomalous)
        anomaly_score = normalized_distance * 2.0  # Scale to reasonable range
        
        return anomaly_score

    def _create_anomaly_detection_description(self, passed: bool, anomalous_groups: list, total_groups: int, allowed_failures: int, max_anomaly_score: float) -> str:
        """Create a descriptive result message for anomaly detection check."""
        
        if passed:
            if total_groups == 1:
                return f"Anomaly detection: score {max_anomaly_score:.2f} within threshold"
            else:
                return f"Anomaly detection PASSED: {total_groups - len(anomalous_groups)}/{total_groups} groups normal (max score: {max_anomaly_score:.2f}, allowed failures: {allowed_failures})"
        else:
            if total_groups == 1:
                return f"Anomaly detection: score {max_anomaly_score:.2f} exceeds threshold"
            else:
                return f"Anomaly detection FAILED: {len(anomalous_groups)}/{total_groups} groups anomalous (max score: {max_anomaly_score:.2f}, allowed failures: {allowed_failures})"

    # ═══════════════════════════════════════════════════════════════
    # PATTERN MATCHING METHODS
    # ═══════════════════════════════════════════════════════════════

    def _analyze_pattern_matching(self, df, column: str, regex_pattern: str, min_pct: float = 95.0) -> dict:
        """Analyze pattern matching for a column using regex."""
        try:
            import re
            
            # Get total number of values using helper method
            total_values = _count_rows(df)
            
            # Count matching and non-matching values
            matching_values = 0
            non_matching_values = []
            
            # Compile regex pattern
            pattern = re.compile(regex_pattern)
            
            # Get unique values using helper method to avoid counting duplicates multiple times
            unique_values = _get_unique_values(df, column)
            
            for value in unique_values:
                str_value = str(value)
                if pattern.match(str_value):
                    # Count occurrences of this matching value using DataFrameAdapter
                    adapter = DataFrameAdapter(df)
                    filtered_df = adapter.filter(column, value)
                    if filtered_df is not None:
                        filtered_adapter = DataFrameAdapter(filtered_df)
                        count = filtered_adapter.count_rows()
                    else:
                        count = 0
                    matching_values += count
                else:
                    # Count occurrences of this non-matching value using DataFrameAdapter
                    adapter = DataFrameAdapter(df)
                    filtered_df = adapter.filter(column, value)
                    if filtered_df is not None:
                        filtered_adapter = DataFrameAdapter(filtered_df)
                        count = filtered_adapter.count_rows()
                    else:
                        count = 0
                    non_matching_values.append({"value": str_value, "count": int(count)})
            
            # Calculate percentage of matching values
            match_percentage = (matching_values / total_values * 100) if total_values > 0 else 0.0
            
            # Check against minimum required percentage
            passed = match_percentage >= min_pct
            
            return {
                "passed": passed,
                "description": f"Pattern matching: {match_percentage:.2f}% match (required: {min_pct:.2f}%)",
                "match_percentage": match_percentage,
                "min_required_pct": min_pct,
                "non_matching_values": non_matching_values,
                "total_values": total_values,
                "matching_values": matching_values,
                "pattern_regex": regex_pattern
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Pattern matching failed: {str(e)}",
                "match_percentage": 0.0,
                "min_required_pct": min_pct,
                "non_matching_values": [],
                "total_values": 0,
                "matching_values": 0,
                "pattern_regex": regex_pattern,
                "error": str(e)
            }

    def _analyze_data_type_validation(self, df, data_type_columns: List[Dict[str, str]]) -> dict:
        """Analyze data type validation for multiple columns."""
        try:
            type_validation_results = {}
            failed_columns = []
            
            # Debug: Log available columns using helper method
            available_columns = _get_dataframe_columns(df)
            
            # Check if DataFrame is empty using helper method
            is_empty = _count_rows(df) == 0
            
            for column_config in data_type_columns:
                column_name = column_config["column"]
                expected_type = column_config["expected_type"]
                
                # Debug: Check if column exists (case-insensitive)
                column_found = False
                actual_column_name = None
                
                # First try exact match
                if column_name in available_columns:
                    column_found = True
                    actual_column_name = column_name
                else:
                    # Try case-insensitive match
                    for available_col in available_columns:
                        if available_col.lower() == column_name.lower():
                            column_found = True
                            actual_column_name = available_col
                            break
                
                if not column_found:
                    type_validation_results[column_name] = {
                        "passed": False,
                        "expected_type": expected_type,
                        "actual_type": "missing",
                        "description": f"Column '{column_name}' not found in dataframe. Available columns: {available_columns}"
                    }
                    failed_columns.append(column_name)
                    continue
                
                # Get actual data type of the column using helper method
                dtypes = _get_dataframe_dtypes(df)
                actual_type = str(dtypes.get(actual_column_name, "unknown"))
                
                # Special handling for empty DataFrames
                if is_empty:
                    # For empty DataFrames, we can't reliably determine the actual type
                    # since pandas infers 'object' for all columns. Instead, we'll
                    # assume the type is correct if the column exists and skip validation.
                    type_validation_results[column_name] = {
                        "passed": True,
                        "expected_type": expected_type,
                        "actual_type": "unknown (empty dataframe)",
                        "description": f"Column exists in empty dataframe, assuming correct type: {expected_type}"
                    }
                else:
                    # Validate data type for non-empty DataFrames
                    passed = self._validate_data_type(actual_type, expected_type)
                    
                    type_validation_results[column_name] = {
                        "passed": passed,
                        "expected_type": expected_type,
                        "actual_type": actual_type,
                        "description": f"Type validation: {actual_type} vs {expected_type}"
                    }
                    
                    if not passed:
                        failed_columns.append(column_name)
            
            # Overall result
            total_columns = len(data_type_columns)
            overall_passed = len(failed_columns) == 0
            
            return {
                "passed": overall_passed,
                "description": f"Data type validation: {total_columns - len(failed_columns)}/{total_columns} columns passed",
                "type_validation_results": type_validation_results,
                "total_columns": total_columns,
                "failed_columns": len(failed_columns),
                "failed_column_names": failed_columns
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Data type validation failed: {str(e)}",
                "type_validation_results": {},
                "total_columns": 0,
                "failed_columns": 0,
                "failed_column_names": [],
                "error": str(e)
            }

    def _validate_data_type(self, actual_type: str, expected_type: str) -> bool:
        """Validate if actual data type matches expected type."""
        
        # Normalize type names for comparison
        actual_normalized = actual_type.lower().replace('64', '').replace('32', '').replace('16', '').replace('8', '')
        expected_normalized = expected_type.lower()
        
        # Handle common type mappings
        type_mappings = {
            "integer": ["int", "int64", "int32", "int16", "int8"],
            "float": ["float", "float64", "float32", "double"],
            "string": ["object", "string", "str", "text"],
            "text": ["object", "string", "str", "text"],
            "boolean": ["bool", "boolean"],
            "datetime": ["datetime", "datetime64", "timestamp", "datetime64[ns]"],
            "date": ["date", "datetime64[ns]"],
            "numeric": ["int", "int64", "int32", "int16", "int8", "float", "float64", "float32", "double"]
        }
        
        # Check if expected type is in mappings
        if expected_normalized in type_mappings:
            return actual_normalized in type_mappings[expected_normalized] or actual_type.lower() in type_mappings[expected_normalized]
        
        # Direct comparison
        return actual_normalized == expected_normalized or actual_type.lower() == expected_normalized

    def _analyze_range_validation(self, df, range_columns: List[Dict[str, Any]]) -> dict:
        """Analyze range validation for multiple columns."""
        try:
            # Debug: Check if range_columns is None or empty
            if range_columns is None:
                return {
                    "passed": True,
                    "description": "Range validation: No columns configured",
                    "range_validation_results": {},
                    "total_columns": 0,
                    "failed_columns": 0,
                    "failed_column_names": []
                }
            
            if len(range_columns) == 0:
                return {
                    "passed": True,
                    "description": "Range validation: No columns configured",
                    "range_validation_results": {},
                    "total_columns": 0,
                    "failed_columns": 0,
                    "failed_column_names": []
                }
            
            range_validation_results = {}
            outlier_counts = {}
            failed_columns = []
            
            for column_config in range_columns:
                column_name = column_config["column"]
                min_value = column_config.get("min_value")
                max_value = column_config.get("max_value")
                min_value, max_value = _derive_range_bounds_from_tolerance(min_value, max_value, column_config)

                # Get column data using helper method -- _get_column_values
                # returns a plain Python list, but boolean-array indexing
                # (`~pd.isna(...)`) only works on numpy arrays/pandas Series,
                # not a bare list. Indexing a list with a boolean array raised
                # TypeError on every call, silently caught by this method's
                # own try/except, so outlier_count was always 0.
                column_data = np.array(_get_column_values(df, column_name))

                # Remove null values for analysis
                column_data = column_data[~pd.isna(column_data)]
                
                if len(column_data) == 0:
                    # No data to analyze
                    range_validation_results[column_name] = {
                        "passed": True,
                        "min_value": min_value,
                        "max_value": max_value,
                        "outlier_count": 0,
                        "total_values": 0,
                        "description": "Range validation: No data to analyze"
                    }
                    outlier_counts[column_name] = 0
                    continue
                
                # Count outliers
                outlier_count = 0
                outliers = []
                
                for value in column_data:
                    is_outlier = False
                    
                    if min_value is not None and value < min_value:
                        is_outlier = True
                    if max_value is not None and value > max_value:
                        is_outlier = True
                    
                    if is_outlier:
                        outlier_count += 1
                        outliers.append(float(value))
                
                # Check if validation passed (no outliers)
                passed = outlier_count == 0
                
                range_validation_results[column_name] = {
                    "passed": passed,
                    "min_value": min_value,
                    "max_value": max_value,
                    "outlier_count": outlier_count,
                    "total_values": len(column_data),
                    "outliers": outliers[:10],  # Limit to first 10 outliers for metadata
                    "description": f"Range validation: {outlier_count} outliers found"
                }
                
                # Debug: Log outlier information
                if outlier_count > 0:
                    print(f"Range validation - Column '{column_name}': {outlier_count} outliers found")
                    print(f"Range validation - Min value: {min_value}, Max value: {max_value}")
                    print(f"Range validation - First 5 outliers: {outliers[:5]}")
                    print(f"Range validation - Total values: {len(column_data)}")
                
                outlier_counts[column_name] = outlier_count
                
                if not passed:
                    failed_columns.append(column_name)
            
            # Overall result
            total_columns = len(range_columns)
            overall_passed = len(failed_columns) == 0
            
            return {
                "passed": overall_passed,
                "description": f"Range validation: {total_columns - len(failed_columns)}/{total_columns} columns passed",
                "range_validation_results": range_validation_results,
                "total_columns": total_columns,
                "failed_columns": len(failed_columns),
                "failed_column_names": failed_columns,
                "outlier_counts": outlier_counts
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Range validation failed: {str(e)}",
                "range_validation_results": {},
                "total_columns": 0,
                "failed_columns": 0,
                "failed_column_names": [],
                "outlier_counts": {},
                "error": str(e)
            }

    def _analyze_uniqueness_validation(self, df, uniqueness_columns: List[Dict[str, Any]]) -> dict:
        """Analyze uniqueness validation for multiple columns or column combinations."""
        try:
            uniqueness_validation_results = {}
            duplicate_counts = {}
            failed_checks = []
            
            for column_config in uniqueness_columns:
                # Handle both single column and multi-column uniqueness. Truthy checks, not mere
                # key-presence (`"column" in column_config`): UniquenessCheckColumnSpec (a typed
                # Pydantic model) always includes BOTH keys, with whichever one the caller didn't
                # set explicitly present as None -- key-presence alone can no longer tell single
                # from combination.
                if column_config.get("column"):
                    # Single column uniqueness
                    column_name = column_config["column"]
                    columns_to_check = [column_name]
                    check_name = f"column_{column_name}"
                elif column_config.get("columns"):
                    # Multi-column uniqueness
                    columns_to_check = column_config["columns"]
                    check_name = f"columns_{'_'.join(columns_to_check)}"
                else:
                    continue
                
                # Check if all columns exist in dataframe
                missing_columns = [col for col in columns_to_check if col not in _get_dataframe_columns(df)]
                if missing_columns:
                    uniqueness_validation_results[check_name] = {
                        "passed": False,
                        "columns": columns_to_check,
                        "duplicate_count": 0,
                        "total_rows": int(len(df)),
                        "description": f"Uniqueness validation failed: Missing columns {missing_columns}"
                    }
                    duplicate_counts[check_name] = 0
                    failed_checks.append(check_name)
                    continue
                
                # Check for duplicates using DataFrameAdapter
                adapter = DataFrameAdapter(df)
                subset_df = adapter.select_columns(columns_to_check)
                duplicate_mask = adapter.is_duplicated(subset_df, columns_to_check)
                filtered_df = adapter.apply_condition(duplicate_mask)
                # `filtered_df` holds every row belonging to a duplicate group (both the first
                # occurrence and its repeats -- is_duplicated's keep=False semantics on both
                # backends). The tolerance fields below mean "how many EXTRA rows beyond each
                # group's first occurrence", so duplicate_count must be that excess, not the raw
                # row count of filtered_df (which double-counts the first occurrence of every
                # group): excess = (rows in duplicate groups) - (distinct duplicate groups).
                if filtered_df is not None:
                    filtered_adapter = DataFrameAdapter(filtered_df)
                    duplicate_rows_total = filtered_adapter.count_rows()
                    if duplicate_rows_total:
                        distinct_duplicate_groups = DataFrameAdapter(
                            filtered_adapter.drop_duplicates(subset=columns_to_check)
                        ).count_rows()
                    else:
                        distinct_duplicate_groups = 0
                    duplicate_count = duplicate_rows_total - distinct_duplicate_groups
                else:
                    duplicate_count = 0
                
                # Check if validation passed, allowing an optional tolerance instead of requiring
                # zero duplicates: 'max_duplicates' (absolute row count, default 0 -- preserves
                # the original strict behavior) and/or 'max_duplicate_pct' (percentage of total rows).
                max_duplicates = column_config.get("max_duplicates", 0)
                max_duplicate_pct = column_config.get("max_duplicate_pct")
                total_rows = len(df)
                duplicate_pct = (duplicate_count / total_rows * 100.0) if total_rows else 0.0
                passed = duplicate_count <= max_duplicates
                if max_duplicate_pct is not None:
                    passed = passed and duplicate_pct <= max_duplicate_pct

                uniqueness_validation_results[check_name] = {
                    "passed": bool(passed),
                    "columns": columns_to_check,
                    "duplicate_count": int(duplicate_count),
                    "duplicate_pct": float(duplicate_pct),
                    "max_duplicates": int(max_duplicates),
                    "max_duplicate_pct": max_duplicate_pct,
                    "total_rows": int(len(df)),
                    "description": f"Uniqueness validation: {duplicate_count} duplicate rows found"
                }
                
                duplicate_counts[check_name] = int(duplicate_count)
                
                if not passed:
                    failed_checks.append(check_name)
            
            # Overall result
            total_checks = len(uniqueness_columns)
            overall_passed = len(failed_checks) == 0
            
            return {
                "passed": bool(overall_passed),
                "description": f"Uniqueness validation: {total_checks - len(failed_checks)}/{total_checks} checks passed",
                "uniqueness_validation_results": uniqueness_validation_results,
                "total_checks": int(total_checks),
                "failed_checks": int(len(failed_checks)),
                "failed_check_names": failed_checks,
                "duplicate_counts": {k: int(v) for k, v in duplicate_counts.items()}
            }
            
        except Exception as e:
            return {
                "passed": False,
                "description": f"Uniqueness validation failed: {str(e)}",
                "uniqueness_validation_results": {},
                "total_checks": 0,
                "failed_checks": 0,
                "failed_check_names": [],
                "duplicate_counts": {},
                "error": str(e)
            }

    def _execute_database_to_dataframe_pattern_matching(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute pattern matching check: database → dataframe → analysis."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            
            # Fetch data as dataframe (auto-select pandas/polars)
            df = self._fetch_data_as_dataframe(database_resource)
            
            # Run the same dataframe analysis
            pattern_column = self._get_check_config_value('pattern_column', 'column')
            pattern_regex = self._get_pattern_regex()
            # pass the configured match_percentage (it was left out here, so table checks always required 95%)
            result = self._analyze_pattern_matching(df, pattern_column, pattern_regex, self._get_check_config_value('pattern_min_pct', 95.0))
            
            # Get pattern information for metadata
            pattern_info = self._get_pattern_info()
            
            return AssetCheckResult(
                passed=bool(result["passed"]),
                description=_said("Pattern matching", result['description']),
                metadata={
                    "match_percentage": MetadataValue.float(float(result["match_percentage"])),
                    "required_percentage": MetadataValue.float(self._get_check_config_value('pattern_min_pct', 95.0)),
                    "match_count": MetadataValue.int(int(result["matching_values"])),
                    "total_count": MetadataValue.int(int(result["total_values"])),
                    "data_size": MetadataValue.int(len(df)),
                    "dataframe_type": MetadataValue.text(type(df).__module__.split('.')[0]),
                    "processing_mode": MetadataValue.text("database_to_dataframe"),
                    **pattern_info
                }
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Pattern matching failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_predicted_range(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute predicted range check by loading data from database into dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_predicted_range(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Predicted range check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_percent_delta(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute percent delta check by loading data from database into dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_percent_delta(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Percent delta check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_distribution_change(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute distribution change check by loading data from database into dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_distribution_change(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Distribution change check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_anomaly_detection(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute anomaly detection check by loading data from database into dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_anomaly_detection(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Anomaly detection failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_database_to_dataframe_data_type(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute data type validation by loading data from database into dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_data_type(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Data type validation failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )



    def _execute_database_to_dataframe_uniqueness_check(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute uniqueness check by fetching data from database and processing as dataframe."""
        try:
            database_resource = getattr(context.resources, self.database_resource_key)
            df = self._fetch_data_as_dataframe(database_resource)
            return self._execute_dataframe_uniqueness_check(context, df)
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Database uniqueness check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _execute_custom_sql_check(self, context: AssetCheckExecutionContext, check_cfg: Union[dict, CustomSqlCheckConfig], db_key: str) -> AssetCheckResult:
        """Execute custom SQL check against the database using SharedCheckExecutor."""
        try:
            # Extract configuration from check_cfg
            if isinstance(check_cfg, CustomSqlCheckConfig):
                sql_query = check_cfg.sql_query
                expected_result = check_cfg.expected_result
                comparison = check_cfg.comparison
                description = check_cfg.name or 'Custom SQL check'
                group_by = check_cfg.group_by
                allowed_failures = check_cfg.allowed_failures
                severity = check_cfg.severity
            else:
                sql_query = check_cfg.get('sql_query')
                expected_result = check_cfg.get('expected_result')
                comparison = check_cfg.get('comparison', 'equals')
                description = check_cfg.get('name', 'Custom SQL check')
                group_by = check_cfg.get('group_by')
                allowed_failures = check_cfg.get('allowed_failures', 0)
                severity = check_cfg.get('severity')

            if not sql_query:
                raise ValueError("sql_query is required for custom SQL check")

            # Use SharedCheckExecutor for unified execution
            executor = SharedCheckExecutor(self)
            result = executor.execute_database_check(
                context=context,
                query=sql_query,
                expected_result=expected_result,
                comparison=comparison,
                group_by=group_by,
                allowed_failures=allowed_failures,
                description=description
            )
            # severity was declared on every check config but never read
            # here, so a configured severity always lost to Dagster's own
            # ERROR default -- apply it to the result the shared executor
            # already built, rather than threading it through every shared
            # grouped/non-grouped helper.
            return AssetCheckResult(
                passed=result.passed,
                description=result.description,
                metadata=result.metadata,
                severity=self._get_check_severity({"severity": severity}),
            )
            
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Custom SQL check failed: {str(e)}",
                metadata={"error": MetadataValue.text(str(e))}
            )

    def _safe_enum_to_string(self, value) -> str:
        """Safely convert enum values to strings for metadata storage.
        
        Args:
            value: Any value that might be an enum
            
        Returns:
            String representation of the value
        """
        if hasattr(value, 'value') and hasattr(value, '__class__') and hasattr(value.__class__, '__bases__'):
            # Check if it's an enum by looking for the value attribute and enum base classes
            for base in value.__class__.__bases__:
                if 'Enum' in str(base):
                    return str(value.value)
        return str(value)

    def _compare_values(self, actual: str, expected: str, comparison: Union[str, ComparisonOperator]) -> bool:
        """Compare actual and expected values based on the specified comparison operator.
        
        Args:
            actual: The actual value to compare
            expected: The expected value to compare against
            comparison: Comparison operator (string or ComparisonOperator enum)
        """
        # Convert enum to string if needed
        comparison_str = comparison.value if isinstance(comparison, ComparisonOperator) else comparison
        
        if comparison_str == "equals":
            return actual == expected
        elif comparison_str == "not_equals":
            return actual != expected
        elif comparison_str == "contains":
            return expected in actual
        elif comparison_str == "not_contains":
            return expected not in actual
        elif comparison_str == "is_null":
            return actual.lower() in ["null", "none", "nan"]
        elif comparison_str == "is_not_null":
            return actual.lower() not in ["null", "none", "nan"]
        else:
            # For numeric comparisons, try to convert to float
            try:
                actual_num = float(actual)
                expected_num = float(expected)
                
                if comparison_str == "greater_than":
                    return actual_num > expected_num
                elif comparison_str == "less_than":
                    return actual_num < expected_num
                elif comparison_str == "greater_than_or_equal":
                    return actual_num >= expected_num
                elif comparison_str == "less_than_or_equal":
                    return actual_num <= expected_num
                else:
                    return False
            except ValueError:
                return False

    def _get_pattern_regex(self) -> str:
        """Get regex pattern from preset or custom regex."""
        if self._get_check_config_value('pattern_preset', None):
            return self._get_preset_regex(self._get_check_config_value('pattern_preset', None))
        elif self._get_check_config_value('pattern_regex', None):
            return self._get_check_config_value('pattern_regex', None)
        else:
            raise ValueError("Either pattern_preset or pattern_regex must be specified for pattern matching")
    
    def _get_preset_regex(self, preset: str) -> str:
        """Get regex pattern for common data types."""
        patterns = {
            # Email validation (RFC 5322 compliant)
            "email": r"^[a-zA-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$",
            
            # URL validation (supports http, https, ftp)
            "url": r"^https?://(?:[-\w.])+(?:[:\d]+)?(?:/(?:[\w/_.])*(?:\?(?:[\w&=%.])*)?(?:#(?:[\w.])*)?)?$",
            
            # UUID validation (version 4)
            "uuid": r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
            
            # Phone number validation (international format)
            "phone": r"^\+?[1-9]\d{1,14}$",
            
            # Date validation (YYYY-MM-DD)
            "date": r"^\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])$",
            
            # Time validation (HH:MM:SS)
            "time": r"^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d$",
            
            # DateTime validation (YYYY-MM-DD HH:MM:SS)
            "datetime": r"^\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])\s(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d$",
            
            # IPv4 validation
            "ipv4": r"^(?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$",
            
            # IPv6 validation
            "ipv6": r"^(?:[0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}$",
            
            # Credit card validation (basic format)
            "credit_card": r"^(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|3[47][0-9]{13}|3[0-9]{13}|6(?:011|5[0-9]{2})[0-9]{12})$",
            
            # Social Security Number validation
            "ssn": r"^\d{3}-?\d{2}-?\d{4}$",
            
            # US ZIP code validation
            "zipcode": r"^\d{5}(?:-\d{4})?$",
            
            # Currency validation ($1,234.56 or $1234.56)
            "currency": r"^\$?\d{1,3}(?:,\d{3})*(?:\.\d{2})?$",
            
            # Percentage validation (0-100%)
            "percentage": r"^(?:100(?:\.0+)?%?|\d{1,2}(?:\.\d+)?%?)$"
        }
        
        if preset not in patterns:
            raise ValueError(f"Unsupported pattern preset: {preset}. Supported presets: {list(patterns.keys())}")
        
        return patterns[preset]
    
    def _get_pattern_info(self) -> dict:
        """Get pattern information for metadata."""
        pattern_info = {}
        
        if self._get_check_config_value('pattern_preset', None):
            pattern_info["pattern_preset"] = MetadataValue.text(self._get_check_config_value('pattern_preset', None))
            pattern_info["pattern_regex"] = MetadataValue.text(self._get_preset_regex(self._get_check_config_value('pattern_preset', None)))
        elif self._get_check_config_value('pattern_regex', None):
            pattern_info["pattern_regex"] = MetadataValue.text(self._get_check_config_value('pattern_regex', None))
        
        pattern_column = self._get_check_config_value('pattern_column', None)
        if pattern_column:
            pattern_info["pattern_column"] = MetadataValue.text(pattern_column)
        
        return pattern_info
        
    def _execute_cross_table_validation(self, context: AssetCheckExecutionContext) -> AssetCheckResult:
        """Execute cross-table validation check."""
        # Get configuration using helper method with correct prefixed field names
        source_table = self._get_check_config_value('cross_table_source_table', '')
        source_database = self._get_check_config_value('cross_table_source_database')
        validation_type = self._get_check_config_value('cross_table_validation_type', 'row_count')
        join_columns = self._get_check_config_value('cross_table_join_columns', [])
        
        # Add debugging
        context.log.info(f"Cross-table validation - source_table: {source_table}")
        context.log.info(f"Cross-table validation - join_columns: {join_columns}")
        context.log.info(f"Cross-table validation - validation_type: {validation_type}")
        context.log.info(f"Cross-table validation - _flat_config: {getattr(self, '_flat_config', {})}")
        
        # Validate required configuration
        if not source_table:
            return AssetCheckResult(
                passed=False,
                description="Cross-table validation failed: source_table is required",
                metadata={
                    "error": MetadataValue.text("source_table is required"),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name),
                    "validation_type": MetadataValue.text(validation_type)
                }
            )
        
        if not join_columns:
            return AssetCheckResult(
                passed=False,
                description="Cross-table validation failed: join_columns is required",
                metadata={
                    "error": MetadataValue.text("join_columns is required"),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name),
                    "validation_type": MetadataValue.text(validation_type)
                }
            )
        
        try:
            # Get database resources
            dest_db = getattr(context.resources, self.database_resource_key)
            source_db = getattr(context.resources, source_database or self.database_resource_key)
            
            # Build WHERE clause for filtering
            where_clause = self._build_where_clause()
            
            # Determine validation type and execute appropriate logic
            if validation_type == "row_count":
                return self._execute_cross_table_row_count_validation(context, dest_db, source_db, where_clause)
            elif validation_type == "column_values":
                return self._execute_cross_table_column_values_validation(context, dest_db, source_db, where_clause)
            elif validation_type == "aggregate":
                return self._execute_cross_table_aggregate_validation(context, dest_db, source_db, where_clause)
            else:
                raise ValueError(f"Unsupported validation type: {validation_type}")
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Cross-table validation failed: {str(e)}",
                metadata={
                    "error": MetadataValue.text(str(e)),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name),
                    "validation_type": MetadataValue.text(validation_type)
                }
            )
    
    def _execute_cross_table_row_count_validation(self, context: AssetCheckExecutionContext, dest_db, source_db, where_clause: str) -> AssetCheckResult:
        """Execute row count validation between source and destination tables."""
        # Get configuration using helper method with correct prefixed field names
        source_table = self._get_check_config_value('cross_table_source_table', '')
        join_columns = self._get_check_config_value('cross_table_join_columns', [])
        group_by = self._get_check_config_value('cross_table_group_by')
        tolerance = self._get_check_config_value('cross_table_tolerance', 5.0)
        allowed_failures = self._get_check_config_value('cross_table_allowed_failures', 0)
        
        # Add debugging
        context.log.info(f"Cross-table row count validation - source_table: {source_table}")
        context.log.info(f"Cross-table row count validation - join_columns: {join_columns}")
        context.log.info(f"Cross-table row count validation - group_by: {group_by}")
        
        # Validate required configuration
        if not source_table:
            return AssetCheckResult(
                passed=False,
                description="Cross-table row count validation failed: source_table is required",
                metadata={
                    "error": MetadataValue.text("source_table is required"),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name)
                }
            )
        
        if not join_columns:
            return AssetCheckResult(
                passed=False,
                description="Cross-table row count validation failed: join_columns is required",
                metadata={
                    "error": MetadataValue.text("join_columns is required"),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name)
                }
            )
        
        try:
            # Build join conditions
            join_conditions = " AND ".join([f"dest.{col} = src.{col}" for col in join_columns])

            # Count via a representative join column rather than
            # `COUNT(DISTINCT dest.*)`/`COUNT(DISTINCT src.*)` -- that's
            # invalid SQL on DuckDB ("STAR expression is only allowed as the
            # root element") and non-standard elsewhere too, confirmed
            # against a real DuckDB database (this validation_type always
            # failed via its own except clause regardless of real data).
            # `dest`'s join column is always non-null for an existing dest
            # row; `src`'s is null wherever the LEFT JOIN found no match --
            # so COUNT(dest.col) is the dest row count and COUNT(src.col) is
            # how many of those rows actually matched a source row. Mirrors
            # the aggregate validation's dest/src COUNT pattern just above.
            count_column = join_columns[0]

            # Query to get row counts
            if group_by:
                # Grouped validation
                query = f"""
                SELECT
                    dest.{group_by} as group_name,
                    COUNT(dest.{count_column}) as dest_count,
                    COUNT(src.{count_column}) as src_count
                FROM {self.table_name} dest
                LEFT JOIN {source_table} src ON {join_conditions}
                {f"WHERE {where_clause}" if where_clause else ""}
                GROUP BY dest.{group_by}
                """
            else:
                # Simple validation
                query = f"""
                SELECT
                    COUNT(dest.{count_column}) as dest_count,
                    COUNT(src.{count_column}) as src_count
                FROM {self.table_name} dest
                LEFT JOIN {source_table} src ON {join_conditions}
                {f"WHERE {where_clause}" if where_clause else ""}
                """
            
            # Execute query
            results = self._execute_database_query(dest_db, query)
            
            if group_by:
                # Process grouped results
                failed_groups = []
                total_groups = len(results)
                group_results = {}
                
                for row in results:
                    group_name = row[0]
                    dest_count = float(row[1])
                    src_count = float(row[2])
                    
                    # Calculate difference percentage
                    if src_count > 0:
                        diff_pct = abs(dest_count - src_count) / src_count * 100
                    else:
                        diff_pct = 0 if dest_count == 0 else 100
                    
                    group_results[group_name] = {
                        "dest_count": dest_count,
                        "src_count": src_count,
                        "difference_pct": diff_pct
                    }
                    
                    # Check if difference exceeds tolerance
                    if diff_pct > tolerance:
                        failed_groups.append(group_name)
                
                passed = len(failed_groups) <= allowed_failures
                description = f"Cross-table row count validation: {total_groups - len(failed_groups)}/{total_groups} groups passed"
                if not passed:
                    description += f". Failed groups: {failed_groups}"
                
                return AssetCheckResult(
                    passed=bool(passed),
                    description=description,
                    metadata={
                        "total_groups": MetadataValue.int(total_groups),
                        "failed_groups_count": MetadataValue.int(len(failed_groups)),
                        "allowed_failures": MetadataValue.int(allowed_failures),
                        "tolerance_pct": MetadataValue.float(tolerance),
                        "group_results": MetadataValue.json(group_results),
                        "source_table": MetadataValue.text(self.cross_table_source_table),
                        "destination_table": MetadataValue.text(self.table_name)
                    }
                )
            else:
                # Process simple results
                dest_count = float(results[0][0])
                src_count = float(results[0][1])
                
                # Calculate difference percentage
                if src_count > 0:
                    diff_pct = abs(dest_count - src_count) / src_count * 100
                else:
                    diff_pct = 0 if dest_count == 0 else 100
                
                passed = diff_pct <= tolerance
                description = f"Cross-table row count validation: destination={dest_count}, source={src_count}, difference={diff_pct:.2f}%"
                
                return AssetCheckResult(
                    passed=bool(passed),
                    description=description,
                    metadata={
                        "dest_count": MetadataValue.int(int(dest_count)),
                        "src_count": MetadataValue.int(int(src_count)),
                        "difference_pct": MetadataValue.float(diff_pct),
                        "tolerance_pct": MetadataValue.float(tolerance),
                        "source_table": MetadataValue.text(source_table),
                        "destination_table": MetadataValue.text(self.table_name)
                    }
                )
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Cross-table row count validation failed: {str(e)}",
                metadata={
                    "error": MetadataValue.text(str(e)),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name)
                }
            )
    
    def _execute_cross_table_column_values_validation(self, context: AssetCheckExecutionContext, dest_db, source_db, where_clause: str) -> AssetCheckResult:
        """Execute column values validation between source and destination tables."""
        # This would compare specific column values between tables
        # Implementation would depend on specific requirements
        return AssetCheckResult(
            passed=False,
            description="Column values validation not yet implemented",
            metadata={
                "note": MetadataValue.text("Column values validation requires specific implementation based on requirements")
            }
        )
    
    def _execute_cross_table_aggregate_validation(self, context: AssetCheckExecutionContext, dest_db, source_db, where_clause: str) -> AssetCheckResult:
        """Execute aggregate validation between source and destination tables."""
        try:
            # Get source table from configuration
            source_table = self._get_check_config_value('cross_table_source_table', '')
            
            # Build join conditions
            join_conditions = " AND ".join([f"dest.{col} = src.{col}" for col in self._get_check_config_value('cross_table_join_columns', [])])
            
            # Build aggregate query
            agg_function = self._get_check_config_value('cross_table_aggregate_function', 'sum').upper()
            agg_column = self._get_check_config_value('cross_table_aggregate_column', 'column')
            
            if self._get_check_config_value('cross_table_group_by', None):
                # Grouped aggregate validation
                query = f"""
                SELECT 
                    dest.{self._get_check_config_value('cross_table_group_by', None)} as group_name,
                    {agg_function}(dest.{agg_column}) as dest_agg,
                    {agg_function}(src.{agg_column}) as src_agg
                FROM {self.table_name} dest
                LEFT JOIN {source_table} src ON {join_conditions}
                {f"WHERE {where_clause}" if where_clause else ""}
                GROUP BY dest.{self._get_check_config_value('cross_table_group_by', None)}
                """
            else:
                # Simple aggregate validation
                query = f"""
                SELECT 
                    {agg_function}(dest.{agg_column}) as dest_agg,
                    {agg_function}(src.{agg_column}) as src_agg
                FROM {self.table_name} dest
                LEFT JOIN {source_table} src ON {join_conditions}
                {f"WHERE {where_clause}" if where_clause else ""}
                """
            
            # Execute query
            results = self._execute_database_query(dest_db, query)
            
            if self._get_check_config_value('cross_table_group_by', None):
                # Process grouped results
                failed_groups = []
                total_groups = len(results)
                group_results = {}
                
                for row in results:
                    group_name = row[0]
                    dest_agg = float(row[1]) if row[1] is not None else 0
                    src_agg = float(row[2]) if row[2] is not None else 0
                    
                    # Calculate difference percentage
                    if src_agg != 0:
                        diff_pct = abs(dest_agg - src_agg) / abs(src_agg) * 100
                    else:
                        diff_pct = 0 if dest_agg == 0 else 100
                    
                    group_results[group_name] = {
                        "dest_agg": dest_agg,
                        "src_agg": src_agg,
                        "difference_pct": diff_pct
                    }
                    
                    # Check if difference exceeds tolerance
                    if diff_pct > self._get_check_config_value('cross_table_tolerance', 5.0):
                        failed_groups.append(group_name)
                
                passed = len(failed_groups) <= self._get_check_config_value('cross_table_allowed_failures', 0)
                description = f"Cross-table {agg_function.lower()} validation: {total_groups - len(failed_groups)}/{total_groups} groups passed"
                if not passed:
                    description += f". Failed groups: {failed_groups}"
                
                return AssetCheckResult(
                    passed=bool(passed),
                    description=description,
                    metadata={
                        "total_groups": MetadataValue.int(total_groups),
                        "failed_groups_count": MetadataValue.int(len(failed_groups)),
                        "allowed_failures": MetadataValue.int(self._get_check_config_value('cross_table_allowed_failures', 0)),
                        "tolerance_pct": MetadataValue.float(self._get_check_config_value('cross_table_tolerance', 5.0)),
                        "aggregate_function": MetadataValue.text(agg_function),
                        "aggregate_column": MetadataValue.text(agg_column),
                        "group_results": MetadataValue.json(group_results),
                        "source_table": MetadataValue.text(source_table),
                        "destination_table": MetadataValue.text(self.table_name)
                    }
                )
            else:
                # Process simple results
                dest_agg = float(results[0][0]) if results[0][0] is not None else 0
                src_agg = float(results[0][1]) if results[0][1] is not None else 0
                
                # Calculate difference percentage
                if src_agg != 0:
                    diff_pct = abs(dest_agg - src_agg) / abs(src_agg) * 100
                else:
                    diff_pct = 0 if dest_agg == 0 else 100
                
                passed = diff_pct <= self._get_check_config_value('cross_table_tolerance', 5.0)
                description = f"Cross-table {agg_function.lower()} validation: destination={dest_agg}, source={src_agg}, difference={diff_pct:.2f}%"
                
                return AssetCheckResult(
                    passed=bool(passed),
                    description=description,
                    metadata={
                        "dest_agg": MetadataValue.float(dest_agg),
                        "src_agg": MetadataValue.float(src_agg),
                        "difference_pct": MetadataValue.float(diff_pct),
                        "tolerance_pct": MetadataValue.float(self._get_check_config_value('cross_table_tolerance', 5.0)),
                        "aggregate_function": MetadataValue.text(agg_function),
                        "aggregate_column": MetadataValue.text(agg_column),
                        "source_table": MetadataValue.text(source_table),
                        "destination_table": MetadataValue.text(self.table_name)
                    }
                )
                
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                description=f"Cross-table aggregate validation failed: {str(e)}",
                metadata={
                    "error": MetadataValue.text(str(e)),
                    "source_table": MetadataValue.text(source_table),
                    "destination_table": MetadataValue.text(self.table_name),
                    "aggregate_function": MetadataValue.text(self._get_check_config_value('cross_table_aggregate_function', 'sum')),
                    "aggregate_column": MetadataValue.text(self._get_check_config_value('cross_table_aggregate_column', 'column'))
                }
            )

    def _execute_dataframe_query_check(self, context: AssetCheckExecutionContext, df, check_cfg: Union[dict, DataframeQueryCheckConfig]) -> AssetCheckResult:
        """Execute a dataframe query check against the dataframe using SharedCheckExecutor."""
        try:
            # Extract configuration from check_cfg
            if isinstance(check_cfg, DataframeQueryCheckConfig):
                query = check_cfg.query
                expected_result = check_cfg.expected_result
                comparison = check_cfg.comparison
                description = check_cfg.name or 'Dataframe query check'
                group_by = check_cfg.group_by
                allowed_failures = check_cfg.allowed_failures
                severity = check_cfg.severity
            else:
                query = check_cfg.get('query', '')
                expected_result = check_cfg.get('expected_result', None)
                comparison = check_cfg.get('comparison', 'equals')
                description = check_cfg.get('name', 'Dataframe query check')
                group_by = check_cfg.get('group_by')
                allowed_failures = check_cfg.get('allowed_failures', 0)
                severity = check_cfg.get('severity')

            if not query:
                raise ValueError("query is required for dataframe query check")

            # Use SharedCheckExecutor for unified execution
            executor = SharedCheckExecutor(self)
            result = executor.execute_dataframe_check(
                context=context,
                df=df,
                query=query,
                expected_result=expected_result,
                comparison=comparison,
                group_by=group_by,
                allowed_failures=allowed_failures,
                description=description
            )
            # severity was declared but never read here -- see
            # _execute_custom_sql_check's identical fix for why this
            # overrides the shared executor's result rather than threading
            # severity through every grouped/non-grouped helper.
            return AssetCheckResult(
                passed=result.passed,
                description=result.description,
                metadata=result.metadata,
                severity=self._get_check_severity({"severity": severity}),
            )
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                metadata={"error": MetadataValue.text(str(e))},
                description=f"Dataframe query check failed with error: {e}"
            )
