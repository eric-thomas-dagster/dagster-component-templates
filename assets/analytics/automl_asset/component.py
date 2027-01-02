"""AutoMLAssetComponent — real AutoML: search across model families, not
hyperparameter tuning for one you already picked.

`ml_pipeline`'s `grid_search`/`random_search`/`bayesian_search` ops tune
hyperparameters for a `model_type`/`sklearn_class` YOU specify -- that's
the same thing `GridSearchCV`/`RandomizedSearchCV` already do, just
YAML-wrapped. This component is the actual missing piece: give it a
DataFrame + target column, and it searches ACROSS model families
(LightGBM, XGBoost, random forest, extra trees, linear models, ...) via
FLAML and picks the winner -- almost no config required.

Caching, not "always search": a full search is expensive (many model
fits across a time budget) and wasteful to repeat on every materialize
when the data hasn't meaningfully changed. After the first full search,
the winning recipe (which estimator, which hyperparameters) is persisted
to `state_path` (any fsspec path -- local or cloud). Every subsequent
run reads that recipe back and does a single cheap refit against it
(confirmed live: ~0.08s vs ~8s for a full search, same result) instead
of re-searching from scratch. Set `refresh_search: true` to force a
fresh search (e.g. on a schedule, or after a known data/schema change),
or `max_state_age_hours` to auto-expire the cache after a given age.

Non-numeric feature columns are auto-label-encoded (a mechanical
necessity for several of FLAML's estimator families, not a modeling
decision) -- deeper preprocessing (scaling, imputation, custom
encoding) is `ml_pipeline`'s job; feed its output into this component
if you need that first.

Requires `flaml[automl]` (`pip install "flaml[automl]"` -- the bare
`flaml` package does NOT include AutoML functionality, only FLAML's
other tuning library). On macOS, also requires the OpenMP runtime
(`brew install libomp`) for the xgboost/lightgbm backends FLAML uses
internally -- confirmed live, `flaml.automl` fails to import without it.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Union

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
    Output,
    Resolvable,
    asset,
)
from pydantic import ConfigDict, Field


def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource that exposes .get_engine() (SQLAlchemy)
    OR .get_connection() (DB-API), or a bare SQLAlchemy engine built from
    `database_url_env_var` when no Dagster resource is registered. Same
    helper, same contract, as every other dual-ingestion component in this
    repo (e.g. logistic_regression_model, churn_prediction)."""
    sql = source_config["sql"]
    resource_key = source_config.get("resource_key")
    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return pd.read_sql(sql, resource.get_engine())
        if hasattr(resource, "get_connection"):
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        if hasattr(resource, "get_client"):
            # "get_client" means something different per vendor -- there's no
            # universal calling convention, so dispatch on the CLIENT's own
            # shape rather than assume one. Verified against the real APIs,
            # not guessed:
            client = resource.get_client()
            if hasattr(client, "query"):
                # BigQuery (google.cloud.bigquery.Client): .query(sql) returns
                # a QueryJob; .to_dataframe() blocks until done and returns a
                # pandas DataFrame directly -- no .result() call needed first.
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
                # Redshift Data API (dagster_aws RedshiftClient):
                # execute_query(sql, fetch_results=True) returns bare
                # List[Tuple] with NO column names attached -- a
                # RealDictCursor factory is required to get dict rows a
                # DataFrame can use with correct column names.
                try:
                    from psycopg2.extras import RealDictCursor
                    rows = client.execute_query(sql, fetch_results=True, cursor_factory=RealDictCursor)
                except ImportError:
                    rows = client.execute_query(sql, fetch_results=True)
                return pd.DataFrame([dict(r) for r in (rows or [])])
            raise ValueError(
                f"resource {resource_key!r}'s get_client() returned {type(client).__name__}, "
                "which this helper doesn't know how to query (no .query()/.to_dataframe() "
                "or .execute_query() method found). Add a dispatch branch for it."
            )
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy), "
            f".get_connection() (DBAPI), or .get_client() (vendor client); got {type(resource).__name__}"
        )
    env_var = source_config.get("database_url_env_var")
    if env_var:
        import os
        from sqlalchemy import create_engine
        url = os.environ.get(env_var, "")
        if not url:
            raise ValueError(f"database_url_env_var {env_var!r} is unset")
        return pd.read_sql(sql, create_engine(url))
    raise ValueError("source requires 'resource_key' OR 'database_url_env_var'")


def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.
    Canonical implementation — copied as-is per FIELD_CONVENTIONS.md."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, DynamicPartitionsDefinition,
    )
    if not partition_type:
        return None
    _values = [v.strip() for v in (partition_values or "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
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
            raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _load_state(state_path: str) -> Optional[Dict[str, Any]]:
    """Read the cached AutoML recipe (fsspec path -- local or cloud). None
    if it doesn't exist yet (first run)."""
    import fsspec
    try:
        with fsspec.open(state_path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def _save_state(state_path: str, state: Dict[str, Any]) -> None:
    import fsspec
    with fsspec.open(state_path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


def _state_age_hours(state: Dict[str, Any]) -> Optional[float]:
    created_at = state.get("created_at")
    if not created_at:
        return None
    try:
        created = datetime.fromisoformat(created_at)
    except ValueError:
        return None
    return (datetime.now(timezone.utc) - created).total_seconds() / 3600.0


def _encode_non_numeric_features(df: "pd.DataFrame", feature_columns: List[str], context) -> "pd.DataFrame":
    """Label-encode any feature column FLAML's estimators can't take raw
    (object/category dtype) -- mechanical necessity for linear-model
    estimators in FLAML's registry (tree estimators handle it natively,
    but the encoding must be uniform across the whole feature set FLAML
    receives). Not a substitute for real preprocessing -- route through
    ml_pipeline first if you need scaling/imputation/custom encoding."""
    from sklearn.preprocessing import LabelEncoder
    out = df.copy()
    encoded_cols = []
    for col in feature_columns:
        if not pd.api.types.is_numeric_dtype(out[col]):
            out[col] = LabelEncoder().fit_transform(out[col].astype(str))
            encoded_cols.append(col)
    if encoded_cols:
        context.log.info(f"automl_asset: label-encoded non-numeric feature columns: {encoded_cols}")
    return out


def _usable_estimators(wanted: Optional[List[str]], context) -> Optional[List[str]]:
    """LightGBM needs the computer's own OpenMP library, which a slim container (Dagster+ Serverless, for one) doesn't have.
    There the search goes on with the other estimators. Call this before flaml is imported: it brings LightGBM in itself."""
    try:
        import lightgbm  # noqa: F401
        return wanted
    except (ImportError, OSError) as e:
        sys.modules["lightgbm"] = None  # flaml then takes it as not installed
        usable = [n for n in wanted or ["rf", "xgboost", "extra_tree", "xgb_limitdepth"] if n != "lgbm"]
        if not usable:
            raise RuntimeError(f"estimator_list asks for lgbm only, and LightGBM can't be loaded here: {e}") from e
        context.log.warning(f"automl_asset: LightGBM can't be loaded here ({e}), so the search uses {', '.join(usable)}.")
        return usable


def _evaluate_holdout(model, test_df: "pd.DataFrame", target: str, features: List[str], task_type: str) -> Dict[str, float]:
    """Same metric shape as ml_pipeline's evaluate op, computed against a
    genuinely held-out split (never seen during the AutoML search)."""
    y_true = test_df[target]
    y_pred = model.predict(test_df[features])
    metrics: Dict[str, float] = {}
    if task_type == "classification":
        from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
        metrics["accuracy"] = float(accuracy_score(y_true, y_pred))
        metrics["precision"] = float(precision_score(y_true, y_pred, average="weighted", zero_division=0))
        metrics["recall"] = float(recall_score(y_true, y_pred, average="weighted", zero_division=0))
        metrics["f1"] = float(f1_score(y_true, y_pred, average="weighted", zero_division=0))
    else:
        from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
        metrics["mae"] = float(mean_absolute_error(y_true, y_pred))
        mse = float(mean_squared_error(y_true, y_pred))
        metrics["mse"] = mse
        metrics["rmse"] = mse ** 0.5
        metrics["r2"] = float(r2_score(y_true, y_pred))
    return metrics


def _confusion_matrix_metadata(y_true, y_pred) -> Dict[str, Any]:
    """Classification only. JSON-shaped ({labels, matrix}) rather than a
    markdown table -- a builder UI can render this as a real heatmap; a
    markdown table can only ever be text. Labels are stringified (values
    can be numpy int64/bool/etc., none of which survive JSON as-is) and
    explicitly sorted so row/column order is deterministic across runs
    rather than whatever set-iteration order Python happens to produce."""
    from sklearn.metrics import confusion_matrix
    labels = sorted({str(v) for v in y_true} | {str(v) for v in y_pred})
    y_true_str = [str(v) for v in y_true]
    y_pred_str = [str(v) for v in y_pred]
    matrix = confusion_matrix(y_true_str, y_pred_str, labels=labels)
    return {"labels": labels, "matrix": matrix.tolist()}


def _feature_importance_metadata(
    model, test_df: "pd.DataFrame", target: str, features: List[str], task_type: str, random_state: int,
) -> Dict[str, Any]:
    """Permutation importance rather than a model-specific attribute
    (.feature_importances_ / .coef_) on purpose: FLAML can hand back any of
    a dozen+ estimator types depending on what won the search, and not all
    of them expose the same attribute (or any -- e.g. KNN has neither).
    Permutation importance only needs .predict(), which every one of
    FLAML's estimators (and the AutoML wrapper itself) has, so this works
    identically regardless of which model actually won. Computed against
    the SAME held-out test split _evaluate_holdout already uses -- never
    training data, which would overstate importance for anything prone to
    memorizing it."""
    from sklearn.inspection import permutation_importance
    scoring = "accuracy" if task_type == "classification" else "r2"
    result = permutation_importance(
        model, test_df[features], test_df[target],
        n_repeats=5, random_state=random_state, scoring=scoring,
    )
    order = sorted(range(len(features)), key=lambda i: result.importances_mean[i], reverse=True)
    return {
        "feature": [features[i] for i in order],
        "importance_mean": [round(float(result.importances_mean[i]), 5) for i in order],
        "importance_std": [round(float(result.importances_std[i]), 5) for i in order],
    }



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


class AutoMLAssetComponent(Component, Model, Resolvable):
    """Real AutoML for tabular data: searches across model families via
    FLAML, caches the winning recipe, and does a cheap refit against that
    cached recipe on every subsequent run instead of re-searching.

    Example:

        ```yaml
        type: dagster_community_components.AutoMLAssetComponent
        attributes:
          asset_name: wine_quality_automl
          upstream_asset_key: wine_features
          target_column: quality
          task_type: classification
          state_path: /tmp/automl_state/wine_quality.json
          time_budget_seconds: 60
        ```

    First materialize: full FLAML search (up to `time_budget_seconds`),
    winning recipe cached to `state_path`. Every materialize after that:
    reads the cached recipe, refits in a fraction of a second, no new
    search. Set `refresh_search: true` (one-off) or `max_state_age_hours`
    (automatic) to force a fresh search.
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )

    target_column: str = Field(description="Column to predict")
    feature_columns: Optional[List[str]] = Field(
        default=None,
        description="Feature columns to train on. Defaults to every column except target_column. Non-numeric columns are auto-label-encoded (see module docstring).",
    )
    task_type: str = Field(description="'classification' or 'regression'")

    state_path: str = Field(
        description="fsspec path (local or cloud -- s3://, gs://, etc.) where the winning AutoML recipe is cached between runs. Required -- this is what makes repeated materializes cheap instead of always re-searching."
    )
    refresh_search: bool = Field(
        default=False,
        description="Force a full fresh search even if a cached recipe exists at state_path (and overwrite it with the new result). Use for a one-off re-tune; for automatic periodic re-tuning use max_state_age_hours instead.",
    )
    max_state_age_hours: Optional[float] = Field(
        default=None,
        description="If the cached recipe is older than this, treat it as stale and run a fresh full search instead of a cheap refit. None (default) never auto-expires the cache.",
    )

    time_budget_seconds: int = Field(
        default=60,
        ge=1,
        description="Wall-clock budget for a full search (ignored for a cached cheap refit, which always takes well under a second regardless of this value).",
    )
    estimator_list: Optional[List[str]] = Field(
        default=None,
        description="Restrict the search to these FLAML estimator names (e.g. ['lgbm', 'rf', 'xgboost']). None (default) lets FLAML choose from its full built-in set for the task type.",
    )
    metric: Optional[str] = Field(
        default=None,
        description="FLAML search metric (e.g. 'accuracy', 'f1', 'r2', 'rmse'). None (default) uses FLAML's own default for task_type.",
    )

    test_size: float = Field(default=0.2, gt=0.0, lt=1.0, description="Held-out fraction for the honest evaluation metrics in output metadata (never used for the search itself).")
    random_state: int = Field(default=42, description="Random seed for the train/test split and FLAML's own internal splits.")

    output_column: str = Field(default="predicted", description="Column to write predictions into (on ALL input rows, using the final fitted model).")
    model_output_path: Optional[str] = Field(
        default=None,
        description="Optional fsspec path to also persist the final fitted model via joblib (e.g. for use outside this asset). None (default) skips this.",
    )

    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners — list of team names or email addresses.")

    include_preview_metadata: bool = Field(default=False, description="Include a preview of the output data in metadata.")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows to include in the preview metadata when include_preview_metadata is True.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'/'weekly'/'monthly'/'hourly'/'static'/'dynamic'/None.")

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
            "materializes an entire backfill range in one run (the row-filter "
            "logic below already handles a multi-partition range correctly). "
            "'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    partition_start: Optional[str] = Field(default=None, description="Partition start date (ISO), required for time-based types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitioning.")

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Auto ML Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if self.task_type not in ("classification", "regression"):
            raise ValueError(f"AutoMLAssetComponent: task_type must be 'classification' or 'regression', got {self.task_type!r}.")
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("AutoMLAssetComponent: set exactly one of `upstream_asset_key` or `source`.")

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        source_cfg = self.source
        target_column = self.target_column
        feature_columns = self.feature_columns
        task_type = self.task_type
        state_path = self.state_path
        refresh_search = self.refresh_search
        max_state_age_hours = self.max_state_age_hours
        time_budget_seconds = self.time_budget_seconds
        metric = self.metric
        test_size = self.test_size
        random_state = self.random_state
        output_column = self.output_column
        model_output_path = self.model_output_path
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        _asset_kwargs: Dict[str, Any] = dict(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"AutoML ({task_type}) predicting {target_column} via FLAML, with cached-recipe cheap refits.",
            group_name=self.group_name,
            kinds={"sklearn", "ml", "automl"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        if upstream_asset_key:
            _asset_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}
        if source_cfg and source_cfg.get("resource_key"):
            _asset_kwargs["required_resource_keys"] = {source_cfg["resource_key"]}

        @asset(**_asset_kwargs)
        def _asset(context: AssetExecutionContext, **kwargs):
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = _ingest_warehouse_query(source_cfg, context)
            # Defensive Output/MaterializeResult unwrap -- same convention
            # as every other component in this repo.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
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

            if target_column not in upstream.columns:
                raise ValueError(f"target_column={target_column!r} not in upstream: {list(upstream.columns)}")
            _features = feature_columns or [c for c in upstream.columns if c != target_column]
            missing = [c for c in _features if c not in upstream.columns]
            if missing:
                raise ValueError(f"feature_columns not in upstream: {missing}")

            estimator_list = _usable_estimators(self.estimator_list, context)
            try:
                from flaml import AutoML
            except ImportError:
                raise ImportError(
                    "AutoML requires flaml[automl]: pip install \"flaml[automl]\" "
                    "(the bare flaml package does NOT include AutoML functionality)"
                )
            from sklearn.model_selection import train_test_split

            df = upstream.copy().reset_index(drop=True)
            df = _encode_non_numeric_features(df, _features, context)

            # Learn only from rows that have an answer. The others get a prediction like every row does.
            _answers = df[target_column]
            _has_answer = _answers.notna()
            if not pd.api.types.is_numeric_dtype(_answers):
                _has_answer &= _answers.astype(str).str.strip() != ""
            known_df = df[_has_answer]
            if len(known_df) < 10:
                raise ValueError(
                    f"{len(known_df)} of the {len(df)} rows have a value in {target_column!r}. It takes at least 10 to learn from, "
                    "and a hundred or more to predict well."
                )
            if len(known_df) < len(df):
                context.log.info(f"automl_asset: learning from the {len(known_df)} rows with a value in {target_column!r}; {len(df) - len(known_df)} have none.")

            stratify = known_df[target_column] if task_type == "classification" else None
            if stratify is not None and stratify.value_counts().min() < 2:
                context.log.info("automl_asset: an answer that occurs once can't be in both parts, so the held-out rows are picked without balancing the answers.")
                stratify = None
            train_df, test_df = train_test_split(
                known_df, test_size=test_size, random_state=random_state, stratify=stratify,
            )

            cached_state = None if refresh_search else _load_state(state_path)
            is_stale = False
            if cached_state is not None and max_state_age_hours is not None:
                age = _state_age_hours(cached_state)
                is_stale = age is None or age > max_state_age_hours

            cached_estimator_available = (
                cached_state is not None
                and not is_stale
                and (estimator_list is None or cached_state.get("best_estimator") in estimator_list)
            )

            automl = AutoML()
            fit_kwargs: Dict[str, Any] = dict(
                X_train=train_df[_features],
                y_train=train_df[target_column],
                task=task_type,
                metric=metric,
                verbose=0,
            )

            t0 = time.time()
            if cached_estimator_available:
                context.log.info(f"automl_asset: cached recipe found at {state_path!r} -- cheap refit, no search.")
                fit_kwargs.update(
                    time_budget=3600,  # generous ceiling; max_iter=1 stops it almost immediately
                    estimator_list=[cached_state["best_estimator"]],
                    starting_points={cached_state["best_estimator"]: [cached_state["best_config"]]},
                    max_iter=1,
                )
                search_mode = "cached_refit"
            else:
                if cached_state is not None and not cached_estimator_available:
                    reason = "stale (max_state_age_hours exceeded)" if is_stale else "cached estimator excluded by estimator_list"
                    context.log.info(f"automl_asset: cached recipe at {state_path!r} ignored ({reason}) -- running a full search.")
                else:
                    context.log.info(f"automl_asset: no cached recipe at {state_path!r} -- running a full search (time_budget_seconds={time_budget_seconds}).")
                fit_kwargs.update(time_budget=time_budget_seconds, estimator_list=estimator_list)
                search_mode = "full_search"

            automl.fit(**fit_kwargs)
            elapsed = time.time() - t0

            if search_mode == "full_search":
                new_state = {
                    "best_estimator": automl.best_estimator,
                    "best_config": automl.best_config,
                    "task_type": task_type,
                    "metric": metric,
                    "best_loss": float(automl.best_loss),
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
                _save_state(state_path, new_state)
                context.log.info(f"automl_asset: search complete in {elapsed:.1f}s -- best_estimator={automl.best_estimator!r}, cached to {state_path!r}.")
            else:
                context.log.info(f"automl_asset: cached refit complete in {elapsed:.2f}s -- estimator={automl.best_estimator!r}.")

            holdout_metrics = _evaluate_holdout(automl, test_df, target_column, _features, task_type)

            confusion_matrix_data: Optional[Dict[str, Any]] = None
            if task_type == "classification":
                try:
                    confusion_matrix_data = _confusion_matrix_metadata(
                        test_df[target_column], automl.predict(test_df[_features]),
                    )
                except Exception as e:
                    context.log.warning(f"automl_asset: confusion matrix computation failed: {e}")

            feature_importance_data: Optional[Dict[str, Any]] = None
            try:
                feature_importance_data = _feature_importance_metadata(
                    automl, test_df, target_column, _features, task_type, random_state,
                )
            except Exception as e:
                context.log.warning(f"automl_asset: feature importance computation failed: {e}")

            _predicted = automl.predict(df[_features])
            # The table as it came in, and not with its words turned into numbers for the model.
            df = upstream.copy().reset_index(drop=True)
            df[output_column] = _predicted

            if model_output_path:
                import joblib
                import fsspec
                with fsspec.open(model_output_path, "wb") as f:
                    joblib.dump(automl.model.estimator, f)
                context.log.info(f"automl_asset: fitted model persisted to {model_output_path!r}.")

            from dagster import TableSchema, TableColumn
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            metadata: Dict[str, Any] = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
                "rows": MetadataValue.int(len(df)),
                "rows_with_an_answer": MetadataValue.int(len(known_df)),
                "search_mode": MetadataValue.text(search_mode),
                "best_estimator": MetadataValue.text(automl.best_estimator or ""),
                "best_config": MetadataValue.json(automl.best_config or {}),
                "search_time_seconds": MetadataValue.float(round(elapsed, 3)),
                "state_path": MetadataValue.path(state_path),
            }
            for k, v in holdout_metrics.items():
                metadata[f"holdout_{k}"] = MetadataValue.float(round(v, 4))
            if confusion_matrix_data is not None:
                metadata["confusion_matrix"] = MetadataValue.json(confusion_matrix_data)
            if feature_importance_data is not None:
                metadata["feature_importance"] = MetadataValue.json(feature_importance_data)
            if include_preview and len(df) > 0:
                try:
                    _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                    metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False) or "")
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")
            return Output(value=df, metadata=metadata)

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
