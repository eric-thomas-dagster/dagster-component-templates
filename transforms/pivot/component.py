"""PivotComponent.

Pivot a DataFrame from long to wide — rotate row values into column headers with a chosen aggregation.
"""

import os
from typing import Any, Dict, Literal, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import Field



def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource that exposes .get_engine()
    (SQLAlchemy), .get_connection() (DBAPI), or .get_client() (vendor
    client -- dispatched by the client's own shape since "get_client" means
    something different per vendor: BigQuery's .query(sql).to_dataframe(),
    Redshift's .execute_query(sql, fetch_results=True, cursor_factory=
    RealDictCursor)), or a bare SQLAlchemy engine built from
    `database_url_env_var` when no Dagster resource is registered. Same
    helper, same contract, as every other dual-ingestion component in this
    repo (e.g. automl_asset, logistic_regression_model, churn_prediction)."""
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
            client = resource.get_client()
            if hasattr(client, "query"):
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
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


class PivotComponent(dg.Component, dg.Model, dg.Resolvable):
    """Pivot a DataFrame from long to wide — rotate row values into column headers with a chosen aggregation."""

    asset_name: str = Field(description="Dagster asset name")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame asset key. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )

    dry_run: bool = Field(
        default=False,
        description=(
            "Pivot is pure pandas, so with an upstream_asset_key the transform runs normally (it has no DB or file side effects) and only records dry_run: true metadata. With `source`, the query is logged and not run -- no resource is looked up, no engine is created, the source's database_url_env_var is never read -- and the pivot runs on an empty frame with the index/pivot/value columns."
        ),
    )
    index_columns: list = Field(description="Columns that stay as rows (group keys)")
    pivot_column: Union[str, int] = Field(description="Column whose values become new column headers")
    value_column: Optional[Union[str, int]] = Field(
        default=None, description="Column whose values fill the pivoted cells. Required unless `value_columns` is set."
    )
    agg_func: str = Field(default="sum", description="Aggregation when (index, pivot) collides: sum | mean | count | min | max | first | last")
    fill_value: Optional[float] = Field(default=None, description="Fill NaN cells with this value")
    column_prefix: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Optional prefix prepended to each pivoted column name. Useful when "
            "the pivot's aggregation context should be visible in the column "
            "(e.g. prefix='Avg_' → pivoted 'Speed'/'Acceleration' become "
            "'Avg_Speed'/'Avg_Acceleration'). Superseded by `column_naming_pattern` when set."
        ),
    )
    value_columns: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Pivot several value columns at once (ADF Mapping Data Flow's multi-column pivot): "
            "[{column: <col>, agg_func: <sum|mean|...>, alias: <name used for $V>}, ...]. "
            "Overrides `value_column`/`agg_func` when set."
        ),
    )
    pivot_values: Optional[List[str]] = Field(
        default=None,
        description=(
            "Explicit list of pivot_column values to pivot on (ADF's 'listed values'), instead "
            "of auto-discovering every distinct value present. Rows with other values are "
            "dropped; a declared value with no matching rows this run still gets an output "
            "column (filled with fill_value), making the output's column set stable across runs."
        ),
    )
    on_unlisted: Literal["drop", "fail"] = Field(
        default="drop",
        description=(
            "What to do with a row whose pivot_column value is not in `pivot_values` (only used "
            "when pivot_values is set). 'drop' (default) drops it; 'fail' fails the run, naming "
            "the unlisted values -- SSIS Pivot with PassThroughUnmatchedPivotKeys = false."
        ),
    )
    on_duplicate: Literal["aggregate", "fail"] = Field(
        default="aggregate",
        description=(
            "What to do when two rows share the same index_columns + pivot_column value. "
            "'aggregate' (default) combines them with agg_func; 'fail' fails the run, naming the "
            "first duplicate keys -- SSIS Pivot, which rejects a duplicate set key + pivot key."
        ),
    )
    column_naming_pattern: Optional[str] = Field(
        default=None,
        description=(
            "ADF-style column naming pattern using $V (value column name/alias) and $N (pivot "
            "key value), e.g. '$V$N' or '$N_$V'. Takes precedence over `column_prefix`."
        ),
    )

    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="transforms")
    deps: Optional[list[str]] = Field(default=None)
    owners: Optional[list[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[list[str]] = Field(default=None)
    include_preview_metadata: bool = Field(default=True)
    preview_rows: int = Field(default=20)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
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

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds', 'pivot_values'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Pivot', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("PivotComponent: set exactly one of `upstream_asset_key` or `source`.")
        if not self.value_column and not self.value_columns:
            raise ValueError("PivotComponent: set `value_column` or `value_columns`.")
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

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

        _self = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or "Pivot a DataFrame from long to wide — rotate row values into column headers with a chosen aggregation.",
            group_name=self.group_name,
            kinds=set(self.kinds or ['pivot']),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            ins=({"df": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else None),
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key") and not self.dry_run) else None),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext, **kwargs) -> pd.DataFrame:
            df = kwargs.get("df")
            if _self.dry_run:
                context.add_output_metadata({"dry_run": dg.MetadataValue.bool(True)})
            if df is None and _self.dry_run:
                context.log.info(f"[dry_run] would run source query: {(_self.source or {}).get('sql')}")
                _vcols = [s["column"] for s in _self.value_columns] if _self.value_columns else [_self.value_column]
                df = pd.DataFrame(columns=list(dict.fromkeys(list(_self.index_columns) + [_self.pivot_column] + _vcols)))
            elif df is None:
                df = _ingest_warehouse_query(_self.source, context)
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(df, dict):
                _frames = [v for v in df.values() if isinstance(v, pd.DataFrame)]
                df = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            self = _self
            _value_specs = list(self.value_columns) if self.value_columns else None
            _value_cols = [s["column"] for s in _value_specs] if _value_specs else [self.value_column]
            _required = list(self.index_columns) + [self.pivot_column] + _value_cols
            _missing = [c for c in _required if c not in df.columns]
            if _missing:
                context.log.warning(
                    f"pivot: columns {_missing} not present in upstream "
                    f"(have {list(df.columns)[:10]}). Returning upstream unchanged."
                )
                return df.copy()
            # Stability guards — pivot output is only as predictable as
            # its `pivot_column` values. Surface the surprises loudly so
            # downstream KeyErrors on missing pivoted columns are
            # diagnosable from the run logs.
            if len(df) == 0:
                context.log.warning(
                    f"pivot: upstream has 0 rows — output will have no "
                    f"pivoted columns. Downstream tools referencing "
                    f"`<column_prefix><value>` columns (e.g. Avg_Speed) "
                    "will hit KeyError. Check upstream chain for empty "
                    "filters / failed joins."
                )
            else:
                _pivot_values = df[self.pivot_column].dropna().unique()
                if len(_pivot_values) == 0:
                    context.log.warning(
                        f"pivot: `{self.pivot_column}` column has 0 distinct "
                        "non-null values — no pivoted columns will be emitted."
                    )
                elif len(_pivot_values) <= 1:
                    context.log.info(
                        f"pivot: `{self.pivot_column}` has only "
                        f"{len(_pivot_values)} distinct value(s) "
                        f"({list(_pivot_values)}); output will have "
                        "just that one pivoted column. Downstream tools "
                        "expecting multiple pivoted columns will fail."
                    )
                else:
                    context.log.info(
                        f"pivot: pivoting on `{self.pivot_column}` with "
                        f"{len(_pivot_values)} distinct values: "
                        f"{list(_pivot_values)[:10]}"
                        + ("..." if len(_pivot_values) > 10 else "")
                    )
            # Translate SQL-ish agg-func names → pandas vocabulary
            # (otherwise pandas raises 'avg is not a valid function').
            _AGG_ALIASES = {
                "avg": "mean", "average": "mean", "stddev": "std", "variance": "var",
                "countdistinct": "nunique", "distinct_count": "nunique",
                "concat": "first",  # pandas pivot_table can't concat; best-effort.
            }
            def _resolve_agg(name):
                return _AGG_ALIASES.get(str(name).lower(), name)

            # ADF's "listed values" -- an explicit allow-list of pivot_column values, instead
            # of auto-discovering whatever happens to be present this run. Declared values
            # with no matching rows still get an output column (reindexed in below), which is
            # what actually fixes the output-column instability the warnings above describe.
            _declared_values = [str(v) for v in self.pivot_values] if self.pivot_values else None
            if _declared_values:
                _before = len(df)
                if self.on_unlisted == "fail":
                    _unlisted = sorted(
                        {str(v) for v in df[self.pivot_column].dropna()} - set(_declared_values)
                    )
                    if _unlisted:
                        raise ValueError(
                            f"pivot: `{self.pivot_column}` has value(s) not in pivot_values "
                            f"(on_unlisted: fail): {_unlisted[:20]}"
                        )
                df = df[df[self.pivot_column].astype(str).isin(_declared_values)]
                if len(df) < _before:
                    context.log.info(
                        f"pivot: dropped {_before - len(df)} row(s) whose `{self.pivot_column}` "
                        f"value wasn't in the declared pivot_values list."
                    )

            if self.on_duplicate == "fail" and len(df):
                _key_cols = list(self.index_columns) + [self.pivot_column]
                _dup_mask = df.duplicated(subset=_key_cols, keep=False)
                if _dup_mask.any():
                    _examples = (
                        df.loc[_dup_mask, _key_cols].drop_duplicates().head(5).to_dict("records")
                    )
                    raise ValueError(
                        f"pivot: {int(_dup_mask.sum())} row(s) share the same "
                        f"{_key_cols} (on_duplicate: fail); first keys: {_examples}"
                    )

            _fill = self.fill_value if self.fill_value is not None else float("nan")

            if _value_specs:
                _alias_by_col = {s["column"]: s.get("alias", s["column"]) for s in _value_specs}
                _aggfunc_by_col = {s["column"]: _resolve_agg(s.get("agg_func", "sum")) for s in _value_specs}
                pivoted = df.pivot_table(
                    index=self.index_columns, columns=self.pivot_column,
                    values=_value_cols, aggfunc=_aggfunc_by_col, fill_value=self.fill_value,
                )
                pivoted.columns = pd.MultiIndex.from_tuples(
                    [(vc, str(pv)) for vc, pv in pivoted.columns]
                )
                if _declared_values:
                    pivoted = pivoted.reindex(
                        columns=pd.MultiIndex.from_product([_value_cols, _declared_values]),
                        fill_value=_fill,
                    )
                pattern = self.column_naming_pattern or "$V$N"
                pivoted.columns = [
                    pattern.replace("$V", str(_alias_by_col.get(vc, vc))).replace("$N", pv)
                    for vc, pv in pivoted.columns
                ]
                out = pivoted.reset_index()
            else:
                _agg = _resolve_agg(self.agg_func)
                pivoted = df.pivot_table(
                    index=self.index_columns, columns=self.pivot_column,
                    values=self.value_column, aggfunc=_agg,
                    fill_value=self.fill_value,
                )
                pivoted.columns = [str(c) for c in pivoted.columns]
                if _declared_values:
                    pivoted = pivoted.reindex(columns=_declared_values, fill_value=_fill)
                if self.column_naming_pattern:
                    pattern = self.column_naming_pattern
                    _alias = str(self.column_prefix) if self.column_prefix else str(self.value_column)
                    pivoted.columns = [
                        pattern.replace("$V", _alias).replace("$N", c) for c in pivoted.columns
                    ]
                elif self.column_prefix:
                    # Apply column_prefix to every pivoted (non-index) column so downstream
                    # tools that reference `<prefix><pivot_value>` (e.g. `Avg_Speed`) find it.
                    pivoted.columns = [f"{self.column_prefix}{c}" for c in pivoted.columns]
                out = pivoted.reset_index()

            df = out
            context.add_output_metadata({
                "dagster/row_count": dg.MetadataValue.int(len(df)),
            })
            if _self.include_preview_metadata and len(df) > 0:
                try:
                    sample = df.sample(min(_self.preview_rows, len(df))) if len(df) > _self.preview_rows * 10 else df.head(_self.preview_rows)
                    context.add_output_metadata({"preview": dg.MetadataValue.md(sample.to_markdown(index=False))})
                except Exception:
                    pass
            return df

        return dg.Definitions(assets=[_asset])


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
