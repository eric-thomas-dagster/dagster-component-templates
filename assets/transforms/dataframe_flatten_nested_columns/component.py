"""DataframeFlattenNestedColumnsComponent — JSON-stringify dict/list columns.

Many DataFrame sinks (BigQuery `load_table_from_dataframe`, Snowflake's pandas
writer, plain CSV writers) can't infer a column type for object-dtype columns
holding nested dicts/lists. This component is the standard fix: walk each row
of an upstream DataFrame, find columns whose values are dicts or lists, and
JSON-encode those values to strings.

Common chain:
  cloud_logging_query_asset → dataframe_flatten_nested_columns → dataframe_to_bigquery

Configurable scopes:
  - `columns`: explicit allowlist. Default: every object-dtype column with at
    least one dict/list value.
  - `exclude_columns`: skip these even if they contain dicts/lists.
"""

from typing import Annotated, Any, Dict, List, Literal, Optional, Union

import json
import pandas as pd

from dagster import (
    BackfillPolicy,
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
from pydantic import BeforeValidator, Field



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


class DataframeFlattenNestedColumnsComponent(Component, Model, Resolvable):
    """JSON-stringify dict / list values in selected DataFrame columns."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame asset key.. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )

    expand: bool = Field(
        default=True,
        description=(
            "If True (default), nested dict values are expanded into new "
            "columns via pandas.json_normalize — e.g. row with `properties: "
            "{mag: 3.4}` becomes new columns `properties.mag` (or `mag` if "
            "strip_prefix=True). If False, nested dicts/lists are just "
            "JSON-serialized in place (legacy behavior)."
        ),
    )
    separator: str = Field(
        default=".",
        description="Separator used between parent/child keys when expand=True (e.g. '.', '_').",
    )
    strip_prefix: bool = Field(
        default=False,
        description=(
            "When expand=True, drop the parent column name from expanded "
            "columns. E.g. `properties.mag` becomes `mag`. Useful when you "
            "only care about the innermost fields."
        ),
    )
    expand_arrays: bool = Field(
        default=False,
        description=(
            "When expand=True, ALSO split lists-of-primitives into indexed "
            "columns. E.g. `coordinates: [lon, lat, depth]` becomes columns "
            "`coordinates.0`, `coordinates.1`, `coordinates.2` (or without "
            "prefix if strip_prefix=True). Handy for GeoJSON coordinate arrays. "
            "Only splits when every non-null value in the column is a list AND "
            "the elements are primitives (not dicts)."
        ),
    )
    expand_document_arrays: bool = Field(
        default=False,
        description=(
            "With expand=True and expand_arrays=True, ALSO index lists of documents "
            "(and lists of lists) as dotted paths: every "
            "nested dict key and 0-based list position at any depth becomes one column, "
            "e.g. `Revisions: [{Applications: [{FileName: a}]}]` -> "
            "`Revisions.0.Applications.0.FileName`. The new columns take the source "
            "column's place, in first-seen order across rows; rows without a path get "
            "null. Honors separator and strip_prefix; array_label_map does not apply "
            "to these columns. Default false: lists of documents are JSON-serialized."
        ),
    )
    array_label_map: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description=(
            "Optional per-column labels for the indexed array columns. "
            "E.g. `{coordinates: [lon, lat, depth]}` names them "
            "`coordinates.lon`, `coordinates.lat`, `coordinates.depth` (or "
            "just `lon`/`lat`/`depth` with strip_prefix=True). If missing, "
            "positional integer indices are used (or `l.<index>` instead of "
            "bare `.<index>` when `list_index_style: l_prefix`)."
        ),
    )
    list_index_style: Literal["bare", "l_prefix"] = Field(
        default="bare",
        description=(
            "How auto-generated array-index column labels are written. 'bare' "
            "(default, unchanged): bare integers (`coordinates.0`, `coordinates.1`). "
            "'l_prefix': a literal `l` segment before the index "
            "(`coordinates.l.0`, `coordinates.l.1`), the naming StreamSets' Field "
            "Flattener uses for list elements. Ignored for any column with an "
            "explicit `array_label_map` entry (those names always win)."
        ),
    )
    streamsets_list_index_naming: bool = Field(
        default=False,
        description="Deprecated alias: true means `list_index_style: l_prefix` (kept so existing YAML loads). Use `list_index_style`.",
    )

    columns: Optional[_StrList] = Field(
        default=None,
        description="Explicit columns to flatten. Default: every column with at least one dict/list value.",
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description="Skip these columns even if they contain dicts/lists.",
    )

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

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
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="before")
    @classmethod
    def _deprecated_option_names(cls, data):
        # `streamsets_list_index_naming: true` (already released) is `list_index_style: l_prefix`.
        if isinstance(data, dict) and data.get("streamsets_list_index_naming") in (True, "true", "True") and not data.get("list_index_style"):
            data = {**data, "list_index_style": "l_prefix"}
        return data

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe Flatten Nested Columns', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("DataframeFlattenNestedColumnsComponent: set exactly one of `upstream_asset_key` or `source`.")
        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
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

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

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
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key) if self.upstream_asset_key else None
        explicit_cols = self.columns
        exclude = set(self.exclude_columns or [])

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or "Flatten nested dict/list columns to JSON strings.",
            group_name=self.group_name,
            kinds={"pandas"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins=({"upstream": AssetIn(key=upstream_key)} if upstream_key else None),
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key")) else None),
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _asset(context: AssetExecutionContext, **kwargs):
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = _ingest_warehouse_query(self.source, context)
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
            df = upstream.copy()

            if explicit_cols is not None:
                target_cols = [c for c in explicit_cols if c in df.columns]
            else:
                target_cols = [
                    c for c in df.columns
                    if c not in exclude
                    and df[c].dtype == object
                    and bool(df[c].apply(lambda v: isinstance(v, (dict, list))).any())
                ]

            flattened: List[str] = []
            new_columns: List[str] = []

            if self.expand:
                # Real flatten via pd.json_normalize on each nested column.
                # Rows without a dict value in that column keep NaN.
                sep = self.separator or "."
                _label_map = self.array_label_map or {}
                _l_prefix_naming = self.list_index_style == "l_prefix"
                if self.expand_arrays and self.expand_document_arrays:
                    # Full dotted-path flatten: dicts AND lists (of documents too)
                    # at every depth, columns inserted where the source column was.
                    def _walk(prefix, value, out):
                        if isinstance(value, (dict, list)) and value:
                            items = value.items() if isinstance(value, dict) else enumerate(value)
                            for _k, _v in items:
                                _walk(f"{prefix}{sep}{_k}" if prefix else str(_k), _v, out)
                        else:
                            out[prefix] = value

                    for col in list(target_cols):
                        if col in exclude:
                            continue
                        _rows = []
                        for _v in df[col].tolist():
                            _o = {}
                            if isinstance(_v, (dict, list)):
                                _walk("" if self.strip_prefix else str(col), _v, _o)
                            elif not self.strip_prefix and not pd.isna(_v):
                                _o[str(col)] = _v
                            _rows.append(_o)
                        _flat = pd.DataFrame(_rows, index=df.index)
                        _flat = _flat.astype(object).where(_flat.notna(), None)
                        _pos = list(df.columns).index(col)
                        _rest = df.drop(columns=[col])
                        _rest = _rest.drop(columns=[_c for _c in _flat.columns if _c in _rest.columns])
                        _pos = min(_pos, len(_rest.columns))
                        df = pd.concat(
                            [_rest.iloc[:, :_pos], _flat, _rest.iloc[:, _pos:]], axis=1
                        )
                        flattened.append(col)
                        new_columns.extend([_c for _c in _flat.columns if _c != col])
                    target_cols = []
                for col in target_cols:
                    if col in exclude:
                        continue
                    _series = df[col]
                    _dict_mask = _series.apply(lambda v: isinstance(v, dict))
                    _list_mask = _series.apply(lambda v: isinstance(v, list))

                    if not bool(_dict_mask.any()):
                        # No dict values in this column. Two options:
                        #  1. expand_arrays=True + list-of-primitives → split
                        #     into indexed columns (coordinates → .0/.1/.2 or
                        #     .lon/.lat/.depth via array_label_map).
                        #  2. otherwise → JSON-serialize (legacy behavior).
                        _is_primitives = (
                            self.expand_arrays and bool(_list_mask.any())
                            and _series.apply(lambda v: v if isinstance(v, list) else [])
                                .apply(lambda lst: all(
                                    not isinstance(x, (dict, list)) for x in (lst or [])
                                ))
                                .all()
                        )
                        if _is_primitives:
                            _lists = _series.apply(lambda v: v if isinstance(v, list) else []).tolist()
                            _max_len = max((len(x) for x in _lists), default=0)
                            _labels = _label_map.get(col) or []
                            _cols_to_add = {}
                            for _i in range(_max_len):
                                _key = _labels[_i] if _i < len(_labels) else (f"l{sep}{_i}" if _l_prefix_naming else str(_i))
                                _name = _key if self.strip_prefix else f"{col}{sep}{_key}"
                                _cols_to_add[_name] = [
                                    (lst[_i] if isinstance(lst, list) and _i < len(lst) else None)
                                    for lst in _lists
                                ]
                            df = df.drop(columns=[col])
                            for _name, _vals in _cols_to_add.items():
                                if _name in df.columns:
                                    df = df.drop(columns=[_name])
                                df[_name] = _vals
                            flattened.append(col)
                            new_columns.extend(_cols_to_add.keys())
                            continue

                        # Fallback: JSON-serialize lists in place.
                        df[col] = _series.apply(
                            lambda v: json.dumps(v, default=str) if isinstance(v, list) else v
                        )
                        flattened.append(col)
                        continue

                    _normalized = pd.json_normalize(
                        _series.apply(lambda v: v if isinstance(v, dict) else {}).tolist(), sep=sep
                    )
                    _normalized.index = df.index
                    # Column name policy: `<col><sep><subkey>` OR strip parent.
                    if self.strip_prefix:
                        _normalized.columns = [str(_c) for _c in _normalized.columns]
                    else:
                        _normalized.columns = [f"{col}{sep}{_c}" for _c in _normalized.columns]
                    # Drop source col and merge in normalized. If any name
                    # collision, drop the pre-existing one (from df).
                    df = df.drop(columns=[col])
                    _dupes = [_c for _c in _normalized.columns if _c in df.columns]
                    if _dupes:
                        df = df.drop(columns=_dupes)
                    df = pd.concat([df, _normalized], axis=1)
                    flattened.append(col)
                    new_columns.extend(_normalized.columns.tolist())

                # Second pass: after json_normalize creates NEW nested columns
                # (e.g. `geometry.coordinates` from expanding `geometry`), those
                # may still be lists-of-primitives. Re-scan and split them if
                # expand_arrays=True.
                if self.expand_arrays:
                    _pending = [
                        _c for _c in list(df.columns)
                        if _c not in exclude
                        and df[_c].dtype == object
                        and bool(df[_c].apply(lambda v: isinstance(v, list)).any())
                    ]
                    for col in _pending:
                        _series = df[col]
                        _list_mask = _series.apply(lambda v: isinstance(v, list))
                        _is_primitives = (
                            _series.apply(lambda v: v if isinstance(v, list) else [])
                            .apply(lambda lst: all(
                                not isinstance(x, (dict, list)) for x in (lst or [])
                            ))
                            .all()
                        )
                        if not _is_primitives:
                            continue
                        _lists = _series.apply(lambda v: v if isinstance(v, list) else []).tolist()
                        _max_len = max((len(x) for x in _lists), default=0)
                        if _max_len == 0:
                            continue
                        # array_label_map lookup — try the FULL column name first
                        # (e.g. "geometry.coordinates") AND the trailing suffix
                        # ("coordinates") for convenience.
                        _labels = _label_map.get(col) or _label_map.get(col.rsplit(sep, 1)[-1]) or []
                        _cols_to_add = {}
                        for _i in range(_max_len):
                            _key = _labels[_i] if _i < len(_labels) else (f"l{sep}{_i}" if _l_prefix_naming else str(_i))
                            _name = _key if self.strip_prefix else f"{col}{sep}{_key}"
                            _cols_to_add[_name] = [
                                (lst[_i] if isinstance(lst, list) and _i < len(lst) else None)
                                for lst in _lists
                            ]
                        df = df.drop(columns=[col])
                        for _name, _vals in _cols_to_add.items():
                            if _name in df.columns:
                                df = df.drop(columns=[_name])
                            df[_name] = _vals
                        flattened.append(col)
                        new_columns.extend(_cols_to_add.keys())
            else:
                for col in target_cols:
                    if col in exclude:
                        continue
                    df[col] = df[col].apply(
                        lambda v: json.dumps(v, default=str) if isinstance(v, (dict, list)) else v
                    )
                    flattened.append(col)

            return Output(
                value=df,
                metadata={
                    "rows":              MetadataValue.int(len(df)),
                    "columns_flattened": MetadataValue.json(flattened),
                    "new_columns":       MetadataValue.json(new_columns),
                    "columns_untouched": MetadataValue.json([c for c in df.columns if c not in new_columns]),
                    "preview":           MetadataValue.md(df.head(5).to_markdown(index=False) or ""),
                },
            )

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
