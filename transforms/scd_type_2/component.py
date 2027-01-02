"""ScdType2Component.

Slowly Changing Dimension Type 2 — keep history. Detect changed rows, expire prior versions, insert new versions with effective_from / effective_to / is_current.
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


class ScdType2Component(dg.Component, dg.Model, dg.Resolvable):
    """Slowly Changing Dimension Type 2 — keep history. Detect changed rows, expire prior versions, insert new versions with effective_from / effective_to / is_current."""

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
    upstream_target_key: Optional[str] = Field(
        default=None,
        description="Existing SCD2 dimension (target) asset key. Required in mode 'dataframe'; unused in 'warehouse_merge'.",
    )
    mode: Literal["dataframe", "warehouse_merge"] = Field(
        default="dataframe",
        description=(
            "'dataframe' (default): compare the incoming DataFrame with the target DataFrame in pandas and "
            "return the new dimension. 'warehouse_merge': push the work down to the warehouse -- a MERGE "
            "expires the changed current rows of target_table, then an INSERT adds new versions for new and "
            "changed keys; no data leaves the warehouse. Needs target_table and source (the incoming rows as "
            "a SQL query, run through source.resource_key or source.database_url_env_var)."
        ),
    )
    target_table: Optional[str] = Field(
        default=None,
        description=(
            "Dimension table updated in place in mode 'warehouse_merge' (e.g. analytics.dim_customer). It "
            "must have the incoming query's columns plus effective_from_column, effective_to_column and "
            "is_current_column (boolean; TRUE/FALSE literals)."
        ),
    )
    business_key_columns: list = Field(description="Natural-key columns")
    track_columns: Optional[list] = Field(
        default=None,
        description="Columns whose changes trigger a new history row (type 2). Same as type2_columns; set one of them.",
    )
    type2_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Historical attributes (SSIS 'Historical attribute'): a change expires the current row and "
            "inserts a new version. Same as track_columns (this name wins when both are set)."
        ),
    )
    type1_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Changing attributes (SSIS 'Changing attribute', type 1): a change is written in place on the "
            "matching dimension row(s), no new version. Which rows: type1_update_scope. mode "
            "'warehouse_merge' only."
        ),
    )
    type1_update_scope: Literal["current", "all"] = Field(
        default="current",
        description=(
            "Rows a type1_columns change updates: 'current' (default) the key's current row only; 'all' "
            "every row of the key, history included (SSIS 'change all the matching records')."
        ),
    )
    fixed_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Fixed attributes (SSIS 'Fixed attribute'): the run fails, before any write, when an incoming "
            "row's value differs from the key's current row. mode 'warehouse_merge' only."
        ),
    )
    current_row_where: Optional[str] = Field(
        default=None,
        description=(
            "SQL predicate that finds a key's current row in target_table, instead of is_current_column = "
            "TRUE (SSIS CurrentRowWhere), e.g. \"{t}.end_date IS NULL\". Write {t} where the target table "
            "is referenced; the component substitutes its alias. Expiring a row must make the predicate false "
            "(it sets effective_to_column, and is_current_column when that is set). mode 'warehouse_merge' only."
        ),
    )
    end_date_is_null: bool = Field(
        default=False,
        description=(
            "Shorthand for current_row_where: \"{t}.<effective_to_column> IS NULL\" (the end-date rule). "
            "Combine with is_current_column: null when the table has no flag column. mode 'warehouse_merge' only."
        ),
    )
    merge_syntax: Literal["merge", "update"] = Field(
        default="merge",
        description=(
            "SQL used in mode 'warehouse_merge' for in-place changes: 'merge' (default) MERGE INTO; 'update' "
            "UPDATE ... WHERE EXISTS with correlated subqueries, for databases without MERGE (SQLite, MySQL); "
            "as_of_timestamp is then written as a plain string literal instead of CAST(... AS TIMESTAMP)."
        ),
    )
    effective_from_column: Optional[Union[str, int]] = Field(
        default="effective_from",
        description=(
            "Column for version start. Set null for an end-date-only table with no start-date column: no "
            "start date is written or read, and history is tracked with effective_to_column alone (plus "
            "is_current_column when set) -- a new version gets effective_to NULL, a changed row's current "
            "version is closed by setting effective_to."
        ),
    )
    effective_to_column: Union[str, int] = Field(default="effective_to", description="Column for version end (NULL for current)")
    is_current_column: Optional[Union[str, int]] = Field(
        default="is_current",
        description=(
            "Boolean flag for the current row. Set null in mode 'warehouse_merge' with current_row_where / "
            "end_date_is_null when the table has no flag column."
        ),
    )
    as_of_timestamp: Optional[str] = Field(default=None, description="ISO timestamp for the new version's effective_from (default: now UTC)")
    dry_run: bool = Field(
        default=False,
        description=(
            "Write nothing and open no connection. mode 'warehouse_merge': log the target table and the "
            "statements that would run (built from the declared business key / attribute columns, since the "
            "source query is not probed) -- no resource is looked up, no engine is created, and "
            "source.database_url_env_var is never read. mode 'dataframe': the comparison is pure pandas and runs "
            "normally; a `source` query is logged and not run (the incoming frame is empty). Output metadata "
            "includes dry_run: true."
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
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Scd Type2', editable=True)

    def _type2(self) -> List[str]:
        return [str(c) for c in (self.type2_columns or self.track_columns or [])]

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self._type2() or self.type1_columns or self.fixed_columns):
            raise ValueError("ScdType2Component: set track_columns / type2_columns (or type1_columns / fixed_columns).")
        if self.mode != "warehouse_merge":
            _wm_only = [n for n in ("type1_columns", "fixed_columns", "current_row_where") if getattr(self, n)]
            if self.end_date_is_null:
                _wm_only.append("end_date_is_null")
            if self.is_current_column is None:
                _wm_only.append("is_current_column: null")
            if _wm_only:
                raise ValueError(f"ScdType2Component: {', '.join(_wm_only)} need mode='warehouse_merge'.")
        elif self.is_current_column is None and not (self.current_row_where or self.end_date_is_null):
            raise ValueError("ScdType2Component: is_current_column: null needs current_row_where or end_date_is_null.")
        if self.mode == "warehouse_merge":
            if not self.target_table or not self.source or not self.source.get("sql"):
                raise ValueError("ScdType2Component: mode='warehouse_merge' needs target_table and source.sql.")
            if self.upstream_asset_key:
                raise ValueError("ScdType2Component: mode='warehouse_merge' reads `source`, not `upstream_asset_key`.")
        elif bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("ScdType2Component: set exactly one of `upstream_asset_key` or `source`.")
        elif not self.upstream_target_key:
            raise ValueError("ScdType2Component: mode='dataframe' needs upstream_target_key.")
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

        if self.mode == "warehouse_merge":
            return self._build_warehouse_merge_defs(retry_policy, freshness_policy, partitions_def)

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or "Slowly Changing Dimension Type 2 — keep history. Detect changed rows, expire prior versions, insert new versions with effective_from / effective_to / is_current.",
            group_name=self.group_name,
            kinds=set(self.kinds or ['scd', 'scd-2', 'dimension', 'history']),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            ins={
                **({"df": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else {}),
                "target_df": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_target_key)),
            },
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key") and not self.dry_run) else None),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext, target_df: pd.DataFrame, **kwargs) -> pd.DataFrame:
            df = kwargs.get("df")
            if _self.dry_run:
                context.add_output_metadata({"dry_run": dg.MetadataValue.bool(True)})
            if df is None and _self.dry_run:
                context.log.info(f"[dry_run] would run source query: {(_self.source or {}).get('sql')}")
                # Empty incoming frame shaped like the dimension (minus the SCD columns): every current
                # row is then kept as-is.
                _meta = {_self.effective_from_column, _self.effective_to_column, _self.is_current_column}
                df = pd.DataFrame(columns=[c for c in target_df.columns if c not in _meta])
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
            target = target_df
            import datetime as dt
            as_of = pd.Timestamp(self.as_of_timestamp) if self.as_of_timestamp else pd.Timestamp.utcnow()
            keys = self.business_key_columns
            track = self._type2()
            eff_from = self.effective_from_column  # None: end-date-only table, no start date written or read

            target = target.copy()
            df = df.copy()
            # Find current rows in target
            current = target[target[self.is_current_column] == True] if self.is_current_column in target.columns else target
            history = target[target[self.is_current_column] == False] if self.is_current_column in target.columns else target.iloc[0:0]
            # Merge incoming with current on keys
            merged = current.merge(df, on=keys, how="outer", suffixes=("_old", ""), indicator=True)

            new_versions, expired_versions, unchanged = [], [], []
            for _, row in merged.iterrows():
                if row["_merge"] == "right_only":
                    # net-new dimension key
                    new = {**{k: row[k] for k in keys}, **{c: row[c] for c in df.columns if c not in keys}}
                    if eff_from is not None:
                        new[eff_from] = as_of
                    new[self.effective_to_column] = pd.NaT
                    new[self.is_current_column] = True
                    new_versions.append(new)
                elif row["_merge"] == "left_only":
                    # row absent from incoming — keep current row as-is
                    old = {c.replace("_old", ""): row[c] for c in row.index if c.endswith("_old")}
                    old.update({k: row[k] for k in keys})
                    if eff_from is not None:
                        old[eff_from] = row.get(eff_from)
                    old[self.effective_to_column] = row.get(self.effective_to_column)
                    old[self.is_current_column] = True
                    unchanged.append(old)
                else:
                    # both — check track changes
                    changed = any(row.get(t) != row.get(f"{t}_old") for t in track if f"{t}_old" in row.index and t in row.index)
                    if changed:
                        # expire old
                        old = {c.replace("_old", ""): row[c] for c in row.index if c.endswith("_old")}
                        old.update({k: row[k] for k in keys})
                        if eff_from is not None:
                            old[eff_from] = row.get(eff_from)
                        old[self.effective_to_column] = as_of
                        old[self.is_current_column] = False
                        expired_versions.append(old)
                        # insert new
                        new = {**{k: row[k] for k in keys}, **{c: row[c] for c in df.columns if c not in keys}}
                        if eff_from is not None:
                            new[eff_from] = as_of
                        new[self.effective_to_column] = pd.NaT
                        new[self.is_current_column] = True
                        new_versions.append(new)
                    else:
                        # unchanged — keep current
                        keep = {c.replace("_old", ""): row[c] for c in row.index if c.endswith("_old")}
                        keep.update({k: row[k] for k in keys})
                        if eff_from is not None:
                            keep[eff_from] = row.get(eff_from)
                        keep[self.is_current_column] = True
                        unchanged.append(keep)

            out = pd.concat([
                history,
                pd.DataFrame(expired_versions),
                pd.DataFrame(unchanged),
                pd.DataFrame(new_versions),
            ], ignore_index=True)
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

    def _merge_statements(self, source_columns: List[str]) -> List[str]:
        """The two pushdown statements: expire changed current rows, then INSERT new versions."""
        st = self._scd_statements(source_columns)
        return [st.get("expire", ""), st["insert"]]

    def _current_pred(self, alias: str) -> str:
        if self.current_row_where:
            return "(" + self.current_row_where.replace("{t}", alias) + ")"
        if self.end_date_is_null:
            return f"{alias}.{self.effective_to_column} IS NULL"
        return f"{alias}.{self.is_current_column} = TRUE"

    def _scd_statements(self, source_columns: List[str]) -> Dict[str, str]:
        """Pushdown statements, in run order: fixed_check (a SELECT COUNT that must be 0), type1
        (in-place update), expire (type 2), insert (new keys and new versions)."""
        keys = [str(k) for k in self.business_key_columns]
        type2 = self._type2()
        type1 = [str(c) for c in (self.type1_columns or [])]
        fixed = [str(c) for c in (self.fixed_columns or [])]
        eff_from = None if self.effective_from_column is None else str(self.effective_from_column)
        eff_to = str(self.effective_to_column)
        cur = None if self.is_current_column is None else str(self.is_current_column)
        tgt = self.target_table
        src = self.source["sql"].strip().rstrip(";")
        _lit = "'" + str(self.as_of_timestamp).replace("'", "''") + "'"
        # merge_syntax 'update' targets SQLite / MySQL, which have no TIMESTAMP cast (SQLite would
        # turn CAST('2026-06-01' AS TIMESTAMP) into the number 2026): a plain literal is assigned.
        as_of = (
            (_lit if self.merge_syntax == "update" else f"CAST({_lit} AS TIMESTAMP)")
            if self.as_of_timestamp else "CURRENT_TIMESTAMP"
        )

        def changed(cols, t):
            return " OR ".join(
                f"({t}.{c} <> s.{c} OR ({t}.{c} IS NULL AND s.{c} IS NOT NULL) OR ({t}.{c} IS NOT NULL AND s.{c} IS NULL))"
                for c in cols
            )

        def on(t):
            return " AND ".join(f"{t}.{k} = s.{k}" for k in keys)

        out: Dict[str, str] = {}
        if fixed:
            out["fixed_check"] = (
                f"SELECT COUNT(*) FROM {tgt} AS t JOIN ({src}) AS s ON {on('t')} "
                f"WHERE {self._current_pred('t')} AND ({changed(fixed, 't')})"
            )
        if type1:
            if self.merge_syntax == "merge":
                scope = f" AND {self._current_pred('t')}" if self.type1_update_scope == "current" else ""
                out["type1"] = (
                    f"MERGE INTO {tgt} AS t USING ({src}) AS s ON {on('t')}{scope} "
                    f"WHEN MATCHED AND ({changed(type1, 't')}) THEN UPDATE SET "
                    + ", ".join(f"{c} = s.{c}" for c in type1)
                )
            else:
                scope = f"{self._current_pred(tgt)} AND " if self.type1_update_scope == "current" else ""
                sets = ", ".join(f"{c} = (SELECT s.{c} FROM ({src}) AS s WHERE {on(tgt)})" for c in type1)
                out["type1"] = (
                    f"UPDATE {tgt} SET {sets} WHERE {scope}"
                    f"EXISTS (SELECT 1 FROM ({src}) AS s WHERE {on(tgt)} AND ({changed(type1, tgt)}))"
                )
        if type2:
            set_cur = f", {cur} = FALSE" if cur else ""
            if self.merge_syntax == "merge":
                out["expire"] = (
                    f"MERGE INTO {tgt} AS t USING ({src}) AS s ON {on('t')} AND {self._current_pred('t')} "
                    f"WHEN MATCHED AND ({changed(type2, 't')}) THEN UPDATE SET {eff_to} = {as_of}{set_cur}"
                )
            else:
                out["expire"] = (
                    f"UPDATE {tgt} SET {eff_to} = {as_of}{set_cur} WHERE {self._current_pred(tgt)} AND "
                    f"EXISTS (SELECT 1 FROM ({src}) AS s WHERE {on(tgt)} AND ({changed(type2, tgt)}))"
                )
        cols = [c for c in source_columns if c not in (eff_from, eff_to, cur)]
        flag_col = f", {cur}" if cur else ""
        flag_val = ", TRUE" if cur else ""
        # effective_from_column null: end-date-only table -- the new version gets no start date.
        from_col = f"{eff_from}, " if eff_from else ""
        from_val = f"{as_of}, " if eff_from else ""
        out["insert"] = (
            f"INSERT INTO {tgt} ({', '.join(cols)}, {from_col}{eff_to}{flag_col}) "
            f"SELECT {', '.join('s.' + c for c in cols)}, {from_val}NULL{flag_val} FROM ({src}) AS s "
            f"WHERE NOT EXISTS (SELECT 1 FROM {tgt} AS t WHERE {on('t')} AND {self._current_pred('t')})"
        )
        return out

    def _build_warehouse_merge_defs(self, retry_policy, freshness_policy, partitions_def) -> dg.Definitions:
        _self = self
        resource_key = self.source.get("resource_key")

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or f"SCD Type 2 MERGE into {self.target_table}, pushed down to the warehouse.",
            group_name=self.group_name,
            kinds=set(self.kinds or ['scd', 'scd-2', 'dimension', 'history']),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=({resource_key} if resource_key and not self.dry_run else None),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _merge_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if _self.dry_run:
                # No probe (that needs a connection): build the statements from the declared columns.
                _declared = list(dict.fromkeys(
                    [str(c) for c in _self.business_key_columns] + _self._type2()
                    + [str(c) for c in (_self.type1_columns or [])] + [str(c) for c in (_self.fixed_columns or [])]
                ))
                statements = _self._scd_statements(_declared)
                context.log.info(f"[dry_run] would merge into {_self.target_table}; nothing is written.")
                for stmt in statements.values():
                    context.log.info(f"[dry_run] would run: {stmt}")
                md = {
                    "dry_run": dg.MetadataValue.bool(True),
                    "target_table": dg.MetadataValue.text(_self.target_table),
                    "merge_sql": dg.MetadataValue.text(statements.get("expire", "")),
                    "insert_sql": dg.MetadataValue.text(statements["insert"]),
                }
                if "type1" in statements:
                    md["type1_sql"] = dg.MetadataValue.text(statements["type1"])
                if "fixed_check" in statements:
                    md["fixed_check_sql"] = dg.MetadataValue.text(statements["fixed_check"])
                return dg.MaterializeResult(metadata=md)
            probe = f"SELECT * FROM ({_self.source['sql'].strip().rstrip(';')}) AS _q WHERE 1 = 0"
            counts: Dict[str, int] = {}

            def _run(statements, execute, fetch_count):
                for name, stmt in statements.items():
                    context.log.info(stmt)
                    if name == "fixed_check":
                        n = int(fetch_count(stmt) or 0)
                        if n:
                            raise ValueError(
                                f"ScdType2Component: {n} incoming row(s) change a fixed column "
                                f"({', '.join(map(str, _self.fixed_columns))}) of their current dimension row; "
                                "nothing was written."
                            )
                        continue
                    counts[name] = execute(stmt)

            if resource_key and not hasattr(getattr(context.resources, resource_key), "get_engine"):
                res = getattr(context.resources, resource_key)
                if not hasattr(res, "get_connection"):
                    raise ValueError(f"resource {resource_key!r} must expose .get_engine() or .get_connection() for mode='warehouse_merge'.")
                with res.get_connection() as conn:
                    cur = conn.cursor()
                    cur.execute(probe)
                    columns = [d[0] for d in cur.description]
                    statements = _self._scd_statements(columns)

                    def _exec(stmt):
                        cur.execute(stmt)
                        return getattr(cur, "rowcount", -1)

                    def _count(stmt):
                        cur.execute(stmt)
                        return cur.fetchone()[0]

                    _run(statements, _exec, _count)
                    if hasattr(conn, "commit"):
                        conn.commit()
            else:
                if resource_key:
                    engine = getattr(context.resources, resource_key).get_engine()
                else:
                    from sqlalchemy import create_engine
                    url = os.environ.get(_self.source.get("database_url_env_var") or "", "")
                    if not url:
                        raise ValueError("source requires 'resource_key' OR a set 'database_url_env_var'")
                    engine = create_engine(url)
                with engine.begin() as conn:
                    columns = list(conn.exec_driver_sql(probe).keys())
                    statements = _self._scd_statements(columns)
                    _run(
                        statements,
                        lambda stmt: conn.exec_driver_sql(stmt).rowcount,
                        lambda stmt: conn.exec_driver_sql(stmt).scalar(),
                    )

            def _n(name):
                v = counts.get(name)
                return int(v) if v is not None else -1

            md = {
                "target_table": dg.MetadataValue.text(_self.target_table),
                "rows_expired": dg.MetadataValue.int(_n("expire")),
                "rows_inserted": dg.MetadataValue.int(_n("insert")),
                "merge_sql": dg.MetadataValue.text(statements.get("expire", "")),
                "insert_sql": dg.MetadataValue.text(statements["insert"]),
            }
            if "type1" in statements:
                md["rows_type1_updated"] = dg.MetadataValue.int(_n("type1"))
                md["type1_sql"] = dg.MetadataValue.text(statements["type1"])
            if "fixed_check" in statements:
                md["fixed_check_sql"] = dg.MetadataValue.text(statements["fixed_check"])
            return dg.MaterializeResult(metadata=md)

        return dg.Definitions(assets=[_merge_asset])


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
