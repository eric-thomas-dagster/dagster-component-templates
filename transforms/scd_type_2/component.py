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
    track_columns: list = Field(description="Columns whose changes trigger a new history row")
    effective_from_column: Union[str, int] = Field(default="effective_from", description="Column for version start")
    effective_to_column: Union[str, int] = Field(default="effective_to", description="Column for version end (NULL for current)")
    is_current_column: Union[str, int] = Field(default="is_current")
    as_of_timestamp: Optional[str] = Field(default=None, description="ISO timestamp for the new version's effective_from (default: now UTC)")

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
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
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

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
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
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key")) else None),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext, target_df: pd.DataFrame, **kwargs) -> pd.DataFrame:
            df = kwargs.get("df")
            if df is None:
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
            track = self.track_columns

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
                    new[self.effective_from_column] = as_of
                    new[self.effective_to_column] = pd.NaT
                    new[self.is_current_column] = True
                    new_versions.append(new)
                elif row["_merge"] == "left_only":
                    # row absent from incoming — keep current row as-is
                    old = {c.replace("_old", ""): row[c] for c in row.index if c.endswith("_old")}
                    old.update({k: row[k] for k in keys})
                    old[self.effective_from_column] = row.get(self.effective_from_column)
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
                        old[self.effective_from_column] = row.get(self.effective_from_column)
                        old[self.effective_to_column] = as_of
                        old[self.is_current_column] = False
                        expired_versions.append(old)
                        # insert new
                        new = {**{k: row[k] for k in keys}, **{c: row[c] for c in df.columns if c not in keys}}
                        new[self.effective_from_column] = as_of
                        new[self.effective_to_column] = pd.NaT
                        new[self.is_current_column] = True
                        new_versions.append(new)
                    else:
                        # unchanged — keep current
                        keep = {c.replace("_old", ""): row[c] for c in row.index if c.endswith("_old")}
                        keep.update({k: row[k] for k in keys})
                        keep[self.effective_from_column] = row.get(self.effective_from_column)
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
        """The two pushdown statements: MERGE (expire changed current rows) then INSERT (new versions)."""
        keys = [str(k) for k in self.business_key_columns]
        track = [str(t) for t in self.track_columns]
        eff_from, eff_to, cur = str(self.effective_from_column), str(self.effective_to_column), str(self.is_current_column)
        src = self.source["sql"].strip().rstrip(";")
        as_of = (
            "CAST('" + str(self.as_of_timestamp).replace("'", "''") + "' AS TIMESTAMP)"
            if self.as_of_timestamp else "CURRENT_TIMESTAMP"
        )
        on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        changed = " OR ".join(
            f"(t.{c} <> s.{c} OR (t.{c} IS NULL AND s.{c} IS NOT NULL) OR (t.{c} IS NOT NULL AND s.{c} IS NULL))"
            for c in track
        )
        merge = (
            f"MERGE INTO {self.target_table} AS t USING ({src}) AS s ON {on} AND t.{cur} = TRUE "
            f"WHEN MATCHED AND ({changed}) THEN UPDATE SET {eff_to} = {as_of}, {cur} = FALSE"
        )
        cols = [c for c in source_columns if c not in (eff_from, eff_to, cur)]
        insert = (
            f"INSERT INTO {self.target_table} ({', '.join(cols)}, {eff_from}, {eff_to}, {cur}) "
            f"SELECT {', '.join('s.' + c for c in cols)}, {as_of}, NULL, TRUE FROM ({src}) AS s "
            f"WHERE NOT EXISTS (SELECT 1 FROM {self.target_table} AS t WHERE {on} AND t.{cur} = TRUE)"
        )
        return [merge, insert]

    def _build_warehouse_merge_defs(self, retry_policy, freshness_policy, partitions_def) -> dg.Definitions:
        _self = self
        resource_key = self.source.get("resource_key")

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or f"SCD Type 2 MERGE into {self.target_table}, pushed down to the warehouse.",
            group_name=self.group_name,
            kinds=set(self.kinds or ['scd', 'scd-2', 'dimension', 'history']),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=({resource_key} if resource_key else None),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _merge_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            probe = f"SELECT * FROM ({_self.source['sql'].strip().rstrip(';')}) AS _q WHERE 1 = 0"
            counts: List[int] = []
            if resource_key and not hasattr(getattr(context.resources, resource_key), "get_engine"):
                res = getattr(context.resources, resource_key)
                if not hasattr(res, "get_connection"):
                    raise ValueError(f"resource {resource_key!r} must expose .get_engine() or .get_connection() for mode='warehouse_merge'.")
                with res.get_connection() as conn:
                    cur = conn.cursor()
                    cur.execute(probe)
                    columns = [d[0] for d in cur.description]
                    statements = _self._merge_statements(columns)
                    for stmt in statements:
                        context.log.info(stmt)
                        cur.execute(stmt)
                        counts.append(getattr(cur, "rowcount", -1))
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
                    statements = _self._merge_statements(columns)
                    for stmt in statements:
                        context.log.info(stmt)
                        counts.append(conn.exec_driver_sql(stmt).rowcount)
            return dg.MaterializeResult(metadata={
                "target_table": dg.MetadataValue.text(_self.target_table),
                "rows_expired": dg.MetadataValue.int(int(counts[0]) if counts and counts[0] is not None else -1),
                "rows_inserted": dg.MetadataValue.int(int(counts[1]) if len(counts) > 1 and counts[1] is not None else -1),
                "merge_sql": dg.MetadataValue.text(statements[0]),
                "insert_sql": dg.MetadataValue.text(statements[1]),
            })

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
