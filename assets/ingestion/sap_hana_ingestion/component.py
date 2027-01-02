"""SAP HANA Ingestion Component.

Pull data from SAP HANA (Cloud, on-premise, or HANA-on-Azure preview) into a
Dagster asset as a pandas DataFrame. Companion to `sap_hana_resource`, which
only registers the connection — this component runs an actual SQL query.

Pattern:
- Provide a SQL `query` OR a `table_name` (+ optional `schema_name`)
- Connection comes from env vars (host/port/user/password) OR a `connection_url_env_var`
- Returns a pandas DataFrame; downstream components (`summarize`, `sort`,
  `dataframe_to_*`) can transform/persist as needed.

Partitioning: set `partition_type: daily` + `partition_start: YYYY-MM-DD`
and reference `{partition_key}` inside the query — it's substituted at run
time. Useful for HANA Calculation Views with date filters.
"""

import os
from typing import Any, Dict, List, Literal, Optional

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Build a Dagster partitions_def from the flat fields."""
    from dagster import (
        DailyPartitionsDefinition,
        WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition,
        StaticPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if not partition_type:
        return None

    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [
            v.strip()
            for v in (str(partition_values) if partition_values else "").split(",")
            if v.strip()
        ]

    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date)."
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
            raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _build_hana_url(
    host: str,
    port: int,
    user: str,
    password: str,
    database: Optional[str],
    encrypt: bool,
    validate_certificate: bool,
) -> str:
    import urllib.parse

    pwd_enc = urllib.parse.quote(password, safe="")
    params = []
    if encrypt:
        params.append("encrypt=true")
    if not validate_certificate:
        params.append("sslValidateCertificate=false")
    if database:
        params.append(f"databaseName={database}")
    qs = ("?" + "&".join(params)) if params else ""
    return f"hana://{user}:{pwd_enc}@{host}:{port}{qs}"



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


class SapHanaIngestionComponent(Component, Model, Resolvable):
    """Query SAP HANA and materialize the result as a Dagster asset.

    Connection options (use ONE):
    - `connection_url_env_var`: env var holding the full SQLAlchemy URL
      (e.g. `hana://user:pwd@host:443?encrypt=true`)
    - Individual fields: `host` + `port` + `user` + `password_env_var`
    - `resource_key`: read credentials from a registered `SapHanaResourceComponent`
      (resources/sap_hana_resource) instead -- lets one credential serve this
      component and others without configuring it twice

    Source options (use ONE):
    - `query`: arbitrary SQL (supports `{partition_key}` substitution)
    - `table_name` (+ optional `schema_name`): generates `SELECT * FROM ...`

    Example:

        ```yaml
        type: dagster_community_components.SapHanaIngestionComponent
        attributes:
          asset_name: customer_metrics
          host: myhana.hanacloud.ondemand.com
          port: 443
          user: DAGSTER_RO
          password_env_var: HANA_PASSWORD
          query: |
            SELECT CUSTOMER_ID, REGION, REVENUE
            FROM SAPABAP1.CUSTOMER_METRICS
            WHERE BUSINESS_DATE = '{partition_key}'
          partition_type: daily
          partition_start: '2024-01-01'
        ```
    """

    asset_name: str = Field(description="Dagster asset name")

    # --- Connection: either a URL or individual fields ------------------------

    connection_url_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding a full SQLAlchemy HANA URL "
            "(e.g. `hana://user:pwd@host:443?encrypt=true`). "
            "If unset, uses the individual host/port/user fields."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )

    host: Optional[str] = Field(
        default=None,
        description="HANA host (e.g. 'myhana.hanacloud.ondemand.com'). Required if connection_url_env_var unset.",
    )
    port: int = Field(default=443, description="HANA port (443 = Cloud, 30015 = on-prem default)")
    database: Optional[str] = Field(
        default=None, description="Tenant DB name (multi-tenant only). HANA Cloud: leave empty."
    )
    user: Optional[str] = Field(
        default=None,
        description="HANA user. Required if connection_url_env_var unset.",
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the user's password. Required if connection_url_env_var unset.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    encrypt: bool = Field(default=True, description="TLS — required for HANA Cloud")
    validate_certificate: bool = Field(default=True, description="Verify the server certificate")

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SapHanaResourceComponent (resources/sap_hana_resource). When set, "
            "connection credentials are read from that resource's get_engine() at run time instead of the "
            "inline connection_url_env_var/host/port/user/password_env_var fields -- lets one credential "
            "serve this component and other components without configuring it twice. Leave unset to use the "
            "inline fields (existing behavior, unchanged)."
        ),
    )

    # --- Source --------------------------------------------------------------

    query: Optional[str] = Field(
        default=None,
        description=(
            "SQL query to execute. Supports `{partition_key}` template substitution when a "
            "partition is set. Use this OR `table_name`."
        ),
    )

    table_name: Optional[str] = Field(
        default=None,
        description="Table or view name. Generates `SELECT * FROM <schema>.<table>`. Use this OR `query`.",
    )

    schema_name: Optional[str] = Field(
        default=None,
        description="Schema for `table_name` (e.g. 'SAPABAP1', 'SYS_BIC'). Optional.",
    )

    # --- Standard fields ------------------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")
    group_name: Optional[str] = Field(default="sap_hana", description="Asset group")
    owners: Optional[List[str]] = Field(
        default=None, description="Asset owners (team or email list)"
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None, description="Additional key/value tags"
    )
    kinds: Optional[List[str]] = Field(
        default=None, description="Asset kinds. Defaults to ['hana', 'sql']."
    )
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)
    include_preview_metadata: bool = Field(default=True)
    preview_rows: int = Field(default=25, ge=1, le=500)
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys")

    partition_type: Optional[str] = Field(
        default=None,
        description="'daily' | 'weekly' | 'monthly' | 'hourly' | 'static' | 'dynamic' | None",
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
        default=None, description="ISO start date for time-based partitions"
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None, description="Comma-separated values for static partitions"
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None, description="Name for DynamicPartitionsDefinition"
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (one query per "
            "partition in the range, each with its own {partition_key} "
            "substitution, concatenated together). 'multi_run' launches one "
            "run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager "
            "with partition_expr set) -- a generic filesystem/default IO "
            "manager cannot persist a single_run output spanning multiple "
            "partitions and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    def _resolve_url(self) -> str:
        if self.connection_url_env_var:
            url = os.environ.get(self.connection_url_env_var)
            if not url:
                raise ValueError(
                    f"connection_url_env_var={self.connection_url_env_var!r} is set but empty."
                )
            return url
        if not (self.host and self.user and self.password_env_var):
            raise ValueError(
                "Either connection_url_env_var OR (host + user + password_env_var) must be set."
            )
        password = os.environ.get(self.password_env_var)
        if not password:
            raise ValueError(f"password_env_var={self.password_env_var!r} is set but empty.")
        return _build_hana_url(
            self.host,
            self.port,
            self.user,
            password,
            self.database,
            self.encrypt,
            self.validate_certificate,
        )

    def _resolve_query(self, partition_key: Optional[str]) -> str:
        if self.query and self.table_name:
            raise ValueError("Set query OR table_name, not both.")
        if self.query:
            q = self.query
        elif self.table_name:
            target = (
                f"{self.schema_name}.{self.table_name}"
                if self.schema_name
                else self.table_name
            )
            q = f"SELECT * FROM {target}"
        else:
            raise ValueError("One of `query` or `table_name` is required.")
        if partition_key is not None and "{partition_key}" in q:
            q = q.replace("{partition_key}", partition_key)
        return q

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sap Hana Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        description = self.description or f"SAP HANA ingestion ({asset_name})"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        resource_key = self.resource_key
        component = self

        kinds = list(self.kinds or []) or ["hana", "sql"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            None,
            self.dynamic_partition_name,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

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

        backfill_policy_obj = None
        if partitions_def is not None and component.backfill_policy == "single_run":
            backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and component.backfill_policy == "multi_run":
            backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=component.backfill_policy_max_partitions_per_run or 1
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=description,
            owners=self.owners or [],
            tags=all_tags,
            freshness_policy=freshness_policy,
            group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            partitions_def=partitions_def,
            backfill_policy=backfill_policy_obj,
            retry_policy=retry_policy,
            required_resource_keys=({resource_key} if resource_key else None),
        )
        def sap_hana_ingestion_asset(context: AssetExecutionContext):
            import sqlalchemy

            # Partition key(s) this call must process: a normal tick gives
            # exactly one; a single_run backfill gives the whole range.
            partition_keys: List[Optional[str]] = [None]
            if context.has_partition_key or context.has_partition_key_range:
                partition_keys = list(context.partition_keys)

            if resource_key:
                # Connection comes from the registered SAP HANA resource's
                # get_engine() helper (SQLAlchemy engine), instead of building
                # one from the inline connection fields.
                engine = getattr(context.resources, resource_key).get_engine()
            else:
                url = component._resolve_url()
                engine = sqlalchemy.create_engine(url)
            try:
                def _run_one(partition_key: Optional[str]) -> pd.DataFrame:
                    query = component._resolve_query(partition_key)
                    context.log.info(
                        f"SAP HANA query: {query[:200]}{'...' if len(query) > 200 else ''}"
                    )
                    return pd.read_sql(query, engine)

                dfs = [_run_one(pk) for pk in partition_keys]
                df = pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
            finally:
                engine.dispose()

            context.log.info(f"Loaded {len(df)} rows, {len(df.columns)} columns")

            last_query = component._resolve_query(partition_keys[-1])
            metadata: Dict[str, Any] = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "row_count": MetadataValue.int(len(df)),
                "column_count": MetadataValue.int(len(df.columns)),
                "columns": MetadataValue.json(list(df.columns)),
                "query": MetadataValue.md(f"```sql\n{last_query}\n```"),
            }
            if partition_keys != [None]:
                metadata["partition_keys"] = MetadataValue.json(partition_keys)
            if include_preview and len(df) > 0:
                try:
                    sample = (
                        df.sample(min(preview_rows, len(df)))
                        if len(df) > preview_rows * 10
                        else df.head(preview_rows)
                    )
                    metadata["preview"] = MetadataValue.md(sample.to_markdown(index=False))
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")
            return Output(value=df, metadata=metadata)

        return Definitions(assets=[sap_hana_ingestion_asset])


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
