"""Apache Doris query asset — read SQL → DataFrame.

Materializes by running a SQL query against Apache Doris via the MySQL
wire protocol and returning the result as a Pandas DataFrame. Use this
for "I want to pull data OUT of Doris into Dagster" — the symmetric
counterpart to ``dataframe_to_doris``.

Doris speaks the MySQL protocol, so the read path is just
SQLAlchemy + PyMySQL — no Doris-specific REST involved. The component
exists for discoverability (so customers searching "doris" find a
ready-made read-component) and to surface Doris-shaped metadata on the
materialized asset.

For multi-step SQL pipelines (CTAS, MERGE, etc.), use the generic
``sql_transform`` component against ``doris_resource.connection_string``
— this asset is for the single-query → single-DataFrame read shape.
"""
import os
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
import pandas as pd
from pydantic import Field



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


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


class DorisQueryAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a SQL query against Apache Doris and emit the result as a DataFrame asset.

    Example:

        ```yaml
        type: dagster_community_components.DorisQueryAssetComponent
        attributes:
          asset_name: doris_orders_recent
          query: |
            SELECT order_id, customer_id, total, order_date
              FROM analytics.orders
             WHERE order_date >= CURRENT_DATE - INTERVAL 7 DAY
          host_env_var: DORIS_FE_HOST
          query_port: 9030
          database: analytics
          username_env_var: DORIS_USER
          password_env_var: DORIS_PASSWORD
        ```

    Pair with ``doris_resource`` if you have multiple Doris assets — they
    can share one connection via ``connection_string_env_var``. For a
    single asset, the env-var fields below are enough.
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    query: str = Field(description="SQL query to execute. Returns the full result set as a DataFrame. On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} (and {partition_<dimension>} for multi-partitions) are substituted.")

    # Connection — either explicit env vars OR a connection_string_env_var.
    host_env_var: Optional[str] = Field(default="DORIS_FE_HOST", description="Env var with Doris FE host.", json_schema_extra={"ui:widget": "env_var"})
    query_port: int = Field(default=9030, description="Doris MySQL-protocol query port.")
    database: Optional[str] = Field(default=None, description="Doris database (catalog).")
    username_env_var: Optional[str] = Field(default="DORIS_USER", description="Env var with username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default="DORIS_PASSWORD", description="Env var with password.", json_schema_extra={"ui:widget": "env_var"})
    ssl: bool = Field(default=False, description="Connect via TLS.")
    connection_string_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var with a full SQLAlchemy URL "
            "(mysql+pymysql://user:pw@host:9030/db). Overrides the field-by-field "
            "host/port/database/username/password configuration."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    connection_string_by_partition: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Route a partition DIMENSION to one of several connection-string env vars -- for "
            "querying N parallel Doris clusters/databases selected by a partition key, e.g. the "
            "same schema at each of several sites, one site per MultiPartitionsDefinition "
            "dimension, instead of needing one component instance per site. Shape: {dimension: "
            "'<partition dimension name>', values: {'<dimension value>': '<ENV_VAR_NAME>', ...}}. "
            "Each value names an env var holding a full SQLAlchemy URL for THAT site (same shape "
            "as connection_string_env_var), resolved the same way -- never a raw connection "
            "string literal. Requires partition_static_dimension to be set to the same dimension "
            "name. A partition whose dimension value has no entry in 'values' falls back to "
            "connection_string_env_var / the inline host_env_var fields if set, else raises."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered DorisResourceComponent (resources/doris_resource). When set, the "
            "query runs against that resource's SQLAlchemy engine at run time instead of the inline "
            "host_env_var/query_port/database/username_env_var/password_env_var/connection_string_env_var "
            "fields -- lets one credential serve this asset and other components without configuring it "
            "twice. Leave unset to use the inline fields (existing behavior, unchanged)."
        ),
    )

    chunksize: Optional[int] = Field(
        default=None,
        ge=1,
        description=(
            "Optional pandas read_sql chunksize for streaming-large-result-set "
            "reads. Leave unset for full-materialize-in-memory (typical)."
        ),
    )

    group_name: Optional[str] = Field(default="doris", description="Dagster asset group name.")

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. A partitioned run sends only the rows in its partition.",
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
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_static_dimension: Optional[str] = Field(
        default=None,
        description=(
            "When partitioning on multiple dimensions (partition_dimensions / a "
            "MultiPartitionsDefinition), names the ONE dimension connection_string_by_partition "
            "should route on -- e.g. 'site' -- since a single-column value like 'dc_01' can never "
            "match a combined multi-partition key like '2024-01-01|dc_01'. Ignored for a "
            "single-axis partitions_def. Required when connection_string_by_partition is set."
        ),
    )
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'doris').")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys.")
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires one query covering the whole backfill range (the "
            "partition_key/partition_date/partition_start/partition_end tokens "
            "reflect the full range, comma-joined for partition_key) rather than "
            "one query per partition. 'multi_run' launches one run per partition "
            "(optionally capped via backfill_policy_max_partitions_per_run). Leave "
            "unset for Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with partition_expr "
            "set) -- a generic filesystem/default IO manager cannot persist a "
            "single_run output spanning multiple partitions and will raise a clear "
            "error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Doris Query Asset', editable=True)

    def _resolve_connection_string(self, run_context=None) -> Optional[str]:
        """connection_string_by_partition (if set and the run is partitioned) wins over the
        static connection_string_env_var / inline host_env_var fields -- same fallback
        order as dlt_load_collection's _resolve_source_credentials."""
        if self.connection_string_by_partition and run_context is not None and getattr(run_context, "has_partition_key", False):
            dimension = self.connection_string_by_partition["dimension"]
            values = self.connection_string_by_partition.get("values") or {}
            partition_key = run_context.partition_key
            dim_value = getattr(partition_key, "keys_by_dimension", {}).get(dimension, partition_key)
            env_var_name = values.get(str(dim_value))
            if env_var_name:
                return _require_env(env_var_name)
            context_log = getattr(run_context, "log", None)
            if context_log is not None:
                context_log.warning(
                    f"connection_string_by_partition has no entry for partition dimension value "
                    f"{str(dim_value)!r} -- falling back to connection_string_env_var/inline fields."
                )
        if self.connection_string_env_var and os.environ.get(self.connection_string_env_var):
            return _require_env(self.connection_string_env_var)
        return None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.connection_string_by_partition:
            cs_dimension = self.connection_string_by_partition.get("dimension")
            if not cs_dimension:
                raise ValueError("DorisQueryAssetComponent: connection_string_by_partition requires a 'dimension' key.")
            if not self.connection_string_by_partition.get("values"):
                raise ValueError("DorisQueryAssetComponent: connection_string_by_partition requires a 'values' mapping.")
            if not self.partition_static_dimension:
                raise ValueError(
                    "DorisQueryAssetComponent: connection_string_by_partition requires partition_static_dimension "
                    f"to be set to the same dimension ({cs_dimension!r}), so the query runs against the "
                    "connection routed for that dimension's partition key."
                )
            if self.partition_static_dimension != cs_dimension:
                raise ValueError(
                    f"DorisQueryAssetComponent: partition_static_dimension={self.partition_static_dimension!r} must "
                    f"match connection_string_by_partition.dimension={cs_dimension!r}."
                )

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("doris")

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(partitions_def=partitions_def,
            required_resource_keys=({_self.resource_key} if _self.resource_key else None),
            key=dg.AssetKey.from_user_string(_self.asset_name),
            group_name=_self.group_name,
            kinds=kinds,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or "Read query result from Apache Doris into a Pandas DataFrame.",
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
            backfill_policy=backfill_policy,
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            if _self.resource_key:
                # Shared DorisResource already exposes a ready-made SQLAlchemy engine.
                engine = getattr(context.resources, _self.resource_key).get_engine()
            else:
                try:
                    from sqlalchemy import create_engine
                except ImportError:
                    raise ImportError("doris_query_asset requires `sqlalchemy>=2.0`: pip install sqlalchemy pymysql")

                conn_str = _self._resolve_connection_string(context)
                if conn_str is None:
                    host = os.environ.get(_self.host_env_var or "", "")
                    user = os.environ.get(_self.username_env_var or "", "")
                    pw = os.environ.get(_self.password_env_var or "", "")
                    if not host or not user:
                        raise RuntimeError(
                            f"Doris connection missing: set {_self.connection_string_env_var or _self.host_env_var} "
                            f"+ {_self.username_env_var} (+ password)."
                        )
                    import urllib.parse
                    pw_q = urllib.parse.quote_plus(pw)
                    conn_str = f"mysql+pymysql://{user}:{pw_q}@{host}:{_self.query_port}/{_self.database or ''}"
                    if _self.ssl:
                        conn_str += "?ssl=true"

                engine = create_engine(conn_str)
            context.log.info(f"Executing Doris query against {engine.url.host}:{engine.url.port}")
            df = pd.read_sql(_substitute_partition(_self.query, _partition_vars(context)), engine, chunksize=_self.chunksize)
            if _self.chunksize:
                df = pd.concat(df, ignore_index=True)
            metadata: Dict[str, Any] = {
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "row_count": dg.MetadataValue.int(len(df)),
                "column_count": dg.MetadataValue.int(len(df.columns)),
                "doris_columns": dg.MetadataValue.json({c: str(df[c].dtype) for c in df.columns}),
            }
            if len(df) > 0:
                preview_n = min(25, len(df))
                metadata["preview"] = dg.MetadataValue.md(df.head(preview_n).to_markdown(index=False))
            return dg.MaterializeResult(value=df, metadata=metadata)

        return dg.Definitions(assets=[_asset])


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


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
# END scaffold partitions-def builder

# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper
