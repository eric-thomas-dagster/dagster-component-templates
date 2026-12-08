"""AnthropicUsageIngestionComponent -- Ingest Anthropic's Claude API organization-level
usage and cost analytics using dlt's generic REST API source.

**This is NOT "ingest my Claude.ai conversation history."** There is no API for a
personal Claude.ai account's own conversation history -- only a manual "Export your
data" button producing a 24-hour-expiring download link (confirmed earlier this session;
see ../chatgpt_enterprise_ingestion for the analogous OpenAI-side finding). This
component covers a real, separate, organization-admin feature instead: token usage,
spend and Claude Code activity for an Anthropic Console organization -- billing/ops
telemetry, not conversation content.

Real API facts, confirmed via Anthropic's own current docs (platform.claude.com,
docs.claude.com redirects there) as of 2026-12-02, not guessed:

- `GET /v1/organizations/analytics/usage` -- the current usage endpoint. The older
  `/v1/organizations/usage_report/messages` page 404s; this is its documented
  replacement. Requires header `anthropic-beta: analytics-usage-cost-2026-08-24`.
  Params: `starting_at` (RFC 3339, inclusive), `ending_at` (RFC 3339, exclusive --
  required when `time_bucket_width` is set), `time_bucket_width` (`1m`/`1h`/`1d`),
  `group_by` (up to 5 of e.g. `model`, `workspace_id`, `api_key_id`, `actor_id`),
  filter arrays (`models`, `workspace_ids`, `api_key_ids`, `actor_ids`), `limit`
  (1-1000, default 20), `page`.
- `GET /v1/organizations/analytics/cost` -- the current cost endpoint (the legacy
  `/v1/organizations/cost_report` page is marked [Legacy] and points here). Same
  `anthropic-beta` header. Params: `starting_at` (required), `ending_at`,
  `bucket_width` (only `1d` is valid), `group_by` (`description` or `workspace_id`),
  `workspace_ids`, `limit` (1-31, default 7), `page`.
- `GET /v1/organizations/usage_report/claude_code` -- Claude Code activity (commits,
  lines of code, sessions, pull requests, tool-action accept/reject counts, per-model
  token/cost breakdown). No `anthropic-beta` header. `starting_at` is a single day
  (`YYYY-MM-DD`), not a range. Params: `starting_at` (required), `limit` (default 20,
  max 1000), `page`.
- Auth: `x-api-key: <ADMIN_API_KEY>` + `anthropic-version` header (standard Anthropic
  API auth convention) -- an Admin API key (`sk-ant-admin...`), not a regular API key.
  This is organization-admin-only data.
- Pagination (all three): response has `data`, `has_more` (bool), `next_page`
  (opaque cursor or null) -- the next request's `page` is the previous response's
  `next_page`. A page past the end returns HTTP 410 (expired/invalid cursor).
- NOT verified: the full, exhaustive set of valid `group_by` values for each report
  type (docs show representative examples, not an exhaustive enum) -- pass whatever
  real value your own Console/API reference shows; this component does not validate
  `group_by` contents beyond basic type/length.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set
`destination` to persist directly to any dlt-supported destination (snowflake,
bigquery, postgres, filesystem, etc.). See `assets/ingestion/DESTINATIONS.md` for the
full configuration reference.
"""

from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
import dlt
from dagster import (
    EnvVar,
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field, model_validator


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


_BASE_URL = "https://api.anthropic.com"
_ANTHROPIC_VERSION = "2023-06-01"
_ANALYTICS_BETA = "analytics-usage-cost-2026-08-24"


class AnthropicUsageIngestionComponent(Component, Model, Resolvable):
    """Ingest Anthropic Claude API organization usage/cost analytics or Claude Code
    activity using dlt's generic REST API source. See module docstring for the real,
    verified API facts and the important distinction from (nonexistent) Claude.ai
    conversation-history ingestion.

    Example:

        ```yaml
        type: dagster_community_components.AnthropicUsageIngestionComponent
        attributes:
          asset_name: anthropic_usage
          admin_api_key_env_var: ANTHROPIC_ADMIN_API_KEY
          report_type: usage
          starting_at: "2026-11-01T00:00:00Z"
          ending_at: "2026-12-01T00:00:00Z"
          time_bucket_width: "1d"
          group_by: ["model", "workspace_id"]
        ```
    """

    asset_name: str = Field(description="Name of the asset that will hold the data")

    admin_api_key_env_var: str = Field(
        description="Env var holding an Anthropic Admin API key (sk-ant-admin...) -- organization-admin-only data, not a regular API key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    report_type: Literal["usage", "cost", "claude_code"] = Field(
        default="usage",
        description=(
            "'usage': token usage via GET /v1/organizations/analytics/usage (beta). "
            "'cost': spend via GET /v1/organizations/analytics/cost (beta). "
            "'claude_code': Claude Code activity (commits, lines of code, sessions, "
            "tool accept/reject counts, per-model cost) via GET "
            "/v1/organizations/usage_report/claude_code (not a beta endpoint)."
        ),
    )
    starting_at: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type is unset. For report_type='usage'/'cost': RFC 3339 "
            "timestamp, e.g. '2026-11-01T00:00:00Z' (inclusive). For report_type='claude_code': "
            "a single day, 'YYYY-MM-DD' (this endpoint has no range, only one day per call). "
            "On a partitioned run, the partition's own time window drives this instead and the "
            "field is ignored."
        ),
    )
    ending_at: Optional[str] = Field(
        default=None,
        description=(
            "report_type='usage'/'cost' only (ignored for 'claude_code', which has no range). "
            "RFC 3339 timestamp, exclusive -- required when time_bucket_width is set. On a "
            "partitioned run, the partition window's own end is used instead."
        ),
    )
    time_bucket_width: Optional[Literal["1m", "1h", "1d"]] = Field(
        default=None, description="report_type='usage' only. Bucket granularity for the returned rows. ending_at is required when this is set."
    )
    bucket_width: Literal["1d"] = Field(
        default="1d", description="report_type='cost' only. '1d' is the only value Anthropic's cost endpoint currently accepts."
    )
    group_by: Optional[List[str]] = Field(
        default=None,
        description=(
            "Dimensions to group rows by (up to 5 for 'usage', e.g. 'model', 'workspace_id', "
            "'api_key_id', 'actor_id'; 'cost' accepts 'description' or 'workspace_id'). Not "
            "validated against an exhaustive enum -- Anthropic's docs show representative "
            "examples, not a full list."
        ),
    )
    models: Optional[List[str]] = Field(default=None, description="report_type='usage' only. Filter to specific model ids.")
    workspace_ids: Optional[List[str]] = Field(default=None, description="Filter to specific workspace ids. Valid for 'usage' and 'cost'.")
    api_key_ids: Optional[List[str]] = Field(default=None, description="report_type='usage' only. Filter to specific API key ids.")
    actor_ids: Optional[List[str]] = Field(default=None, description="report_type='usage' only. Filter to specific actor ids.")
    page_limit: Optional[int] = Field(
        default=None,
        description="Rows (usage: 1-1000, default 20) or buckets (cost: 1-31, default 7; claude_code: default 20, max 1000) per page. Unset uses the API's own default.",
    )

    asset_shape: Literal["single", "multi_asset"] = Field(
        default="single",
        description="'single' (default): one asset named `asset_name` holding the selected report. 'multi_asset': kept for consistency with other ingestion components, but this component fetches only one report_type per asset, so this has no additional effect today.",
    )
    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema. 'allow_all' (default): accept any change. "
            "'allow_new_columns': accept new columns, reject a column's data type changing. "
            "'block_all': reject both. A rejected change fails the run with a clear error."
        ),
    )

    # --- Destination fields (see ../DESTINATIONS.md) --------------------------

    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena'). Leave empty for "
            "in-memory DuckDB -> DataFrame mode."
        ),
    )
    dataset_name: Optional[str] = Field(default=None, description="Target dataset/schema in the destination. Defaults to the asset name.")
    persist_only: bool = Field(
        default=False,
        description="If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (SQL destinations only).",
    )
    destination_credentials_url: Optional[str] = Field(default=None, description="Inline connection string passed to dlt's destination factory. If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md.")
    destination_credentials_env_var: Optional[str] = Field(default=None, description="Alternative to destination_credentials_url: name of an env var holding the connection string.", json_schema_extra={"ui:widget": "env_var"})
    bucket_url: Optional[str] = Field(
        default=None,
        description="Bucket/path URL for filesystem-shaped storage. Required when destination='filesystem'. Also used as the staging area for destination='databricks'/'athena'.",
    )
    athena_query_result_bucket: Optional[str] = Field(default=None, description="Optional S3 path where Athena writes query results. Only used when destination='athena'.")

    # --- Standard asset metadata -----------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")
    group_name: Optional[str] = Field(default="anthropic_usage_ingestion", description="Asset group for organization")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    include_preview_metadata: bool = Field(default=True, description="Include sample data preview in metadata")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows to include in the preview metadata when include_preview_metadata is True.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this asset depends on.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned. A time-based type drives the real 'starting_at'/'ending_at' window sent to the API.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying partitions definition.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying partitions definition.")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format. Required for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static or multi partitioning.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec. Overrides flat fields when set.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(
            data, lists=('owners', 'kinds', 'deps', 'group_by', 'models', 'workspace_ids', 'api_key_ids', 'actor_ids'),
            csv=('partition_values',), tags=('asset_tags',),
        )

    @model_validator(mode="after")
    def _validate_window(self):
        if not self.partition_type and not self.starting_at:
            raise ValueError(
                "anthropic_usage_ingestion: starting_at is required when partition_type is unset "
                "(there is no partition time window to derive it from)."
            )
        if self.report_type == "usage" and self.time_bucket_width and not self.partition_type and not self.ending_at:
            raise ValueError(
                "anthropic_usage_ingestion: ending_at is required when time_bucket_width is set "
                "(report_type='usage') and partition_type is unset."
            )
        return self

    def _resolve_destination(self):
        if not self.destination:
            return "duckdb"
        creds = None
        if self.destination_credentials_url:
            creds = self.destination_credentials_url
        elif self.destination_credentials_env_var:
            creds = EnvVar(self.destination_credentials_env_var).get_value()
        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
        return self.destination

    def _resolve_destination_with_bucket(self):
        if self.destination == "filesystem" and self.bucket_url:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            athena_kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                athena_kwargs["credentials"] = creds
            return dlt.destinations.athena(**athena_kwargs)
        return self._resolve_destination()

    def _resolve_staging(self):
        if self.destination not in ("databricks", "athena"):
            return None
        if self.bucket_url:
            return dlt.destinations.filesystem(bucket_url=self.bucket_url)
        return "filesystem"

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Anthropic Usage Ingestion', editable=True)

    def _resolve_window(self, context: AssetExecutionContext):
        if context.has_partition_key:
            window = context.partition_time_window
            if self.report_type == "claude_code":
                return window.start.strftime("%Y-%m-%d"), None
            return window.start.strftime("%Y-%m-%dT%H:%M:%SZ"), window.end.strftime("%Y-%m-%dT%H:%M:%SZ")
        return self.starting_at, (self.ending_at if self.report_type != "claude_code" else None)

    def _build_rest_api_config(self, api_key: str, starting_at: str, ending_at: Optional[str]) -> Dict[str, Any]:
        """Builds dlt rest_api_source's config dict for the real, verified Usage & Cost
        Analytics / Claude Code Analytics shape: a cursor-paginated list endpoint (response
        has `data`/`has_more`/`next_page`; `next_page` becomes the next request's `page`)."""
        from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

        headers = {"x-api-key": api_key, "anthropic-version": _ANTHROPIC_VERSION}
        params: Dict[str, Any] = {"starting_at": starting_at}
        if self.report_type == "usage":
            headers["anthropic-beta"] = _ANALYTICS_BETA
            path = "/v1/organizations/analytics/usage"
            if ending_at:
                params["ending_at"] = ending_at
            if self.time_bucket_width:
                params["time_bucket_width"] = self.time_bucket_width
            if self.models:
                params["models"] = self.models
            if self.workspace_ids:
                params["workspace_ids"] = self.workspace_ids
            if self.api_key_ids:
                params["api_key_ids"] = self.api_key_ids
            if self.actor_ids:
                params["actor_ids"] = self.actor_ids
        elif self.report_type == "cost":
            headers["anthropic-beta"] = _ANALYTICS_BETA
            path = "/v1/organizations/analytics/cost"
            params["bucket_width"] = self.bucket_width
            if ending_at:
                params["ending_at"] = ending_at
            if self.workspace_ids:
                params["workspace_ids"] = self.workspace_ids
        else:
            path = "/v1/organizations/usage_report/claude_code"
        if self.group_by and self.report_type != "claude_code":
            params["group_by"] = self.group_by
        if self.page_limit:
            params["limit"] = self.page_limit

        return {
            "client": {
                "base_url": _BASE_URL,
                "headers": headers,
            },
            "resources": [
                {
                    "name": self.report_type,
                    "endpoint": {
                        "path": path,
                        "params": params,
                        "data_selector": "data",
                        "paginator": JSONResponseCursorPaginator(
                            cursor_path="next_page", cursor_param="page", has_more_path="has_more",
                        ),
                    },
                },
            ],
        }

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        component = self
        asset_name = self.asset_name
        report_type = self.report_type
        description = self.description or f"Ingest Anthropic Claude API organization {report_type} analytics using dlt's generic REST API source."
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        destination = self.destination
        dataset_name = self.dataset_name or asset_name
        persist_only = self.persist_only
        on_schema_change = self.on_schema_change

        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "mssql": "mssql", "clickhouse": "clickhouse", "duckdb": "duckdb",
            "motherduck": "duckdb", "databricks": "databricks", "athena": "athena",
            "filesystem": "filesystem", "delta": "delta", "iceberg": "iceberg",
        }
        _inferred_kinds = list(self.kinds or [])
        if destination and destination in _kind_map:
            _inferred_kinds.append(_kind_map[destination])
        if not _inferred_kinds:
            _inferred_kinds = ["anthropic", "python"]
        _inferred_kinds = list(dict.fromkeys(_inferred_kinds))

        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        owners = self.owners or []

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        @asset(
            retry_policy=_retry_policy, partitions_def=partitions_def,
            key=AssetKey.from_user_string(asset_name), description=description,
            owners=owners, tags=_all_tags, freshness_policy=_freshness_policy,
            group_name=group_name, deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def anthropic_usage_ingestion_asset(context: AssetExecutionContext):
            from dlt.sources.rest_api import rest_api_source

            api_key = EnvVar(component.admin_api_key_env_var).get_value()
            if not api_key:
                raise RuntimeError(
                    f"anthropic_usage_ingestion: env var {component.admin_api_key_env_var!r} "
                    "is not set (environment/auth error, not a data error)."
                )
            starting_at, ending_at = component._resolve_window(context)
            config = component._build_rest_api_config(api_key, starting_at, ending_at)
            if on_schema_change != "allow_all":
                config["resource_defaults"] = {"schema_contract": _resolve_schema_contract(on_schema_change)}

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )
            context.log.info(f"anthropic_usage_ingestion: extracting report_type={report_type!r} starting_at={starting_at!r} ending_at={ending_at!r}")
            load_info = pipeline.run(rest_api_source(config))
            context.log.info(f"anthropic_usage_ingestion: load complete: {load_info}")

            base_metadata = {
                "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                "dataset_name": MetadataValue.text(dataset_name),
                "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                "report_type": MetadataValue.text(report_type),
                "starting_at": MetadataValue.text(starting_at),
            }
            non_sql_destinations = {"filesystem", "delta", "iceberg"}
            is_non_sql = destination in non_sql_destinations
            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(f"destination={destination!r} is not SQL-backed; cannot return DataFrame. Set persist_only=true to silence this warning.")
                return MaterializeResult(metadata=base_metadata)

            try:
                with pipeline.sql_client() as client:
                    with client.execute_query(f"SELECT * FROM {dataset_name}.{report_type}") as cur:
                        df = cur.df()
            except Exception as e:
                context.log.warning(f"Could not load {report_type}: {e}")
                df = pd.DataFrame()

            metadata = {
                **base_metadata,
                "row_count": MetadataValue.int(len(df)),
                "column_count": MetadataValue.int(len(df.columns)),
            }
            if include_preview and len(df) > 0:
                try:
                    _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                    metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            return Output(value=df, metadata=metadata)

        return Definitions(assets=[anthropic_usage_ingestion_asset])


# BEGIN partitions helper (inlined per component; keep copies identical, see tests/test_partition_port_ingestion.py)
def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    partition_dimensions, cron_schedule=None, cron_fmt="%Y-%m-%d", end_offset=0, timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type (flat-fields shape) or partition_dimensions (multi-axis shape), not both.")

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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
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
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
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
# END partitions helper


# BEGIN dlt-schema-contract helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}.")
    return dict(contract)
# END dlt-schema-contract helper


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
