"""REST API Fetcher Asset Component.

Fetch data from REST APIs and materialize as Dagster assets.
Supports authentication, pagination, caching, and various output formats.
"""

import json
import os
import time
from typing import Annotated, Any, Dict, List, Literal, Optional, Union
from io import BytesIO
from datetime import datetime

import requests
import pandas as pd
from dagster import (
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    AssetKey,
    asset,
    Resolvable,
    Model,
    Output,
    MetadataValue,
)
from pydantic import BeforeValidator, Field


class _PartitionKeyOverrideContext:
    """Proxies an AssetExecutionContext but overrides has_partition_key /
    partition_key to look like a normal single-partition run for one key --
    used to process a single_run/multi_run backfill range one key at a
    time, reusing the exact same per-key request/parse logic a normal
    (non-range) run already uses, unmodified."""

    def __init__(self, inner, partition_key: str):
        self._inner = inner
        self._override_pk = partition_key

    @property
    def has_partition_key(self) -> bool:
        return True

    @property
    def partition_key(self) -> str:
        return self._override_pk

    def __getattr__(self, name):
        return getattr(self._inner, name)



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

def _str_scalar_or_list(v):
    """Same reasoning as `_str_list_item` / `_StrList` elsewhere in this repo (see
    soda_check's `variables` field): the str-ification has to live on the type
    annotation itself (BeforeValidator), not a class-level model_validator, so it
    runs as part of Dagster Resolver's own first validation pass. Extended here to
    a field that also accepts a single scalar value."""
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return str(v)
    return v


_StrScalarOrList = Annotated[Union[str, List[str]], BeforeValidator(_str_scalar_or_list)]



class RestApiIngestionComponent(Component, Model, Resolvable):
    """Component for fetching data from REST APIs.

    This asset fetches data from REST API endpoints and materializes the results.
    Supports various authentication methods, response formats, and output options.

    Example:
        ```yaml
        type: dagster_community_components.RestApiIngestionComponent
        attributes:
          asset_name: api_data
          api_url: https://api.example.com/data
          method: GET
          output_format: dataframe
        ```
    """

    asset_name: str = Field(
        description="Name of the asset"
    )

    api_url: str = Field(
        description="URL of the API endpoint to fetch data from"
    )

    method: str = Field(
        default="GET",
        description="HTTP method (GET, POST, PUT, DELETE, etc.)"
    )

    headers: Optional[Union[str, Dict[str, str]]] = Field(
        default=None,
        description="HTTP headers — either a YAML dict ({Authorization: 'Bearer t'}) or a JSON string ('{\"Authorization\": \"Bearer t\"}'). Dict form is recommended (avoids YAML-loader template-resolution gotchas with single-brace strings)."
    )

    params: Optional[Union[str, Dict[str, Any]]] = Field(
        default=None,
        description="Query parameters — YAML dict or JSON string (dict form recommended)."
    )

    body: Optional[Union[str, Dict[str, Any], List[Any]]] = Field(
        default=None,
        description=(
            "Request body for POST/PUT: a YAML dict/list (recommended; e.g. {query: '...'} for GraphQL) or a JSON string. "
            "Dagster's YAML loader can turn a JSON-looking string into a dict, so both forms are accepted."
        ),
    )

    auth_type: Optional[str] = Field(
        default=None,
        description="Authentication type: 'basic', 'bearer', or None"
    )

    auth_username: Optional[str] = Field(
        default=None,
        description="Username for basic authentication (use ${USERNAME} for env var)"
    )

    auth_password: Optional[str] = Field(
        default=None,
        description="Password for basic authentication (use ${PASSWORD} for env var)"
    )

    auth_token: Optional[str] = Field(
        default=None,
        description="Bearer token for authentication (use ${API_TOKEN} for env var)"
    )

    timeout: int = Field(
        default=30,
        description="Request timeout in seconds"
    )

    output_format: str = Field(
        default="dataframe",
        description=(
            "Output format: 'dataframe' (default — parsed JSON wrapped in a "
            "pandas DataFrame ready for downstream transforms), 'json' (raw "
            "Python dict/list — use only if a custom asset consumes it "
            "directly), 'csv', 'parquet', or 'text' / 'html' (raw response "
            "body wrapped in a 1-row DataFrame with a single 'content' column "
            "— useful for HTML scraping)"
        ),
    )

    json_path: Optional[str] = Field(
        default=None,
        description="JSON path to extract data from response (e.g., 'data.results')"
    )

    cache_results: bool = Field(
        default=False,
        description="Whether to cache results locally"
    )

    cache_path: Optional[str] = Field(
        default=None,
        description="Path to cache file (required if cache_results is True)"
    )

    verify_ssl: bool = Field(
        default=True,
        description="Whether to verify SSL certificates"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
    )

    group_name: Optional[str] = Field(
        default=None,
        description="Asset group for organization"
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

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None. The partition key is exposed to api_url and params via {partition_key} (always), plus {partition_date} / {partition_date_next} for time-based partitions.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[_StrScalarOrList] = Field(
        default=None,
        description="Values for static or multi partitioning. Accepts a YAML list (`[1, 2, 3]` or `[us, eu, asia]`) or a single comma-separated string (`'1,2,3'`).",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (one full "
            "request+reshape per partition in the range, each with its own "
            "{partition_key}/{partition_date} templating and endpoints: "
            "dispatch, concatenated together). 'multi_run' launches one run "
            "per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. ONLY supported when "
            "output_format='dataframe' and partition_type != 'multi' -- "
            "build_defs() raises a clear error otherwise, since concatenating "
            "a range of json/csv/parquet/text responses or dispatching a "
            "multi-dimension range has no single well-defined behavior. "
            "'single_run' requires a partition-range-aware IO manager (e.g. a "
            "DB-table IO manager with partition_expr set) -- a generic "
            "filesystem/default IO manager cannot persist a single_run output "
            "spanning multiple partitions and will raise a clear error at "
            "materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

    include_preview_metadata: bool = Field(
        default=False,
        description="Include sample data preview in metadata when output_format is 'dataframe' (first 5 rows as markdown table and interactive preview)"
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

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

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



    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current date partition key.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current static partition value.",
    )

    # ─── Response reshaping (JMESPath) ─────────────────────────────────────
    response_path: Optional[str] = Field(
        default=None,
        description=(
            "JMESPath expression selecting the array of records to iterate. "
            "Used with `column_map` to normalize a nested / heterogeneous API "
            "response into a tabular batch. Example: `output.rateReplyDetails` "
            "or `data.results[?status=='active']`. When both `json_path` and "
            "`response_path` are set, `json_path` runs first (dotted-path pre-"
            "extraction), then `response_path` (JMESPath) selects the array. "
            "Requires `pip install jmespath`."
        ),
    )

    column_map: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Dict of `{output_column: jmespath_expression}` evaluated against "
            "each element of the array selected by `response_path`. Produces "
            "one row per array element with named columns extracted from "
            "arbitrary JSON shapes. Example: "
            "`{rate: 'ratedShipmentDetails[0].totalNetCharge', fuel: 'ratedShipmentDetails[0].surcharges[?type==`FUEL`].amount | [0]'}`. "
            "Requires `pip install jmespath`."
        ),
    )

    # ─── Multi-endpoint dispatch ───────────────────────────────────────────
    endpoints: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Per-partition-value endpoint dispatch — dict keyed by the value of "
            "`partition_static_dim` (multi-partition mode) or by the partition "
            "key itself (single-dim static mode). When set, the top-level "
            "`api_url` / `method` / `headers` / `params` / `auth_*` / "
            "`response_path` / `column_map` fields are OVERRIDDEN by the "
            "endpoint config for the current partition. Each endpoint config "
            "may specify any of: `api_url`, `method`, `headers` (dict), "
            "`params` (dict), `body` (JSON string), `auth_type`, "
            "`auth_username_env_var`, `auth_password_env_var`, "
            "`auth_token_env_var`, `timeout`, `response_path`, `column_map`. "
            "Enables 'N different vendor APIs land in one warehouse table' "
            "with no custom Python (freight carrier rate feeds, per-region "
            "SaaS APIs, per-tenant reporting, etc.)."
        ),
    )

    # ─── Sinks (write batch to a warehouse table) ──────────────────────────
    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional list of sinks that write the fetched DataFrame to a "
            "warehouse table (in addition to returning it as the asset value "
            "for the IO manager). Each sink is a dict — supported keys: "
            "`kind: table`, `resource_key: <name>`, `table: <name>`, "
            "`schema: <optional>`, `if_exists: append|replace` (default "
            "`append`), `mode: upsert_on_match` (partition-rewrite idempotent "
            "DELETE-then-INSERT keyed by `match`), `match: [col, col]` "
            "(required for `mode: upsert_on_match`), `partition_dim_columns: "
            "{output_col: partition_dim_name}` (inject partition values as "
            "columns before writing — useful for multi-partition dispatch "
            "into a single shared table). Auto-detects DuckDB's `.register()` "
            "fast path when the resource yields a DuckDB connection; falls "
            "back to SQLAlchemy `to_sql` for postgres / snowflake / bigquery "
            "/ mysql / mssql / …. `resource_key` must be declared on the "
            "Definitions the component is loaded into."
            " `kind: file` writes the batch to a file instead: `path` (local "
            "path or fsspec URL such as s3://bucket/x.jsonl; `{partition_key}` "
            "is substituted), `format: jsonl|json|csv|parquet` (default from "
            "the extension, else jsonl), `if_exists: replace|append` (default "
            "`replace`; append for jsonl/csv), `header` (csv, default true). "
            "With output_format=json only `kind: file` sinks run."
            " A `kind: file` sink with an fsspec URL also takes `storage_options` (a mapping passed to "
            "fsspec, e.g. account_name, endpoint_url, client_kwargs) and credentials from env vars: "
            "`azure_account_name_env_var`, `azure_account_key_env_var`, `azure_connection_string_env_var`, "
            "`azure_sas_token_env_var`, `azure_tenant_id_env_var`, `azure_client_id_env_var`, "
            "`azure_client_secret_env_var` (abfs/abfss/az paths) and `s3_access_key_id_env_var`, "
            "`s3_secret_access_key_env_var`, `s3_session_token_env_var` (s3 paths). Unset: fsspec's "
            "ambient credentials, as before."
            " `as_received: true` (or `records`) on a `kind: file` sink writes the records exactly as the API returned them, without a DataFrame: missing keys stay missing and integers stay integers (taken after json_path / response_path / column_map, every page). `as_received: responses` writes each whole response body instead. as_received writes jsonl (one object per line, the default) or json (one array)."
        ),
    )

    # ─── Pagination ────────────────────────────────────────────────────────
    pagination: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Follow a paginated API and combine every page's records into one "
            "batch. Unset (default) = one request, as before. Pick ONE way to "
            "find the next page: `next_url_path` (dotted path in the JSON body "
            "to the next page's URL, e.g. `next` or `links.next`; relative URLs "
            "resolve against the current one), `next_url_header` (response "
            "header holding the next URL; `Link` is parsed for rel=\"next\"), "
            "`cursor_path` + `cursor_param` (token from the body sent back as a "
            "query parameter), `offset_param` (query-param offset advanced by "
            "the records received; optional `start_offset`, default 0) or "
            "`page_param` (page number; optional `start_page`, default 1). "
            "Optional for all: `limit_param` + `page_size` (send a page size; "
            "a short page then ends offset/page pagination), `has_more_path` "
            "(dotted path to a boolean; falsy stops), `stop_on_empty` (default "
            "true: a page with no records stops), `max_pages` (default 1000). "
            "Records per page are taken after `json_path` / `response_path` / "
            "`column_map`. Not supported with output_format text/html."
            " ADF-style: `rules: {...}` takes Azure Data Factory REST paginationRules as written (set alone, or with stop_on_empty / max_pages). Keys: `AbsoluteUrl`, `QueryParameters.<name>` (or `QueryParameters['<name>']`), `Headers.<name>`, `{placeholder}` (in api_url, params, headers, body), ADF's variable form `AbsoluteUrl.{v}` / `QueryParameters.{v}` / `Headers.{v}` (a `{v}` placeholder written in api_url / params / headers), `EndCondition:<$.path | Headers.name>`, `MaxRequestNumber`, `SupportRFC5988`. Values: `RANGE:start:end:step` (end may be empty: then an EndCondition or MaxRequestNumber is required; end inclusive), `$.json.path` from the response body, or `Headers.<name>` from the response headers (a missing/empty value ends pagination). EndCondition values: `Empty`, `NonEmpty`, `Exist`, `NonExist`, `Const:<value>`. MaxRequestNumber caps total requests."
        ),
    )

    request_interval_seconds: Optional[float] = Field(
        default=None,
        description=(
            "Seconds to wait between paginated requests (ADF's requestInterval, which defaults to 1 s "
            "in ADF), e.g. 1 or 0.5. Not applied before the first request. Unset (default): no wait, "
            "as before."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Resolve and log each request (method, URL with partition values filled in, query "
            "parameters, header names -- values are not logged -- and the pagination settings) "
            "without sending it. No sink or cache is written; the asset returns an empty result "
            "(an empty DataFrame, [] for json, '' for csv, empty bytes for parquet) and metadata "
            "dry_run: true. Default False."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_request_interval(self):
        if self.request_interval_seconds is not None and self.request_interval_seconds < 0:
            raise ValueError("rest_api_ingestion: request_interval_seconds must be >= 0")
        return self

    @model_validator(mode="after")
    def _validate_pagination(self):
        _validate_pagination_config(self.pagination, self.output_format)
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Rest Api Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        api_url = self.api_url
        method = self.method.upper()
        headers_str = self.headers
        params_str = self.params
        body_str = self.body
        auth_type = self.auth_type
        auth_username = self.auth_username
        auth_password = self.auth_password
        auth_token = self.auth_token
        timeout = self.timeout
        output_format = self.output_format
        json_path = self.json_path
        cache_results = self.cache_results
        cache_path = self.cache_path
        verify_ssl = self.verify_ssl
        description = self.description or f"Fetch data from {api_url}"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        # Infer kinds from component name if not explicitly set
        _comp_name = "rest_api_ingestion"  # component directory name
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

        # Closure-bind the new fields so they're available in the asset function.
        response_path = self.response_path
        column_map = self.column_map
        endpoints = self.endpoints
        sinks = self.sinks or []
        partition_static_dim = self.partition_static_dim
        pagination = self.pagination or None
        _adf_spec = _adf_rules_parse(pagination["rules"]) if pagination and pagination.get("rules") else None
        _adf_vars = [name for (kind, name), _src in (_adf_spec or {}).get("targets", []) if kind == "var"]
        _dry_run = bool(self.dry_run)
        _request_interval = self.request_interval_seconds

        # Compute required_resource_keys from sinks — Dagster wires only what
        # we declare, so this must reflect every `resource_key` we call into.
        required_resource_keys: set = set()
        for _sink in sinks:
            _rk = _sink.get("resource_key")
            if _rk:
                required_resource_keys.add(_rk)

        # Build a partitions definition if partition_type is set.
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition,
                DynamicPartitionsDefinition,
                HourlyPartitionsDefinition,
                MonthlyPartitionsDefinition,
                MultiPartitionsDefinition,
                StaticPartitionsDefinition,
                WeeklyPartitionsDefinition,
            )
            _start = self.partition_start or "2024-01-01"
            # Accept either a list (preferred for dg YAML) or a comma string
            # (legacy / programmatic usage). Both normalize to a list of stripped strings.
            _raw = self.partition_values
            if _raw is None:
                _values = []
            elif isinstance(_raw, str):
                _values = [v.strip() for v in _raw.split(",") if v.strip()]
            else:
                _values = [str(v).strip() for v in _raw if str(v).strip()]
            if self.partition_type == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=_start)
            elif self.partition_type == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=_start)
            elif self.partition_type == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=_start)
            elif self.partition_type == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=_start)
            elif self.partition_type == "static":
                partitions_def = StaticPartitionsDefinition(_values)
            elif self.partition_type == "multi":
                _dim = self.partition_static_dim or "segment"
                partitions_def = MultiPartitionsDefinition({
                    "date": DailyPartitionsDefinition(start_date=_start),
                    _dim: StaticPartitionsDefinition(_values),
                })
            elif self.partition_type == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        _backfill_policy_obj = None
        if self.backfill_policy is not None:
            if self.partition_type == "multi":
                raise ValueError(
                    "backfill_policy is not supported with partition_type='multi' -- "
                    "a multi-dimension range backfill has no single well-defined "
                    "endpoints: dispatch / concatenation behavior here."
                )
            if self.output_format != "dataframe":
                raise ValueError(
                    "backfill_policy requires output_format='dataframe' -- "
                    "concatenating a range of json/csv/parquet/text responses "
                    "has no single well-defined behavior."
                )
            if self.backfill_policy == "single_run":
                _backfill_policy_obj = BackfillPolicy.single_run()
            else:
                _backfill_policy_obj = BackfillPolicy.multi_run(
                    max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
                )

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



        @asset(retry_policy=_retry_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=required_resource_keys or None,
            backfill_policy=_backfill_policy_obj,
        )
        def rest_api_asset(context: AssetExecutionContext):
            """Asset that fetches data from REST API."""

            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            _pages_seen: List[int] = []
            # Objects as the API returned them, for `kind: file` sinks with `as_received`.
            _received_records: List[Any] = []
            _received_responses: List[Any] = []

            def _run_api_call(ctx):
                # These start bound to the top-level fields but may be overridden
                # by per-partition endpoint dispatch below.
                _api_url = api_url
                _method = method
                _headers_str = headers_str
                _params_str = params_str
                _body_str = body_str
                _auth_type = auth_type
                # ${VAR} in credentials is read from the environment at run time (the docs promise it).
                _auth_username = os.path.expandvars(auth_username) if auth_username else auth_username
                _auth_password = os.path.expandvars(auth_password) if auth_password else auth_password
                _auth_token = os.path.expandvars(auth_token) if auth_token else auth_token
                _timeout = timeout
                _response_path = response_path
                _column_map = column_map

                # Check if running in partitioned mode
                partition_date = None
                partition_dim_values: Dict[str, str] = {}
                if ctx.has_partition_key:
                    pk = ctx.partition_key
                    # MultiPartitionKey has .keys_by_dimension; single-dim is a str.
                    if hasattr(pk, "keys_by_dimension"):
                        partition_dim_values = dict(pk.keys_by_dimension)
                        _date_str = partition_dim_values.get("date")
                        if _date_str:
                            try:
                                partition_date = datetime.strptime(_date_str, "%Y-%m-%d")
                            except ValueError:
                                pass
                        ctx.log.info(
                            f"Fetching API data for multi-partition {dict(partition_dim_values)}"
                        )
                    else:
                        # Single-dim: try to parse as date, else treat as opaque key.
                        try:
                            partition_date = datetime.strptime(pk, "%Y-%m-%d")
                            ctx.log.info(f"Fetching API data for partition {pk}")
                        except ValueError:
                            ctx.log.info(
                                f"Fetching API data for static partition {pk!r}"
                            )
                else:
                    ctx.log.info("Fetching API data (non-partitioned)")

                # ── Per-partition endpoint dispatch ──────────────────────────
                # When `endpoints:` is set, look up the config keyed by the
                # partition dim value and OVERRIDE api_url + auth + params +
                # response_path + column_map for this run only.
                if endpoints:
                    if partition_dim_values:
                        dim_name = partition_static_dim or next(
                            (d for d in partition_dim_values if d != "date"),
                            None,
                        )
                        dim_value = partition_dim_values.get(dim_name) if dim_name else None
                    else:
                        dim_value = ctx.partition_key if ctx.has_partition_key else None
                    if dim_value is None:
                        raise ValueError(
                            "endpoints: dispatch requires a partition_static_dim value "
                            "(multi-partition mode) or a single-dim static partition key"
                        )
                    ep = endpoints.get(str(dim_value))
                    if ep is None:
                        raise ValueError(
                            f"endpoints: no config for partition value {dim_value!r}. "
                            f"Configured keys: {sorted(endpoints.keys())}"
                        )
                    # Override top-level fields with endpoint config.
                    _api_url = ep.get("api_url", _api_url)
                    _method = (ep.get("method") or _method).upper()
                    _headers_str = ep.get("headers", _headers_str)
                    _params_str = ep.get("params", _params_str)
                    _body_str = ep.get("body", _body_str)
                    _auth_type = ep.get("auth_type", _auth_type)
                    _timeout = ep.get("timeout", _timeout)
                    _response_path = ep.get("response_path", _response_path)
                    _column_map = ep.get("column_map", _column_map)
                    # Auth via env vars only in endpoint config (safer than
                    # putting raw secrets in per-endpoint YAML).
                    if ep.get("auth_username_env_var"):
                        _auth_username = os.environ.get(ep["auth_username_env_var"])
                    if ep.get("auth_password_env_var"):
                        _auth_password = os.environ.get(ep["auth_password_env_var"])
                    if ep.get("auth_token_env_var"):
                        _auth_token = os.environ.get(ep["auth_token_env_var"])
                    ctx.log.info(
                        f"endpoints: dispatched to {dim_value!r} → {_api_url}"
                    )

                # Parse headers (accept dict or JSON string)
                headers = {}
                if _headers_str:
                    if isinstance(_headers_str, dict):
                        headers = dict(_headers_str)
                    else:
                        try:
                            headers = json.loads(_headers_str)
                        except json.JSONDecodeError as e:
                            ctx.log.error(f"Invalid headers JSON: {e}")
                            raise

                # Parse params (accept dict or JSON string)
                params = {}
                if _params_str:
                    if isinstance(_params_str, dict):
                        params = dict(_params_str)
                    else:
                        try:
                            params = json.loads(_params_str)
                        except json.JSONDecodeError as e:
                            ctx.log.error(f"Invalid params JSON: {e}")
                            raise

                # Add partition date to params if available.
                # This allows API queries to filter by date using the partition.
                # Skip the auto-inject if the user has already opted into the more
                # explicit {partition_date} / {partition_date_next} templating, since
                # APIs that need explicit param names (USGS, etc.) reject the extras
                # with 400 Unknown Parameter.
                if isinstance(_params_str, dict):
                    _params_text = " ".join(str(v) for v in _params_str.values())
                else:
                    _params_text = _params_str or ""
                _user_uses_templating = (
                    "{partition_date}" in _params_text
                    or "{partition_date_next}" in _params_text
                    or "{partition_key}" in _params_text
                    or "{partition_date}" in (_api_url or "")
                    or "{partition_key}" in (_api_url or "")
                )
                if partition_date and not _user_uses_templating:
                    params["date"] = partition_date.strftime("%Y-%m-%d")
                    params["partition_date"] = partition_date.strftime("%Y-%m-%d")

                # Format-string templating in api_url and params values.
                from datetime import timedelta
                _template_vars = {
                    "partition_key": (
                        str(ctx.partition_key) if ctx.has_partition_key else ""
                    ),
                    "partition_date": (
                        partition_date.strftime("%Y-%m-%d") if partition_date else ""
                    ),
                    "partition_date_next": (
                        (partition_date + timedelta(days=1)).strftime("%Y-%m-%d")
                        if partition_date
                        else ""
                    ),
                    # Expose every dim of a multi-partition key too, so users can
                    # write `?carrier={carrier}&region={region}` in a static-dim
                    # partition setup.
                    **{k: str(v) for k, v in partition_dim_values.items()},
                    # ADF pagination {placeholder}s survive this pass; filled per request.
                    **{n: "{" + n + "}" for n in _adf_vars},
                }
                try:
                    _resolved_url = _api_url.format(**_template_vars)
                except (KeyError, IndexError):
                    _resolved_url = _api_url
                for k, v in list(params.items()):
                    if isinstance(v, str):
                        try:
                            params[k] = v.format(**_template_vars)
                        except (KeyError, IndexError):
                            pass

                # Parse body
                body = None
                if isinstance(_body_str, (dict, list)):
                    body = _body_str
                elif _body_str:
                    try:
                        body = json.loads(_body_str)
                    except json.JSONDecodeError as e:
                        ctx.log.error(f"Invalid body JSON: {e}")
                        raise

                # Setup authentication
                auth = None
                if _auth_type == "basic" and _auth_username and _auth_password:
                    auth = (_auth_username, _auth_password)
                elif _auth_type == "bearer" and _auth_token:
                    headers["Authorization"] = f"Bearer {_auth_token}"

                # Pagination state (one pass through the loop when unset).
                _pg = pagination or {}
                _page_url = _resolved_url
                _page_params = dict(params)
                if _pg.get("limit_param") and _pg.get("page_size"):
                    _page_params[_pg["limit_param"]] = _pg["page_size"]
                if _pg.get("offset_param"):
                    _pg_offset = int(_pg.get("start_offset", 0) or 0)
                    _page_params[_pg["offset_param"]] = _pg_offset
                if _pg.get("page_param"):
                    _pg_page = int(_pg.get("start_page", 1) if _pg.get("start_page") is not None else 1)
                    _page_params[_pg["page_param"]] = _pg_page
                _pg_records: List[Any] = []
                _pg_count = 0
                _pg_max = int(_pg.get("max_pages") or 1000)
                _adf_state = None
                if _adf_spec is not None:
                    _adf_state = _adf_first_request(_adf_spec, _page_url, _page_params)
                    if _adf_spec["max"] is not None:
                        _pg_max = _adf_spec["max"] if not _pg.get("max_pages") else min(_adf_spec["max"], _pg_max)
                while True:
                    _req_headers = headers
                    _req_body = body
                    if _adf_state is not None:
                        _vars = {n: _adf_state["vars"].get(n, "") for n in _adf_vars}
                        _page_url = _adf_substitute(_adf_state["url"], _vars)
                        _page_params = _adf_substitute(_adf_state["params"], _vars)
                        _req_headers = {
                            k: str(v) for k, v in _adf_substitute({**headers, **_adf_state["headers"]}, _vars).items()
                        }
                        _req_body = _adf_substitute(body, _vars)
                    if _dry_run:
                        ctx.log.info(
                            f"[dry_run] would send {_method} {_page_url} params={_page_params or {}} "
                            f"headers={sorted(_req_headers or {})} body={'set' if _req_body else 'none'} "
                            f"pagination={pagination or 'none'} request_interval_seconds={_request_interval}"
                        )
                        return None, None, _api_url, _method, partition_dim_values, (ctx.partition_key if ctx.has_partition_key else None)
                    if _pg_count and _request_interval:
                        time.sleep(_request_interval)
                    # Make API request
                    ctx.log.info(f"Fetching data from {_page_url}")
                    ctx.log.info(f"Method: {_method}")

                    try:
                        response = requests.request(
                            method=_method,
                            url=_page_url,
                            headers=_req_headers if _req_headers else None,
                            params=_page_params if _page_params else None,
                            json=_req_body if _req_body else None,
                            auth=auth,
                            timeout=_timeout,
                            verify=verify_ssl,
                        )
                        response.raise_for_status()
                    except requests.exceptions.RequestException as e:
                        ctx.log.error(f"API request failed: {e}")
                        raise

                    # Parse response. For text/html output we always want raw text;
                    # otherwise try JSON first and fall back to text.
                    if output_format in ("text", "html"):
                        data = response.text
                    else:
                        try:
                            data = response.json()
                        except json.JSONDecodeError:
                            ctx.log.warning("Response is not JSON, returning raw text")
                            data = response.text

                    ctx.log.info(f"Successfully fetched data (status: {response.status_code})")

                    _raw_body = data
                    _received_responses.append(_raw_body)
                    # Extract data using JSON path if provided
                    if json_path and isinstance(data, dict):
                        parts = json_path.split('.')
                        for part in parts:
                            if isinstance(data, dict) and part in data:
                                data = data[part]
                            else:
                                ctx.log.warning(f"JSON path '{json_path}' not found in response")
                                break

                    # JMESPath response reshaping — `response_path` selects the array,
                    # `column_map` extracts named columns per element. Together they
                    # normalize a nested / heterogeneous response into a tabular batch
                    # with a known schema. Lazy-import jmespath (optional dep).
                    if _response_path or _column_map:
                        try:
                            import jmespath
                        except ImportError as e:
                            raise ImportError(
                                "response_path / column_map require jmespath. "
                                "Install with: pip install jmespath"
                            ) from e
                        _rp = (_response_path or "").lstrip("$.").lstrip(".")
                        array = jmespath.search(_rp, data) if _rp else data
                        if array is None:
                            ctx.log.warning(
                                f"response_path {_response_path!r} matched nothing; "
                                f"emitting empty batch"
                            )
                            array = []
                        elif not isinstance(array, list):
                            # Wrap a single object as a 1-element list so column_map
                            # still applies uniformly.
                            array = [array]
                        if _column_map:
                            rows = [
                                {col: jmespath.search(expr, item) for col, expr in _column_map.items()}
                                for item in array
                            ]
                            data = rows
                        else:
                            data = array

                    if not pagination:
                        break
                    _pg_count += 1
                    _page_records = data if isinstance(data, list) else ([] if data is None else [data])
                    _pg_records.extend(_page_records)
                    if _adf_state is not None:
                        _next = _adf_next_request(
                            _adf_spec, _adf_state, _raw_body, response, len(_page_records),
                            stop_on_empty=_pg.get("stop_on_empty", True),
                        )
                    else:
                        _next = _next_page(
                            _pg, _raw_body, response, _page_url, _page_params, len(_page_records)
                        )
                    if _next is None:
                        break
                    if _pg_count >= _pg_max:
                        if _adf_spec is not None and _adf_spec["max"] == _pg_max:
                            ctx.log.info(f"pagination: MaxRequestNumber={_pg_max} reached")
                        else:
                            ctx.log.warning(
                                f"pagination: stopped at max_pages={_pg_max}; more pages may exist"
                            )
                        break
                    if _adf_state is not None:
                        _adf_state = _next
                    else:
                        _page_url, _page_params = _next
                if pagination:
                    data = _pg_records
                    ctx.log.info(
                        f"pagination: {_pg_count} page(s), {len(_pg_records)} record(s)"
                    )
                    _pages_seen.append(_pg_count)
                if output_format not in ("text", "html"):
                    if isinstance(data, list):
                        _received_records.extend(data)
                    elif data is not None:
                        _received_records.append(data)

                # Format output
                # Two valid dict shapes coming from APIs:
                #   1) columnar: {col: [v1, v2, ...]} — parallel lists of equal length
                #   2) row:      {field: scalar}     — a single record
                # Detect columnar so we don't produce a 1-row df with list-valued cells.
                def _to_df(payload, dest_label: str) -> pd.DataFrame:
                    if isinstance(payload, list):
                        return pd.DataFrame(payload)
                    if isinstance(payload, dict):
                        _vals = list(payload.values())
                        _is_columnar = (
                            len(_vals) > 0
                            and all(isinstance(v, list) for v in _vals)
                            and len(set(len(v) for v in _vals)) == 1
                        )
                        return pd.DataFrame(payload) if _is_columnar else pd.DataFrame([payload])
                    ctx.log.error(f"Cannot convert {type(payload)} to {dest_label}")
                    raise ValueError(f"Cannot convert {type(payload)} to {dest_label}")

                if output_format == "json":
                    result = data

                elif output_format == "dataframe":
                    result = _to_df(data, "DataFrame")

                elif output_format == "csv":
                    result = _to_df(data, "CSV").to_csv(index=False)

                elif output_format == "parquet":
                    buffer = BytesIO()
                    _to_df(data, "Parquet").to_parquet(buffer, index=False)
                    result = buffer.getvalue()

                elif output_format in ("text", "html"):
                    # Wrap raw response body in a 1-row DataFrame so downstream
                    # transforms like html_parser, regex_parser, markdown_stripper
                    # have a column to operate on.
                    result = pd.DataFrame({"content": [str(data)]})

                else:
                    ctx.log.error(f"Unknown output format: {output_format}")
                    raise ValueError(f"Unknown output format: {output_format}")
                return result, response, _api_url, _method, partition_dim_values, (ctx.partition_key if ctx.has_partition_key else None)

            # Partition key(s) this call must process: a normal tick calls
            # _run_api_call once with the real context (unchanged behavior
            # from before this field existed); a single_run/multi_run
            # backfill range calls it once per key via a lightweight context
            # shim that overrides has_partition_key/partition_key for that
            # one key, reusing the exact same per-key request/reshape logic
            # unmodified, then concatenates the per-key DataFrames.
            # build_defs() only ever wires backfill_policy when
            # output_format='dataframe' and partition_type != 'multi', so
            # `result` here is always a DataFrame in the range case.
            _range_row_counts = None
            if context.has_partition_key_range:
                partition_keys_in_range = list(context.partition_keys)
                _chunks = []
                _range_row_counts = []
                for _pk in partition_keys_in_range:
                    _shim = _PartitionKeyOverrideContext(context, _pk)
                    _result_one, response, _api_url, _method, partition_dim_values, _ = _run_api_call(_shim)
                    if _dry_run:
                        continue
                    _chunks.append(_result_one)
                    _range_row_counts.append((_pk, len(_result_one)))
                if not _dry_run:
                    result = pd.concat(_chunks, ignore_index=True) if len(_chunks) > 1 else _chunks[0]
            else:
                result, response, _api_url, _method, partition_dim_values, _ = _run_api_call(context)

            if _dry_run:
                context.add_output_metadata({"dry_run": True, "api_url": _api_url, "method": _method})
                if output_format == "json":
                    return []
                if output_format == "csv":
                    return ""
                if output_format == "parquet":
                    return b""
                return pd.DataFrame()

            # Cache results if requested
            if cache_results and cache_path:
                context.log.info(f"Caching results to {cache_path}")
                if output_format == "json":
                    with open(cache_path, 'w', encoding="utf-8") as f:
                        json.dump(result, f, indent=2)
                elif output_format == "dataframe":
                    result.to_parquet(cache_path, index=False)
                elif output_format == "csv":
                    with open(cache_path, 'w', encoding="utf-8") as f:
                        f.write(result)
                elif output_format == "parquet":
                    with open(cache_path, 'wb') as f:
                        f.write(result)

            # Add metadata
            metadata = {
                "api_url": _api_url,
                "method": _method,
                "status_code": response.status_code,
            }
            if _pages_seen:
                metadata["pages"] = sum(_pages_seen)

            if output_format in ["dataframe", "csv", "parquet"]:
                if output_format == "dataframe":
                    df = result
                elif output_format == "csv":
                    df = pd.read_csv(BytesIO(result.encode()))
                else:  # parquet
                    df = pd.read_parquet(BytesIO(result))

                metadata.update({
                    "num_rows": len(df),
                    "num_columns": len(df.columns),
                    "columns": list(df.columns),
                })

            # ── Sinks: write the batch to configured warehouse tables ────
            # Auto-detects DuckDB `.register()` fast path; falls back to
            # SQLAlchemy `to_sql`. Supports `mode: upsert_on_match` for
            # partition-rewrite idempotency (DELETE + INSERT in a tx).
            _json_file_sinks = output_format == "json" and any(
                (s.get("kind") or "table").lower() == "file" for s in sinks
            )
            _needs_json_df = _json_file_sinks and any(
                (s.get("kind") or "table").lower() == "file" and not _as_received_mode(s) for s in sinks
            )
            if _needs_json_df:
                # json output: only `kind: file` sinks run (table sinks are ignored
                # for json output, as they always were).
                if isinstance(result, list):
                    df = pd.DataFrame(result)
                elif isinstance(result, dict):
                    df = pd.DataFrame([result])
                else:
                    raise ValueError(
                        "rest_api_ingestion file sink: output_format=json needs a list "
                        f"or object of records (got {type(result).__name__})"
                    )
            if sinks and (output_format in ("dataframe", "csv", "parquet") or _json_file_sinks):
                from contextlib import nullcontext
                # We already have `df` above for these output formats.
                sink_df = df.copy() if (output_format != "json" or _needs_json_df) else None  # avoid mutating the asset's return value
                for sink in sinks:
                    kind = (sink.get("kind") or "table").lower()
                    if kind == "file" and _as_received_mode(sink):
                        _objs = _received_responses if _as_received_mode(sink) == "responses" else _received_records
                        _fpath, _ffmt = _write_file_sink_as_received(
                            sink, _objs,
                            str(context.partition_key) if context.has_partition_key else "",
                        )
                        metadata[f"sink/{_fpath}/rows"] = len(_objs)
                        metadata[f"sink/{_fpath}/format"] = _ffmt
                        context.log.info(f"sink → {_fpath} ({_ffmt}, {len(_objs)} objects as received)")
                        continue
                    if kind == "file":
                        _fpath, _ffmt = _write_file_sink(
                            sink, sink_df,
                            str(context.partition_key) if context.has_partition_key else "",
                        )
                        metadata[f"sink/{_fpath}/rows"] = len(sink_df)
                        metadata[f"sink/{_fpath}/format"] = _ffmt
                        context.log.info(f"sink → {_fpath} ({_ffmt}, {len(sink_df)} rows)")
                        continue
                    if output_format == "json":
                        continue
                    if kind != "table":
                        raise ValueError(
                            f"rest_api_ingestion sinks: kind must be table or file "
                            f"(got {kind!r})"
                        )
                    sink_resource_key = sink.get("resource_key")
                    if not sink_resource_key:
                        raise ValueError("sink kind=table requires 'resource_key'")
                    sink_table = sink.get("table")
                    if not sink_table:
                        raise ValueError("sink kind=table requires 'table'")
                    sink_schema = sink.get("schema")
                    sink_if_exists = sink.get("if_exists", "append")
                    sink_mode = (sink.get("mode") or "").lower() or None
                    sink_match: List[str] = list(sink.get("match") or [])
                    if sink_mode == "upsert_on_match" and not sink_match:
                        raise ValueError(
                            "sink mode=upsert_on_match requires 'match: [col, ...]'"
                        )
                    # Inject partition dim values as columns before write.
                    _pdc = sink.get("partition_dim_columns") or {}
                    for col_name, dim_name in _pdc.items():
                        if dim_name in partition_dim_values:
                            sink_df[col_name] = partition_dim_values[dim_name]
                        elif dim_name == "partition_key" and context.has_partition_key:
                            sink_df[col_name] = str(context.partition_key)
                        elif dim_name == "partition_key" and _range_row_counts is not None:
                            # single_run/multi_run backfill range: no single
                            # context.partition_key exists (it covers a range)
                            # -- assign each row the key of the chunk it came
                            # from, in the same order chunks were concatenated.
                            sink_df[col_name] = [
                                str(pk) for pk, count in _range_row_counts for _ in range(count)
                            ]
                        else:
                            context.log.warning(
                                f"partition_dim_columns: dim {dim_name!r} not found "
                                f"on partition_key; column {col_name!r} left unset"
                            )

                    resource = getattr(context.resources, sink_resource_key)

                    def _acquire():
                        if hasattr(resource, "get_connection"):
                            gc = resource.get_connection()
                            return gc if hasattr(gc, "__enter__") else nullcontext(gc)
                        if hasattr(resource, "get_engine"):
                            eng = resource.get_engine()
                            return eng if hasattr(eng, "__enter__") else nullcontext(eng)
                        raise ValueError(
                            f"sink resource {sink_resource_key!r} must expose "
                            f".get_connection() or .get_engine()"
                        )

                    qualified = f"{sink_schema}.{sink_table}" if sink_schema else sink_table
                    with _acquire() as conn:
                        # Fast path: DuckDB .register() / .execute() / .unregister().
                        if (
                            hasattr(conn, "register")
                            and hasattr(conn, "execute")
                            and hasattr(conn, "unregister")
                        ):
                            conn.register("_rest_sink_batch", sink_df)
                            try:
                                if sink_mode == "upsert_on_match":
                                    conn.execute(
                                        f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                                        f"SELECT * FROM _rest_sink_batch WHERE 1=0"
                                    )
                                    match_tuple = ", ".join(sink_match)
                                    conn.execute("BEGIN TRANSACTION")
                                    try:
                                        conn.execute(
                                            f"DELETE FROM {qualified} WHERE ({match_tuple}) IN "
                                            f"(SELECT DISTINCT {match_tuple} FROM _rest_sink_batch)"
                                        )
                                        conn.execute(
                                            f"INSERT INTO {qualified} "
                                            f"SELECT * FROM _rest_sink_batch"
                                        )
                                        conn.execute("COMMIT")
                                    except Exception:
                                        conn.execute("ROLLBACK")
                                        raise
                                elif sink_if_exists == "replace":
                                    conn.execute(
                                        f"CREATE OR REPLACE TABLE {qualified} AS "
                                        f"SELECT * FROM _rest_sink_batch"
                                    )
                                else:
                                    conn.execute(
                                        f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                                        f"SELECT * FROM _rest_sink_batch WHERE 1=0"
                                    )
                                    conn.execute("BEGIN TRANSACTION")
                                    try:
                                        conn.execute(
                                            f"INSERT INTO {qualified} "
                                            f"SELECT * FROM _rest_sink_batch"
                                        )
                                        conn.execute("COMMIT")
                                    except Exception:
                                        conn.execute("ROLLBACK")
                                        raise
                                metadata[f"sink/{qualified}/fast_path"] = "duckdb-register"
                            finally:
                                try:
                                    conn.unregister("_rest_sink_batch")
                                except Exception:  # noqa: BLE001
                                    pass
                        else:
                            # SQLAlchemy fallback path.
                            if sink_mode == "upsert_on_match":
                                from sqlalchemy import text as _sa_text
                                distinct = sink_df[sink_match].drop_duplicates()
                                match_tuple = ", ".join(sink_match)
                                if len(distinct) > 0:
                                    placeholders = ", ".join(
                                        "(" + ", ".join(f":v{i}_{j}" for j in range(len(sink_match))) + ")"
                                        for i in range(len(distinct))
                                    )
                                    params_sql = {}
                                    for i, row in enumerate(distinct.itertuples(index=False)):
                                        for j, v in enumerate(row):
                                            params_sql[f"v{i}_{j}"] = v
                                    tx = conn.begin() if hasattr(conn, "begin") else None
                                    if tx is not None:
                                        with tx as _c:
                                            _c.execute(
                                                _sa_text(
                                                    f"DELETE FROM {qualified} "
                                                    f"WHERE ({match_tuple}) IN ({placeholders})"
                                                ),
                                                params_sql,
                                            )
                                            sink_df.to_sql(
                                                sink_table, _c, schema=sink_schema,
                                                if_exists="append", index=False,
                                            )
                                    else:
                                        sink_df.to_sql(
                                            sink_table, conn, schema=sink_schema,
                                            if_exists="append", index=False,
                                        )
                                else:
                                    sink_df.to_sql(
                                        sink_table, conn, schema=sink_schema,
                                        if_exists="append", index=False,
                                    )
                            else:
                                sink_df.to_sql(
                                    sink_table, conn, schema=sink_schema,
                                    if_exists=sink_if_exists, index=False,
                                )
                            metadata[f"sink/{qualified}/fast_path"] = "sqlalchemy-to_sql"

                    metadata[f"sink/{qualified}/rows"] = len(sink_df)
                    metadata[f"sink/{qualified}/mode"] = (
                        f"upsert_on_match({','.join(sink_match)})"
                        if sink_mode == "upsert_on_match"
                        else sink_if_exists
                    )
                    context.log.info(
                        f"sink → {qualified} (via {sink_resource_key}, "
                        f"{metadata[f'sink/{qualified}/mode']}, "
                        f"{len(sink_df)} rows)"
                    )

            context.add_output_metadata(metadata)

            # Return with sample metadata if requested and output is a DataFrame
            if include_preview and output_format == "dataframe" and isinstance(result, pd.DataFrame) and len(result) > 0:
                context.add_output_metadata({
                        "dagster/row_count": len(result),
                        "row_count": len(result),
                        "columns": result.columns.tolist(),
                        "preview": MetadataValue.md(result.head().to_markdown())
                    })
                return result
            else:
                return result

        return Definitions(assets=[rest_api_asset])


_PAGINATION_KEYS = {
    "next_url_path", "next_url_header", "cursor_path", "cursor_param",
    "offset_param", "start_offset", "page_param", "start_page",
    "limit_param", "page_size", "has_more_path", "stop_on_empty", "max_pages", "rules",
}
_PAGINATION_MODES = ("next_url_path", "next_url_header", "cursor_path", "offset_param", "page_param", "rules")


def _validate_pagination_config(pg, output_format=None):
    """Reject unknown keys / ambiguous modes in `pagination` at load time."""
    if pg is None:
        return
    if not isinstance(pg, dict):
        raise ValueError("pagination must be a mapping")
    unknown = sorted(set(pg) - _PAGINATION_KEYS)
    if unknown:
        raise ValueError(
            f"pagination: unknown key(s) {unknown}; allowed: {sorted(_PAGINATION_KEYS)}"
        )
    modes = [m for m in _PAGINATION_MODES if pg.get(m)]
    if len(modes) != 1:
        raise ValueError(
            "pagination: set exactly one of next_url_path, next_url_header, "
            f"cursor_path (+ cursor_param), offset_param, page_param, rules (got {modes or 'none'})"
        )
    if pg.get("rules"):
        extra = sorted(set(pg) - {"rules", "stop_on_empty", "max_pages"})
        if extra:
            raise ValueError(f"pagination: rules can be combined only with stop_on_empty / max_pages (got {extra})")
        _adf_rules_parse(pg["rules"])
    if pg.get("cursor_path") and not pg.get("cursor_param"):
        raise ValueError("pagination: cursor_path needs cursor_param")
    for k in ("page_size", "max_pages"):
        if pg.get(k) is not None and int(pg[k]) < 1:
            raise ValueError(f"pagination: {k} must be >= 1")
    if output_format in ("text", "html"):
        raise ValueError("pagination is not supported with output_format text/html")


def _dig(obj, dotted):
    """Follow a dotted path (`links.next`, `items.0.id`) through dicts/lists; None if absent."""
    cur = obj
    for part in str(dotted).split("."):
        if isinstance(cur, dict):
            cur = cur.get(part)
        elif isinstance(cur, list) and part.lstrip("-").isdigit():
            try:
                cur = cur[int(part)]
            except IndexError:
                return None
        else:
            return None
        if cur is None:
            return None
    return cur


def _link_header_next(value):
    """The rel="next" URL of an RFC 8288 Link header, or None."""
    for part in str(value or "").split(","):
        bits = part.split(";")
        url = bits[0].strip()
        if url.startswith("<") and url.endswith(">"):
            for b in bits[1:]:
                k, _, v = b.strip().partition("=")
                if k.strip().lower() == "rel" and "next" in v.strip().strip('"').lower().split():
                    return url[1:-1]
    return None


def _next_page(pg, body, response, url, params, n_records):
    """(next_url, next_params) for the next request, or None when pagination ends."""
    from urllib.parse import urljoin

    if pg.get("stop_on_empty", True) and n_records == 0:
        return None
    if pg.get("has_more_path") and not _dig(body, pg["has_more_path"]):
        return None
    if pg.get("next_url_path") or pg.get("next_url_header"):
        if pg.get("next_url_path"):
            nxt = _dig(body, pg["next_url_path"]) if isinstance(body, (dict, list)) else None
        else:
            hname = pg["next_url_header"]
            raw = response.headers.get(hname)
            nxt = _link_header_next(raw) if hname.lower() == "link" else raw
        if not nxt or not isinstance(nxt, str):
            return None
        # The next URL carries its own query string: don't resend the first page's params.
        return urljoin(url, nxt), {}
    page_size = pg.get("page_size")
    if pg.get("cursor_path"):
        cur = _dig(body, pg["cursor_path"]) if isinstance(body, (dict, list)) else None
        if cur in (None, ""):
            return None
        return url, {**params, pg["cursor_param"]: cur}
    if page_size and n_records < int(page_size):
        return None
    if pg.get("offset_param"):
        key = pg["offset_param"]
        return url, {**params, key: int(params.get(key, 0)) + (n_records or int(page_size or 0))}
    key = pg["page_param"]
    return url, {**params, key: int(params.get(key, 1)) + 1}


def _write_file_sink(sink, df, partition_key=""):
    """Write the batch for a `kind: file` sink. Returns (path, format)."""
    path = sink.get("path")
    if not path:
        raise ValueError("sink kind=file requires 'path'")
    path = str(path).replace("{partition_key}", partition_key or "")
    fmt = (sink.get("format") or "").lower()
    if not fmt:
        ext = path.rsplit(".", 1)[-1].lower() if "." in path.rsplit("/", 1)[-1] else ""
        fmt = {"jsonl": "jsonl", "ndjson": "jsonl", "json": "json", "csv": "csv",
               "parquet": "parquet", "pq": "parquet"}.get(ext, "jsonl")
    if fmt not in ("jsonl", "json", "csv", "parquet"):
        raise ValueError(f"sink kind=file: format must be jsonl, json, csv or parquet (got {fmt!r})")
    if_exists = (sink.get("if_exists") or "replace").lower()
    if if_exists not in ("replace", "append"):
        raise ValueError("sink kind=file: if_exists must be replace or append")
    if if_exists == "append" and fmt not in ("jsonl", "csv"):
        raise ValueError("sink kind=file: if_exists=append works with jsonl and csv only")
    if fmt == "jsonl":
        payload = df.to_json(orient="records", lines=True, date_format="iso")
        if payload and not payload.endswith("\n"):
            payload += "\n"
        data = payload.encode("utf-8")
    elif fmt == "json":
        data = df.to_json(orient="records", date_format="iso").encode("utf-8")
    elif fmt == "csv":
        data = None
    else:
        buf = BytesIO()
        df.to_parquet(buf, index=False)
        data = buf.getvalue()

    opener, exists = _file_sink_target(path, sink)
    mode = "ab" if if_exists == "append" else "wb"
    if fmt == "csv":
        header = sink.get("header", True) and not (if_exists == "append" and exists)
        data = df.to_csv(index=False, header=header).encode("utf-8")
    with opener(mode) as f:
        f.write(data)
    return path, fmt

# ─── ADF-style pagination rules (`pagination: {rules: {...}}`) ────────────
# Mirrors Azure Data Factory's REST connector paginationRules: keys
# AbsoluteUrl, QueryParameters.<name>, Headers.<name>, {placeholder},
# EndCondition:<$.path | Headers.name>, MaxRequestNumber, SupportRFC5988;
# values RANGE:start:end:step, $.json.path (from the response body) or
# Headers.<name> (from the response headers).
_ADF_END_CONDITIONS = ("empty", "nonempty", "exist", "nonexist")


def _adf_target_name(key, prefix):
    """`QueryParameters.x` / `QueryParameters['x']` -> 'x' (None if `key` lacks the prefix)."""
    if key.startswith(prefix + "."):
        return key[len(prefix) + 1:]
    if key.startswith(prefix + "[") and key.endswith("]"):
        return key[len(prefix) + 1:-1].strip().strip("'\"")
    return None


def _adf_variable_target(key):
    """ADF's variable form `AbsoluteUrl.{v}` / `QueryParameters.{v}` / `Headers.{v}` -> 'v': the rule fills
    a `{v}` placeholder written in the URL / a query-parameter value / a header value (None otherwise)."""
    for prefix in ("AbsoluteUrl", "QueryParameters", "Headers"):
        if key.lower().startswith(prefix.lower() + "."):
            name = key[len(prefix) + 1:].strip()
            if name.startswith("{") and name.endswith("}") and len(name) > 2:
                return name[1:-1]
    return None


def _adf_parse_source(value, key):
    """A rule value -> ('range', start, end|None, step) | ('body', path) | ('header', name)."""
    v = str(value).strip()
    if v.upper().startswith("RANGE:"):
        parts = v[6:].split(":")
        if len(parts) not in (2, 3) or not parts[0].strip():
            raise ValueError(f"pagination.rules[{key!r}]: RANGE needs RANGE:start:end:step (end may be empty), got {v!r}")
        try:
            start = int(parts[0])
            end = int(parts[1]) if parts[1].strip() else None
            step = int(parts[2]) if len(parts) == 3 and parts[2].strip() else 1
        except ValueError as e:
            raise ValueError(f"pagination.rules[{key!r}]: RANGE bounds must be integers, got {v!r}") from e
        if step == 0:
            raise ValueError(f"pagination.rules[{key!r}]: RANGE step must not be 0")
        return ("range", start, end, step)
    if v.startswith("$"):
        return ("body", v)
    name = _adf_target_name(v, "Headers")
    if name:
        return ("header", name)
    raise ValueError(
        f"pagination.rules[{key!r}]: value must be RANGE:start:end:step, a $.json.path "
        f"or Headers.<response header>, got {v!r}"
    )


def _adf_rules_parse(rules):
    """Validate ADF pagination rules and return a normalized spec dict."""
    if not isinstance(rules, dict) or not rules:
        raise ValueError("pagination.rules must be a non-empty mapping of ADF pagination rules")
    spec = {"targets": [], "end": [], "max": None, "rfc5988": False}
    for key, value in rules.items():
        k = str(key).strip()
        kl = k.lower()
        if kl == "maxrequestnumber":
            spec["max"] = int(value)
            if spec["max"] < 1:
                raise ValueError("pagination.rules: MaxRequestNumber must be >= 1")
            continue
        if kl == "supportrfc5988":
            spec["rfc5988"] = str(value).strip().lower() in ("true", "1", "yes")
            continue
        if kl.startswith("endcondition:"):
            src = _adf_parse_source(k.split(":", 1)[1], k)
            if src[0] == "range":
                raise ValueError(f"pagination.rules[{k!r}]: an EndCondition reads $.path or Headers.<name>")
            cond = str(value).strip()
            if cond.lower().startswith("const:"):
                spec["end"].append((src, "const", cond[6:]))
            elif cond.lower() in _ADF_END_CONDITIONS:
                spec["end"].append((src, cond.lower(), None))
            else:
                raise ValueError(
                    f"pagination.rules[{k!r}]: condition must be Empty, NonEmpty, Exist, NonExist "
                    f"or Const:<value>, got {cond!r}"
                )
            continue
        _var_form = _adf_variable_target(k)
        if _var_form:
            target = ("var", _var_form)
        elif kl == "absoluteurl":
            target = ("url", None)
        elif _adf_target_name(k, "QueryParameters"):
            target = ("query", _adf_target_name(k, "QueryParameters"))
        elif _adf_target_name(k, "Headers"):
            target = ("header", _adf_target_name(k, "Headers"))
        elif k.startswith("{") and k.endswith("}") and len(k) > 2:
            target = ("var", k[1:-1])
        else:
            raise ValueError(
                f"pagination.rules: unknown rule key {k!r}; use AbsoluteUrl, QueryParameters.<name>, "
                "Headers.<name>, {placeholder}, AbsoluteUrl.{v} / QueryParameters.{v} / Headers.{v}, "
                "EndCondition:<path>, MaxRequestNumber or SupportRFC5988"
            )
        src = _adf_parse_source(value, k)
        if target[0] == "url" and src[0] == "range":
            raise ValueError("pagination.rules: AbsoluteUrl takes $.path or Headers.<name>, not RANGE")
        spec["targets"].append((target, src))
    ranges = [t for t in spec["targets"] if t[1][0] == "range"]
    if len(ranges) > 1:
        raise ValueError("pagination.rules: only one RANGE rule is supported")
    if ranges and ranges[0][1][2] is None and not spec["end"] and spec["max"] is None:
        raise ValueError("pagination.rules: an open-ended RANGE (no end) needs an EndCondition or MaxRequestNumber")
    if not spec["targets"] and not spec["rfc5988"]:
        raise ValueError(
            "pagination.rules: nothing advances the request -- add AbsoluteUrl, a QueryParameters / "
            "Headers / {placeholder} rule or SupportRFC5988: true"
        )
    return spec


def _adf_jsonpath(body, path):
    """(found, value) for a simple ADF JSONPath like `$.a.b[0]['c d']`."""
    import re as _re

    p = str(path).strip()
    if p == "$":
        return True, body
    p = p[1:] if p.startswith("$") else p
    cur = body
    for m in _re.finditer(r"\.([^.\[\]]+)|\[\s*(-?\d+)\s*\]|\[\s*['\"]([^'\"]+)['\"]\s*\]", p):
        name, idx, quoted = m.group(1), m.group(2), m.group(3)
        if idx is not None:
            if not isinstance(cur, list):
                return False, None
            try:
                cur = cur[int(idx)]
            except IndexError:
                return False, None
        else:
            key = name if name is not None else quoted
            if not isinstance(cur, dict) or key not in cur:
                return False, None
            cur = cur[key]
    return True, cur


def _adf_resolve(src, body, response):
    """(found, value) of a body / header source against the latest response."""
    if src[0] == "body":
        return _adf_jsonpath(body, src[1])
    raw = response.headers.get(src[1])
    return raw is not None, raw


def _adf_is_empty(value):
    return value is None or value == "" or (isinstance(value, (list, dict)) and not value)


def _adf_end_reached(spec, body, response):
    for src, cond, const in spec["end"]:
        found, value = _adf_resolve(src, body, response)
        if cond == "exist" and found:
            return True
        if cond == "nonexist" and not found:
            return True
        if cond == "empty" and (not found or _adf_is_empty(value)):
            return True
        if cond == "nonempty" and found and not _adf_is_empty(value):
            return True
        if cond == "const" and found:
            if isinstance(value, bool):
                if ("true" if value else "false") == const.strip().lower():
                    return True
            elif str(value) == const:
                return True
    return False


def _adf_first_request(spec, url, params):
    """State for the first request: RANGE starts at its start; body/header values aren't known yet."""
    state = {"url": url, "params": dict(params), "headers": {}, "vars": {}}
    for (kind, name), src in spec["targets"]:
        if src[0] != "range":
            continue
        if kind == "query":
            state["params"][name] = src[1]
        elif kind == "header":
            state["headers"][name] = str(src[1])
        else:
            state["vars"][name] = src[1]
    return state


def _adf_next_request(spec, state, body, response, n_records, stop_on_empty=True):
    """The next request's state, or None when pagination ends."""
    from urllib.parse import urljoin

    if _adf_end_reached(spec, body, response):
        return None
    if stop_on_empty and n_records == 0:
        return None
    nxt = {"url": state["url"], "params": dict(state["params"]),
           "headers": dict(state["headers"]), "vars": dict(state["vars"])}
    new_url = None
    for (kind, name), src in spec["targets"]:
        if src[0] == "range":
            _, _start, end, step = src
            current = (nxt["params"].get(name) if kind == "query" else
                       nxt["headers"].get(name) if kind == "header" else nxt["vars"].get(name))
            value = int(current) + step
            if end is not None and ((step > 0 and value > end) or (step < 0 and value < end)):
                return None
        else:
            found, value = _adf_resolve(src, body, response)
            if not found or _adf_is_empty(value):
                return None
        if kind == "url":
            new_url = urljoin(state["url"], str(value))
        elif kind == "query":
            nxt["params"][name] = value
        elif kind == "header":
            nxt["headers"][name] = str(value)
        else:
            nxt["vars"][name] = value
    if new_url is None and spec["rfc5988"]:
        link = _link_header_next(response.headers.get("Link"))
        if not link:
            return None
        new_url = urljoin(state["url"], link)
    if new_url is not None:
        # The next URL carries its own query string: keep only the rule-set params.
        rule_params = {name for (kind, name), _src in spec["targets"] if kind == "query"}
        nxt["params"] = {k: v for k, v in nxt["params"].items() if k in rule_params}
        nxt["url"] = new_url
    return nxt


def _adf_substitute(obj, variables):
    """Replace {placeholder}s in a URL / param / body: a string that is exactly `{name}` takes the typed value."""
    if not variables:
        return obj
    if isinstance(obj, str):
        for name, value in variables.items():
            token = "{" + name + "}"
            if obj == token:
                return value
            obj = obj.replace(token, str(value))
        return obj
    if isinstance(obj, dict):
        return {k: _adf_substitute(v, variables) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_adf_substitute(v, variables) for v in obj]
    return obj


_FILE_SINK_AZURE_ENV_KEYS = (
    ("azure_account_name_env_var", "account_name"),
    ("azure_account_key_env_var", "account_key"),
    ("azure_connection_string_env_var", "connection_string"),
    ("azure_sas_token_env_var", "sas_token"),
    ("azure_tenant_id_env_var", "tenant_id"),
    ("azure_client_id_env_var", "client_id"),
    ("azure_client_secret_env_var", "client_secret"),
)
_FILE_SINK_S3_ENV_KEYS = (
    ("s3_access_key_id_env_var", "key"),
    ("s3_secret_access_key_env_var", "secret"),
    ("s3_session_token_env_var", "token"),
)


def _file_sink_storage_options(sink, path):
    """fsspec storage_options for a `kind: file` sink: its literal `storage_options` dict (non-secret
    settings such as account_name, endpoint_url, client_kwargs; a bare region_name goes into
    client_kwargs.region_name for s3), plus credentials read from the env vars the sink names:
    azure_account_name_env_var / azure_account_key_env_var / azure_connection_string_env_var /
    azure_sas_token_env_var / azure_tenant_id_env_var / azure_client_id_env_var /
    azure_client_secret_env_var for abfs://, abfss:// and az:// paths, s3_access_key_id_env_var /
    s3_secret_access_key_env_var / s3_session_token_env_var for s3:// paths. An env var override wins
    over the same key in storage_options; a named env var that is unset fails the run. Nothing set:
    {} (fsspec's ambient credentials apply, as before)."""
    raw = sink.get("storage_options") or {}
    if not isinstance(raw, dict):
        raise ValueError("sink kind=file: storage_options must be a mapping of fsspec options")
    opts = dict(raw)
    lower = path.lower()
    groups = []
    if lower.startswith(("abfs://", "abfss://", "az://")):
        groups.append(_FILE_SINK_AZURE_ENV_KEYS)
    if lower.startswith(("s3://", "s3a://")):
        groups.append(_FILE_SINK_S3_ENV_KEYS)
        if "region_name" in opts:
            client_kwargs = dict(opts.get("client_kwargs") or {})
            client_kwargs.setdefault("region_name", opts.pop("region_name"))
            opts["client_kwargs"] = client_kwargs
    for field, opt in (k for g in groups for k in g):
        env = sink.get(field)
        if not env:
            continue
        value = os.environ.get(env)
        if not value:
            raise ValueError(f"sink kind=file: {field} names env var {env!r}, which is unset")
        opts[opt] = value.lstrip("?") if opt == "sas_token" else value
    if "connection_string" in opts:
        opts.pop("account_key", None)
    named = [f for f, _ in _FILE_SINK_AZURE_ENV_KEYS + _FILE_SINK_S3_ENV_KEYS if sink.get(f)]
    unused = [f for f in named if not any(f == g for grp in groups for g, _ in grp)]
    if unused:
        raise ValueError(f"sink kind=file: {', '.join(unused)} does not apply to path {path!r}")
    return opts


def _file_sink_target(path, sink=None):
    """(opener(mode), exists) for a local path, file:// URL or fsspec URL. For an fsspec URL the sink's
    storage_options and *_env_var credentials (see _file_sink_storage_options) reach the filesystem."""
    if "://" in path and not path.startswith("file://"):
        try:
            import fsspec
        except ImportError as e:
            raise ImportError(f"sink kind=file path {path!r} needs fsspec: pip install fsspec") from e
        opts = _file_sink_storage_options(sink or {}, path)
        return (lambda mode: fsspec.open(path, mode, **opts)), fsspec.core.url_to_fs(path, **opts)[0].exists(path)
    local = path[len("file://"):] if path.startswith("file://") else path
    parent = os.path.dirname(local)
    if parent:
        os.makedirs(parent, exist_ok=True)
    return (lambda mode: open(local, mode)), os.path.exists(local)  # utf8-ok: callers only pass binary modes ("ab"/"wb")


def _write_file_sink_as_received(sink, objects, partition_key=""):
    """Write JSON objects exactly as the API returned them (no DataFrame: missing keys stay missing,
    integers stay integers). Returns (path, format)."""
    path = sink.get("path")
    if not path:
        raise ValueError("sink kind=file requires 'path'")
    path = str(path).replace("{partition_key}", partition_key or "")
    fmt = (sink.get("format") or "").lower()
    if not fmt:
        ext = path.rsplit(".", 1)[-1].lower() if "." in path.rsplit("/", 1)[-1] else ""
        fmt = {"json": "json", "csv": "csv", "parquet": "parquet", "pq": "parquet"}.get(ext, "jsonl")
    if fmt == "ndjson":
        fmt = "jsonl"
    if fmt not in ("jsonl", "json"):
        raise ValueError(f"sink kind=file with as_received writes jsonl or json only (got {fmt!r})")
    if_exists = (sink.get("if_exists") or "replace").lower()
    if if_exists not in ("replace", "append"):
        raise ValueError("sink kind=file: if_exists must be replace or append")
    if if_exists == "append" and fmt != "jsonl":
        raise ValueError("sink kind=file: as_received with if_exists=append works with jsonl only")
    if fmt == "jsonl":
        text = "".join(json.dumps(o, ensure_ascii=False, default=str) + "\n" for o in objects)
    else:
        text = json.dumps(list(objects), ensure_ascii=False, default=str)
    opener, _exists = _file_sink_target(path, sink)
    with opener("ab" if if_exists == "append" else "wb") as f:
        f.write(text.encode("utf-8"))
    return path, fmt


def _as_received_mode(sink):
    """None (DataFrame path), 'records' or 'responses' for a file sink's `as_received`."""
    v = sink.get("as_received")
    if v in (None, False) or (isinstance(v, str) and v.strip().lower() in ("", "false", "no", "0")):
        return None
    if v is True or (isinstance(v, str) and v.strip().lower() in ("true", "yes", "1", "records")):
        return "records"
    if isinstance(v, str) and v.strip().lower() == "responses":
        return "responses"
    raise ValueError(f"sink kind=file: as_received must be true, records or responses (got {v!r})")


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

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper
