"""DltRestApiSourceComponent -- Bring-your-own REST API source config, using
dlt's generic REST API source engine directly (dlt.sources.rest_api.rest_api_source).

DEPRECATED: superseded by DltYamlSourceComponent (source_type='rest_api'),
which covers this exact client/resources shape plus sql_database/filesystem
sources. This component's code stays in place for existing installs; new
instances should use DltYamlSourceComponent instead.

This is the escape hatch for the long tail of vendors this catalog will
never hand-build a dedicated component for. Every hand-built `*_ingestion`
component in this repo (chargify_ingestion, reclaim_ingestion,
hotjar_ingestion, and ~20 others this session) is a thin Python wrapper
around exactly the same underlying call:

    from dlt.sources.rest_api import rest_api_source
    source = rest_api_source({
        "client": {"base_url": ..., "auth": {...}},
        "resources": [{"name": ..., "endpoint": {"path": ..., ...}}, ...],
    })

Those wrappers exist to give a vendor typed fields (`subdomain`, `api_key`,
a `resources` enum) plus committed tests pinned to that vendor's real API
shape. This component skips the typed-fields layer entirely and exposes
the underlying `client` / `resources` config dicts DIRECTLY as resolvable
YAML attributes, so any REST API -- one this catalog has no dedicated
component for yet, an internal/private API, or a one-off integration not
worth hand-building -- can be wired up with zero new Python code.

Secrets: dlt_rest_api_source does no secret-resolution of its own. Use
this repo's existing `{{ env.VAR_NAME }}` component-YAML templating
(the same Jinja-based resolution already used by e.g.
integrations/snowflake_workspace's nested `workspace:` block) anywhere
inside `client:` / `resources:` -- it's resolved by dg's component loader
before these values ever reach this component, so arbitrarily nested
auth/header/param dicts can pull secrets from the environment with no
special-casing here. See example.yaml.

See https://dlthub.com/context/source/<vendor> for dltHub's community
"Context" marketplace of pre-researched `rest_api_source` config snippets
for specific vendors -- a good starting point to paste into `client:` /
`resources:` here (see README.md for more).

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame.
Set `destination` to persist directly to any dlt-supported destination
(snowflake, bigquery, postgres, filesystem, etc.). See
`assets/ingestion/DESTINATIONS.md` for the full configuration reference.
"""

import os
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
import dlt
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetOut,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
    multi_asset,
)
from pydantic import Field


def _validate_rest_api_config(client: Dict[str, Any], resources: List[Dict[str, Any]]) -> None:
    """Validate the raw dlt `rest_api_source` config shape with clear,
    actionable errors instead of a raw pydantic/dlt traceback.

    This component is a pure passthrough to
    `dlt.sources.rest_api.rest_api_source(config)` -- there's no
    vendor-specific logic to validate against a known API shape, so this
    is the one real guardrail standing between a misconfigured `client:` /
    `resources:` block and a cryptic failure deep inside dlt's resource
    extraction (or, worse, a silent no-op).
    """
    if not isinstance(client, dict) or not client.get("base_url"):
        raise ValueError(
            "dlt_rest_api_source: 'client.base_url' is required, e.g.\n"
            "  client:\n"
            "    base_url: \"https://api.example.com\""
        )
    if not resources:
        raise ValueError(
            "dlt_rest_api_source: 'resources' must be a non-empty list of dlt "
            "resource configs, e.g.\n"
            "  resources:\n"
            "    - name: customers\n"
            "      endpoint:\n"
            "        path: customers"
        )
    for i, resource in enumerate(resources):
        if not isinstance(resource, dict):
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] must be a mapping (dict), "
                f"got {type(resource).__name__}. Each entry needs at least "
                f"'name' and 'endpoint: {{path: ...}}'."
            )
        name = resource.get("name")
        if not name:
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] is missing the required "
                f"'name' field, e.g. {{name: 'customers', endpoint: {{path: 'customers'}}}}"
            )
        endpoint = resource.get("endpoint")
        if not isinstance(endpoint, dict):
            got = "nothing (key not set)" if endpoint is None else type(endpoint).__name__
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] ({name!r}) has a malformed "
                f"'endpoint' -- expected a mapping like {{path: 'customers', "
                f"data_selector: '$'}}, got {got}."
            )
        if not endpoint.get("path"):
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] ({name!r})'s 'endpoint' is "
                f"missing the required 'path' field, e.g. endpoint: {{path: 'customers'}}"
            )
        write_disposition = resource.get("write_disposition")
        if write_disposition is not None and write_disposition not in ("append", "replace", "merge"):
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] ({name!r}).write_disposition must be "
                f"one of 'append'/'replace'/'merge', got {write_disposition!r}."
            )
        if write_disposition == "merge" and not (resource.get("primary_key") or resource.get("merge_key")):
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] ({name!r}) sets write_disposition='merge' "
                f"but has no 'primary_key' or 'merge_key' -- dlt's merge strategy has no natural "
                f"key to dedupe on and silently falls back to appending. Set one of the two."
            )
        asset_key = resource.get("asset_key")
        if asset_key is not None and not isinstance(asset_key, (str, list)):
            raise ValueError(
                f"dlt_rest_api_source: resources[{i}] ({name!r}).asset_key must be a string "
                f"or a list of strings, got {type(asset_key).__name__}."
            )


# Keys this component attaches to a `resources:` entry that are pure Dagster/catalog concepts
# (asset description/owners/tags/metadata/key) -- never real dlt EndpointResource config.
# Stripped (along with any 'x_'-prefixed custom key) before a resource dict is handed to
# rest_api_source(), which rejects any key it doesn't recognize.
_ASSET_LEVEL_RESOURCE_KEYS = {"asset_key", "description", "owners", "tags", "metadata"}


def _resolve_env_var(name: Optional[str], field_name: str) -> Optional[str]:
    """`os.environ.get()` silently returns None for an unset var, which then flows
    into a connection string or dlt destination factory as the literal string
    "None" instead of failing -- confusing at best (a credential-looking value
    that's actually broken), a silent wrong-destination bug at worst. Raise
    immediately with the var name and the field that referenced it instead."""
    if not name:
        return None
    val = os.environ.get(name)
    if val is None:
        raise ValueError(
            f"DltRestApiSourceComponent: {field_name}={name!r} references an environment "
            f"variable that is not set. Set it before materializing, or configure the "
            f"non-'_env_var' sibling field directly instead."
        )
    return val


def _check_client_auth_resolved(client: Optional[Dict[str, Any]]) -> None:
    """`client.auth.<field>` is commonly templated via Dagster's "{{ env.VAR_NAME }}"
    Jinja syntax -- the attribute form, which returns None silently when VAR_NAME is
    unset (unlike the "{{ env('VAR_NAME') }}" function form, which raises). An
    unresolved auth field otherwise reaches dlt's rest_api_source as a literal None,
    producing a bearer token / API key of "None" sent to the real API instead of a
    clear local error."""
    auth = (client or {}).get("auth")
    if not isinstance(auth, dict):
        return
    for key in ("token", "api_key", "username", "password", "client_secret", "client_id"):
        if key in auth and auth[key] is None:
            raise ValueError(
                f"DltRestApiSourceComponent: client.auth.{key} resolved to None. This "
                "usually means it references an unset environment variable via "
                "\"{{ env.VAR_NAME }}\" (attribute form, which returns None silently on a "
                "missing variable) instead of \"{{ env('VAR_NAME') }}\" (function form, "
                "which raises immediately). Set the variable, or switch to the function form."
            )


def _resolve_write_disposition(r: Dict[str, Any]) -> Optional[str]:
    """An explicit 'write_disposition' always wins. Otherwise, a 'primary_key' with no
    explicit write_disposition infers 'merge' -- dlt's own default ('append') would
    otherwise silently duplicate rows on every re-materialization of the same data,
    which is surprising when a natural key is already declared. No primary_key and no
    explicit write_disposition: return None, so rest_api_source keeps its own 'append'
    default unchanged."""
    wd = r.get("write_disposition")
    if wd:
        return wd
    if r.get("primary_key"):
        return "merge"
    return None


def _table_schema_metadata(df: pd.DataFrame) -> Dict[str, Any]:
    if df is None or len(df.columns) == 0:
        return {}
    import dagster as dg
    columns = [dg.TableColumn(name=str(c), type=str(df[c].dtype)) for c in df.columns]
    return {"dagster/column_schema": MetadataValue.table_schema(dg.TableSchema(columns=columns))}


# BEGIN partition row-filter helper (inlined per component; keep copies identical, see tests/test_partition_port_ingestion.py)
from typing import Literal  # noqa: E402,F401


def _filter_df_to_partition(df, context, partition_date_column, partition_static_column):
    """Keep the rows that belong to the run's partition(s). A no-op for an unpartitioned run.

    Time partitions use `context.partition_time_window` (which spans the whole range of a backfill run) against
    `partition_date_column`; static/dynamic/multi partitions match `partition_static_column` against
    `context.partition_keys`. Without the relevant column the frame is returned unchanged."""
    import pandas as pd

    if not (context.has_partition_key or context.has_partition_key_range):
        return df
    if partition_date_column and partition_date_column in df.columns:
        try:
            window = context.partition_time_window
        except Exception:
            return df  # static/dynamic/multi partition: no time window
        dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
        return df[(dates >= pd.Timestamp(window.start)) & (dates < pd.Timestamp(window.end))]
    if partition_static_column and partition_static_column in df.columns:
        keys = {str(k) for k in context.partition_keys}
        return df[df[partition_static_column].astype(str).isin(keys)]
    return df
# END partition row-filter helper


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


class DltRestApiSourceComponent(Component, Model, Resolvable):
    """Bring-your-own REST API source config -- the generic escape hatch for
    any REST API, using dlt's `rest_api_source` engine directly.

    Advanced / escape-hatch option: if a dedicated hand-built component for
    your vendor already exists in this catalog, prefer that one -- it has
    typed fields and committed tests pinned to that vendor's real API
    shape. Use this component for the long tail: a vendor with no
    dedicated component yet, an internal/private API, or a one-off
    integration not worth hand-building.

    `client` and `resources` are the exact `dlt.sources.rest_api.rest_api_source`
    config shape (https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api):

        client:
          base_url: "https://api.example.com"
          auth:
            type: bearer           # or api_key / http_basic / oauth2_client_credentials
            token: "{{ env.API_TOKEN }}"
        resources:
          - name: customers
            endpoint:
              path: customers
              data_selector: "$"

    See https://dlthub.com/context/source/<vendor> for pre-researched
    config snippets for specific vendors that can often be pasted in here
    directly.

    Example:

        ```yaml
        type: dagster_community_components.DltRestApiSourceComponent
        attributes:
          asset_name: my_vendor_ingestion
          client:
            base_url: "https://api.example.com"
            auth:
              type: bearer
              token: "{{ env.MY_VENDOR_API_TOKEN }}"
          resources:
            - name: customers
              endpoint:
                path: customers
        ```
    """

    asset_name: str = Field(description="Name of the asset that will hold the data")

    client: Dict[str, Any] = Field(
        description=(
            "dlt rest_api_source `client` config -- required keys/shape: "
            "`base_url` (required), `auth` (a dict; supports dlt's built-in "
            "auth types: {type: bearer, token: ...}, {type: api_key, "
            "name: ..., api_key: ..., location: header|query}, "
            "{type: http_basic, username: ..., password: ...}, "
            "{type: oauth2_client_credentials, access_token_url: ..., "
            "client_id: ..., client_secret: ...}), optional `headers` "
            "(dict), optional `paginator` (dict, e.g. {type: cursor, "
            "cursor_param: ..., cursor_path: ...} or {type: json_link, "
            "next_url_path: ...}). Use '{{ env.VAR_NAME }}' for any secret "
            "value -- resolved by dg's component-YAML loader before this "
            "component ever sees it."
        )
    )

    resources: List[Dict[str, Any]] = Field(
        description=(
            "dlt rest_api_source `resources` list -- one dict per resource, "
            "each requiring `name` and `endpoint` (`endpoint.path` is "
            "required; optional `endpoint.data_selector`, `endpoint.params`, "
            "`endpoint.paginator`). Supports dlt's dependent-resource "
            "`resolve` shape for parent/child chaining, e.g. a child "
            "resource's endpoint.params can be "
            "`{survey_id: {type: resolve, resource: surveys, field: id}}` "
            "to issue one request per row of a parent 'surveys' resource "
            "(see hotjar_ingestion in this repo for a full worked example "
            "of this exact shape). Must be non-empty. "
            "Optional 'primary_key' (str or list of str), 'columns' (dlt column-schema dict, "
            "e.g. {id: {data_type: bigint}}), 'write_disposition' ('append' / 'replace' / 'merge', "
            "the last needing 'primary_key' or 'merge_key' -- validated, since merge with neither "
            "silently falls back to appending), and 'merge_key' (alternative to 'primary_key' for "
            "merge's dedup key). If write_disposition is unset: inferred as 'merge' when "
            "'primary_key' is set, else dlt's own 'append' default. "
            "Any key prefixed with 'x_' (e.g. 'x_min_rows', 'x_contract_columns') is reserved for "
            "subclass/user custom metadata -- read it via `self.resources` in a subclass, never "
            "passed to rest_api_source() (whose EndpointResource validation rejects unknown keys). "
            "The remaining keys only take effect in asset_shape='multi_asset' mode (single-shape "
            "has one asset, so there's no per-resource asset identity to set them on): "
            "'description', 'owners' (list of str), 'tags' (dict, merged over the component-level "
            "asset_tags), 'metadata' (dict, static `AssetOut` metadata), and 'asset_key' (str, or "
            "list of str for a multi-segment key) to fully control that resource's asset key "
            "instead of the default '{asset_name}_{resource_name}'."
        )
    )

    asset_shape: Literal["single", "multi_asset"] = Field(
        default="single",
        description=(
            "Whether everything goes into one table or each kind of data gets its own. 'single': one table, "
            "with a column (`_resource_type`) saying which kind of data each row is. 'multi_asset': a "
            "separate table for each kind of data, which you can run and schedule on its own."
        ),
    )
    table_name_map: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Override the destination table name for specific resources, keyed by the "
            "resource's declared 'name': {resource_name: destination_table_name}. Resources "
            "not listed keep their declared name as the destination table name."
        ),
    )

    # --- Destination fields (see ../DESTINATIONS.md) --------------------------

    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', "
            "'mssql', 'motherduck', 'sqlalchemy'). 'sqlalchemy' is dlt's generic SQL "
            "destination -- use it (with a SQLAlchemy connection string) for MySQL/MariaDB/"
            "SQLite/Oracle and other databases dlt has no dedicated destination for; there is "
            "no standalone 'mysql' destination. Leave empty for in-memory DuckDB -> DataFrame mode."
        ),
    )
    dataset_name: Optional[str] = Field(
        default=None,
        description="Target dataset/schema in the destination. Defaults to the asset name.",
    )
    persist_only: bool = Field(
        default=False,
        description=(
            "If True with destination set: emit a MaterializeResult and skip DataFrame return. "
            "If False: query the destination back into a DataFrame (only meaningful for SQL "
            "destinations -- non-SQL destinations always emit MaterializeResult)."
        ),
    )
    destination_credentials_url: Optional[str] = Field(
        default=None,
        description=(
            "Inline connection string passed to dlt's destination factory. Useful when one "
            "Dagster project ingests into multiple accounts of the same destination type. "
            "If unset, dlt resolves credentials from env vars using the convention DESTINATION__<NAME>__CREDENTIALS__<FIELD>."
        ),
    )
    destination_credentials_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Alternative to destination_credentials_url: name of an env var holding the "
            "connection string. Resolved at run-time."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    bucket_url: Optional[str] = Field(
        default=None,
        description=(
            "Bucket/path URL for filesystem-shaped storage (e.g. 's3://my-bucket/path', "
            "'gs://my-bucket/path', 'az://my-container/path', or 'file:///local/path'). "
            "Required when destination='filesystem' (the final write target). Also used "
            "as the staging area when destination='databricks' or 'athena', both of which "
            "require an intermediate filesystem stage before the warehouse-side load -- "
            "dlt resolves the bucket's credentials from the destination-appropriate "
            "standard environment variables (e.g. AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY) "
            "unless destination_credentials_url/destination_credentials_env_var is set."
        ),
    )
    destination_file_format: Optional[str] = Field(
        default=None,
        description=(
            "File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' "
            "(parquet needs the pyarrow package). Files are then written uncompressed, one folder "
            "per table, so they open directly. Leave empty for dlt's default, gzipped JSON lines."
        ),
        json_schema_extra={"enum": ["csv", "jsonl", "parquet"]},
    )
    athena_query_result_bucket: Optional[str] = Field(
        default=None,
        description=(
            "Optional S3 path where Athena writes query results (e.g. "
            "'s3://my-bucket/results/'). Only used when destination='athena'. May be "
            "omitted to use Athena-managed query results instead."
        ),
    )

    # --- Standard asset metadata -----------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")
    group_name: Optional[str] = Field(default="dlt_rest_api_source", description="Asset group for organization")
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog. Auto-inferred from destination if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )
    include_preview_metadata: bool = Field(
        default=True, description="Include sample data preview in metadata"
    )
    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when `include_preview_metadata` is True. "
            "For long DataFrames (>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned.",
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
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current static/dynamic partition key.",
    )

    partition_window_params: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Push the partition's time window into the API requests so each partition fetches only its own slice, instead of "
            "the full extract: {start_param: <request param for the window start>, end_param: <request param for the window "
            "end>, format: iso | date | epoch | epoch_ms (default iso)}, e.g. {start_param: updated_since, end_param: "
            "updated_until}. The parameter names are API specific, so check the API's docs. Needs a time partition_type."
        ),
    )
    partition_window_resources: Optional[List[str]] = Field(
        default=None,
        description="Resources that take partition_window_params (default: all of them). List only the resources whose endpoint filters by time.",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run "
            "(rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by "
            "backfill_policy_max_partitions_per_run. Unset keeps Dagster's default. Needs a partition-range-aware IO "
            "manager for single_run."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1).",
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    def _resolve_destination(self):
        """Build the dlt `destination` argument."""
        if not self.destination:
            return "duckdb"
        creds = None
        if self.destination_credentials_url:
            creds = self.destination_credentials_url
        elif self.destination_credentials_env_var:
            creds = _resolve_env_var(self.destination_credentials_env_var, "destination_credentials_env_var")
        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
        return self.destination

    def _resolve_destination_with_bucket(self):
        """Wraps _resolve_destination() to inject `bucket_url` (filesystem)
        or `query_result_bucket` (athena) -- dlt needs these to know where
        to write/query, separately from the staging area wired by
        _resolve_staging() for destinations that go through one."""
        if self.destination == "filesystem" and self.bucket_url:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = _resolve_env_var(self.destination_credentials_env_var, "destination_credentials_env_var")
            if self.destination_file_format:
                # dlt gzips what it writes unless told not to, and a .csv.gz doesn't open in a spreadsheet.
                dlt.config["normalize.data_writer.disable_compression"] = True
                return dlt.destinations.filesystem(
                    bucket_url=self.bucket_url,
                    credentials=creds,
                    preferred_loader_file_format=self.destination_file_format,
                )
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = _resolve_env_var(self.destination_credentials_env_var, "destination_credentials_env_var")
            athena_kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                athena_kwargs["credentials"] = creds
            return dlt.destinations.athena(**athena_kwargs)
        return self._resolve_destination()

    def _resolve_staging(self):
        """Build the dlt `staging` argument. Databricks and Athena both load
        via an intermediate filesystem stage (files copied to a bucket, then
        loaded into the warehouse from there) -- dlt requires this staging
        destination to be activated explicitly, it is never auto-enabled.
        Unconditionally activates staging for these two (there's no direct-load
        mode for them in dlt); if `bucket_url` is set inline, build the
        filesystem destination with it explicitly, otherwise fall back to the
        bare 'filesystem' string so dlt resolves bucket_url/credentials from
        DESTINATION__FILESYSTEM__* env vars, consistent with how every other
        destination in this component resolves credentials by default."""
        if self.destination not in ("databricks", "athena"):
            return None
        if self.bucket_url:
            return dlt.destinations.filesystem(bucket_url=self.bucket_url)
        return "filesystem"

    def _dest_table_names(self) -> Dict[str, str]:
        resource_names = [r["name"] for r in self.resources]
        overrides = self.table_name_map or {}
        unknown = set(overrides) - set(resource_names)
        if unknown:
            raise ValueError(
                f"DltRestApiSourceComponent: table_name_map has key(s) not in 'resources': {sorted(unknown)}."
            )
        return {name: overrides.get(name, name) for name in resource_names}

    def _build_pipeline(self, pipeline_name: str, dataset_name: str):
        """Overridable seam: a subclass can swap in a differently-configured
        pipeline (e.g. a demo-mode in-memory one) without touching build_defs."""
        return dlt.pipeline(
            pipeline_name=pipeline_name,
            destination=self._resolve_destination_with_bucket(),
            staging=self._resolve_staging(),
            dataset_name=dataset_name,
        )

    def _build_resources(self, selected_names: Optional[List[str]] = None, run_context=None):
        """Build the rest_api_source for exactly the requested resources -- unselected
        ones are never even included in the config, so a 'multi_asset' run selecting
        one resource never requests the others.

        Overridable seam: a subclass can wrap or replace this entirely without
        touching build_defs.

        Returns (source, names): `source` is the single DltSource handed to
        `pipeline.run(...)` (every resource shares one client/auth context, so
        they're built together from one filtered config); `names` is the plain
        list of selected resource names.
        """
        dest_table_names = self._dest_table_names()
        resource_names = list(dest_table_names.keys())
        wanted = set(selected_names) if selected_names is not None else set(resource_names)

        _resources_cfg = [
            {k: v for k, v in r.items() if k not in _ASSET_LEVEL_RESOURCE_KEYS and not k.startswith("x_")}
            for r in self.resources if r["name"] in wanted
        ]
        for r in _resources_cfg:
            dest = dest_table_names[r["name"]]
            if dest != r["name"]:
                r["table_name"] = dest
            _wd = _resolve_write_disposition(r)
            if _wd:
                r["write_disposition"] = _wd

        if self.partition_window_params and run_context is not None:
            _apply_partition_window(
                {"resources": _resources_cfg}, run_context, self.partition_window_params, self.partition_window_resources
            )
        elif self.partition_date_column and run_context is not None and (run_context.has_partition_key or run_context.has_partition_key_range):
            run_context.log.warning(
                "partition_date_column filters the rows this asset returns, but the extract "
                "still fetches the full source on every partition; set partition_window_params "
                "to push the window to the API."
            )

        names = [r["name"] for r in _resources_cfg]
        if not _resources_cfg:
            return None, []
        from dlt.sources.rest_api import rest_api_source
        _check_client_auth_resolved(self.client)
        config = {"client": self.client, "resources": _resources_cfg}
        return rest_api_source(config), names

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dlt Rest Api Source', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        component = self
        asset_name = self.asset_name
        description = self.description or "Ingest data from a user-configured REST API using dlt's generic REST API source (bring-your-own config)."
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        destination = self.destination
        dataset_name = self.dataset_name or asset_name
        persist_only = self.persist_only
        client_config = self.client
        resources_config = self.resources

        # Fail fast with a clear message at Definitions-build time, before
        # this ever reaches dlt's own (much less friendly) validation.
        _validate_rest_api_config(client_config, resources_config)

        dest_table_names = self._dest_table_names()
        resource_names = list(dest_table_names.keys())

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
            _inferred_kinds = ["rest_api", "python"]
        _inferred_kinds = list(dict.fromkeys(_inferred_kinds))

        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        owners = self.owners or []

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy as _BackfillPolicy

            _backfill_policy_obj = _BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy as _BackfillPolicy

            _backfill_policy_obj = _BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_window_params = self.partition_window_params
        partition_window_resources = self.partition_window_resources

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        if self.asset_shape == "single":

            @asset(retry_policy=_retry_policy, partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
                key=AssetKey.from_user_string(asset_name),
                description=description,
                owners=owners,
                tags=_all_tags,
                freshness_policy=_freshness_policy,
                group_name=group_name,
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            )
            def dlt_rest_api_source_asset(context: AssetExecutionContext):
                if _column_lineage_md:
                    context.add_output_metadata(_column_lineage_md)

                context.log.info(f"Starting dlt_rest_api_source ingestion, destination={destination or 'duckdb (in-memory)'}")

                source, _ = component._build_resources(run_context=context)
                pipeline = component._build_pipeline(f"{asset_name}_pipeline", dataset_name)

                context.log.info("Extracting data...")
                load_info = pipeline.run(source)
                context.log.info(f"Data loaded: {load_info}")

                base_metadata = {
                    "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                    "dataset_name": MetadataValue.text(dataset_name),
                    "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                    "resources_requested": MetadataValue.json(resource_names),
                }

                non_sql_destinations = {"filesystem", "delta", "iceberg"}
                is_non_sql = destination in non_sql_destinations
                if persist_only or is_non_sql:
                    if is_non_sql and not persist_only:
                        context.log.warning(
                            f"destination={destination!r} is not SQL-backed; cannot return DataFrame. "
                            f"Set persist_only=true to silence this warning."
                        )
                    return MaterializeResult(metadata=base_metadata)

                all_data = []
                resource_metadata = {}
                with pipeline.sql_client() as client:
                    try:
                        with client.execute_query(
                            f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{dataset_name}'"
                        ) as cur:
                            tables_df = cur.df()
                        table_names = tables_df["table_name"].tolist()
                    except Exception:
                        table_names = list(dest_table_names.values())

                    for table_name in table_names:
                        try:
                            with client.execute_query(f"SELECT * FROM {dataset_name}.{table_name}") as cur:
                                df = cur.df()
                            if len(df) > 0:
                                df["_resource_type"] = table_name
                                all_data.append(df)
                                resource_metadata[table_name] = len(df)
                        except Exception as e:
                            context.log.warning(f"Could not load {table_name}: {e}")

                if not all_data:
                    context.log.warning("No data extracted.")
                    return Output(value=pd.DataFrame(), metadata=base_metadata)

                combined_df = pd.concat(all_data, ignore_index=True)
                combined_df = _filter_df_to_partition(combined_df, context, partition_date_column, partition_static_column)
                metadata = {
                    **base_metadata,
                    **_table_schema_metadata(combined_df),
                    "dagster/row_count": MetadataValue.int(len(combined_df)),
                    "row_count": MetadataValue.int(len(combined_df)),
                    "column_count": MetadataValue.int(len(combined_df.columns)),
                    "resources_loaded": MetadataValue.json(list(resource_metadata.keys())),
                }
                for resource, rows in resource_metadata.items():
                    metadata[f"rows_{resource}"] = MetadataValue.int(rows)
                if include_preview and len(combined_df) > 0:
                    try:
                        _prev = combined_df.sample(min(preview_rows, len(combined_df))) if len(combined_df) > preview_rows * 10 else combined_df.head(preview_rows)
                        metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                    except Exception as _e:
                        context.log.warning(f"preview emission failed: {_e}")
                return Output(value=combined_df, metadata=metadata)

            return Definitions(assets=[dlt_rest_api_source_asset])

        # --- asset_shape == "multi_asset" ---------------------------------------

        resources_by_name = {r["name"]: r for r in resources_config}
        # The output name is always this stable, single-segment form -- it's internal
        # Dagster-op plumbing (selected_output_names / Output(output_name=...)), not
        # user-facing. A resource's 'asset_key' override only changes the ASSET KEY
        # (the catalog-facing identity), via AssetOut(key=...) below.
        output_names = {name: f"{asset_name}_{name}" for name in resource_names}

        def _resource_asset_key(name):
            override = resources_by_name[name].get("asset_key")
            if override:
                return AssetKey(override) if isinstance(override, list) else AssetKey.from_user_string(override)
            return AssetKey.from_user_string(output_names[name])

        asset_keys = {name: _resource_asset_key(name) for name in resource_names}
        outs = {
            output_names[name]: AssetOut(
                key=asset_keys[name],
                is_required=False,
                description=resources_by_name[name].get("description") or description,
                owners=resources_by_name[name].get("owners") or owners,
                tags={**_all_tags, **(resources_by_name[name].get("tags") or {})},
                metadata=resources_by_name[name].get("metadata"),
                freshness_policy=_freshness_policy,
            )
            for name in resource_names
        }

        @multi_asset(
            outs=outs,
            name=asset_name,
            can_subset=True,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def dlt_rest_api_source_assets(context: AssetExecutionContext):
            try:
                selected = set(context.op_execution_context.selected_output_names)
            except Exception:
                selected = set(output_names.values())
            selected_resource_names = [name for name in resource_names if output_names[name] in selected]

            context.log.info(
                f"Starting dlt_rest_api_source ingestion (resources={selected_resource_names}), "
                f"destination={destination or 'duckdb (in-memory)'}"
            )

            source, _ = component._build_resources(selected_names=selected_resource_names, run_context=context)
            pipeline = component._build_pipeline(f"{asset_name}_pipeline", dataset_name)
            load_info = pipeline.run(source)
            context.log.info(f"Data loaded: {load_info}")

            non_sql_destinations = {"filesystem", "delta", "iceberg"}
            is_non_sql = destination in non_sql_destinations
            with_sql = not (persist_only or is_non_sql)
            if is_non_sql and not persist_only:
                context.log.warning(
                    f"destination={destination!r} is not SQL-backed; cannot return DataFrames. "
                    f"Set persist_only=true to silence this warning."
                )

            if not with_sql:
                for name in selected_resource_names:
                    yield MaterializeResult(
                        asset_key=asset_keys[name],
                        metadata={
                            "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                            "dataset_name": MetadataValue.text(dataset_name),
                            "table_name": MetadataValue.text(dest_table_names[name]),
                        },
                    )
                return

            with pipeline.sql_client() as client:
                for name in selected_resource_names:
                    table_name = dest_table_names[name]
                    df = pd.DataFrame()
                    try:
                        with client.execute_query(f"SELECT * FROM {dataset_name}.{table_name}") as cur:
                            df = cur.df()
                    except Exception as e:
                        context.log.warning(f"Could not load {table_name}: {e}")
                    df = _filter_df_to_partition(df, context, partition_date_column, partition_static_column)
                    metadata = {
                        "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                        "dataset_name": MetadataValue.text(dataset_name),
                        "table_name": MetadataValue.text(table_name),
                        "dagster/row_count": MetadataValue.int(len(df)),
                        "row_count": MetadataValue.int(len(df)),
                        "column_count": MetadataValue.int(len(df.columns)),
                        **_table_schema_metadata(df),
                    }
                    if include_preview and len(df) > 0:
                        try:
                            _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                            metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                        except Exception as _e:
                            context.log.warning(f"preview emission failed: {_e}")
                    yield Output(value=df, output_name=output_names[name], metadata=metadata)

        return Definitions(assets=[dlt_rest_api_source_assets])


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


# BEGIN partition window helper (inlined per component; keep copies identical, see tests/test_partition_window_ingestion.py)
def _apply_partition_window(config, context, window_params, resources=None):
    """Push the run's partition window into the API requests, so a partition fetches only its own slice.

    `window_params` is {"start_param": ..., "end_param": ..., "format": "iso" | "date" | "epoch" | "epoch_ms"}; the window
    of a time partition (the whole range for a backfill run) is written into each resource's `endpoint.params`
    (all resources, or only those named in `resources`). Returns True when the window was applied."""
    from datetime import timezone

    if not window_params or not (context.has_partition_key or context.has_partition_key_range):
        return False
    try:
        window = context.partition_time_window
    except Exception:
        return False  # static/dynamic partitions have no time window
    start, end = (t.astimezone(timezone.utc) for t in (window.start, window.end))
    fmt = window_params.get("format", "iso")
    render = {
        "iso": lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date": lambda t: t.strftime("%Y-%m-%d"),
        "epoch": lambda t: int(t.timestamp()),
        "epoch_ms": lambda t: int(t.timestamp() * 1000),
    }.get(fmt)
    if render is None:
        raise ValueError(f"partition_window_params.format must be one of iso/date/epoch/epoch_ms, got {fmt!r}")
    values = {k: render(t) for k, t in (("start_param", start), ("end_param", end)) if window_params.get(k)}
    if not values:
        raise ValueError("partition_window_params needs start_param and/or end_param")
    wanted = set(resources) if resources else None
    applied = 0
    for i, res in enumerate(config.get("resources", [])):
        if isinstance(res, str):
            if wanted is not None and res not in wanted:
                continue
            res = config["resources"][i] = {"name": res, "endpoint": {"path": res}}
        if not isinstance(res, dict):
            continue
        name = res.get("name") or (res.get("endpoint") or {}).get("path")
        if wanted is not None and name not in wanted:
            continue
        endpoint = res.setdefault("endpoint", {})
        if isinstance(endpoint, str):
            endpoint = res["endpoint"] = {"path": endpoint}
        params = endpoint.setdefault("params", {})
        for key, value in ((window_params.get(k), v) for k, v in values.items()):
            params[key] = value
        applied += 1
    return applied > 0
# END partition window helper
