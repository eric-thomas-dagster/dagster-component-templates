"""Twitter/X Ads Ingestion Component.

Ingest Twitter/X Ads data (campaigns, line items, promoted tweets, and
performance metrics) using dlt's REST API source with the Twitter Ads API.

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
    EnvVar,
    BackfillPolicy,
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
from pydantic import Field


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


# BEGIN column-hashing helper (inlined per component; keep copies identical, see tests/test_column_hashing_ingestion.py)
def _resolve_hash_salt(hash_salt, hash_salt_env_var):
    if hash_salt:
        return hash_salt
    if hash_salt_env_var:
        val = os.environ.get(hash_salt_env_var)
        if val is None:
            raise ValueError(
                f"hash_salt_env_var={hash_salt_env_var!r} references an environment "
                "variable that is not set."
            )
        return val
    return None


def _make_hash_columns_map(columns, salt):
    import hashlib

    def _hash_map(doc):
        for col in columns:
            value = doc.get(col)
            if value is not None:
                doc[col] = hashlib.sha256((str(value) + salt).encode()).hexdigest()
        return doc

    return _hash_map


def _apply_hash_columns(resources, hash_columns, hash_salt, hash_salt_env_var):
    """Pseudonymizes `hash_columns` (salted SHA-256, hex-encoded) on every resource in
    `resources` (an iterable of DltResource objects -- e.g. source.resources.values()
    or a selected_resources list) before the data reaches the destination -- dlt's own
    documented deterministic-hashing pattern for PII (https://dlthub.com/docs/
    general-usage/customising-pipelines/pseudonymizing_columns), via
    DltResource.add_map(), wired up as a config option instead of requiring a custom
    Python module."""
    if not hash_columns:
        return
    salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
    if not salt:
        raise ValueError(
            "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
            "salt is required (a hardcoded/shared salt would let the hash be reversed "
            "by dictionary attack on common values, e.g. emails)."
        )
    hash_map = _make_hash_columns_map(hash_columns, salt)
    for resource in resources:
        resource.add_map(hash_map)
# END column-hashing helper

# BEGIN dlt-advanced-options helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(
            f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}."
        )
    return dict(contract)


def _make_exclude_columns_map(columns):
    def _exclude_map(doc):
        for col in columns:
            doc.pop(col, None)
        return doc

    return _exclude_map


def _apply_exclude_columns(resources, exclude_columns):
    """Drops `exclude_columns` from every row in every resource before the data
    reaches the destination -- same per-resource add_map mechanism as
    _apply_hash_columns, applied first (see call sites) so a column in both ends up
    excluded, not hashed-then-excluded."""
    if not exclude_columns:
        return
    exclude_map = _make_exclude_columns_map(exclude_columns)
    for resource in resources:
        resource.add_map(exclude_map)


def _apply_max_rows_per_resource(resources, max_rows_per_resource):
    """Caps how many rows each resource loads -- a real cap on real rows landed in the
    real destination, never a dry run. DltResource.add_limit(count_rows=True) counts
    actual rows, not pages/yields (verified against dlt 1.30.0)."""
    if not max_rows_per_resource:
        return
    for resource in resources:
        resource.add_limit(max_items=max_rows_per_resource, count_rows=True)
# END dlt-advanced-options helper


def _build_twitter_resource_configs(
    resources_list, account_ids, metric_groups_str, entity_type, start_date_str, end_date_str, granularity, placement,
):
    """Build the Twitter Ads REST API `resources` config list for the requested top-level
    resource types (accounts/campaigns/line_items/promoted_tweets/tweets/media/analytics),
    fanned out across every account in `account_ids` -- verbatim per-resource-type logic from
    the original single-asset build_defs, just parameterized by `resources_list` so the
    multi_asset branch can call it with only the selected resource type(s). Returns
    (config_resources, table_names_by_resource) where table_names_by_resource maps each
    requested top-level resource type to the list of per-account destination table names it
    produced (e.g. {"campaigns": ["campaigns_abc123", "campaigns_xyz789"]})."""
    config_resources = []
    table_names_by_resource = {}

    if "accounts" in resources_list:
        names = []
        for account_id in account_ids:
            config_resources.append({
                "name": f"accounts_{account_id}",
                "endpoint": {
                    "path": f"accounts/{account_id}",
                    "paginator": None
                }
            })
            names.append(f"accounts_{account_id}")
        table_names_by_resource["accounts"] = names

    if "campaigns" in resources_list:
        names = []
        for account_id in account_ids:
            config_resources.append({
                "name": f"campaigns_{account_id}",
                "endpoint": {
                    "path": f"accounts/{account_id}/campaigns",
                    "params": {
                        "count": 200,
                        "with_deleted": False
                    },
                    "paginator": {
                        "type": "cursor",
                        "cursor_path": "next_cursor",
                        "cursor_param": "cursor"
                    }
                }
            })
            names.append(f"campaigns_{account_id}")
        table_names_by_resource["campaigns"] = names

    if "line_items" in resources_list:
        names = []
        for account_id in account_ids:
            config_resources.append({
                "name": f"line_items_{account_id}",
                "endpoint": {
                    "path": f"accounts/{account_id}/line_items",
                    "params": {
                        "count": 200,
                        "with_deleted": False
                    },
                    "paginator": {
                        "type": "cursor",
                        "cursor_path": "next_cursor",
                        "cursor_param": "cursor"
                    }
                }
            })
            names.append(f"line_items_{account_id}")
        table_names_by_resource["line_items"] = names

    if "promoted_tweets" in resources_list:
        names = []
        for account_id in account_ids:
            config_resources.append({
                "name": f"promoted_tweets_{account_id}",
                "endpoint": {
                    "path": f"accounts/{account_id}/promoted_tweets",
                    "params": {
                        "count": 200,
                        "with_deleted": False
                    },
                    "paginator": {
                        "type": "cursor",
                        "cursor_path": "next_cursor",
                        "cursor_param": "cursor"
                    }
                }
            })
            names.append(f"promoted_tweets_{account_id}")
        table_names_by_resource["promoted_tweets"] = names

    if "tweets" in resources_list:
        names = []
        for account_id in account_ids:
            config_resources.append({
                "name": f"tweets_{account_id}",
                "endpoint": {
                    "path": f"accounts/{account_id}/tweets",
                    "params": {
                        "count": 200,
                        "with_deleted": False
                    },
                    "paginator": {
                        "type": "cursor",
                        "cursor_path": "next_cursor",
                        "cursor_param": "cursor"
                    }
                }
            })
            names.append(f"tweets_{account_id}")
        table_names_by_resource["tweets"] = names

    if "media" in resources_list:
        names = []
        for account_id in account_ids:
            config_resources.append({
                "name": f"media_{account_id}",
                "endpoint": {
                    "path": f"accounts/{account_id}/media_library",
                    "params": {
                        "count": 200
                    },
                    "paginator": {
                        "type": "cursor",
                        "cursor_path": "next_cursor",
                        "cursor_param": "cursor"
                    }
                }
            })
            names.append(f"media_{account_id}")
        table_names_by_resource["media"] = names

    if "analytics" in resources_list:
        if metric_groups_str:
            metric_groups_list = [m.strip() for m in metric_groups_str.split(',')]
        else:
            metric_groups_list = ["ENGAGEMENT", "BILLING"]

        names = []
        for account_id in account_ids:
            analytics_params = {
                "entity": entity_type,
                "start_time": start_date_str,
                "end_time": end_date_str,
                "granularity": granularity,
                "metric_groups": ",".join(metric_groups_list),
                "placement": placement
            }

            config_resources.append({
                "name": f"analytics_{account_id}",
                "endpoint": {
                    "path": f"stats/accounts/{account_id}",
                    "params": analytics_params,
                    "paginator": None
                }
            })
            names.append(f"analytics_{account_id}")
        table_names_by_resource["analytics"] = names

    return config_resources, table_names_by_resource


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

    # Both shapes set: ambiguous. Pick one.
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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class TwitterAdsIngestionComponent(Component, Model, Resolvable):
    """Component for ingesting Twitter/X Ads data using dlt.

    Uses dlt's REST API source to extract Twitter Ads data via the Twitter Ads
    API. dlt handles pagination, rate limiting, and incremental loading
    automatically. Authentication uses OAuth 1.0a.

    Available resources: `accounts`, `campaigns`, `line_items`, `promoted_tweets`,
    `tweets`, `media`, `analytics`.

    Example:

        ```yaml
        type: dagster_community_components.TwitterAdsIngestionComponent
        attributes:
          asset_name: twitter_ads_data
          consumer_key: "${TWITTER_CONSUMER_KEY}"
          consumer_secret: "${TWITTER_CONSUMER_SECRET}"
          access_token: "${TWITTER_ACCESS_TOKEN}"
          access_token_secret: "${TWITTER_ACCESS_TOKEN_SECRET}"
          account_ids: "abc123,xyz789"
          resources: "campaigns,analytics"
        ```

    To persist into a destination instead of returning a DataFrame, set
    `destination` and (optionally) `dataset_name` / `persist_only` /
    `destination_credentials_url`. See `../DESTINATIONS.md`.
    """

    # --- Source-specific fields ------------------------------------------------

    asset_name: str = Field(
        description="Name of the asset that will hold the Twitter Ads data"
    )

    consumer_key: Optional[str] = Field(default=None, 
        description="Twitter API Consumer Key (API Key). Use ${TWITTER_CONSUMER_KEY} for env vars."
    )

    consumer_secret: Optional[str] = Field(default=None,
        description="Twitter API Consumer Secret (API Secret). Use ${TWITTER_CONSUMER_SECRET} for env vars."
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Twitter/X Ads connection in this project (a twitter_ads_resource component). It fills in whichever of these are left empty: consumer_key, consumer_secret_env_var, access_token_env_var, access_token_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    consumer_secret_env_var: Optional[str] = Field(default=None, description="Env var holding the X (Twitter) Ads consumer secret; read at run time. Alternative to consumer_secret, so the secret never appears in YAML.", json_schema_extra={"ui:widget": "env_var"})

    access_token: Optional[str] = Field(default=None,
        description="Twitter Access Token. Use ${TWITTER_ACCESS_TOKEN} for env vars."
    )
    access_token_env_var: Optional[str] = Field(default=None, description="Env var holding the X (Twitter) Ads access token; read at run time. Alternative to access_token, so the secret never appears in YAML.", json_schema_extra={"ui:widget": "env_var"})

    access_token_secret: Optional[str] = Field(default=None,
        description="Twitter Access Token Secret. Use ${TWITTER_ACCESS_TOKEN_SECRET} for env vars."
    )
    access_token_secret_env_var: Optional[str] = Field(default=None, description="Env var holding the X (Twitter) Ads access token secret; read at run time. Alternative to access_token_secret, so the secret never appears in YAML.", json_schema_extra={"ui:widget": "env_var"})

    account_ids: str = Field(
        description="Comma-separated list of Twitter Ads Account IDs (e.g., 'abc123,xyz789')"
    )

    resources: str = Field(
        default="campaigns,analytics",
        description="Comma-separated list of resources to extract: accounts, campaigns, line_items, promoted_tweets, tweets, media, analytics"
    )

    asset_shape: Literal["single", "multi_asset"] = Field(
        default="single",
        description=(
            "Whether everything goes into one table or each kind of data gets its own. 'single': one table, "
            "with a column (`_resource_type`) saying which kind of data each row is. 'multi_asset': a "
            "separate table for each kind of data, which you can run and schedule on its own."
        ),
    )

    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given resource's rows is "
            "skipped, not an error. Requires hash_salt or hash_salt_env_var."
        ),
    )
    hash_salt: Optional[str] = Field(
        default=None,
        description=(
            "Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns "
            "is set -- a hardcoded/shared salt would let the hash be reversed by dictionary "
            "attack on common values. Use \"{{ env.VAR_NAME }}\" for the inline form. Keep it "
            "stable across runs: changing it changes every hash."
        ),
    )
    hash_salt_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema (new columns, or a column's data type changing). "
            "'allow_all' (default, today's behavior): accept any change. "
            "'allow_new_columns': accept new columns, but reject (fail the run) a column "
            "whose data type would change. 'block_all': reject both new columns and data "
            "type changes. A resource's own first materialization can always create its "
            "initial schema in every mode -- 'block_all' only locks down an ALREADY-"
            "established table's columns/types. A rejected change fails the run with a "
            "clear error naming the table and column -- it is never silently dropped."
        ),
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to drop from every row before it reaches the destination. "
            "Applied before hash_columns (so a column in both ends up excluded, not "
            "hashed-then-excluded). A column missing from a given resource's rows is "
            "skipped, not an error, matching hash_columns."
        ),
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many rows each resource loads. Unset (default): no cap. This still "
            "loads real rows into the real destination -- it is not a dry run or a preview "
            "-- meant for a first run to check a connection and the shape of the data "
            "cheaply, not for routine use. Never applied unless you set it."
        ),
    )

    start_date: Optional[str] = Field(
        default=None,
        description="Start date for analytics (YYYY-MM-DD). Defaults to 30 days ago."
    )

    end_date: Optional[str] = Field(
        default=None,
        description="End date for analytics (YYYY-MM-DD). Defaults to today."
    )

    entity_type: str = Field(
        default="CAMPAIGN",
        description="Analytics entity type: ACCOUNT, FUNDING_INSTRUMENT, CAMPAIGN, LINE_ITEM, or PROMOTED_TWEET"
    )

    granularity: str = Field(
        default="DAY",
        description="Analytics granularity: HOUR, DAY, or TOTAL"
    )

    metric_groups: Optional[str] = Field(
        default=None,
        description="Comma-separated metric groups: ENGAGEMENT, BILLING, VIDEO, MOBILE_CONVERSION, WEB_CONVERSION, MEDIA, LIFE_TIME_VALUE_MOBILE_CONVERSION"
    )

    placement: str = Field(
        default="ALL_ON_TWITTER",
        description="Placement type: ALL_ON_TWITTER or PUBLISHER_NETWORK"
    )

    # --- Destination fields (see ../DESTINATIONS.md) --------------------------

    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', "
            "'mssql', 'motherduck'). Leave empty for in-memory DuckDB → DataFrame mode."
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
            "destinations — non-SQL destinations always emit MaterializeResult)."
        ),
    )

    destination_credentials_url: Optional[str] = Field(
        default=None,
        description=(
            "Inline connection string passed to dlt's destination factory. Useful when one "
            "Dagster project ingests into multiple accounts of the same destination type. "
            "If unset, dlt resolves credentials from env vars — see ../DESTINATIONS.md."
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

    group_name: Optional[str] = Field(
        default="twitter_ads", description="Asset group for organization"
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
        description="Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set.",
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
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    # --------------------------------------------------------------------------

    def _write_disposition_kwargs(self) -> dict:
        """`write_disposition=` for every pipeline run, only when the override is set; otherwise nothing."""
        return {"write_disposition": self.write_disposition} if self.write_disposition else {}

    def _resolve_secret(self, field: str, value: Optional[str], env_var: Optional[str]) -> Optional[str]:
        """Run-time credential lookup: the literal `<field>` (value) if set, else os.environ[`<field>_env_var`]."""
        if value:
            return value
        if env_var:
            env_value = os.environ.get(env_var)
            if not env_value:
                raise ValueError(
                    f"{self.asset_name}: {field}_env_var={env_var!r} is set, but that environment variable "
                    "is unset or empty."
                )
            return env_value
        return value

    def _resolve_destination(self):
        """Build the dlt `destination` argument."""
        if not self.destination:
            return "duckdb"

        creds: Optional[str] = None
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
        """Wraps _resolve_destination() to inject `bucket_url` (filesystem)
        or `query_result_bucket` (athena) -- dlt needs these to know where
        to write/query, separately from the staging area wired by
        _resolve_staging() for destinations that go through one."""
        if self.destination == "filesystem" and self.bucket_url:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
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
                creds = EnvVar(self.destination_credentials_env_var).get_value()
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

    partition_type: Optional[str] = Field(

        default=None,

        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', or None for unpartitioned. With a partition type set, the partition key is exposed via context.partition_key for use in filtering / templating.",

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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the date-window "
            "filter below already handles a multi-partition range correctly). "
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

    partition_start: Optional[str] = Field(

        default=None,

        description="Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is set.",

    )


    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")
    write_disposition: Optional[Literal["append", "replace", "merge"]] = Field(default=None, description="Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it. 'merge' needs a primary key on the resource.")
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
        description="Column used to filter the returned DataFrame to the current date partition (time partitions).",
    )

    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )

    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis when partition_type='multi', e.g. 'customer'. Unset (default): the axis is named 'static_dim'.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current static/dynamic partition key.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Twitter Ads Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"consumer_key": "$consumer_key_env_var", "consumer_secret_env_var": "consumer_secret_env_var", "access_token_env_var": "access_token_env_var", "access_token_secret_env_var": "access_token_secret_env_var"}, required=["consumer_key"])
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        consumer_key = self.consumer_key
        account_ids_str = self.account_ids
        resources_str = self.resources
        start_date = self.start_date
        end_date = self.end_date
        entity_type = self.entity_type
        granularity = self.granularity
        metric_groups_str = self.metric_groups
        placement = self.placement
        description = self.description or "Twitter/X Ads data ingestion via dlt"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        destination = self.destination
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        on_schema_change = self.on_schema_change
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        dataset_name = self.dataset_name or asset_name
        persist_only = self.persist_only
        component = self
        resources_list_outer = [r.strip() for r in resources_str.split(',') if r.strip()]
        output_names = {r: f"{asset_name}_{r}" for r in resources_list_outer}

        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "mssql": "mssql", "clickhouse": "clickhouse", "duckdb": "duckdb",
            "motherduck": "duckdb", "databricks": "databricks", "athena": "athena",
            "synapse": "azure", "fabric": "azure", "filesystem": "filesystem",
            "delta": "delta", "iceberg": "iceberg", "weaviate": "weaviate",
            "qdrant": "qdrant", "lancedb": "lance", "lance": "lance",
            "huggingface": "huggingface",
        }
        _inferred_kinds = list(self.kinds or [])
        if destination and destination in _kind_map:
            _inferred_kinds.append(_kind_map[destination])
        if not _inferred_kinds:
            for keyword, kind in _kind_map.items():
                if keyword in asset_name.lower():
                    _inferred_kinds.append(kind)
        if not _inferred_kinds:
            _inferred_kinds = ["python"]
        _inferred_kinds = list(dict.fromkeys(_inferred_kinds))

        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []

        # Build partition definition (auto-generated; supports daily, weekly,

        # monthly, hourly partitions out of the box).
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        if self.partition_static_dim and self.partition_type == "multi" and partitions_def is not None:
            # Name the multi partitions' static axis (the shared helper calls it "static_dim").
            from dagster import MultiPartitionsDefinition as _MultiPartitionsDefinition

            partitions_def = _MultiPartitionsDefinition({
                (self.partition_static_dim if _d.name == "static_dim" else _d.name): _d.partitions_def
                for _d in partitions_def.partitions_defs
            })

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )



        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).


        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column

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



        if self.asset_shape == "single":
          @asset(pool=self.pool, retry_policy=_retry_policy, partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
          )
          def twitter_ads_ingestion_asset(context: AssetExecutionContext):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            from dlt.sources.rest_api import rest_api_source

            context.log.info(
                f"Starting Twitter Ads ingestion for accounts: {account_ids_str}, "
                f"destination={destination or 'duckdb (in-memory)'}"
            )

            consumer_secret = component._resolve_secret("consumer_secret", component.consumer_secret, component.consumer_secret_env_var)
            access_token = component._resolve_secret("access_token", component.access_token, component.access_token_env_var)
            access_token_secret = component._resolve_secret("access_token_secret", component.access_token_secret, component.access_token_secret_env_var)
            _missing = [n for n, v in [("consumer_secret", consumer_secret), ("access_token", access_token), ("access_token_secret", access_token_secret)] if v is None]
            if _missing:
                raise ValueError(
                    f"{asset_name}: missing required credential field(s): {', '.join(_missing)}. "
                    "If templated from environment variables (e.g. \"{{ env.YOUR_VAR }}\"), make sure "
                    "they have values before this asset runs."
                )
            account_ids = [a.strip() for a in account_ids_str.split(',')]
            resources_list = [r.strip() for r in resources_str.split(',')]
            context.log.info(f"Resources to extract: {resources_list}")

            from datetime import datetime, timedelta

            # A time-based partition (daily/weekly/monthly/hourly) means this run should
            # fetch exactly that slice, not the static start_date/end_date config --
            # otherwise every partition would re-pull the same trailing-30-days window.
            _partition_start_date, _partition_end_date = None, None
            if context.has_partition_key or context.has_partition_key_range:
                try:
                    _window = context.partition_time_window
                    _partition_start_date = _window.start.strftime("%Y-%m-%d")
                    _partition_end_date = _window.end.strftime("%Y-%m-%d")
                except Exception:
                    pass  # static/dynamic/multi partition -- no natural time window

            if _partition_start_date:
                start_date_str = _partition_start_date
            elif start_date:
                start_date_str = start_date
            else:
                start_date_str = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")

            if _partition_end_date:
                end_date_str = _partition_end_date
            elif end_date:
                end_date_str = end_date
            else:
                end_date_str = datetime.now().strftime("%Y-%m-%d")

            context.log.info(f"Date range: {start_date_str} to {end_date_str}")

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )

            context.log.info("Created dlt pipeline for data extraction")

            # Twitter Ads API uses OAuth 1.0a
            import base64
            import hmac
            import hashlib
            import urllib.parse
            import secrets
            import time

            def generate_oauth_header(method, url, params=None):
                """Generate OAuth 1.0a authorization header for Twitter Ads API."""
                oauth_params = {
                    "oauth_consumer_key": consumer_key,
                    "oauth_token": access_token,
                    "oauth_signature_method": "HMAC-SHA1",
                    "oauth_timestamp": str(int(time.time())),
                    "oauth_nonce": secrets.token_hex(16),
                    "oauth_version": "1.0"
                }

                all_params = {**oauth_params}
                if params:
                    all_params.update(params)

                sorted_params = sorted(all_params.items())
                param_string = "&".join([f"{k}={urllib.parse.quote(str(v), safe='')}" for k, v in sorted_params])
                base_string = f"{method}&{urllib.parse.quote(url, safe='')}&{urllib.parse.quote(param_string, safe='')}"

                signing_key = f"{urllib.parse.quote(consumer_secret, safe='')}&{urllib.parse.quote(access_token_secret, safe='')}"

                signature = base64.b64encode(
                    hmac.new(signing_key.encode(), base_string.encode(), hashlib.sha1).digest()
                ).decode()

                oauth_params["oauth_signature"] = signature

                auth_header = "OAuth " + ", ".join([f'{k}="{urllib.parse.quote(str(v), safe="")}"' for k, v in sorted(oauth_params.items())])
                return auth_header

            # Build REST API configuration for Twitter Ads API
            # Base URL: https://ads-api.twitter.com/12
            config = {
                "client": {
                    "base_url": "https://ads-api.twitter.com/12",
                    "auth": {
                        "type": "oauth1",
                        "consumer_key": consumer_key,
                        "consumer_secret": consumer_secret,
                        "access_token": access_token,
                        "access_token_secret": access_token_secret
                    }
                },
                "resources": []
            }

            if "accounts" in resources_list:
                for account_id in account_ids:
                    config["resources"].append({
                        "name": f"accounts_{account_id}",
                        "endpoint": {
                            "path": f"accounts/{account_id}",
                            "paginator": None
                        }
                    })

            if "campaigns" in resources_list:
                for account_id in account_ids:
                    config["resources"].append({
                        "name": f"campaigns_{account_id}",
                        "endpoint": {
                            "path": f"accounts/{account_id}/campaigns",
                            "params": {
                                "count": 200,
                                "with_deleted": False
                            },
                            "paginator": {
                                "type": "cursor",
                                "cursor_path": "next_cursor",
                                "cursor_param": "cursor"
                            }
                        }
                    })

            if "line_items" in resources_list:
                for account_id in account_ids:
                    config["resources"].append({
                        "name": f"line_items_{account_id}",
                        "endpoint": {
                            "path": f"accounts/{account_id}/line_items",
                            "params": {
                                "count": 200,
                                "with_deleted": False
                            },
                            "paginator": {
                                "type": "cursor",
                                "cursor_path": "next_cursor",
                                "cursor_param": "cursor"
                            }
                        }
                    })

            if "promoted_tweets" in resources_list:
                for account_id in account_ids:
                    config["resources"].append({
                        "name": f"promoted_tweets_{account_id}",
                        "endpoint": {
                            "path": f"accounts/{account_id}/promoted_tweets",
                            "params": {
                                "count": 200,
                                "with_deleted": False
                            },
                            "paginator": {
                                "type": "cursor",
                                "cursor_path": "next_cursor",
                                "cursor_param": "cursor"
                            }
                        }
                    })

            if "tweets" in resources_list:
                for account_id in account_ids:
                    config["resources"].append({
                        "name": f"tweets_{account_id}",
                        "endpoint": {
                            "path": f"accounts/{account_id}/tweets",
                            "params": {
                                "count": 200,
                                "with_deleted": False
                            },
                            "paginator": {
                                "type": "cursor",
                                "cursor_path": "next_cursor",
                                "cursor_param": "cursor"
                            }
                        }
                    })

            if "media" in resources_list:
                for account_id in account_ids:
                    config["resources"].append({
                        "name": f"media_{account_id}",
                        "endpoint": {
                            "path": f"accounts/{account_id}/media_library",
                            "params": {
                                "count": 200
                            },
                            "paginator": {
                                "type": "cursor",
                                "cursor_path": "next_cursor",
                                "cursor_param": "cursor"
                            }
                        }
                    })

            if "analytics" in resources_list:
                if metric_groups_str:
                    metric_groups_list = [m.strip() for m in metric_groups_str.split(',')]
                else:
                    metric_groups_list = ["ENGAGEMENT", "BILLING"]

                for account_id in account_ids:
                    analytics_params = {
                        "entity": entity_type,
                        "start_time": start_date_str,
                        "end_time": end_date_str,
                        "granularity": granularity,
                        "metric_groups": ",".join(metric_groups_list),
                        "placement": placement
                    }

                    config["resources"].append({
                        "name": f"analytics_{account_id}",
                        "endpoint": {
                            "path": f"stats/accounts/{account_id}",
                            "params": analytics_params,
                            "paginator": None
                        }
                    })

            context.log.info("Creating Twitter Ads REST API source...")
            if on_schema_change != "allow_all":
                config["resource_defaults"] = {"schema_contract": _resolve_schema_contract(on_schema_change)}
            source = rest_api_source(config)
            if exclude_columns:
                _apply_exclude_columns(source.resources.values(), exclude_columns)
            if hash_columns:
                _apply_hash_columns(source.resources.values(), hash_columns, hash_salt, hash_salt_env_var)
            if max_rows_per_resource:
                _apply_max_rows_per_resource(source.resources.values(), max_rows_per_resource)

            context.log.info("Extracting Twitter Ads data...")
            load_info = pipeline.run(source, **self._write_disposition_kwargs())
            context.log.info(f"Twitter data loaded: {load_info}")

            base_metadata = {
                "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                "dataset_name": MetadataValue.text(dataset_name),
                "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                "account_ids": MetadataValue.json(account_ids),
                "resources_requested": MetadataValue.json(resources_list),
                "start_date": MetadataValue.text(start_date_str),
                "end_date": MetadataValue.text(end_date_str),
            }

            non_sql_destinations = {
                "filesystem", "weaviate", "qdrant", "lancedb", "lance", "huggingface",
                "delta", "iceberg",
            }
            is_non_sql = destination in non_sql_destinations

            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(
                        f"destination='{destination}' is not SQL-backed; cannot return DataFrame. "
                        f"Set persist_only=true to silence this warning."
                    )
                return MaterializeResult(metadata=base_metadata)

            all_data = []
            resource_metadata = {}
            with pipeline.sql_client() as client:
                tables_query = (
                    f"SELECT table_name FROM information_schema.tables "
                    f"WHERE table_schema = '{dataset_name}'"
                )
                try:
                    with client.execute_query(tables_query) as cur:
                        tables_df = cur.df()
                    table_names = tables_df['table_name'].tolist()
                except Exception:
                    table_names = []
                    for resource in resources_list:
                        for account_id in account_ids:
                            table_names.append(f"{resource}_{account_id}")

                context.log.info(f"Found tables: {table_names}")

                for table_name in table_names:
                    try:
                        query = f"SELECT * FROM {dataset_name}.{table_name}"
                        with client.execute_query(query) as cur:
                            df = cur.df()
                        if len(df) > 0:
                            df['_resource_type'] = table_name
                            all_data.append(df)
                            resource_metadata[table_name] = len(df)
                            context.log.info(f"  {table_name}: {len(df)} rows")
                    except Exception as e:
                        context.log.warning(f"Could not load {table_name}: {e}")

            if not all_data:
                context.log.warning("No data extracted from Twitter Ads.")
                return Output(value=pd.DataFrame(), metadata=base_metadata)

            combined_df = pd.concat(all_data, ignore_index=True)
            combined_df = _filter_df_to_partition(combined_df, context, partition_date_column, partition_static_column)

            context.log.info(
                f"Extraction complete: {len(combined_df)} total rows, "
                f"{len(combined_df.columns)} columns"
            )

            metadata = {
                **base_metadata,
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

          return Definitions(assets=[twitter_ads_ingestion_asset])

        from dagster import AssetOut, multi_asset

        outs = {
            output_names[r]: AssetOut(
                description=f"Twitter Ads resource reader: {r}",
                is_required=False,
                group_name=group_name,
                owners=owners,
                tags=_all_tags,
                freshness_policy=_freshness_policy,
            )
            for r in resources_list_outer
        }

        @multi_asset(pool=self.pool,
            outs=outs,
            name=asset_name,
            can_subset=True,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            retry_policy=_retry_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def twitter_ads_ingestion_assets(context: AssetExecutionContext):
            from dlt.sources.rest_api import rest_api_source

            try:
                selected_output_names = set(context.op_execution_context.selected_output_names)
            except Exception:  # noqa: BLE001
                selected_output_names = set(output_names.values())
            selected_names = [r for r in resources_list_outer if output_names[r] in selected_output_names]
            if not selected_names:
                context.log.info("twitter_ads_ingestion: no resources selected; skipping.")
                return

            context.log.info(
                f"Starting Twitter Ads ingestion for accounts: {account_ids_str}, resources "
                f"{selected_names!r}, destination={destination or 'duckdb (in-memory)'}"
            )

            consumer_secret = component._resolve_secret("consumer_secret", component.consumer_secret, component.consumer_secret_env_var)
            access_token = component._resolve_secret("access_token", component.access_token, component.access_token_env_var)
            access_token_secret = component._resolve_secret("access_token_secret", component.access_token_secret, component.access_token_secret_env_var)
            _missing = [n for n, v in [("consumer_secret", consumer_secret), ("access_token", access_token), ("access_token_secret", access_token_secret)] if v is None]
            if _missing:
                raise ValueError(
                    f"{asset_name}: missing required credential field(s): {', '.join(_missing)}. "
                    "If templated from environment variables (e.g. \"{{ env.YOUR_VAR }}\"), make sure "
                    "they have values before this asset runs."
                )
            account_ids = [a.strip() for a in account_ids_str.split(',')]

            from datetime import datetime, timedelta

            _partition_start_date, _partition_end_date = None, None
            if context.has_partition_key or context.has_partition_key_range:
                try:
                    _window = context.partition_time_window
                    _partition_start_date = _window.start.strftime("%Y-%m-%d")
                    _partition_end_date = _window.end.strftime("%Y-%m-%d")
                except Exception:
                    pass

            if _partition_start_date:
                start_date_str = _partition_start_date
            elif start_date:
                start_date_str = start_date
            else:
                start_date_str = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")

            if _partition_end_date:
                end_date_str = _partition_end_date
            elif end_date:
                end_date_str = end_date
            else:
                end_date_str = datetime.now().strftime("%Y-%m-%d")

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )

            import base64
            import hmac
            import hashlib
            import urllib.parse
            import secrets
            import time

            config = {
                "client": {
                    "base_url": "https://ads-api.twitter.com/12",
                    "auth": {
                        "type": "oauth1",
                        "consumer_key": consumer_key,
                        "consumer_secret": consumer_secret,
                        "access_token": access_token,
                        "access_token_secret": access_token_secret
                    }
                },
                "resources": []
            }
            config["resources"], table_names_by_resource = _build_twitter_resource_configs(
                selected_names, account_ids, metric_groups_str, entity_type, start_date_str, end_date_str, granularity, placement,
            )

            context.log.info("Creating Twitter Ads REST API source...")
            if on_schema_change != "allow_all":
                config["resource_defaults"] = {"schema_contract": _resolve_schema_contract(on_schema_change)}
            source = rest_api_source(config)
            if exclude_columns:
                _apply_exclude_columns(source.resources.values(), exclude_columns)
            if hash_columns:
                _apply_hash_columns(source.resources.values(), hash_columns, hash_salt, hash_salt_env_var)
            if max_rows_per_resource:
                _apply_max_rows_per_resource(source.resources.values(), max_rows_per_resource)

            context.log.info("Extracting Twitter Ads data...")
            load_info = pipeline.run(source, **self._write_disposition_kwargs())
            context.log.info(f"Twitter data loaded: {load_info}")

            non_sql_destinations = {
                "filesystem", "weaviate", "qdrant", "lancedb", "lance", "huggingface",
                "delta", "iceberg",
            }
            is_non_sql = destination in non_sql_destinations

            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(
                        f"destination='{destination}' is not SQL-backed; cannot return a DataFrame. "
                        f"Set persist_only=true to silence this warning."
                    )
                for r in selected_names:
                    yield MaterializeResult(
                        asset_key=AssetKey.from_user_string(output_names[r]),
                        metadata={
                            "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                            "dataset_name": MetadataValue.text(dataset_name),
                            "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                            "resource": MetadataValue.text(r),
                            "account_ids": MetadataValue.json(account_ids),
                        },
                    )
                return

            with pipeline.sql_client() as client:
                for r in selected_names:
                    table_names = table_names_by_resource.get(r, [])
                    dfs = []
                    for table_name in table_names:
                        try:
                            with client.execute_query(f"SELECT * FROM {dataset_name}.{table_name}") as cur:
                                _df = cur.df()
                            if len(_df) > 0:
                                dfs.append(_df)
                        except Exception as e:
                            context.log.warning(f"Could not load {table_name}: {e}")

                    df = pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()
                    df = _filter_df_to_partition(df, context, partition_date_column, partition_static_column)

                    metadata = {
                        "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                        "dataset_name": MetadataValue.text(dataset_name),
                        "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                        "resource": MetadataValue.text(r),
                        "account_ids": MetadataValue.json(account_ids),
                        "dagster/row_count": MetadataValue.int(len(df)),
                        "row_count": MetadataValue.int(len(df)),
                    }
                    if include_preview and len(df) > 0:
                        try:
                            _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                            metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                        except Exception as _e:
                            context.log.warning(f"preview emission failed: {_e}")

                    yield Output(value=df, output_name=output_names[r], metadata=metadata)

        return Definitions(assets=[twitter_ads_ingestion_assets])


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
