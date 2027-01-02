"""OcsfNormalizerComponent.

Maps source-specific event records to OCSF v1.1 (Open Cybersecurity Schema
Framework) — the open-standard schema adopted by AWS Security Lake, Splunk
Federated Search, Cisco, IBM, and others.

Per-source mapping tables ship for: dagster_plus, aws_cloudtrail, okta,
github, azure_activity, slack, generic. Override `event_class_uid` and
`activity_map` to extend.
"""

import json
import os
from typing import Any, Optional, Union, Dict

import dagster as dg
import pandas as pd
from pydantic import Field


# OCSF v1.1 categories
CATEGORY_UIDS = {
    "system_activity": 1,
    "findings": 2,
    "iam": 3,
    "network_activity": 4,
    "discovery": 5,
    "application_activity": 6,
    "remediation": 7,
}

# (class_uid, category_uid, default activity_id)
SOURCE_MAPS = {
    "dagster_plus": {
        # Validated against the live Dagster+ AuditLogEventType enum (43 values, 2026-05).
        # event_type → (class_uid, category_uid, activity_id)
        # Authentication
        "LOG_IN":                                     (3002, 3, 1),  # Authentication / Logon
        "IFRAME_LOG_IN":                              (3002, 3, 1),
        # User access management
        "CHANGE_USER_PERMISSIONS":                    (3006, 3, 1),  # User Access / Assign Privileges
        "CHANGE_SERVICE_USER_PERMISSIONS":            (3006, 3, 1),
        "UPDATE_AGENT_TOKEN_PERMISSIONS":             (3006, 3, 1),
        # Account / token / service-user changes
        "CREATE_USER_TOKEN":                          (3005, 3, 1),  # Account Change / Create
        "REVOKE_USER_TOKEN":                          (3005, 3, 3),  # / Delete
        "CREATE_AGENT_TOKEN":                         (3005, 3, 1),
        "REVOKE_AGENT_TOKEN":                         (3005, 3, 3),
        "CREATE_SERVICE_TOKEN":                       (3005, 3, 1),
        "REVOKE_SERVICE_TOKEN":                       (3005, 3, 3),
        "PUT_REVOKE_TOKEN":                           (3005, 3, 3),
        "CREATE_SERVICE_USER":                        (3005, 3, 1),
        "UPDATE_SERVICE_USER":                        (3005, 3, 2),  # / Update
        "DELETE_SERVICE_USER":                        (3005, 3, 3),
        # Secrets — mapped to Account Change for now (no first-class OCSF class)
        "CREATE_SECRET":                              (3005, 3, 1),
        "UPDATE_SECRET":                              (3005, 3, 2),
        "DELETE_SECRET":                              (3005, 3, 3),
        # Application / deployment lifecycle
        "CREATE_DEPLOYMENT":                          (6002, 6, 1),  # App Lifecycle / Install
        "DELETE_DEPLOYMENT":                          (6002, 6, 4),  # / Remove
        "UPDATE_DEPLOYMENT_SETTINGS":                 (6002, 6, 2),
        "CREATE_CODE_LOCATION":                       (6002, 6, 1),
        "UPDATE_CODE_LOCATION":                       (6002, 6, 2),
        "DELETE_CODE_LOCATION":                       (6002, 6, 4),
        "REDEPLOY_SERVERLESS_AGENT":                  (6002, 6, 2),
        "UPDATE_AGENT_TYPE":                          (6002, 6, 2),
        "CREATE_ORGANIZATION_SUBDOMAIN":              (6002, 6, 1),
        "DELETE_ORGANIZATION_SUBDOMAIN":              (6002, 6, 4),
        # Schedules / sensors / alerts (config changes)
        "UPDATE_SCHEDULE":                            (6002, 6, 2),
        "UPDATE_SENSOR":                              (6002, 6, 2),
        "MODIFY_ALERT_POLICIES":                      (6002, 6, 2),
        "SET_ALERT_POLICY_MUTE_UNTIL":                (6002, 6, 2),
        "SET_AUTO_MATERIALIZE_PAUSED":                (6002, 6, 2),
        # Run launches → API Activity
        "LAUNCH_RUN":                                 (6003, 6, 2),  # API Activity / Read
        "LAUNCH_BACKFILL":                            (6003, 6, 2),
        # Subscription / org admin
        "UPDATE_SUBSCRIPTION_PLAN":                   (6002, 6, 2),
        "UPDATE_SUBSCRIPTION_TYPE":                   (6002, 6, 2),
        "EDIT_CUSTOMER_ID":                           (6002, 6, 2),
        "EDIT_SALESFORCE_ACCOUNT_ID":                 (6002, 6, 2),
        "CREATE_ENT_TRIAL":                           (6002, 6, 1),
        "UPDATE_TRIAL_DAYS":                          (6002, 6, 2),
        "SET_ACCOUNT_REVIEW":                         (6002, 6, 2),
        "UPDATE_INTERNAL_ORGANIZATION_SETTINGS":      (6002, 6, 2),
    },
    "aws_cloudtrail": {
        "ConsoleLogin":        (3002, 3, 1),
        "AssumeRole":          (3003, 3, 1),  # Authorize Session
        "CreateUser":          (3005, 3, 1),
        "DeleteUser":          (3005, 3, 3),
        "UpdateUser":          (3005, 3, 2),
        "AttachRolePolicy":    (3006, 3, 1),
        "DetachRolePolicy":    (3006, 3, 2),
        "CreateAccessKey":     (3005, 3, 1),
        "DeleteAccessKey":     (3005, 3, 3),
    },
    "okta": {
        "user.session.start":         (3002, 3, 1),
        "user.session.end":           (3002, 3, 2),
        "user.authentication.auth_via_mfa": (3002, 3, 1),
        "user.lifecycle.create":      (3005, 3, 1),
        "user.lifecycle.delete":      (3005, 3, 3),
        "user.lifecycle.activate":    (3005, 3, 2),
        "user.lifecycle.deactivate":  (3005, 3, 2),
        "policy.grant.add":           (3006, 3, 1),
        "policy.grant.remove":        (3006, 3, 2),
    },
    "github": {
        "org.add_member":             (3005, 3, 1),
        "org.remove_member":          (3005, 3, 3),
        "team.add_member":            (3006, 3, 1),
        "team.remove_member":         (3006, 3, 2),
        "repo.create":                (6002, 6, 1),
        "repo.destroy":               (6002, 6, 4),
        "workflows.completed_workflow_run": (6003, 6, 1),
    },
    "azure_activity": {
        # operation_name (best-guess prefixes)
        "Microsoft.Authorization/roleAssignments/write":  (3006, 3, 1),
        "Microsoft.Authorization/roleAssignments/delete": (3006, 3, 2),
    },
    "slack": {
        "user_login":              (3002, 3, 1),
        "user_login_failed":       (3002, 3, 1),
        "user_logout":             (3002, 3, 2),
        "user_created":            (3005, 3, 1),
        "user_deactivated":        (3005, 3, 3),
        "permissions_changed":     (3006, 3, 1),
    },
}


def _to_epoch_ms(value) -> Optional[int]:
    """Coerce a timestamp value (epoch s/ms or ISO string) to epoch ms."""
    import datetime as dt
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value) if value > 1e12 else int(value * 1000)
    try:
        s = str(value).replace("Z", "+00:00")
        parsed = dt.datetime.fromisoformat(s)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        return int(parsed.timestamp() * 1000)
    except Exception:
        return None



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


class OcsfNormalizerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Normalize source events to OCSF v1.1 with class/category/activity IDs."""

    asset_name: str = Field(description="Dagster asset name")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame to normalize. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )
    source_kind: str = Field(
        default="generic",
        description="dagster_plus | aws_cloudtrail | okta | github | azure_activity | slack | generic",
    )

    # Field mappings — keep auto-detect defaults but allow override
    event_type_column: Optional[Union[str, int]] = Field(default=None, description="Source column holding the event type string (auto-detected when None)")
    timestamp_column: Optional[Union[str, int]] = Field(default=None, description="Source column for the event timestamp (auto-detected when None)")
    actor_email_column: Optional[Union[str, int]] = Field(default=None, description="Source column for actor email (auto-detected when None)")
    actor_name_column: Optional[Union[str, int]] = Field(default=None, description="Source column for actor display name (auto-detected when None)")

    # Identity
    vendor_name: str = Field(default="Dagster", description="metadata.product.vendor_name")
    product_name: str = Field(default="Dagster+", description="metadata.product.name")
    ocsf_version: str = Field(default="1.1.0", description="metadata.version")

    # Overrides
    activity_map: Optional[dict] = Field(
        default=None,
        description="Per-event-type override: {event_type: [class_uid, category_uid, activity_id]}",
    )
    default_class_uid: int = Field(
        default=0,
        description="Fallback class_uid for unmapped events (0 = Base Event)",
    )
    default_severity_id: int = Field(
        default=1,
        description="OCSF severity_id (0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal)",
    )

    drop_unmapped: bool = Field(default=False, description="Drop rows whose event_type is not in the mapping table")
    keep_raw: bool = Field(default=True, description="Include the original event as `unmapped`")

    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="ocsf")
    owners: Optional[list[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[list[str]] = Field(default=None)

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
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Ocsf Normalizer', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("OcsfNormalizerComponent: set exactly one of `upstream_asset_key` or `source`.")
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
            description=self.description or f"OCSF v{self.ocsf_version} normalized events",
            group_name=self.group_name,
            kinds=set(self.kinds or ["ocsf", "security"]),
            ins=({"df": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else None),
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key")) else None),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext, **kwargs) -> pd.DataFrame:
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
            mapping = dict(SOURCE_MAPS.get(_self.source_kind, {}))
            if _self.activity_map:
                for k, v in _self.activity_map.items():
                    mapping[k] = tuple(v)

            # Auto-detect columns when not explicitly set
            def _autodetect(*candidates):
                for c in candidates:
                    if c in df.columns:
                        return c
                return None

            ts_col = _self.timestamp_column or _autodetect(
                "timestamp", "@timestamp", "EventTime", "event_timestamp", "occurredAt", "creationTime",
            )
            event_col = _self.event_type_column or _autodetect(
                "eventType", "EventName", "event_type", "action", "operation_name", "operationName",
            )
            email_col = _self.actor_email_column or _autodetect(
                "authorUserEmail", "userEmail", "actor.alternateId", "Username", "user.email", "actor",
            )
            name_col = _self.actor_name_column or _autodetect(
                "actor.displayName", "user.name", "userName",
            )

            rows = []
            unmapped = 0
            for _, row in df.iterrows():
                event_type = str(row.get(event_col, "")) if event_col else ""
                triple = mapping.get(event_type)
                if not triple:
                    if _self.drop_unmapped and event_type:
                        continue
                    triple = (_self.default_class_uid, _self.default_class_uid // 1000, 0)
                    unmapped += 1
                class_uid, category_uid, activity_id = triple

                rec = {
                    "time": _to_epoch_ms(row.get(ts_col)) if ts_col else None,
                    "class_uid": int(class_uid),
                    "category_uid": int(category_uid),
                    "activity_id": int(activity_id),
                    "severity_id": int(_self.default_severity_id),
                    "type_uid": int(class_uid) * 100 + int(activity_id),
                    "actor.user.email_addr": row.get(email_col) if email_col else None,
                    "actor.user.name": row.get(name_col) if name_col else (row.get(email_col) if email_col else None),
                    "metadata.product.vendor_name": _self.vendor_name,
                    "metadata.product.name": _self.product_name,
                    "metadata.version": _self.ocsf_version,
                    "raw_event_type": event_type,
                }
                if _self.keep_raw:
                    rec["unmapped"] = row.to_json()
                rows.append(rec)

            out = pd.DataFrame(rows)
            context.add_output_metadata({
                "dagster/row_count": dg.MetadataValue.int(len(out)),
                "ocsf_version": dg.MetadataValue.text(_self.ocsf_version),
                "source_kind": dg.MetadataValue.text(_self.source_kind),
                "unmapped_rows": dg.MetadataValue.int(unmapped),
                "mapping_entries": dg.MetadataValue.int(len(mapping)),
            })
            return out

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
