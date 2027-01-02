"""DagsterPlusAuditLogIngestionComponent.

Pull Dagster+ audit-log entries (logins, deployment changes, code-location
edits, permission changes, run launches, etc.) via the Dagster+ GraphQL API.

Authentication
--------------
Reads `Dagster-Cloud-Api-Token` header from an env var (default:
`DAGSTER_PLUS_USER_TOKEN`). Generate one in your Dagster+ deployment under
Settings → Tokens → User Tokens.

GraphQL endpoint
----------------
- US:  ``https://<org>.dagster.cloud/<deployment>/graphql``
- EU:  ``https://<org>.eu.dagster.cloud/<deployment>/graphql``

Query shape (audit log)
-----------------------
Validated against the live Dagster+ schema as of 2026-05. The query field is
`auditLog.auditLogEntries`, paginated via the `cursor` arg (no separate
cursor/hasMore on the response — the list returns ``[]`` once exhausted).

Required filter input: at least one of `afterDatetime` / `beforeDatetime`
(server returns Internal Server Error without a time bound). The component
sets `afterDatetime` from `lookback_minutes` automatically.

Available filter fields:
- `eventTypes: [AuditLogEventType]`
- `userEmails: [String]`
- `deploymentNames: [String]`
- `afterDatetime: Float` (epoch seconds)
- `beforeDatetime: Float` (epoch seconds)
- `isBranchDeployment: Boolean`

Available entry fields (from AuditLogEntry):
- `id`, `eventType`, `authorUserEmail`, `authorAgentTokenId`,
  `eventMetadata`, `timestamp`, `deploymentName`, `branchDeploymentName`
"""

import json
import os
from typing import Optional

import dagster as dg
import pandas as pd
from pydantic import Field


DEFAULT_QUERY = """query DagsterPlusAuditLogs($limit: Int, $cursor: String, $filters: AuditLogFilters) {
  auditLog {
    auditLogEntries(limit: $limit, cursor: $cursor, filters: $filters) {
      id
      eventType
      authorUserEmail
      authorAgentTokenId
      eventMetadata
      timestamp
      deploymentName
      branchDeploymentName
    }
  }
}"""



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


class DagsterPlusAuditLogIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Pull Dagster+ audit-log entries via the Dagster+ GraphQL API."""

    asset_name: str = Field(description="Dagster asset name")
    endpoint_url: str = Field(
        description="Dagster+ GraphQL endpoint — US: 'https://<org>.dagster.cloud/<deployment>/graphql', EU: 'https://<org>.eu.dagster.cloud/<deployment>/graphql'"
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Dagster+ login in this project (a service_login_resource component). It fills in whichever of these are left empty: user_token_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    user_token_env: str = Field(
        default="DAGSTER_PLUS_USER_TOKEN",
        description="Env var holding the Dagster+ user token (sent as Dagster-Cloud-Api-Token header)",
    )

    # Filters — match the live AuditLogFilters input type
    event_types: Optional[list[str]] = Field(
        default=None,
        description="AuditLog event-type codes (e.g. ['LOG_IN', 'CREATE_CODE_LOCATION', 'CHANGE_USER_PERMISSIONS']). None = all.",
    )
    user_emails: Optional[list[str]] = Field(
        default=None,
        description="Restrict to events authored by these user emails. None = all users.",
    )
    deployment_names: Optional[list[str]] = Field(
        default=None,
        description="Restrict to events from these deployment names (e.g. ['prod']). None = all.",
    )
    is_branch_deployment: Optional[bool] = Field(
        default=None,
        description="True = only branch deployments; False = only non-branch; None = both.",
    )

    page_size: int = Field(default=100, description="Per-page limit (max 100 per Dagster+ API)")
    lookback_minutes: int = Field(
        default=60,
        description="Time window. Sets filters.afterDatetime server-side. The Dagster+ audit-log API requires at least one time bound, so this is effectively required.",
    )

    # Escape hatches
    query: Optional[str] = Field(
        default=None,
        description="Override the default GraphQL query — useful when the audit-log schema changes.",
    )
    extra_variables: Optional[dict] = Field(
        default=None,
        description="Extra GraphQL variables merged into the request (won't override limit/cursor/filters).",
    )
    result_path: str = Field(
        default="auditLog.auditLogEntries",
        description="Dot-path to the list of records inside the GraphQL response.",
    )

    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="dagster_plus")
    deps: Optional[list[str]] = Field(default=None)
    owners: Optional[list[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[list[str]] = Field(default=None)
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)
    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: str = Field(default="exponential")
    include_preview_metadata: bool = Field(default=True)
    preview_rows: int = Field(default=20)
    max_pages: int = Field(default=200, description="Safety cap on cursor pagination.")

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

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Plus Audit Log Ingestion', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"user_token_env": "secret_env_var"}, service="Dagster+")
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

        _self = self
        retry = None
        if self.retry_policy_max_retries:
            retry = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=dg.Backoff.EXPONENTIAL if self.retry_policy_backoff == "exponential" else dg.Backoff.LINEAR,
            )
        freshness = None
        if self.freshness_max_lag_minutes:
            freshness = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or "Dagster+ audit-log events",
            group_name=self.group_name,
            kinds=set(self.kinds or ["dagster-plus", "audit", "security"]),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            owners=self.owners or None,
            tags=self.asset_tags or None,
            freshness_policy=freshness,
            retry_policy=retry,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            import datetime as dt
            import requests

            token = _require_env(_self.user_token_env)
            headers = {
                "Dagster-Cloud-Api-Token": token,
                "Content-Type": "application/json",
            }
            query = _self.query or DEFAULT_QUERY

            now = dt.datetime.now(dt.timezone.utc)
            after = now - dt.timedelta(minutes=_self.lookback_minutes)
            if context.has_partition_key:
                # A time-based partition means this run should fetch exactly that
                # slice, not a rolling lookback_minutes window from "now". Dagster's
                # partition_time_window is naive (no tzinfo) -- attach UTC explicitly
                # so .timestamp() below doesn't misinterpret it as local time.
                try:
                    _window = context.partition_time_window
                    after = _window.start.replace(tzinfo=dt.timezone.utc)
                    now = _window.end.replace(tzinfo=dt.timezone.utc)
                except Exception:
                    pass  # static/dynamic partition -- no natural time window

            filters: dict = {
                "afterDatetime": after.timestamp(),
                "beforeDatetime": now.timestamp(),
            }
            if _self.event_types:
                filters["eventTypes"] = _self.event_types
            if _self.user_emails:
                filters["userEmails"] = _self.user_emails
            if _self.deployment_names:
                filters["deploymentNames"] = _self.deployment_names
            if _self.is_branch_deployment is not None:
                filters["isBranchDeployment"] = _self.is_branch_deployment

            base_vars: dict = dict(_self.extra_variables or {})
            base_vars["limit"] = _self.page_size
            base_vars["filters"] = filters

            def _get(obj, path):
                for key in path.split("."):
                    if isinstance(obj, dict):
                        obj = obj.get(key)
                    else:
                        return None
                    if obj is None:
                        return None
                return obj

            all_records: list[dict] = []
            cursor = None
            page_count = 0
            while True:
                page_count += 1
                vars_payload = dict(base_vars)
                vars_payload["cursor"] = cursor
                r = requests.post(
                    _self.endpoint_url,
                    json={"query": query, "variables": vars_payload},
                    headers=headers,
                    timeout=120,
                )
                r.raise_for_status()
                body = r.json()
                if "errors" in body:
                    raise Exception(f"Dagster+ GraphQL errors: {body['errors']}")
                data = body.get("data") or {}
                page_records = _get(data, _self.result_path) or []
                all_records.extend(page_records)
                # Stop when we got fewer than page_size — that's the last page.
                if len(page_records) < _self.page_size:
                    break
                if page_count >= _self.max_pages:
                    context.log.warning(
                        f"hit max_pages={_self.max_pages}; stopping (raise max_pages to fetch more)"
                    )
                    break
                # Cursor = id of last entry. Server uses it for the next page.
                last = page_records[-1]
                cursor = last.get("id") if isinstance(last, dict) else None
                if not cursor:
                    break

            df = pd.DataFrame(all_records)
            metadata = {
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "endpoint": dg.MetadataValue.text(_self.endpoint_url),
                "pages_fetched": dg.MetadataValue.int(page_count),
                "filters": dg.MetadataValue.json({k: v for k, v in filters.items() if k != "afterDatetime" and k != "beforeDatetime"}),
                "after_datetime": dg.MetadataValue.text(after.isoformat()),
                "before_datetime": dg.MetadataValue.text(now.isoformat()),
            }
            if _self.include_preview_metadata and len(df) > 0:
                try:
                    sample = (
                        df.sample(min(_self.preview_rows, len(df)))
                        if len(df) > _self.preview_rows * 10
                        else df.head(_self.preview_rows)
                    )
                    metadata["preview"] = dg.MetadataValue.md(sample.to_markdown(index=False))
                except Exception as exc:
                    context.log.warning(f"preview emission failed: {exc}")
            return dg.MaterializeResult(value=df, metadata=metadata)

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
