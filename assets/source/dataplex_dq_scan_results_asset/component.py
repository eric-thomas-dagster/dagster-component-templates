"""DataplexDqScanResultsAssetComponent — pull the latest Dataplex Data-Quality scan results.

Dataplex Data-Quality scans are managed, BQ-native DQ rule evaluations
(uniqueness, null-rate, regex matches, custom SQL, statistics range).
This component pulls the latest scan results into a Dagster asset so:

  - DQ failures land in the Dagster catalog alongside data
  - Downstream pipelines can gate on a check that wraps this asset
  - Historical DQ trends are queryable from a single source

Two modes:
  - **Latest only** (default): one scan_job per scan_id, returns each rule's
    pass/fail + threshold + assertion.
  - **History**: set `since_iso=`, gets all jobs since that timestamp.

Note: This is **observation only** — the component does not trigger new
scans. Scans run on Dataplex's own schedule. Trigger a scan via
`gcloud dataplex datascans run <scan_id>` or the REST API.
"""

import datetime as dt
import json
import os
from typing import Any, Dict, List, Literal, Optional

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetKey,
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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


class DataplexDqScanResultsAssetComponent(Component, Model, Resolvable):
    """Pull Dataplex Data-Quality scan results into a DataFrame."""

    asset_name: str = Field(description="Output asset name.")

    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None)

    project_id: Optional[str] = Field(default=None)
    location: str = Field(description="Dataplex region (e.g. 'us-central1').")
    scan_id: str = Field(description="Dataplex Data-Quality scan id.")

    mode: Literal["latest", "history"] = Field(
        default="latest",
        description="`latest`: most recent job only. `history`: all jobs since `since_iso`.",
    )
    since_iso: Optional[str] = Field(
        default=None,
        description="History-mode only: ISO-8601 timestamp lower bound (e.g. '2026-01-01T00:00:00Z'). On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} (and {partition_<dimension>} for multi-partitions) are substituted.",
    )
    max_jobs: int = Field(default=50, description="Cap on jobs returned in history mode.")

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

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
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataplex Dq Scan Results Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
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

        creds_dict = _google_key(self)

        if self.mode == "history" and not self.since_iso:
            raise ValueError("`since_iso` is required when mode='history'.")

        asset_name = self.asset_name
        project_id = self.project_id or creds_dict.get("project_id")
        location = self.location
        scan_id = self.scan_id
        mode = self.mode
        since_iso = self.since_iso
        max_jobs = self.max_jobs

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Dataplex DQ scan results: {project_id}/{location}/{scan_id}.",
            group_name=self.group_name,
            kinds={"google", "dataplex", "data-quality"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext):
            try:
                from google.cloud import dataplex_v1
            except ImportError:
                raise ImportError("pip install google-cloud-dataplex google-auth")

            sa_creds = _google_credentials(self, creds_dict)
            client = dataplex_v1.DataScanServiceClient(credentials=sa_creds)
            scan_resource = f"projects/{project_id}/locations/{location}/dataScans/{scan_id}"

            jobs_to_load: List[Any] = []
            if mode == "latest":
                jobs = list(client.list_data_scan_jobs(request={"parent": scan_resource, "page_size": 1}))
                jobs_to_load = jobs[:1]
            else:
                since_dt = dt.datetime.fromisoformat(_substitute_partition(since_iso, _partition_vars(context)).replace("Z", "+00:00"))  # type: ignore[arg-type]
                for j in client.list_data_scan_jobs(request={"parent": scan_resource, "page_size": min(100, max_jobs)}):
                    if j.start_time and j.start_time.replace(tzinfo=dt.timezone.utc) < since_dt:
                        break
                    jobs_to_load.append(j)
                    if len(jobs_to_load) >= max_jobs:
                        break

            if not jobs_to_load:
                context.log.warning(f"No scan jobs found for {scan_resource} matching the filter.")
                return Output(
                    value=pd.DataFrame(),
                    metadata={
                        "scan":     MetadataValue.text(scan_resource),
                        "jobs":     MetadataValue.int(0),
                        "preview":  MetadataValue.text("(no jobs)"),
                    },
                )

            rows: List[Dict[str, Any]] = []
            for job_summary in jobs_to_load:
                # Fetch FULL job to get rule-level results
                full = client.get_data_scan_job(
                    request={"name": job_summary.name, "view": dataplex_v1.GetDataScanJobRequest.DataScanJobView.FULL},
                )
                dq_result = full.data_quality_result
                base_row = {
                    "job_name":         full.name,
                    "job_state":        dataplex_v1.DataScanJob.State(full.state).name,
                    "start_time":       full.start_time,
                    "end_time":         full.end_time,
                    "passed":           dq_result.passed if dq_result else None,
                    "row_count":        dq_result.row_count if dq_result else None,
                    "scanned_data":     str(dq_result.scanned_data) if dq_result and dq_result.scanned_data else None,
                }
                if not dq_result or not (dq_result.rules or []):
                    rows.append({**base_row, "rule_index": None, "rule_passed": None, "rule_name": None})
                    continue
                for i, rule_result in enumerate(dq_result.rules or []):
                    rows.append({
                        **base_row,
                        "rule_index":         i,
                        "rule_passed":        rule_result.passed,
                        "rule_name":          getattr(rule_result.rule, "name", None) or f"rule_{i}",
                        "rule_dimension":     getattr(rule_result.rule, "dimension", None),
                        "rule_column":        getattr(rule_result.rule, "column", None),
                        "evaluated_count":    rule_result.evaluated_count,
                        "passing_count":      rule_result.passing_count,
                        "failing_rows_query": rule_result.failing_rows_query,
                    })

            df = pd.DataFrame(rows)
            failed_rules = int((~df["rule_passed"].fillna(True)).sum()) if "rule_passed" in df.columns and not df.empty else 0
            preview = df.head(10).to_markdown(index=False) if not df.empty else "(no results)"
            return Output(
                value=df,
                metadata={
                    "scan":          MetadataValue.text(scan_resource),
                    "jobs_loaded":   MetadataValue.int(len(jobs_to_load)),
                    "rule_rows":     MetadataValue.int(len(df)),
                    "failed_rules":  MetadataValue.int(failed_rules),
                    "preview":       MetadataValue.md(preview or ""),
                },
            )

        return Definitions(assets=[_asset])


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
