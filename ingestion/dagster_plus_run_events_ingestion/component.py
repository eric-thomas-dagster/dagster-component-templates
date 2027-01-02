"""DagsterPlusRunEventsIngestionComponent.

Pull Dagster+ run records (every job run, status, duration, tags) via the Dagster+ GraphQL API.

Authentication
--------------
Reads `Dagster-Cloud-Api-Token` from an env var (default: DAGSTER_PLUS_USER_TOKEN).
Generate one at <https://your-org.dagster.cloud/<deployment>/settings/tokens>.

GraphQL endpoint
----------------
The default endpoint pattern is:

    https://{org}.dagster.cloud/{deployment}/graphql

Override via `endpoint_url` if you self-host the agent or use a custom deployment URL.

Query override
--------------
The shipped `DEFAULT_QUERY` (runsOrError: runId, status, jobName, creation/start/end
times, tags, ...) is checked against a real Dagster GraphQL server. It pages by run ID
(newest first) up to `max_records`. Set `lookback_minutes: null` for full history.
Use `query` only to fetch different fields, and keep `$cursor` / `$limit` in it so
paging still works.
"""

import json
import os
from typing import Optional

import dagster as dg
import pandas as pd
from pydantic import Field


DEFAULT_QUERY = """query RunsList($cursor: String, $limit: Int, $startTime: Float, $endTime: Float) {
  runsOrError(filter: {createdBefore: $endTime, createdAfter: $startTime}, cursor: $cursor, limit: $limit) {
    ... on Runs {
      results {
        runId
        status
        startTime
        endTime
        creationTime
        pipelineName
        jobName
        mode
        runConfigYaml
        tags { key value }
      }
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


def add_run_time_columns(df: pd.DataFrame) -> pd.DataFrame:
    """created_at / started_at / ended_at as UTC datetimes, duration_seconds and is_failure (1 for FAILURE, so its average is the
    failure rate), from Dagster's epoch-second floats.
    started_at falls back to the creation time for runs that are queued or never started."""
    df = df.copy()
    def ts(col):
        return pd.to_datetime(pd.to_numeric(df[col], errors="coerce"), unit="s", utc=True) if col in df else None
    created, started, ended = ts("creationTime"), ts("startTime"), ts("endTime")
    if created is not None:
        df["created_at"] = created
    if started is not None:
        df["started_at"] = started.fillna(created) if created is not None else started
    elif created is not None:
        df["started_at"] = created
    if ended is not None:
        df["ended_at"] = ended
    if "status" in df:
        df["is_failure"] = (df["status"] == "FAILURE").astype(int)  # avg = failure rate
    if started is not None and ended is not None:
        df["duration_seconds"] = (pd.to_numeric(df["endTime"], errors="coerce") - pd.to_numeric(df["startTime"], errors="coerce")).round(3)
    return df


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


class DagsterPlusRunEventsIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Pull Dagster+ run records (every job run, status, duration, tags) via the Dagster+ GraphQL API."""

    asset_name: str = Field(description="Dagster asset name")
    endpoint_url: str = Field(description="Dagster+ GraphQL endpoint (e.g. 'https://acme.dagster.cloud/prod/graphql')")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Dagster+ login in this project (a service_login_resource component). It fills in whichever of these are left empty: user_token_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    user_token_env: str = Field(default="DAGSTER_PLUS_USER_TOKEN", description="Env var holding Dagster+ user token")
    query: Optional[str] = Field(default=None, description="Override the GraphQL query. The default (runsOrError with runId, status, jobName, "
                                                         "times, tags) works as is; keep $cursor and $limit in an override so paging works.")
    variables: Optional[dict] = Field(default=None, description="Extra GraphQL variables to pass through (merged with auto-paging vars)")
    result_path: str = Field(default='runsOrError.results', description="Dot-path to the list of records inside the GraphQL response")
    cursor_path: Optional[str] = Field(default=None, description="Dot-path to the next-page cursor (None if not paginated)")
    has_more_path: Optional[str] = Field(default=None, description="Dot-path to the boolean has-more flag")
    page_size: int = Field(default=500, description="Per-page limit")
    cursor_record_field: Optional[str] = Field(default="runId", description="When the response has no cursor (Dagster's runsOrError "
                                               "doesn't), page by passing the last record's value of this field as $cursor. Used only "
                                               "if the query declares $cursor and cursor_path is unset.")
    max_records: int = Field(default=20000, description="Stop after this many records (newest first).")
    derived_columns: bool = Field(default=True, description="Add created_at, started_at, ended_at (UTC datetimes), duration_seconds and "
                                                            "is_failure (1/0) from the raw fields, ready for charts and dashboards.")
    lookback_minutes: Optional[int] = Field(default=60, description="Only runs created in the last N minutes. null = all history "
                                                                    "(up to max_records), e.g. for a run-history dashboard.")
    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="dagster_plus")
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

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Plus Run Events Ingestion', editable=True)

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
            description=self.description or "Pull Dagster+ run records (every job run, status, duration, tags) via the Dagster+ GraphQL API.",
            group_name=self.group_name,
            kinds=set(self.kinds or ['dagster-plus', 'runs']),
            owners=self.owners or None,
            tags=self.asset_tags or None,
            freshness_policy=freshness,
            retry_policy=retry,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            import requests, datetime as dt

            token = _require_env(_self.user_token_env)
            headers = {"Dagster-Cloud-Api-Token": token, "Content-Type": "application/json"}
            query = _self.query or DEFAULT_QUERY

            base_vars = dict(_self.variables or {})
            base_vars["limit"] = _self.page_size
            if _self.lookback_minutes or context.has_partition_key:
                end = dt.datetime.utcnow()
                start = end - dt.timedelta(minutes=_self.lookback_minutes or 60)
                if context.has_partition_key:
                    # A time-based partition means this run should fetch exactly
                    # that slice, not a rolling lookback_minutes window from "now".
                    try:
                        _window = context.partition_time_window
                        start, end = _window.start, _window.end
                    except Exception:
                        pass  # static/dynamic partition -- no natural time window
                # Dagster+ uses unix-seconds floats for time filters in many places
                base_vars.setdefault("startTime", start.timestamp())
                base_vars.setdefault("endTime", end.timestamp())

            def _get(obj, path):
                if not path:
                    return None
                for key in path.split("."):
                    if isinstance(obj, dict):
                        obj = obj.get(key)
                    else:
                        return None
                    if obj is None:
                        return None
                return obj

            all_records = []
            cursor = None
            page_count = 0
            while True:
                page_count += 1
                vars_payload = dict(base_vars)
                if cursor:
                    vars_payload["cursor"] = cursor
                r = requests.post(_self.endpoint_url, json={"query": query, "variables": vars_payload}, headers=headers, timeout=120)
                r.raise_for_status()
                body = r.json()
                if "errors" in body:
                    raise Exception(f"Dagster+ GraphQL errors: {body['errors']}")
                data = body.get("data") or {}
                page_records = _get(data, _self.result_path) or []
                all_records.extend(page_records)
                if _self.cursor_path:
                    next_cursor = _get(data, _self.cursor_path)
                    has_more = _get(data, _self.has_more_path) if _self.has_more_path else bool(next_cursor)
                elif _self.cursor_record_field and "$cursor" in query and page_records:
                    # runsOrError pages by run ID: ask for the runs after the last one we got
                    next_cursor = page_records[-1].get(_self.cursor_record_field) if isinstance(page_records[-1], dict) else None
                    has_more = len(page_records) >= _self.page_size
                else:
                    next_cursor, has_more = None, False
                if len(all_records) >= _self.max_records:
                    all_records = all_records[: _self.max_records]
                    context.log.info(f"reached max_records={_self.max_records}; stopping")
                    break
                if not next_cursor or not has_more or next_cursor == cursor:
                    break
                cursor = next_cursor
                if page_count > 1000:
                    context.log.warning("hit 1000-page safety limit; stopping")
                    break
                if page_count % 10 == 0:
                    context.log.info(f"fetched {len(all_records)} records so far ({page_count} pages)")

            df = pd.DataFrame(all_records)
            if _self.derived_columns and len(df):
                df = add_run_time_columns(df)
            metadata = {
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "endpoint": dg.MetadataValue.text(_self.endpoint_url),
                "pages_fetched": dg.MetadataValue.int(page_count),
            }
            if _self.include_preview_metadata and len(df) > 0:
                try:
                    sample = df.sample(min(_self.preview_rows, len(df))) if len(df) > _self.preview_rows * 10 else df.head(_self.preview_rows)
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
