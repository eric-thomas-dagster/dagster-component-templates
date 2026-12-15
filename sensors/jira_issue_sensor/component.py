"""JiraIssueSensorComponent.

Polls Jira's enhanced search API (`/rest/api/3/search/jql`; the old `/rest/api/3/search` was removed
by Atlassian) with a JQL query, auto-augmented with `updated >= cursor`. Triggers a RunRequest per new
or updated issue, tagged with the issue's key, URL and summary so the launched assets know which
ticket to work (`{tag.jira/issue_key}` in an agent prompt). Basic-authed via API token.
"""
from typing import Dict, List, Optional

import dagster as dg
from dagster import (
    AssetKey,
    AssetSelection,
    DefaultSensorStatus,
    RunRequest,
    SensorDefinition,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)
from pydantic import Field


class JiraIssueSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a run when Jira has new or updated issues matching a JQL query. Each run is tagged jira/issue_key, jira/url, jira/summary, jira/status and jira/priority, so an agent prompt can say which ticket to work with {tag.jira/issue_key}."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: List[str] = Field(description="Slash-separated asset keys to materialize when an event matches.")
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")
    base_url: str = Field(description="Jira base URL (e.g. https://mycompany.atlassian.net).")
    email: str = Field(description="Atlassian email.")
    api_token_env_var: str = Field(default="JIRA_API_TOKEN", description="Env var with the Atlassian API token.", json_schema_extra={"ui:widget": "env_var"})
    jql: str = Field(description="Base JQL query (e.g. 'project = OPS AND status != Done').")
    fields: List[str] = Field(default=["summary", "status", "priority", "assignee"], description="Fields to fetch per issue.")


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Jira Issue Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        targets = [AssetKey.from_user_string(k) for k in self.asset_keys]

        def sensor_fn(context: SensorEvaluationContext, **_resources):
            import os
            try:
                import requests
            except ImportError:
                return SkipReason("requests not installed")
            tok = os.environ.get(_self.api_token_env_var, "")
            if not tok:
                return SkipReason(f"{_self.api_token_env_var} not set")
            jql = f"({_self.jql})"
            if context.cursor:
                # JQL compares `updated` at minute precision, so `>=` the last minute seen; the
                # run_key (issue key + its `updated` stamp) drops the repeats this re-reads.
                jql = f"{jql} AND updated >= \"{context.cursor}\""
            jql = f"{jql} ORDER BY updated ASC"
            fields = list(dict.fromkeys([*_self.fields, "updated", "summary"]))
            base = _self.base_url.rstrip("/")
            try:
                resp = requests.get(
                    f"{base}/rest/api/3/search/jql",
                    params={"jql": jql, "fields": ",".join(fields), "maxResults": 100},
                    auth=(_self.email, tok),
                    timeout=30,
                )
                resp.raise_for_status()
            except Exception as e:
                return SkipReason(f"Jira error: {e}")
            issues = resp.json().get("issues", [])
            if not issues:
                return SkipReason("no new issues")
            stamps = [i.get("fields", {}).get("updated") for i in issues if i.get("fields", {}).get("updated")]
            if stamps:
                # Strip seconds and TZ for JQL compatibility (e.g. drop ":12.000+0000")
                context.update_cursor(max(stamps)[:16].replace("T", " "))

            def _tags(i: dict) -> Dict[str, str]:
                f = i.get("fields") or {}
                status = (f.get("status") or {}).get("name", "")
                priority = (f.get("priority") or {}).get("name", "")
                return {
                    "status": status,
                    "priority": priority,
                    "jira/issue_key": i["key"],
                    "jira/url": f"{base}/browse/{i['key']}",
                    "jira/summary": str(f.get("summary") or "")[:200],
                    "jira/status": status,
                    "jira/priority": priority,
                }

            return SensorResult(run_requests=[
                # Key + updated stamp: a ticket updated later triggers again, a re-read one doesn't.
                RunRequest(run_key=f"{i['key']}:{(i.get('fields') or {}).get('updated', '')}", asset_selection=targets, tags=_tags(i))
                for i in issues
            ])


        sensor_def = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else DefaultSensorStatus.STOPPED,
            asset_selection=AssetSelection.assets(*targets),
        )
        return dg.Definitions(sensors=[sensor_def])
