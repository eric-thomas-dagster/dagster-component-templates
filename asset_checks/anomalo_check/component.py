"""Anomalo Asset Check Component.

Triggers an Anomalo check run for a table, waits for the result, and surfaces
ONE Dagster asset check per configured check_id (not one aggregate result for
the whole run).

Anomalo owns the check logic (data-quality rules configured in the Anomalo UI);
Dagster triggers execution and surfaces results -- the same pattern as
monte_carlo_check, soda_check, and enhanced_data_quality_checks.

API note -- read before relying on this in production: Anomalo's API reference
is gated to customers (no public OpenAPI spec is published). This component
targets the publicly-known `/api/public/v1/` REST surface (the same base path
the official `anomalo` Python client -- https://pypi.org/project/anomalo/ --
and a third-party-derived OpenAPI listing both point at) with a standard
`Authorization: Bearer <token>` header and the `ANOMALO_INSTANCE_HOST`-style
instance URL convention the official client itself uses. The exact trigger/
poll/results endpoint paths and JSON field names below are a best-effort
reconstruction, NOT confirmed against Anomalo's real customer-only reference --
verify them against your own Anomalo instance's documentation (or by
inspecting requests the official `anomalo` Python client makes) before
depending on this in production. The result-parsing code below is written
defensively (accepts a few plausible key-name variants for status/pass-fail)
for exactly this reason.
"""
import time
from typing import Any, Dict, List, Optional

import dagster as dg
import requests
from pydantic import Field


_TERMINAL_SUCCESS = {"complete", "completed", "succeeded", "success", "done"}
_TERMINAL_FAILURE = {"failed", "error", "errored", "cancelled", "canceled"}


def _resolve_env(env_var: str, what: str) -> str:
    import os

    value = os.environ.get(env_var)
    if not value:
        raise ValueError(f"AnomaloCheckComponent: environment variable {env_var} ({what}) is not set")
    return value


def _run_status(payload: Dict[str, Any]) -> str:
    """Anomalo's run-status field name isn't confirmed -- accept the plausible variants."""
    for key in ("status", "state", "run_status"):
        if key in payload and payload[key]:
            return str(payload[key]).lower()
    return ""


def _check_passed(result: Dict[str, Any]) -> Optional[bool]:
    """Anomalo's per-check pass/fail field name isn't confirmed -- accept the plausible variants.
    Returns None when no recognizable pass/fail field is present (treated as a hard failure by
    the caller, since silently defaulting to "passed" on an unparseable result would be unsafe)."""
    for key in ("passed", "is_passing", "success"):
        if key in result:
            return bool(result[key])
    for key in ("is_anomaly", "has_issues", "failed"):
        if key in result:
            return not bool(result[key])
    return None


class AnomaloCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger an Anomalo check run for a table and surface each configured check as its own
    Dagster asset check (one AssetCheckResult per check_id, not a single aggregate result).

    Example:
        ```yaml
        type: dagster_community_components.AnomaloCheckComponent
        attributes:
          asset_key: warehouse/orders
          instance_host_env_var: ANOMALO_INSTANCE_HOST
          api_token_env_var: ANOMALO_API_TOKEN
          table_name: warehouse.orders
          check_ids: ["1234", "5678"]
          must_pass: true
        ```
    """

    asset_key: str = Field(description="Asset key to attach these checks to")
    instance_host_env_var: str = Field(
        description="Env var with the Anomalo instance URL (e.g. 'https://yourco.anomalo.com'), "
                    "same convention the official anomalo Python client's own ANOMALO_INSTANCE_HOST uses.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_token_env_var: str = Field(
        description="Env var with the Anomalo API token (sent as 'Authorization: Bearer <token>').",
        json_schema_extra={"ui:widget": "env_var"},
    )
    table_name: str = Field(description="Table name to run checks against, as Anomalo identifies it.")
    check_ids: List[str] = Field(description="Anomalo check IDs to trigger and report -- one AssetCheckResult is emitted per id.")
    must_pass: bool = Field(default=True, description="When true (default), a failed/anomalous check is a BLOCKING asset check failure. When false, it's reported but non-blocking.")
    poll_interval_seconds: float = Field(default=5.0, description="Seconds between run-status polls.")
    timeout_seconds: int = Field(default=300, description="Max seconds to wait for the check run to complete.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Anomalo Check", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster import AssetCheckResult, AssetCheckSeverity, AssetCheckSpec, AssetKey, multi_asset_check

        _self = self
        asset_key = AssetKey(self.asset_key.split("/"))
        severity = AssetCheckSeverity.ERROR if self.must_pass else AssetCheckSeverity.WARN

        specs = [
            AssetCheckSpec(
                name=f"anomalo_check_{check_id}",
                asset=asset_key,
                description=f"Anomalo check {check_id!r} against {self.table_name!r}.",
                blocking=self.must_pass,
            )
            for check_id in self.check_ids
        ]

        @multi_asset_check(
            specs=specs,
            description=f"Anomalo run — {len(specs)} check(s) against {self.table_name}",
        )
        def anomalo_checks(context):
            host = _resolve_env(_self.instance_host_env_var, "Anomalo instance host").rstrip("/")
            token = _resolve_env(_self.api_token_env_var, "Anomalo API token")
            headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

            try:
                trigger_resp = requests.post(
                    f"{host}/api/public/v1/checks/run",
                    headers=headers,
                    json={"table_name": _self.table_name, "check_ids": _self.check_ids},
                    timeout=30,
                )
                trigger_resp.raise_for_status()
                trigger_payload = trigger_resp.json()
                run_id = trigger_payload.get("run_id") or trigger_payload.get("id")
                if not run_id:
                    raise ValueError(f"Anomalo trigger response had no run_id/id: {trigger_payload!r}")
            except Exception as e:  # noqa: BLE001 -- surface as a real failed check, not a crashed step
                for check_id in _self.check_ids:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": f"Failed to trigger Anomalo check run: {e}"},
                    )
                return

            context.log.info(f"Anomalo check run triggered against {_self.table_name!r}. run_id={run_id}")

            elapsed = 0.0
            status = ""
            run_payload: Dict[str, Any] = {}
            while elapsed < _self.timeout_seconds:
                time.sleep(_self.poll_interval_seconds)
                elapsed += _self.poll_interval_seconds
                try:
                    status_resp = requests.get(f"{host}/api/public/v1/check_runs/{run_id}", headers=headers, timeout=30)
                    status_resp.raise_for_status()
                    run_payload = status_resp.json()
                    status = _run_status(run_payload)
                except Exception as e:
                    context.log.warning(f"Anomalo poll error: {e}")
                    continue
                if status in _TERMINAL_SUCCESS or status in _TERMINAL_FAILURE:
                    break

            if status not in _TERMINAL_SUCCESS and status not in _TERMINAL_FAILURE:
                for check_id in _self.check_ids:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": f"Timed out after {_self.timeout_seconds}s", "run_id": run_id, "last_status": status},
                    )
                return

            try:
                results_resp = requests.get(f"{host}/api/public/v1/check_runs/{run_id}/results", headers=headers, timeout=30)
                results_resp.raise_for_status()
                results_payload = results_resp.json()
                results = results_payload.get("results", results_payload) if isinstance(results_payload, dict) else results_payload
            except Exception as e:
                for check_id in _self.check_ids:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": f"Failed to read Anomalo check results: {e}", "run_id": run_id},
                    )
                return

            results_by_check_id = {
                str(r.get("check_id") or r.get("id")): r for r in results if isinstance(r, dict)
            }
            for check_id in _self.check_ids:
                result = results_by_check_id.get(str(check_id))
                if result is None:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": "No result returned by Anomalo for this check_id", "run_id": run_id},
                    )
                    continue
                passed = _check_passed(result)
                yield AssetCheckResult(
                    check_name=f"anomalo_check_{check_id}",
                    asset_key=asset_key,
                    passed=bool(passed),
                    severity=severity,
                    metadata={
                        "run_id": run_id,
                        "check_id": check_id,
                        "table_name": _self.table_name,
                        "raw_result": str(result),
                    },
                )

        return dg.Definitions(asset_checks=[anomalo_checks])
