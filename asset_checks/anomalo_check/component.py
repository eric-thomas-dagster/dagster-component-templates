"""Anomalo Asset Check Component.

Triggers an Anomalo check run for a table, waits for the result, and surfaces
ONE Dagster asset check per configured check_id (not one aggregate result for
the whole run).

Anomalo owns the check logic (data-quality rules configured in the Anomalo UI);
Dagster triggers execution and surfaces results -- the same pattern as
monte_carlo_check, soda_check, and enhanced_data_quality_checks.

API contract -- confirmed against the REAL, official `anomalo` Python client
(PyPI package `anomalo`, downloaded and read directly -- `anomalo/client.py`'s
`Client.__init__`/`_api_call`/`get_table_information`/`run_checks`/
`get_run_result`), the same client Anomalo's own official Airflow provider
(https://github.com/anomalo-hq/anomalo-airflow-provider) delegates all HTTP
work to. This replaces an earlier best-effort reconstruction that had two real
mistakes the real client exposed: (1) auth is `X-Anomalo-Token: <token>` by
default (`legacy_auth=True`, the client's own default -- NOT `Authorization:
Bearer <token>`, which the client only sends when a caller explicitly opts
into `legacy_auth=False`), and (2) there is no bare "trigger by table_name"
endpoint -- every real call goes through `GET .../get_table_information` to
resolve a numeric `table_id` first (table_name must be fully qualified
`warehouse.schema.table`, confirmed by the client's own validation: fewer than
two dots raises `RuntimeError`), then `POST .../run_checks` with that
`table_id` (+ `interval_id`, `check_ids`), returning `run_checks_job_id` (not
`run_id`/`id`). Polling and results both come from the SAME endpoint,
`GET .../get_run_result?run_checks_job_id=...` -- there is no separate
"status" endpoint or "results" endpoint; a `check_runs` list is returned
immediately, and each entry's own `results_pending` boolean is what's polled
(not a top-level run status field). Per-check pass/fail is each check_run's
`results.success` boolean. The `check_id` field (confirmed as a real field
name elsewhere in the official package, `cli/state/api.py`) is how each
check_run is matched back to one of this component's configured `check_ids`
-- distinct from `run_config._metadata.check_type`, which the Airflow
provider's own `AnomaloPassFailOperator` matches on for a different purpose
(gating by check TYPE across a whole run, not targeting specific check
instances the way this component's `check_ids` does).
"""
import time
from typing import Any, Dict, List, Optional

import dagster as dg
import requests
from pydantic import Field


def _resolve_env(env_var: str, what: str) -> str:
    import os

    value = os.environ.get(env_var)
    if not value:
        raise ValueError(f"AnomaloCheckComponent: environment variable {env_var} ({what}) is not set")
    return value


def _default_run_date() -> str:
    from datetime import datetime, timedelta, timezone

    return (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")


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
          table_name: warehouse.public.orders
          check_ids: ["1234", "5678"]
          run_date: "2026-12-08"
          must_pass: true
        ```
    """

    asset_key: str = Field(description="Asset key to attach these checks to")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Anomalo login in this project (a service_login_resource component). It fills in whichever of these are left empty: instance_host_env_var, api_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    instance_host_env_var: Optional[str] = Field(default=None, 
        description="Env var with the Anomalo instance URL (e.g. 'https://yourco.anomalo.com'), "
                    "same convention the official anomalo Python client's own ANOMALO_INSTANCE_HOST uses.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_token_env_var: Optional[str] = Field(default=None, 
        description="Env var with the Anomalo API token, sent as 'X-Anomalo-Token: <token>' -- "
                    "the official anomalo Python client's own default auth header (its "
                    "legacy_auth=True default; it only sends 'Authorization: Bearer' when a "
                    "caller explicitly opts into legacy_auth=False).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    table_name: str = Field(
        description="Fully-qualified table name, 'warehouse.schema.table' (must have at least 2 "
                    "dots) -- the official anomalo client itself requires this exact shape to "
                    "resolve a table without also passing a separate warehouse_id."
    )
    check_ids: List[str] = Field(description="Anomalo check IDs to trigger and report -- one AssetCheckResult is emitted per id.")
    run_date: Optional[str] = Field(
        default=None,
        description="ISO date (YYYY-MM-DD) identifying which interval to run checks against "
                    "(Anomalo's own 'interval_id'). Defaults to yesterday (UTC).",
    )
    must_pass: bool = Field(default=True, description="When true (default), a failed/anomalous check is a BLOCKING asset check failure. When false, it's reported but non-blocking.")
    poll_interval_seconds: float = Field(default=5.0, description="Seconds between run-status polls.")
    timeout_seconds: int = Field(default=300, description="Max seconds to wait for the check run to complete.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Anomalo Check", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"instance_host_env_var": "base_url_env_var", "api_token_env_var": "secret_env_var"}, required=["instance_host_env_var", "api_token_env_var"], service="Anomalo")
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
            if _self.table_name.count(".") < 2:
                # Matches the official anomalo client's own validation in get_table_information:
                # a table_name with fewer than 2 dots is rejected without a warehouse_id.
                for check_id in _self.check_ids:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": f"table_name {_self.table_name!r} must be fully qualified as 'warehouse.schema.table'"},
                    )
                return

            host = _resolve_env(_self.instance_host_env_var, "Anomalo instance host").rstrip("/")
            token = _resolve_env(_self.api_token_env_var, "Anomalo API token")
            headers = {"X-Anomalo-Token": token}
            base = f"{host}/api/public/v1"
            run_date = _self.run_date or _default_run_date()

            try:
                table_resp = requests.get(f"{base}/get_table_information", headers=headers, params={"table_name": _self.table_name}, timeout=30)
                table_resp.raise_for_status()
                table_id = table_resp.json().get("id")
                if not table_id:
                    raise ValueError(f"get_table_information response had no 'id': {table_resp.json()!r}")

                trigger_resp = requests.post(
                    f"{base}/run_checks",
                    headers=headers,
                    json={
                        "table_id": table_id,
                        "interval_id": run_date,
                        "check_ids": [int(c) if str(c).isdigit() else c for c in _self.check_ids],
                        "force": False,
                        "respect_data_freshness_gate": False,
                        "execution_priority": "high",
                    },
                    timeout=30,
                )
                trigger_resp.raise_for_status()
                trigger_payload = trigger_resp.json()
                job_id = trigger_payload.get("run_checks_job_id")
                if not job_id:
                    raise ValueError(f"run_checks response had no 'run_checks_job_id': {trigger_payload!r}")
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

            context.log.info(f"Anomalo check run triggered against {_self.table_name!r} (interval_id={run_date}). run_checks_job_id={job_id}")

            elapsed = 0.0
            check_runs: List[Dict[str, Any]] = []
            still_pending = True
            while elapsed < _self.timeout_seconds:
                time.sleep(_self.poll_interval_seconds)
                elapsed += _self.poll_interval_seconds
                try:
                    result_resp = requests.get(
                        f"{base}/get_run_result", headers=headers,
                        params={"run_checks_job_id": job_id, "include_mc_fields": False}, timeout=30,
                    )
                    result_resp.raise_for_status()
                    check_runs = result_resp.json().get("check_runs") or []
                except Exception as e:
                    context.log.warning(f"Anomalo poll error: {e}")
                    continue
                # Matches the official Airflow provider's own AnomaloJobCompleteSensor: a run is
                # done once no check_run in the response still has results_pending=true. There is
                # no separate top-level run-status field.
                still_pending = any(bool(cr.get("results_pending")) for cr in check_runs)
                if not still_pending:
                    break

            if still_pending:
                for check_id in _self.check_ids:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": f"Timed out after {_self.timeout_seconds}s waiting for results_pending to clear", "run_checks_job_id": job_id},
                    )
                return

            results_by_check_id = {str(cr.get("check_id")): cr for cr in check_runs}
            for check_id in _self.check_ids:
                check_run = results_by_check_id.get(str(check_id))
                if check_run is None:
                    yield AssetCheckResult(
                        check_name=f"anomalo_check_{check_id}",
                        asset_key=asset_key,
                        passed=False,
                        severity=severity,
                        metadata={"error": "No check_run returned by Anomalo for this check_id", "run_checks_job_id": job_id},
                    )
                    continue
                passed = bool((check_run.get("results") or {}).get("success"))
                yield AssetCheckResult(
                    check_name=f"anomalo_check_{check_id}",
                    asset_key=asset_key,
                    passed=passed,
                    severity=severity,
                    metadata={
                        "run_checks_job_id": job_id,
                        "check_id": check_id,
                        "table_name": _self.table_name,
                        "interval_id": run_date,
                        "raw_check_run": str(check_run),
                    },
                )

        return dg.Definitions(asset_checks=[anomalo_checks])
