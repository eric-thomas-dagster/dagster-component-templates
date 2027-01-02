"""OData Asset Check.

Validates that an OData service URL is reachable and that a specific entity set
returns at least N rows, optionally matching a `$filter` predicate. Attaches as
an AssetCheckResult to a Dagster asset.

Use cases:
- Smoke-test SAP S/4HANA tenant connectivity in CI
- Verify a SuccessFactors entity set actually returns data before downstream
  jobs depend on it
- Catch schema drift early (any column rename / disappearance trips `$select`)

Example — confirm 1+ business partners exist:

    ```yaml
    type: dagster_community_components.ODataCheckComponent
    attributes:
      asset_key: sap/business_partners
      service_url: https://my300000.s4hana.cloud.sap/sap/opu/odata/sap/API_BUSINESS_PARTNER
      entity_set: A_BusinessPartner
      odata_version: v2
      auth_type: basic
      auth_username_env_var: S4HANA_USER
      auth_password_env_var: S4HANA_PASSWORD
      min_rows: 1
    ```
"""

import os
from typing import Any, Dict, Optional

import requests
import dagster as dg
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetKey,
    MetadataValue,
    asset_check,
)
from pydantic import Field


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


class ODataCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Validate that an OData entity set is reachable and matches expectations."""

    asset_key: str = Field(description="Asset key to attach this check to")
    check_name: Optional[str] = Field(
        default=None, description="Check name. Defaults to 'odata_reachable_<entity_set>'."
    )

    service_url: Optional[str] = Field(default=None, description="Base OData service URL")
    entity_set: str = Field(description="Entity collection to probe")
    odata_version: str = Field(default="v2", description="'v2' or 'v4'")

    filter: Optional[str] = Field(
        default=None, description="`$filter` predicate (applied to the count query)."
    )

    # --- Expectations --------------------------------------------------------

    min_rows: int = Field(
        default=1, description="Fail if fewer than this many rows match."
    )
    max_rows: Optional[int] = Field(
        default=None, description="Optional — fail if more than this many rows match."
    )
    expect_columns: Optional[list[str]] = Field(
        default=None,
        description="If set, the response's first row must contain all these columns; otherwise WARN/FAIL.",
    )

    # --- Auth ----------------------------------------------------------------

    auth_type: str = Field(default="basic", description="'basic' | 'bearer' | 'none'")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a OData connection in this project (a odata_resource component). It fills in whichever of these are left empty: service_url, auth_type, auth_username_env_var, auth_password_env_var, auth_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    auth_username_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    auth_password_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    auth_token_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    extra_headers: Optional[Dict[str, str]] = Field(default=None)
    verify_ssl: bool = Field(default=True)
    timeout_seconds: int = Field(default=60)

    blocking: bool = Field(
        default=False,
        description="Stop the run when this check doesn't pass: the steps after the asset don't run and the run fails, like a failed Airflow check task. Off: the result is recorded and the run goes on.",
    )
    severity: str = Field(
        default="ERROR", description="'ERROR' (default) or 'WARN' on failure"
    )

    def _resolve_auth(self):
        if self.auth_type == "none":
            return None, {}
        if self.auth_type == "basic":
            if not (self.auth_username_env_var and self.auth_password_env_var):
                raise ValueError(
                    "auth_type='basic' requires auth_username_env_var + auth_password_env_var."
                )
            return (
                _require_env(self.auth_username_env_var),
                _require_env(self.auth_password_env_var),
            ), {}
        if self.auth_type == "bearer":
            if not self.auth_token_env_var:
                raise ValueError("auth_type='bearer' requires auth_token_env_var.")
            return None, {"Authorization": f"Bearer {_require_env(self.auth_token_env_var)}"}
        raise ValueError(f"unknown auth_type: {self.auth_type!r}")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='O Data Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"service_url": "service_url", "auth_type": "auth_type", "auth_username_env_var": "auth_username_env_var", "auth_password_env_var": "auth_password_env_var", "auth_token_env_var": "auth_token_env_var"}, required=["service_url"])
        component = self
        asset_key = AssetKey(self.asset_key.split("/"))
        check_name = self.check_name or f"odata_reachable_{self.entity_set}"
        severity = (
            AssetCheckSeverity.WARN
            if self.severity.upper() == "WARN"
            else AssetCheckSeverity.ERROR
        )

        @asset_check(asset=asset_key, name=check_name, blocking=self.blocking)
        def _check(context) -> AssetCheckResult:
            auth, extra = component._resolve_auth()
            headers = {"Accept": "application/json"}
            headers.update(extra)
            if component.extra_headers:
                headers.update(component.extra_headers)

            # Build $top=N probe query
            base = component.service_url.rstrip("/") + "/" + component.entity_set.lstrip("/")
            params: Dict[str, str] = {"$format": "json", "$top": str(max(component.min_rows, 1))}
            if component.filter:
                params["$filter"] = component.filter

            try:
                resp = requests.get(
                    base,
                    params=params,
                    auth=auth,
                    headers=headers,
                    timeout=component.timeout_seconds,
                    verify=component.verify_ssl,
                )
            except Exception as e:
                return AssetCheckResult(
                    passed=False,
                    severity=severity,
                    description=f"OData reachability check failed: {e}",
                    metadata={"service_url": MetadataValue.text(component.service_url)},
                )

            metadata: Dict[str, Any] = {
                "status_code": MetadataValue.int(resp.status_code),
                "service_url": MetadataValue.text(component.service_url),
                "entity_set": MetadataValue.text(component.entity_set),
            }

            if resp.status_code >= 400:
                return AssetCheckResult(
                    passed=False,
                    severity=severity,
                    description=f"HTTP {resp.status_code}: {resp.text[:300]}",
                    metadata=metadata,
                )

            body = resp.json()
            if component.odata_version == "v4":
                rows = body.get("value", [])
            else:
                d = body.get("d", body)
                rows = d.get("results", [d] if isinstance(d, dict) else [])

            row_count = len(rows)
            metadata["rows_returned"] = MetadataValue.int(row_count)

            if row_count < component.min_rows:
                return AssetCheckResult(
                    passed=False,
                    severity=severity,
                    description=f"Expected >={component.min_rows} rows, got {row_count}",
                    metadata=metadata,
                )
            if component.max_rows is not None and row_count > component.max_rows:
                return AssetCheckResult(
                    passed=False,
                    severity=severity,
                    description=f"Expected <={component.max_rows} rows, got {row_count}",
                    metadata=metadata,
                )

            if component.expect_columns and rows:
                actual = set(rows[0].keys())
                missing = [c for c in component.expect_columns if c not in actual]
                if missing:
                    return AssetCheckResult(
                        passed=False,
                        severity=severity,
                        description=f"Missing expected columns: {missing}",
                        metadata={**metadata, "missing_columns": MetadataValue.json(missing)},
                    )

            return AssetCheckResult(
                passed=True,
                description=f"OData reachable: {row_count} row(s) from {component.entity_set}",
                metadata=metadata,
            )

        return dg.Definitions(asset_checks=[_check])
