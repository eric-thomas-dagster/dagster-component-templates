"""BigqueryTableFreshnessCheckComponent — SLO check on max-age of a BQ table.

Reads the BigQuery table's `last_modified_time` (metadata only, free + fast)
and fails the asset check if the table is older than `max_age_minutes`.

Use for SLO enforcement:
  - "Our customer-facing dashboard reads from `analytics.daily_summary`;
    that table MUST refresh every 24h. Alert if it doesn't."
  - "Source `raw.events` should be re-loaded every hour. Page if stale."

This is metadata-only — no rows read, no query cost, runs in < 1s.
"""

import json
import os
from typing import Any, Dict, Literal, Optional

import dagster as dg
from pydantic import Field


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


class BigqueryTableFreshnessCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Asset check that fails if a BigQuery table's last_modified_time is too old."""

    asset_key: str = Field(description="Asset key the check validates.")
    check_name: str = Field(default="bigquery_table_freshness_check")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a BigQuery connection in this project (a bigquery_resource component). It fills in whichever of these are left empty: credentials.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None)

    table_id: str = Field(description="Fully-qualified BQ table id: `project.dataset.table`.")

    max_age_minutes: int = Field(
        description="Max age of the table's last_modified_time. Check fails if exceeded.",
    )

    use_partition_freshness: bool = Field(
        default=False,
        description=(
            "If True and the table is partitioned, check the freshest partition's "
            "modification time instead of the table-level last_modified_time. "
            "Useful for ingest-time partitioned tables that grow daily."
        ),
    )

    severity: Literal["ERROR", "WARN"] = Field(default="ERROR")
    blocking: bool = Field(default=False, description="Default False — SLO checks usually alert, not block.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Bigquery Table Freshness Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"credentials": "$gcp_credentials_env_var"})
        creds_dict = _google_key(self)

        asset_key = dg.AssetKey.from_user_string(self.asset_key)
        table_id = self.table_id
        max_age_minutes = self.max_age_minutes
        use_partition_freshness = self.use_partition_freshness
        severity = dg.AssetCheckSeverity[self.severity]

        @dg.asset_check(
            asset=asset_key,
            name=self.check_name,
            blocking=self.blocking,
            description=f"BigQuery freshness SLO check on `{table_id}` (max age {max_age_minutes}m).",
        )
        def _check(context) -> dg.AssetCheckResult:
            try:
                import datetime as dt
                from google.cloud import bigquery
            except ImportError:
                raise ImportError("pip install google-cloud-bigquery google-auth")

            sa_creds = _google_credentials(self, creds_dict)
            client = bigquery.Client(credentials=sa_creds)

            try:
                table = client.get_table(table_id)
            except Exception as e:
                return dg.AssetCheckResult(
                    passed=False,
                    severity=severity,
                    metadata={"error": dg.MetadataValue.text(f"get_table failed: {e}")},
                )

            last_modified = table.modified
            partition_label = "table"
            if use_partition_freshness and table.time_partitioning:
                # Query INFORMATION_SCHEMA for freshest partition modification time
                proj, dataset, tbl = table_id.split(".")
                sql = (
                    f"SELECT MAX(last_modified_time) AS last "
                    f"FROM `{proj}.{dataset}.INFORMATION_SCHEMA.PARTITIONS` "
                    f"WHERE table_name = '{tbl}'"
                )
                row = next(iter(client.query(sql).result()), None)
                if row and row["last"] is not None:
                    last_modified = row["last"]
                    partition_label = "freshest_partition"

            if last_modified is None:
                return dg.AssetCheckResult(
                    passed=False,
                    severity=severity,
                    metadata={"error": dg.MetadataValue.text("no modification time available")},
                )

            now = dt.datetime.now(dt.timezone.utc)
            if last_modified.tzinfo is None:
                last_modified = last_modified.replace(tzinfo=dt.timezone.utc)
            age_minutes = (now - last_modified).total_seconds() / 60.0
            passed = age_minutes <= max_age_minutes

            return dg.AssetCheckResult(
                passed=passed,
                severity=severity if not passed else dg.AssetCheckSeverity.WARN,
                metadata={
                    "table_id":               dg.MetadataValue.text(table_id),
                    "last_modified":          dg.MetadataValue.text(last_modified.isoformat()),
                    "age_minutes":            dg.MetadataValue.float(round(age_minutes, 2)),
                    "max_age_minutes":        dg.MetadataValue.int(max_age_minutes),
                    "freshness_source":       dg.MetadataValue.text(partition_label),
                    "num_rows":               dg.MetadataValue.int(int(table.num_rows or 0)),
                },
            )

        return dg.Definitions(asset_checks=[_check])
