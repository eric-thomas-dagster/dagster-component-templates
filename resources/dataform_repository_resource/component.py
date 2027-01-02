"""DataformRepositoryResourceComponent — YAML wrapper around dagster_dataform.DataformRepositoryResource.

`dagster-dataform` (community package) ships the full integration:
  - DataformRepositoryResource (compile, invoke workflows, load assets + checks)
  - dataform_workflow_invocation_sensor
  - create_dataform_orchestration_schedule

This component exposes the resource via YAML so component-style projects
don't need to write Python to instantiate it. After that, all standard
dagster-dataform APIs work — schedules, sensors, asset loading.

Usage:
  After installing this component, reference the resource from any other
  Python module:

    from dagster_dataform import create_dataform_orchestration_schedule

    @dg.definitions
    def defs(context: dg.ComponentLoadContext):
        dataform = context.resources["dataform_repo"]
        sched = create_dataform_orchestration_schedule(
            dataform_repository_resource=dataform,
            cron_schedule="0 6 * * *",
        )
        return dg.Definitions(assets=dataform.assets,
                              asset_checks=dataform.asset_checks,
                              schedules=[sched])
"""

import json
import os
from typing import Any, Dict, Optional

from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
)
from pydantic import Field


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


class DataformRepositoryResourceComponent(Component, Model, Resolvable):
    """Expose `dagster_dataform.DataformRepositoryResource` via YAML config."""

    resource_key: str = Field(
        default="dataform_repo",
        description="Key under which the resource is exposed in Definitions.resources.",
    )

    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(
        default=None,
        description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.",
    )

    project_id: Optional[str] = Field(default=None, description="GCP project. Default: project from credentials.")
    location: str = Field(description="Dataform location (e.g. 'us-central1', 'europe-west1').")
    repository_id: str = Field(description="Dataform repository id within the project/location.")
    environment: str = Field(
        description="Dataform release environment (a Dataform concept — typically 'production', 'staging', etc.).",
    )

    sensor_minimum_interval_seconds: int = Field(default=120)
    asset_fresh_policy_lag_minutes: float = Field(default=1440)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataform Repository Resource', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        creds_dict = _google_key(self)

        project_id = self.project_id or creds_dict.get("project_id")
        resource_key = self.resource_key

        try:
            from dagster_dataform import DataformRepositoryResource
            from google.cloud import dataform_v1
        except ImportError:
            raise ImportError(
                "pip install dagster-dataform google-cloud-dataform google-auth — "
                "this component wraps dagster_dataform.DataformRepositoryResource."
            )

        sa_creds = _google_credentials(self, creds_dict)
        client = dataform_v1.DataformClient(credentials=sa_creds)

        resource = DataformRepositoryResource(
            project_id=project_id,
            location=self.location,
            repository_id=self.repository_id,
            environment=self.environment,
            sensor_minimum_interval_seconds=self.sensor_minimum_interval_seconds,
            client=client,
            asset_fresh_policy_lag_minutes=self.asset_fresh_policy_lag_minutes,
        )

        return Definitions(
            resources={resource_key: resource},
            assets=resource.assets,
            asset_checks=resource.asset_checks,
        )
