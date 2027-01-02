"""ComposerAirflowAuthBackendResourceComponent — dagster-airlift auth backend for Cloud Composer.

Cloud Composer's Airflow REST API requires an OIDC ID token with the
environment's airflow URL as the `target_audience`. dagster-airlift ships
`AirflowBasicAuthBackend` (OSS Airflow) and `MwaaSessionAuthBackend` (AWS
MWAA) but no Composer backend. This component plugs that gap.

Usage:
  Drop the resource into your Definitions, hand it to AirflowInstance,
  then use dagster-airlift's standard APIs:

    from dagster_airlift.core import AirflowInstance, build_defs_from_airflow_instance

    af = AirflowInstance(
        name="composer-prod",
        auth_backend=composer_backend,   # provided by this component
    )

    defs = build_defs_from_airflow_instance(airflow_instance=af)

  Or call af.trigger_dag(dag_id="...") / af.wait_for_run_completion(...).

Reusing dagster-airlift means you get DAG observation, sensor-based run
tracking, and migration tooling for free — instead of duplicating it.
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


class ComposerAirflowAuthBackendResourceComponent(Component, Model, Resolvable):
    """Provide a dagster-airlift AirflowAuthBackend backed by GCP OIDC for Cloud Composer."""

    resource_key: str = Field(
        default="composer_airflow_auth",
        description="Key under which the auth backend is exposed in Definitions.resources.",
    )

    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(
        default=None,
        description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.",
    )

    airflow_url: str = Field(
        description=(
            "Composer environment's Airflow URL — e.g. "
            "'https://abc123-dot-us-central1.composer.googleusercontent.com'. "
            "Look up via "
            "`gcloud composer environments describe <env> --location=<region> "
            "--format='value(config.airflowUri)'`."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Composer Airflow Auth Backend Resource', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        creds_dict = _google_key(self)

        airflow_url = self.airflow_url.rstrip("/")
        resource_key = self.resource_key

        try:
            from dagster_airlift.core import AirflowAuthBackend
        except ImportError:
            raise ImportError(
                "pip install dagster-airlift — this component plugs into dagster-airlift's "
                "AirflowAuthBackend system."
            )

        class _ComposerAirflowAuthBackend(AirflowAuthBackend):
            def __init__(self, creds_info: Dict[str, Any], webserver_url: str):
                self._creds_info = creds_info
                self._webserver_url = webserver_url

            def get_session(self):
                from google.auth.transport.requests import AuthorizedSession, Request
                from google.oauth2 import id_token, service_account
                if self._creds_info:
                    creds = service_account.IDTokenCredentials.from_service_account_info(
                        self._creds_info, target_audience=self._webserver_url,
                    )
                else:  # the service account attached to this machine or pod
                    creds = id_token.fetch_id_token_credentials(self._webserver_url, Request())
                return AuthorizedSession(creds)

            def get_webserver_url(self) -> str:
                return self._webserver_url

        backend = _ComposerAirflowAuthBackend(creds_dict, airflow_url)
        return Definitions(resources={resource_key: backend})
