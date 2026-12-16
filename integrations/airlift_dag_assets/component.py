"""AirliftDagAssetsComponent.

Wraps `dagster-airlift` (Airflow ↔ Dagster bridge). Imports an Airflow DAG's tasks as Dagster assets, letting you incrementally migrate workflows or run side-by-side. The official path for Airflow→Dagster migrations.
"""
import logging
from typing import Dict, List, Optional

import dagster as dg
from pydantic import Field


class AirliftDagAssetsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Mirror an Airflow DAG as Dagster assets via dagster-airlift."""

    airflow_url: str = Field(description="Airflow webserver URL.")
    auth_user_env_var: str = Field(default="AIRFLOW_USERNAME", description="Env var with Airflow username.", json_schema_extra={"ui:widget": "env_var"})
    auth_pass_env_var: str = Field(default="AIRFLOW_PASSWORD", description="Env var with Airflow password.", json_schema_extra={"ui:widget": "env_var"})
    dag_id: str = Field(description="Airflow DAG ID to mirror.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Airlift Dag Assets', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        username = dg.EnvVar(self.auth_user_env_var).get_value()
        password = dg.EnvVar(self.auth_pass_env_var).get_value()
        if not username or not password:
            logging.getLogger(__name__).warning(
                f"{self.auth_user_env_var} and/or {self.auth_pass_env_var} are not set; "
                "skipping Airflow DAG discovery. No assets will be created for this component "
                "until both env vars are set and the code location is reloaded."
            )
            return dg.Definitions()
        from dagster_airlift.core import AirflowInstance, BasicAuthBackend, build_defs_from_airflow_instance
        airflow_instance = AirflowInstance(
            auth_backend=BasicAuthBackend(
                webserver_url=self.airflow_url,
                username=username,
                password=password,
            ),
            name="airflow",
        )
        return build_defs_from_airflow_instance(airflow_instance=airflow_instance)

