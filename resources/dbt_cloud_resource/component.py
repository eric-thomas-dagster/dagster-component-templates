"""dbt Cloud Resource component."""
import dagster as dg
from pydantic import Field


class DbtCloudResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-dbt DbtCloudResource for use by other components."""

    resource_key: str = Field(default="dbt_cloud_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    auth_token_env_var: str = Field(description="Environment variable holding the dbt Cloud API token")
    account_id: int = Field(description="dbt Cloud account ID (numeric)")
    disable_schedule_on_trigger: bool = Field(
        default=False,
        description=(
            "Whether triggering a job run through this resource also disables that job's own "
            "cron schedule in dbt Cloud. The underlying dagster-dbt DbtCloudResource defaults "
            "this to True; this component defaults it to False instead, matching Airflow's dbt "
            "Cloud operators, which never disable a job's schedule as a side effect of triggering it."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dbt Cloud Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_dbt import DbtCloudResource

        # `DbtCloudResource` (dagster_dbt.cloud.resources) is `class DbtCloudResource(DbtCloudClient): pass`
        # -- a plain Python class, NOT a pydantic/ConfigurableResource. Its __init__ takes
        # `auth_token: str` with zero validation/coercion, and later does
        # f"Authorization: Bearer {self._auth_token}" directly. Confirmed live: passing a raw
        # `dg.EnvVar(...)` object through (as this component used to) stores the EnvVar itself
        # as _auth_token, and the f-string's str() call on it raises
        # "Attempted to directly retrieve environment variable ... EnvVar defers resolution ...
        # should only be used as input to Dagster config or resources" at request time -- it
        # never resolves to the secret value. `dagster_dbt.DbtCloudClientResource` (the newer
        # ConfigurableResource-based client) doesn't have this problem because Dagster's own
        # pythonic-config resolution machinery resolves EnvVar for pydantic resource fields
        # before construction. Fix: resolve the EnvVar to its string value explicitly here,
        # same convention used elsewhere in this repo (e.g.
        # sensors/snowflake_task_completion_sensor/component.py).
        auth_token = dg.EnvVar(self.auth_token_env_var).get_value()
        if auth_token is None:
            raise KeyError(
                f"DbtCloudResourceComponent: environment variable {self.auth_token_env_var!r} "
                "(set via auth_token_env_var) is not set."
            )
        resource = DbtCloudResource(
            auth_token=auth_token,
            account_id=self.account_id,
            disable_schedule_on_trigger=self.disable_schedule_on_trigger,
        )
        return dg.Definitions(resources={self.resource_key: resource})
