"""dbt Cloud Resource component."""
import dagster as dg
from pydantic import Field


class DbtCloudResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-dbt DbtCloudClientResource for use by other components."""

    resource_key: str = Field(default="dbt_cloud_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    auth_token_env_var: str = Field(description="Environment variable holding the dbt Cloud API token. Read lazily at run time, not at code-location load.", json_schema_extra={"ui:widget": "env_var"})
    account_id: int = Field(description="dbt Cloud account ID (numeric)")
    dbt_cloud_host: str = Field(
        default="https://cloud.getdbt.com/",
        description=(
            "dbt Cloud API host. Override for a regional deployment (e.g. "
            "'https://my_org.cloud.getdbt.com/') or a self-hosted instance. Passed straight "
            "through to dagster-dbt's own `dbt_cloud_host` field."
        ),
    )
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
        from dagster_dbt import DbtCloudClientResource

        # Previously this built a plain `dagster_dbt.DbtCloudResource` (= `class
        # DbtCloudResource(DbtCloudClient): pass`, a non-pydantic class with zero config
        # resolution) directly in `build_defs`, which runs at CODE-LOCATION-LOAD time. That
        # required calling `dg.EnvVar(self.auth_token_env_var).get_value()` eagerly right here
        # to get a plain string for `auth_token`, and raising when it was unset -- which crashed
        # the ENTIRE code location's load, taking down every other asset/component in it, not
        # just whatever actually needed this credential. Confirmed live: constructing this
        # component with the token env var unset raised immediately rather than deferring the
        # failure to whenever the token is actually used.
        #
        # Fix: build `dagster_dbt.DbtCloudClientResource` instead -- the newer
        # ConfigurableResource-based client. Its `auth_token` field is a real pydantic field, so
        # passing a raw `dg.EnvVar(...)` object through (same convention as
        # `resources/coalesce_resource/component.py`'s `CoalesceResource`) lets Dagster's own
        # resource-config machinery defer resolution to actual resource initialization at RUN
        # start, not code-location load. Confirmed live: `dg.Definitions(resources={...})`
        # builds successfully with the env var unset, and a materialization attempt that doesn't
        # set it fails with a clear `DagsterInvalidConfigError` at run start instead of a
        # code-location crash.
        #
        # `DbtCloudClientResource` implements `IAttachDifferentObjectToOpContext`, so
        # `getattr(context.resources, resource_key)` -- exactly how `sensors/dbt_cloud_job_sensor`
        # and `jobs/dbt_cloud_trigger_job` already look this resource up -- transparently
        # receives the real `DbtCloudClient` object (via `get_dbt_client()`), the same API
        # surface (`get_runs`, `run_job_and_poll`, `run_job`, `build_url_for_job`, ...) those
        # components already call. Confirmed live against the installed dagster-dbt package.
        #
        # `DbtCloudClientResource` also exposes `dbt_cloud_host` (default
        # 'https://cloud.getdbt.com/', matching `dagster_dbt.cloud.resources.DBT_DEFAULT_HOST'),
        # which this component now passes through -- giving regional/self-hosted dbt Cloud
        # deployments a real way to point at a non-default host.
        resource = DbtCloudClientResource(
            auth_token=dg.EnvVar(self.auth_token_env_var),
            account_id=self.account_id,
            disable_schedule_on_trigger=self.disable_schedule_on_trigger,
            dbt_cloud_host=self.dbt_cloud_host,
        )
        return dg.Definitions(resources={self.resource_key: resource})
