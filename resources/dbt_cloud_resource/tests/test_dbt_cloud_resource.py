from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


def test_disable_schedule_on_trigger_defaults_false(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    with patch("dagster_dbt.DbtCloudClientResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN", account_id=123
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert kwargs["disable_schedule_on_trigger"] is False


def test_disable_schedule_on_trigger_explicit_true(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    with patch("dagster_dbt.DbtCloudClientResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN",
            account_id=123,
            disable_schedule_on_trigger=True,
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert kwargs["disable_schedule_on_trigger"] is True


def test_resource_registered_under_resource_key(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    component = mod.DbtCloudResourceComponent(
        auth_token_env_var="DBT_CLOUD_TOKEN", account_id=123
    )
    defs = component.build_defs(context=None)
    assert "dbt_cloud_resource" in defs.resources


def test_auth_token_passed_as_envvar_object_for_lazy_resolution(monkeypatch):
    """`DbtCloudClientResource` (unlike the legacy, non-pydantic `DbtCloudResource`) is a real
    `ConfigurableResource`, so passing a raw `dg.EnvVar(...)` object through as `auth_token`
    lets Dagster's own pythonic-config machinery defer resolution to actual resource
    initialization at run start -- never at code-location load. Confirmed live against the
    installed dagster-dbt package before fixing."""
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok-value-123")
    with patch("dagster_dbt.DbtCloudClientResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN", account_id=123
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert isinstance(kwargs["auth_token"], dg.EnvVar)
        assert kwargs["auth_token"].env_var_name == "DBT_CLOUD_TOKEN"


def test_code_location_load_succeeds_with_unset_env_var(monkeypatch):
    """Regression test for the eager-credential-crash bug: constructing this component and
    calling build_defs (i.e. loading the code location) used to raise a KeyError immediately
    when `auth_token_env_var` pointed at an unset env var -- which would crash the ENTIRE code
    location's load, taking down every other asset/component in it, not just whatever actually
    needed this credential. `build_defs` must now succeed unconditionally; only an actual
    attempt to USE the credential (at run time) should fail, and with a clear error."""
    monkeypatch.delenv("DBT_CLOUD_TOKEN_UNSET", raising=False)
    component = mod.DbtCloudResourceComponent(
        auth_token_env_var="DBT_CLOUD_TOKEN_UNSET", account_id=123
    )
    defs = component.build_defs(context=None)
    assert "dbt_cloud_resource" in defs.resources


def test_unset_env_var_fails_clearly_only_when_resource_is_actually_used(monkeypatch):
    """The other half of the eager-credential-crash regression test: code-location load
    succeeds with the token env var unset, but materializing an asset that actually resolves
    this resource fails with a clear, actionable config error at run start."""
    monkeypatch.delenv("DBT_CLOUD_TOKEN_UNSET", raising=False)
    component = mod.DbtCloudResourceComponent(
        auth_token_env_var="DBT_CLOUD_TOKEN_UNSET", account_id=123
    )
    defs = component.build_defs(context=None)
    resource = defs.resources["dbt_cloud_resource"]

    @dg.asset(required_resource_keys={"dbt_cloud_resource"})
    def uses_dbt_cloud(context):
        return getattr(context.resources, "dbt_cloud_resource")

    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.materialize([uses_dbt_cloud], resources={"dbt_cloud_resource": resource})


def test_default_host_matches_dagster_dbt_default(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    with patch("dagster_dbt.DbtCloudClientResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN", account_id=123
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert kwargs["dbt_cloud_host"] == "https://cloud.getdbt.com/"


def test_custom_host_is_wired_through(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    with patch("dagster_dbt.DbtCloudClientResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN",
            account_id=123,
            dbt_cloud_host="https://my_org.cloud.getdbt.com/",
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert kwargs["dbt_cloud_host"] == "https://my_org.cloud.getdbt.com/"


def test_custom_host_reaches_real_dbt_cloud_client_object():
    """End-to-end (no mocking): confirm the custom host field actually reaches the real
    `DbtCloudClient` object that other components (`dbt_cloud_job_sensor`,
    `dbt_cloud_trigger_job`) look up via `getattr(context.resources, resource_key)`."""
    import os

    os.environ["DBT_CLOUD_TOKEN_HOST_TEST"] = "tok-value"
    try:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN_HOST_TEST",
            account_id=123,
            dbt_cloud_host="https://my_org.cloud.getdbt.com/",
        )
        defs = component.build_defs(context=None)
        resource = defs.resources["dbt_cloud_resource"]

        captured = {}

        @dg.asset(required_resource_keys={"dbt_cloud_resource"})
        def uses_dbt_cloud(context):
            client = getattr(context.resources, "dbt_cloud_resource")
            captured["host"] = client._dbt_cloud_host
            captured["token"] = client._auth_token

        result = dg.materialize([uses_dbt_cloud], resources={"dbt_cloud_resource": resource})
        assert result.success
        assert captured["host"] == "https://my_org.cloud.getdbt.com/"
        assert captured["token"] == "tok-value"
    finally:
        os.environ.pop("DBT_CLOUD_TOKEN_HOST_TEST", None)
