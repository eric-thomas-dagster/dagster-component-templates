import os
from unittest.mock import MagicMock, patch

import pytest
import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


def test_disable_schedule_on_trigger_defaults_false(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    with patch("dagster_dbt.DbtCloudResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN", account_id=123
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert kwargs["disable_schedule_on_trigger"] is False


def test_disable_schedule_on_trigger_explicit_true(monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok")
    with patch("dagster_dbt.DbtCloudResource", MagicMock()) as mock_cls:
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


def test_auth_token_resolved_to_plain_string_not_envvar_object(monkeypatch):
    """Regression test: the legacy `dagster_dbt.DbtCloudResource` (unlike the newer
    `DbtCloudClientResource`) is a plain Python class with zero pydantic/ConfigurableResource
    machinery -- it can't resolve a raw `dg.EnvVar(...)` object itself. Passing one through used
    to store the EnvVar as-is, which raised a real RuntimeError ("Attempted to directly
    retrieve environment variable ...") the first time the resource tried to stringify it
    (e.g. building the Authorization header). Confirmed live against the installed
    dagster-dbt package before fixing."""
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "tok-value-123")
    with patch("dagster_dbt.DbtCloudResource", MagicMock()) as mock_cls:
        component = mod.DbtCloudResourceComponent(
            auth_token_env_var="DBT_CLOUD_TOKEN", account_id=123
        )
        component.build_defs(context=None)
        _, kwargs = mock_cls.call_args
        assert kwargs["auth_token"] == "tok-value-123"
        assert isinstance(kwargs["auth_token"], str)
        assert not isinstance(kwargs["auth_token"], dg.EnvVar)


def test_missing_env_var_raises_clear_error(monkeypatch):
    monkeypatch.delenv("DBT_CLOUD_TOKEN_UNSET", raising=False)
    component = mod.DbtCloudResourceComponent(
        auth_token_env_var="DBT_CLOUD_TOKEN_UNSET", account_id=123
    )
    with pytest.raises(KeyError):
        component.build_defs(context=None)
