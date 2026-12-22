"""Committed regression tests for BigQueryResourceComponent's get_direct_client() addition."""
from unittest.mock import MagicMock, patch

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_get_client_is_still_a_context_manager(mod):
    """The official contract (context manager) must keep working unmodified."""
    fake_client = MagicMock(name="bigquery.Client")
    with patch("google.cloud.bigquery.Client", return_value=fake_client):
        component = mod.BigQueryResourceComponent(project="proj")
        defs = component.build_defs(context=None)
        resource = defs.resources["bigquery_resource"]
        with resource.get_client() as client:
            assert client is fake_client


def test_get_direct_client_returns_a_real_client_without_a_with_block(mod):
    fake_client = MagicMock(name="bigquery.Client")
    with patch("google.cloud.bigquery.Client", return_value=fake_client):
        component = mod.BigQueryResourceComponent(project="proj", location="US")
        defs = component.build_defs(context=None)
        resource = defs.resources["bigquery_resource"]

        client = resource.get_direct_client()

        assert client is fake_client


def test_get_direct_client_passes_project_and_location(mod):
    with patch("google.cloud.bigquery.Client") as mock_client_cls:
        mock_client_cls.return_value = MagicMock()
        component = mod.BigQueryResourceComponent(project="my-proj", location="EU")
        defs = component.build_defs(context=None)
        resource = defs.resources["bigquery_resource"]

        resource.get_direct_client()

        mock_client_cls.assert_called_once_with(project="my-proj", location="EU")


def test_resource_key_is_configurable(mod):
    with patch("google.cloud.bigquery.Client", return_value=MagicMock()):
        component = mod.BigQueryResourceComponent(project="proj", resource_key="my_bq")
        defs = component.build_defs(context=None)
        assert "my_bq" in defs.resources
        assert hasattr(defs.resources["my_bq"], "get_direct_client")


def _resource(mod, **kwargs):
    component = mod.BigQueryResourceComponent(project="proj", **kwargs)
    return component.build_defs(context=None).resources["bigquery_resource"]


def test_teardown_closes_direct_clients_and_exits_their_context(mod):
    """A get_direct_client() client is closed and its get_client() context (which owns the
    temporary credentials file when gcp_credentials is set) is exited at teardown."""
    import dagster as dg

    fake_client = MagicMock(name="bigquery.Client")
    exited = []

    resource = _resource(mod)

    class _Ctx:
        def __enter__(self):
            return fake_client

        def __exit__(self, *exc):
            exited.append(exc)
            return False

    with patch.object(type(resource), "get_client", lambda self: _Ctx()):
        with resource.yield_for_execution(dg.build_init_resource_context()) as live:
            assert live.get_direct_client() is fake_client
            fake_client.close.assert_not_called()
            assert exited == []
    fake_client.close.assert_called_once_with()
    assert exited == [(None, None, None)]


def test_teardown_runs_when_the_asset_fails(mod):
    import dagster as dg

    fake_client = MagicMock(name="bigquery.Client")
    resource = _resource(mod)
    resource_cls = type(resource)
    with patch("google.cloud.bigquery.Client", return_value=fake_client):
        @dg.asset
        def uses_bq(bigquery_resource: resource_cls):
            bigquery_resource.get_direct_client()
            raise RuntimeError("boom")

        result = dg.materialize([uses_bq], resources={"bigquery_resource": resource}, raise_on_error=False)
    assert not result.success
    fake_client.close.assert_called_once_with()


def test_teardown_without_direct_clients_is_a_no_op(mod):
    import dagster as dg

    with patch("google.cloud.bigquery.Client") as mock_client_cls:
        with _resource(mod).yield_for_execution(dg.build_init_resource_context()):
            pass
    mock_client_cls.assert_not_called()


def test_teardown_swallows_close_errors(mod):
    import dagster as dg

    fake_client = MagicMock(name="bigquery.Client")
    fake_client.close.side_effect = RuntimeError("socket already gone")
    with patch("google.cloud.bigquery.Client", return_value=fake_client):
        with _resource(mod).yield_for_execution(dg.build_init_resource_context()) as live:
            live.get_direct_client()
    fake_client.close.assert_called_once_with()
