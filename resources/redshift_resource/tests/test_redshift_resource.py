"""RedshiftResourceComponent: dagster-aws/psycopg2 ARE installed in this environment, so the
"not installed" scenario is simulated via sys.modules patching (the real boundary this fix is
about: build_defs() must never import either package). execute_query/get_connection are tested
against a fake client exposing the exact _get_conn/_get_cursor shape the real
dagster_aws.redshift.resources.RedshiftClient has (confirmed via inspect.signature on the
installed package) -- the only thing mocked is that one real-network boundary."""
import contextlib
from unittest.mock import MagicMock

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
RedshiftResourceComponent = mod.RedshiftResourceComponent


def _component(**overrides):
    attrs = dict(host="my-cluster.redshift.amazonaws.com", database="db", user="u", password_env_var="PW")
    attrs.update(overrides)
    return RedshiftResourceComponent(**attrs)


def test_build_defs_never_imports_dagster_aws_or_psycopg2(monkeypatch):
    import sys

    def _blocked(name, *a, **kw):
        if name in ("dagster_aws", "dagster_aws.redshift", "psycopg2") or name.startswith("dagster_aws.") or name.startswith("psycopg2."):
            raise ImportError(f"simulated: {name} not installed")
        return _real_import(name, *a, **kw)

    import builtins
    _real_import = builtins.__import__
    monkeypatch.setattr(builtins, "__import__", _blocked)

    comp = _component()
    defs = comp.build_defs(None)
    assert "redshift_resource" in defs.resources


def test_get_client_raises_a_clear_error_when_dagster_aws_missing(monkeypatch):
    import builtins

    _real_import = builtins.__import__

    def _blocked(name, *a, **kw):
        if name == "dagster_aws.redshift" or name.startswith("dagster_aws.redshift"):
            raise ImportError("simulated: not installed")
        return _real_import(name, *a, **kw)

    monkeypatch.setattr(builtins, "__import__", _blocked)

    comp = _component()
    defs = comp.build_defs(None)
    resource = defs.resources["redshift_resource"]
    with pytest.raises(ImportError, match="dagster-aws"):
        resource.get_client()


class _FakeCursor:
    def __init__(self):
        self.calls = []
        self.rowcount = 1

    def execute(self, query, params=None):
        self.calls.append((query, params))

    def fetchall(self):
        return [("row",)]


class _FakeClient:
    def __init__(self):
        self.cursor = _FakeCursor()
        self.conn = object()

    @contextlib.contextmanager
    def _get_conn(self):
        yield self.conn

    @contextlib.contextmanager
    def _get_cursor(self, conn, cursor_factory=None):
        yield self.cursor


def _patch_real_client(monkeypatch, fake_client):
    """`_LazyRedshiftClientResource` is itself a frozen pydantic resource -- monkeypatching an
    attribute/method directly ON an instance raises DagsterInvalidInvocationError (confirmed,
    same frozen-resource issue this repo has hit before). Patch the REAL dagster_aws class
    method instead, which `get_client()` calls internally -- no mutation of our own instance
    needed."""
    from dagster_aws.redshift import RedshiftClientResource
    monkeypatch.setattr(RedshiftClientResource, "get_client", lambda self: fake_client)


def test_execute_query_passes_params_to_the_real_cursor_api(monkeypatch):
    comp = _component()
    defs = comp.build_defs(None)
    resource = defs.resources["redshift_resource"]
    fake_client = _FakeClient()
    _patch_real_client(monkeypatch, fake_client)

    result = resource.execute_query("SELECT * FROM t WHERE id = %s", params=(42,), fetch_results=True)
    assert fake_client.cursor.calls == [("SELECT * FROM t WHERE id = %s", (42,))]
    assert result == [("row",)]


def test_execute_query_without_fetch_results_returns_none(monkeypatch):
    comp = _component()
    defs = comp.build_defs(None)
    resource = defs.resources["redshift_resource"]
    fake_client = _FakeClient()
    _patch_real_client(monkeypatch, fake_client)

    result = resource.execute_query("UPDATE t SET x = %s", params=(1,))
    assert result is None


def test_get_connection_returns_the_raw_connection(monkeypatch):
    comp = _component()
    defs = comp.build_defs(None)
    resource = defs.resources["redshift_resource"]
    fake_client = _FakeClient()
    _patch_real_client(monkeypatch, fake_client)

    with resource.get_connection() as conn:
        assert conn is fake_client.conn
