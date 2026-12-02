"""Shared test helpers for SnapchatAdsIngestionComponent.

`dlt.sources.rest_api.rest_api_source` is a real, installed dlt-core module (not a
verified/vendored source), so nothing needs to be faked to build it -- only
`dlt.pipeline(...)` is faked (this repo's "mock only the paid call" convention), plus
the HTTP calls to Snapchat's OAuth token endpoint and (when scope isn't explicitly
configured) the organizations-discovery GET.
"""
import importlib.util
import pathlib
from contextlib import contextmanager
from typing import Any, List
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("snapchat_ads_ingestion_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCursor:
    @property
    def description(self):
        return []

    def fetchall(self):
        return []


class FakeSqlClient:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    @contextmanager
    def execute_query(self, sql: str):
        yield FakeCursor()


class FakePipeline:
    def __init__(self, **pipeline_kwargs):
        self.pipeline_kwargs = pipeline_kwargs
        self.run_calls: List[Any] = []

    def run(self, source):
        self.run_calls.append(source)
        return f"fake-load-info(resources={len(self.run_calls)})"

    def sql_client(self):
        return FakeSqlClient()


class FakeResponse:
    def __init__(self, json_body, status_ok=True):
        self._json = json_body
        self._status_ok = status_ok

    def raise_for_status(self):
        if not self._status_ok:
            import requests
            raise requests.HTTPError("fake HTTP error")

    def json(self):
        return self._json


def install_fake_dlt_and_http(
    monkeypatch, mod, access_token="fake-access-token",
    organizations_body=None,
):
    """Fakes dlt.pipeline(...), the OAuth2 refresh-token POST, and the
    me/organizations GET -- the asset body never touches a real DuckDB file or
    makes a real HTTP request."""
    import requests

    fake_pipeline = FakePipeline()

    def fake_pipeline_factory(**kwargs):
        fake_pipeline.pipeline_kwargs = kwargs
        return fake_pipeline

    monkeypatch.setattr(mod.dlt, "pipeline", fake_pipeline_factory)
    monkeypatch.setattr(requests, "post", lambda *a, **kw: FakeResponse({"access_token": access_token}))
    monkeypatch.setattr(
        requests, "get",
        lambda *a, **kw: FakeResponse(organizations_body or {"organizations": []}),
    )
    return fake_pipeline
