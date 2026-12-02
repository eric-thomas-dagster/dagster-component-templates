"""Shared test helpers for EtsyIngestionComponent.

`dlt.sources.rest_api.rest_api_source` is a real, installed dlt-core module (not a
verified/vendored source), so nothing needs to be faked to build it -- only
`dlt.pipeline(...)` is faked (this repo's "mock only the paid call" convention), plus
the HTTP call to Etsy's token-refresh endpoint. Nothing here ever touches a real
DuckDB file or makes a real HTTP request.
"""
import importlib.util
import pathlib
from contextlib import contextmanager
from types import ModuleType
from typing import Any, List

import pytest


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("etsy_ingestion_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeCursor:
    @property
    def description(self):
        return []

    def fetchall(self):
        return []

    def df(self):
        import pandas as pd
        return pd.DataFrame()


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


def install_fake_dlt_and_http(monkeypatch, mod, access_token="fake-access-token", status_ok=True):
    """Fakes dlt.pipeline(...) and the Etsy token-refresh POST."""
    import requests

    fake_pipeline = FakePipeline()

    def fake_pipeline_factory(**kwargs):
        fake_pipeline.pipeline_kwargs = kwargs
        return fake_pipeline

    captured_post = {}

    def fake_post(url, **kwargs):
        captured_post["url"] = url
        captured_post["kwargs"] = kwargs
        return FakeResponse({"access_token": access_token, "refresh_token": "new-refresh", "expires_in": 3600}, status_ok=status_ok)

    monkeypatch.setattr(mod.dlt, "pipeline", fake_pipeline_factory)
    monkeypatch.setattr(requests, "post", fake_post)
    return fake_pipeline, captured_post
