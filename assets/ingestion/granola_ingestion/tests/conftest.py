"""Shared test helpers for GranolaIngestionComponent.

`dlt.sources.rest_api.rest_api_source` is a real, installed dlt-core module (not a
verified/vendored source), so nothing needs to be faked to build it -- only
`dlt.pipeline(...)` is faked (this repo's "mock only the paid call" convention).
Granola's own HTTP API is never called in these tests: `FakePipeline.run` just
records the built `rest_api_source` config object, it never executes it.
"""
import importlib.util
import pathlib
from contextlib import contextmanager
from typing import Any, List
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("granola_ingestion_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCursor:
    def __init__(self, rows=None, columns=None):
        self._rows = rows or []
        self._columns = columns or []

    def df(self):
        import pandas as pd
        return pd.DataFrame(self._rows, columns=self._columns) if self._columns else pd.DataFrame()

    @property
    def description(self):
        return [(c,) for c in self._columns]

    def fetchall(self):
        return self._rows


class FakeSqlClient:
    def __init__(self, table_rows=None):
        self._table_rows = table_rows or {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    @contextmanager
    def execute_query(self, sql: str):
        table = sql.strip().split()[-1].split(".")[-1]
        rows, columns = self._table_rows.get(table, ([], []))
        yield FakeCursor(rows, columns)


class FakePipeline:
    def __init__(self, table_rows=None, **pipeline_kwargs):
        self.pipeline_kwargs = pipeline_kwargs
        self.run_calls: List[Any] = []
        self.run_kwargs: List[dict] = []
        self._table_rows = table_rows or {}

    def run(self, source, **kwargs):
        self.run_calls.append(source)
        self.run_kwargs.append(kwargs)
        return f"fake-load-info(resources={len(self.run_calls)})"

    def sql_client(self):
        return FakeSqlClient(self._table_rows)


def install_fake_dlt(monkeypatch, mod, table_rows=None):
    """Fakes dlt.pipeline(...) only. The component's own _build_rest_api_config logic,
    the real dlt.sources.rest_api.rest_api_source call, and the real
    JSONResponseCursorPaginator construction all still run for real -- only the pipeline
    that would actually hit the network is faked."""
    fake_pipeline = FakePipeline(table_rows=table_rows)

    def fake_pipeline_factory(**kwargs):
        fake_pipeline.pipeline_kwargs = kwargs
        return fake_pipeline

    monkeypatch.setattr(mod.dlt, "pipeline", fake_pipeline_factory)
    return fake_pipeline


class FakeResource:
    """Records add_map/add_limit calls so the exclude/hash/max_rows wiring can be checked
    without iterating a real resource (which would call Granola's API)."""

    def __init__(self, name):
        self.name = name
        self.maps = []
        self.limits = []

    def add_map(self, fn):
        self.maps.append(fn)
        return self

    def add_limit(self, **kwargs):
        self.limits.append(kwargs)
        return self

    def transform(self, doc):
        for fn in self.maps:
            doc = fn(doc)
        return doc


class FakeSource:
    def __init__(self, config):
        self.config = config
        self.resources = {r["name"]: FakeResource(r["name"]) for r in config["resources"]}


def install_fake_rest_api_source(monkeypatch):
    """Replaces dlt.sources.rest_api.rest_api_source with one that records the config it was
    handed and returns a FakeSource. Returns the list of built sources."""
    import dlt.sources.rest_api as rest_api

    built: List[FakeSource] = []

    def fake_rest_api_source(config, *a, **k):
        src = FakeSource(config)
        built.append(src)
        return src

    monkeypatch.setattr(rest_api, "rest_api_source", fake_rest_api_source)
    return built
