"""Test helpers for PgvectorReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. The component always creates a real sqlalchemy engine (sqlite is
fine, the connection is never used -- pd.read_sql is faked below since sqlite doesn't
support pgvector's `<=>` operator), and fakes only the `openai` embedding call.
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("pgvector_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeEmbeddings:
    def __init__(self):
        self.calls = []

    def create(self, input, model):
        self.calls.append({"input": input, "model": model})
        return types.SimpleNamespace(data=[types.SimpleNamespace(embedding=[0.1, 0.2])])


class FakeOpenAI:
    instances = []

    def __init__(self, api_key=None):
        self.api_key = api_key
        self.embeddings = FakeEmbeddings()
        FakeOpenAI.instances.append(self)


def install_fake_openai(monkeypatch):
    FakeOpenAI.instances = []
    mod = types.ModuleType("openai")
    mod.OpenAI = FakeOpenAI
    monkeypatch.setitem(sys.modules, "openai", mod)
    return FakeOpenAI


def install_fake_read_sql(monkeypatch, df):
    """Captures the SQL string pd.read_sql receives and returns a canned DataFrame,
    since sqlite (used for a real-but-unused sqlalchemy engine here) doesn't support
    pgvector's `<=>`/`<->`/`<#>` operators."""
    import pandas as pd

    calls = []

    def _fake_read_sql(sql, engine):
        calls.append(sql)
        return df

    monkeypatch.setattr(pd, "read_sql", _fake_read_sql)
    return calls
