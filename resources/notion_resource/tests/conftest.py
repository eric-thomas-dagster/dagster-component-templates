"""Loads component.py directly via importlib so tests don't need the parent package installed.
`notion_client` is replaced with an in-memory fake (see `fake_notion`) -- no real Notion calls."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("notion_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

from unittest.mock import MagicMock


@pytest.fixture()
def fake_notion(monkeypatch):
    """`fake_notion.instances` lists every notion_client.Client built; each is a MagicMock
    whose `.close` records calls."""
    fake = types.ModuleType("notion_client")
    fake.instances = []

    def Client(auth=None):
        c = MagicMock(name=f"notion_client.Client#{len(fake.instances)}")
        c.auth = auth
        fake.instances.append(c)
        return c

    fake.Client = Client
    monkeypatch.setitem(sys.modules, "notion_client", fake)
    return fake


@pytest.fixture()
def mod(fake_notion):
    return load_component_module()
