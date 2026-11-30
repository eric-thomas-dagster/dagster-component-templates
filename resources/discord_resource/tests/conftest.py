"""Shared test helpers for DiscordResourceComponent (self-contained; loads component.py via
importlib so tests don't require the parent package to be pip-installed).

External boundary mocked: `requests.post` -- never a real Discord server.
"""
import importlib.util
import pathlib
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("discord_resource_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()
