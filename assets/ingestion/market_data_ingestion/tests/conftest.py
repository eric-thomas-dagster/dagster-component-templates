"""Loads component.py directly via importlib so tests don't need the parent package pip-installed."""
import importlib.util
import pathlib

import pytest


def load_component_module():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("market_data_ingestion_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def mod():
    return load_component_module()
