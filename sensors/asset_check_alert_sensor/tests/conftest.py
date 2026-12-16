"""Loads component.py directly so tests don't need the parent package installed."""
import importlib.util
import pathlib

import dagster as dg
import pytest


@pytest.fixture()
def mod():
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("asset_check_alert_sensor_component", component_py)
    assert spec is not None and spec.loader is not None
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst
