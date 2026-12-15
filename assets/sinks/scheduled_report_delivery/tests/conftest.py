import importlib.util
import pathlib

import pytest


@pytest.fixture(scope="module")
def mod():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("scheduled_report_delivery_component", here / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m
