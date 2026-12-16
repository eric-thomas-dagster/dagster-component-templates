import importlib.util
import sys
from pathlib import Path

import pytest

_COMPONENT_PATH = Path(__file__).resolve().parent.parent / "component.py"


@pytest.fixture()
def mod():
    spec = importlib.util.spec_from_file_location("dagster_plus_asset_check_events_component", _COMPONENT_PATH)
    m = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)
    return m
