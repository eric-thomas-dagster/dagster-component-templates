import importlib.util
import json
import pathlib

import pytest


def load_component_module():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("thoughtspot_workspace_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def defs_of(tmp_path):
    """The definitions a component makes, by way of its real state file."""
    def build(component):
        path = tmp_path / "state.json"
        component.write_state_to_path(path)
        return component.build_defs_from_state(None, path), json.loads(path.read_text(encoding="utf-8"))
    return build
