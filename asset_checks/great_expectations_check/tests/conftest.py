"""Loads component.py by file path so tests don't depend on package install."""
import importlib.util
from pathlib import Path


def load_component_module():
    path = Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("_great_expectations_check_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
