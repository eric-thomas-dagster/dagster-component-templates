"""Loads component.py directly via importlib (no package install needed)."""
import importlib.util
import pathlib


def load_component_module():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("salesforce_resource_component", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
