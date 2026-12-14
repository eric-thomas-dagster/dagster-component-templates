"""Loads component.py files directly so tests don't need the parent package installed."""
import importlib.util
import pathlib
from types import ModuleType

ROOT = pathlib.Path(__file__).resolve().parents[4]


def _load(path: pathlib.Path, name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_component_module() -> ModuleType:
    return _load(pathlib.Path(__file__).resolve().parent.parent / "component.py", "cdc_events_to_dataframe_component")


def load_mysql_monitor_module() -> ModuleType:
    return _load(ROOT / "sensors" / "mysql_cdc_monitor" / "component.py", "mysql_cdc_monitor_component_for_events")
