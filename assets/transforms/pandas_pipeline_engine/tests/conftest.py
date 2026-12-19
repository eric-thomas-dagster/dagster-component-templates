"""Loads component.py directly so tests don't need the parent package installed."""
import importlib.util
import pathlib
from types import ModuleType

import dagster as dg
import pytest
import yaml

HERE = pathlib.Path(__file__).resolve().parent.parent


def load_component_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("pandas_pipeline_engine_component", HERE / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def mod():
    return load_component_module()


def example_docs():
    return [d for d in yaml.safe_load_all((HERE / "example.yaml").read_text()) if d]


def run(component, run_config=None, raise_on_error=True, resources=None):
    assets = component.build_defs(context=None).assets
    return dg.materialize(assets, run_config=run_config, raise_on_error=raise_on_error,
                          resources={"io_manager": dg.InMemoryIOManager(), **(resources or {})})


def metadata(result, key=None):
    for ev in result.get_asset_materialization_events():
        m = ev.materialization
        if key is None or m.asset_key.to_user_string() == key:
            return {k: v.value for k, v in m.metadata.items()}
    raise AssertionError(f"no materialization for {key}")


def failure_metadata(result):
    ev = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    md = ev.step_failure_data.user_failure_data.metadata
    return {k: v.value for k, v in md.items()}
