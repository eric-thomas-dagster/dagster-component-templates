"""Helpers for the control-flow (pipeline mode) tests: materialize for real, read metadata without the warehouse/ prefix."""
import pathlib
import tempfile

import dagster as dg
import yaml

HERE = pathlib.Path(__file__).resolve().parent.parent
# One DuckDB file per test session: the engine opens a connection per call, so ':memory:' would not keep tables.
DB_URL = "duckdb:///" + (pathlib.Path(tempfile.mkdtemp()) / "pipeline_tests.duckdb").as_posix()


def example_component(mod, name: str, **overrides):
    return mod.WarehousePipelineComponent(**{**example_doc(name)["attributes"], "database_url": DB_URL, **overrides})


def example_doc(name: str) -> dict:
    return yaml.safe_load((HERE / f"example_{name}.yaml").read_text(encoding="utf-8"))


def run(component, run_config=None, raise_on_error=True, resources=None):
    assets = component.build_defs(context=None).assets
    return dg.materialize(assets, run_config=run_config, raise_on_error=raise_on_error,
                          resources={"io_manager": dg.InMemoryIOManager(), **(resources or {})})


def _strip(md):
    return {(k[len("warehouse/"):] if k.startswith("warehouse/") else k): getattr(v, "value", v) for k, v in md.items()}


def metadata(result, key=None):
    for ev in result.get_asset_materialization_events():
        m = ev.materialization
        if key is None or m.asset_key.to_user_string() == key:
            return _strip(m.metadata)
    raise AssertionError(f"no materialization for {key}")


def failure_metadata(result):
    ev = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    return _strip(ev.step_failure_data.user_failure_data.metadata)
