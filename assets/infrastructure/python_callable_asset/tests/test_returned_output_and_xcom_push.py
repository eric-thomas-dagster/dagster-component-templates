"""A returned dg.Output / dg.MaterializeResult passes through (with and without timeout_seconds,
whose worker thread can't reach the asset context), and the airflow `ti` stand-in can push keyed
XComs, recorded as `xcom/<key>` metadata."""
import importlib

import dagster as dg
import pytest

from .conftest import load_component_module

FIXTURES_PATH = "assets.infrastructure.python_callable_asset.tests.fixture_callables"


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _run(component):
    (asset_def,) = component.build_defs(context=None).assets
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    node = asset_def.op.name
    (mat,) = result.asset_materializations_for_node(node)
    return result, node, mat.metadata


@pytest.mark.parametrize("timeout_seconds", [None, 30])
def test_returned_output_value_and_metadata_pass_through(mod, timeout_seconds):
    c = mod.PythonCallableAssetComponent(
        asset_key="d/t", callable_path=f"{FIXTURES_PATH}:returns_output", timeout_seconds=timeout_seconds,
    )
    result, node, md = _run(c)
    assert result.output_for_node(node) == {"rows": 3}
    assert md["row_count"].value == 3
    assert md["source"].value == "api"


@pytest.mark.parametrize("timeout_seconds", [None, 30])
def test_returned_materialize_result_metadata_passes_through(mod, timeout_seconds):
    c = mod.PythonCallableAssetComponent(
        asset_key="d/t", callable_path=f"{FIXTURES_PATH}:returns_materialize_result", timeout_seconds=timeout_seconds,
    )
    _, _, md = _run(c)
    assert md["row_count"].value == 7


def test_plain_return_value_unchanged(mod, fx):
    c = mod.PythonCallableAssetComponent(asset_key="d/t", callable_path=f"{FIXTURES_PATH}:record_args_kwargs", kwargs={"a": 1})
    result, node, md = _run(c)
    assert result.output_for_node(node) == {"args": (), "kwargs": {"a": 1}}
    assert not any(k.startswith("xcom/") for k in md)


@pytest.mark.parametrize("timeout_seconds", [None, 30])
def test_ti_xcom_push_recorded_as_metadata_and_pullable(mod, fx, timeout_seconds):
    c = mod.PythonCallableAssetComponent(
        asset_key="d/t", callable_path=f"{FIXTURES_PATH}:pushes_xcoms", context_mode="airflow",
        on_missing_date="warn", timeout_seconds=timeout_seconds,
    )
    result, node, md = _run(c)
    assert result.output_for_node(node) == "done"
    assert md["xcom/row_count"].value == 42
    assert md["xcom/summary"].value == {"ok": True, "tables": ["a", "b"]}
    assert md["xcom/when"].value.startswith("<object object at")
    assert fx.CALLS["pulled"] == 42
    assert fx.CALLS["pulled_explicit"] == {"ok": True, "tables": ["a", "b"]}


def test_xcom_metadata_merged_into_returned_output(mod, fx):
    c = mod.PythonCallableAssetComponent(
        asset_key="d/t", callable_path=f"{FIXTURES_PATH}:pushes_and_returns_output", context_mode="airflow",
        on_missing_date="warn",
    )
    result, node, md = _run(c)
    assert result.output_for_node(node) == "v"
    assert md["own"].value == "yes"
    assert md["xcom/extra"].value == 1


def test_ti_unit_push_pull(mod):
    ti = mod._AirflowTaskInstance({"up": 5}, retry_number=0, task_id="me")
    ti.xcom_push(key="k", value=[1, 2])
    assert ti.xcom_pull(key="k") == [1, 2]
    assert ti.xcom_pull(task_ids="me", key="k") == [1, 2]
    assert ti.xcom_pull(key="missing") is None
    assert ti.xcom_pull(task_ids="up") == 5
    with pytest.raises(ValueError):
        ti.xcom_push(key="", value=1)


def test_downstream_reads_pushed_xcom_by_key(mod, fx):
    up = mod.PythonCallableAssetComponent(
        asset_key="d/up", callable_path=f"{FIXTURES_PATH}:pushes_xcoms", context_mode="airflow", on_missing_date="warn",
    )
    down = mod.PythonCallableAssetComponent(
        asset_key="d/down", callable_path=f"{FIXTURES_PATH}:reads_row_count",
        inputs={"row_count": "d/up.xcom/row_count"},
    )
    assets = [*up.build_defs(None).assets, *down.build_defs(None).assets]
    result = dg.materialize(assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert fx.CALLS["row_count"] == 42
