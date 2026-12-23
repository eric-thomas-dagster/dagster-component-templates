"""Airflow `outlet_events[asset].extra`, the previous materialization's metadata
(`previous_metadata`), the `asset_state_store` shim, and list-form `asset_tags` -- real
dg.materialize() runs on a real ephemeral instance, no mocking."""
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


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


def _run(component, instance=None):
    (asset_def,) = component.build_defs(context=None).assets
    result = dg.materialize([asset_def], instance=instance, resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    (mat,) = result.asset_materializations_for_node(asset_def.op.name)
    return result, {k: getattr(v, "value", v) for k, v in mat.metadata.items()}


# --- outlet_events -------------------------------------------------------------------------

@pytest.mark.parametrize("context_mode", ["none", "airflow"])
@pytest.mark.parametrize("timeout_seconds", [None, 30])
def test_outlet_events_extra_becomes_metadata(mod, fx, context_mode, timeout_seconds):
    c = mod.PythonCallableAssetComponent(
        asset_key="orders/daily", callable_path=f"{FIXTURES_PATH}:sets_outlet_extra",
        context_mode=context_mode, timeout_seconds=timeout_seconds,
    )
    _, md = _run(c)
    assert md["row_count"] == 12
    assert md["tables"] == ["a", "b"]
    assert md["source"] == "api"
    assert md["note"] == "string-keyed"


def test_returned_output_metadata_wins_over_outlet_extra(mod, fx):
    c = mod.PythonCallableAssetComponent(asset_key="o", callable_path=f"{FIXTURES_PATH}:outlet_extra_and_returns_output")
    _, md = _run(c)
    assert md["own"] == "from-output"
    assert md["row_count"] == 1


def test_outlet_events_in_airflow_context_dict(mod, fx):
    c = mod.PythonCallableAssetComponent(
        asset_key="o", callable_path=f"{FIXTURES_PATH}:outlet_extra_via_kwargs", context_mode="airflow",
        on_missing_date="warn",
    )
    _, md = _run(c)
    assert len(md["ds"]) == 10  # YYYY-MM-DD


def test_add_partitions_points_at_runtime_partition_asset(mod):
    accessors = mod._OutletEventAccessors()
    with pytest.raises(NotImplementedError, match="RuntimePartitionAssetComponent"):
        accessors["x"].add_partitions("us")


def test_extra_must_be_a_dict(mod):
    with pytest.raises(TypeError):
        mod._OutletEventAccessors()["x"].extra = ["not", "a", "dict"]


# --- previous_metadata ------------------------------------------------------------------------

def test_previous_metadata_is_empty_first_then_last_runs_metadata(mod, fx, instance):
    c = mod.PythonCallableAssetComponent(asset_key="o", callable_path=f"{FIXTURES_PATH}:counts_runs_with_previous_metadata")
    for expected in (1, 2, 3):
        _, md = _run(c, instance)
        assert md["total_runs"] == expected


def test_previous_metadata_plain_values(mod, fx, instance):
    c1 = mod.PythonCallableAssetComponent(asset_key="o", callable_path=f"{FIXTURES_PATH}:sets_outlet_extra")
    _run(c1, instance)
    c2 = mod.PythonCallableAssetComponent(asset_key="o", callable_path=f"{FIXTURES_PATH}:reads_previous_metadata")
    _run(c2, instance)
    (prev,) = fx.CALLS["previous"]
    assert prev["row_count"] == 12 and prev["tables"] == ["a", "b"] and prev["source"] == "api"


# --- asset_state_store -----------------------------------------------------------------------

def test_asset_state_store_carries_state_run_to_run(mod, fx, instance):
    c = mod.PythonCallableAssetComponent(asset_key="orders/daily", callable_path=f"{FIXTURES_PATH}:state_store_watermark")
    _, md1 = _run(c, instance)
    assert md1["state/watermark"] == "run-1"
    assert md1["state/total_runs"] == 1
    _, md2 = _run(c, instance)
    assert md2["state/total_runs"] == 2
    assert md2["state/last_run_summary"] == {"rows_loaded": 5, "prev_watermark": "run-1"}
    assert fx.CALLS["watermarks"] == ["2026-01-01T00:00:00+00:00", "run-1"]


def test_state_not_touched_by_callables_that_dont_ask(mod, fx, instance):
    c = mod.PythonCallableAssetComponent(asset_key="o", callable_path=f"{FIXTURES_PATH}:sets_outlet_extra")
    _, md = _run(c, instance)
    assert not [k for k in md if k.startswith("state/")]


# --- asset_tags: list form ------------------------------------------------------------------

@pytest.mark.parametrize("tags,expected", [
    (["pii", "team=data"], {"pii": "", "team": "data"}),
    (["tier: gold"], {"tier": "gold"}),
    ("", None),
    ({"n": 1}, {"n": "1"}),
])
def test_asset_tags_list_form(mod, tags, expected):
    c = mod.PythonCallableAssetComponent(asset_key="o", callable_path="os:getcwd", asset_tags=tags or None)
    assert c.asset_tags == expected
    (asset_def,) = c.build_defs(context=None).assets
    spec_tags = asset_def.specs_by_key[dg.AssetKey("o")].tags
    for k, v in (expected or {}).items():
        assert spec_tags[k] == v
