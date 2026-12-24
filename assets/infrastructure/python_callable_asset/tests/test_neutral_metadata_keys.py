"""Neutral metadata keys: every materialization records `task/id` / `task/outputs`, still also written under
the older `airflow/task_id` / `airflow/xcom` names, and the cross-run `xcom_pull` lookup accepts either."""
import importlib

import dagster as dg
import pytest

from .conftest import load_component_module

FIXTURES_PATH = "assets.infrastructure.python_callable_asset.tests.fixture_callables"
QUOTES = [{"q": "Be here now", "a": "Ram Dass"}, {"q": "Less is more", "a": "Mies"}]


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


def _comp(mod, asset_key, fn, **kw):
    kw.setdefault("context_mode", "airflow")
    kw.setdefault("on_missing_date", "warn")
    return mod.PythonCallableAssetComponent(asset_key=asset_key, callable_path=f"{FIXTURES_PATH}:{fn}", **kw)


def _materialize(component, instance):
    (asset_def,) = component.build_defs(context=None).assets
    result = dg.materialize([asset_def], instance=instance, resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    (mat,) = result.asset_materializations_for_node(asset_def.op.name)
    return result, {k: getattr(v, "value", v) for k, v in mat.metadata.items()}


def test_records_neutral_and_legacy_keys(mod, fx, instance):
    _, md = _materialize(_comp(mod, "raw_zen_quotes", "zen_quotes"), instance)
    assert md["task/id"] == md["airflow/task_id"] == "raw_zen_quotes"
    assert md["task/outputs"] == md["airflow/xcom"] == {"count": 2, "return_value": QUOTES}


@pytest.mark.parametrize("key", ["task/outputs", "airflow/xcom"])
def test_xcom_pull_reads_either_key(mod, fx, instance, key):
    instance.report_runless_asset_event(
        dg.AssetMaterialization(asset_key="raw_zen_quotes", metadata={key: dg.MetadataValue.json({"return_value": QUOTES})})
    )
    result, _ = _materialize(_comp(mod, "zen_report", "pulls_zen_like_airflow3"), instance)
    assert fx.CALLS["quotes"] == QUOTES
    assert result.output_for_node("zen_report") == 2
