"""op_name: the asset's op can be named so it doesn't collide with a job of the asset's name
(Airflow 3 `@asset` DAGs: task id == DAG id)."""
import dagster as dg
import pytest
from pydantic import ValidationError

from .conftest import load_component_module

FIXTURES_PATH = "assets.infrastructure.python_callable_asset.tests.fixture_callables"


@pytest.fixture()
def mod():
    return load_component_module()


def _comp(mod, **overrides):
    attrs = dict(asset_key="daily_report", callable_path=FIXTURES_PATH + ":record_args_kwargs", kwargs={"a": 1})
    attrs.update(overrides)
    return mod.PythonCallableAssetComponent(**attrs)


def _job_named(name):
    @dg.op
    def step():
        return None

    @dg.job(name=name)
    def _j():
        step()

    return _j


def _validate(defs):
    dg.Definitions.validate_loadable(defs)
    defs.get_repository_def().get_all_jobs()


def test_without_op_name_a_same_named_job_collides(mod):
    (asset,) = _comp(mod).build_defs(None).assets
    defs = dg.Definitions(assets=[asset], jobs=[_job_named("daily_report")])
    with pytest.raises(Exception, match="must be unique"):
        _validate(defs)


def test_op_name_avoids_the_collision_and_materializes(mod):
    (asset,) = _comp(mod, op_name="daily_report_op", owners=["team:data"], asset_tags={"t": "1"},
                     description="d", group_name="g").build_defs(None).assets
    assert asset.node_def.name == "daily_report_op"
    assert asset.key == dg.AssetKey(["daily_report"])
    spec = next(iter(asset.specs))
    assert spec.owners == ["team:data"] and spec.tags.get("t") == "1"
    assert spec.description == "d" and spec.group_name == "g"
    defs = dg.Definitions(assets=[asset], jobs=[_job_named("daily_report")])
    _validate(defs)
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert result.output_for_node("daily_report_op") == {"args": (), "kwargs": {"a": 1}}


def test_op_name_with_upstream_input(mod):
    @dg.asset(key=dg.AssetKey(["up"]))
    def up():
        return 5

    (asset,) = _comp(mod, asset_key="dag/t", op_name="t_op",
                     kwargs=None, inputs={"x": "up"}).build_defs(None).assets
    result = dg.materialize([up, asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert result.output_for_node("t_op") == {"args": (), "kwargs": {"x": 5}}


def test_default_op_name_unchanged(mod):
    (asset,) = _comp(mod, asset_key="dag/t").build_defs(None).assets
    assert asset.node_def.name == "dag__t"


@pytest.mark.parametrize("bad", ["daily-report", "a.b", "has space", ""])
def test_invalid_op_name_rejected(mod, bad):
    with pytest.raises(ValidationError, match="not a valid Dagster name"):
        _comp(mod, op_name=bad)
