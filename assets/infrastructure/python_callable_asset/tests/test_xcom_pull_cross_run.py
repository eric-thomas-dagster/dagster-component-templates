"""`ti.xcom_pull(dag_id=..., task_ids=..., key=..., include_prior_dates=...)` across runs, as a
copied Airflow 3 task writes it, plus the `airflow/task_id` / `airflow/xcom` metadata every
materialization records (task_graph_job's per-step format) -- real dg.materialize() runs on a
real ephemeral instance, no mocking."""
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


@pytest.fixture()
def io_manager():
    return dg.InMemoryIOManager()


def _run(component, instance, io_manager):
    (asset_def,) = component.build_defs(context=None).assets
    result = dg.materialize([asset_def], instance=instance, resources={"io_manager": io_manager})
    assert result.success
    (mat,) = result.asset_materializations_for_node(asset_def.op.name)
    return result, {k: getattr(v, "value", v) for k, v in mat.metadata.items()}


def _comp(mod, asset_key, fn, **kw):
    kw.setdefault("context_mode", "airflow")
    kw.setdefault("on_missing_date", "warn")
    return mod.PythonCallableAssetComponent(asset_key=asset_key, callable_path=f"{FIXTURES_PATH}:{fn}", **kw)


def _produce_zen(mod, instance, io_manager):
    return _run(_comp(mod, "raw_zen_quotes", "zen_quotes"), instance, io_manager)


def test_return_value_and_pushed_keys_recorded_as_airflow_xcom(mod, fx, instance, io_manager):
    _, md = _produce_zen(mod, instance, io_manager)
    assert md["airflow/task_id"] == "raw_zen_quotes"
    assert md["airflow/xcom"] == {"count": 2, "return_value": QUOTES}
    assert md["xcom/count"] == 2  # the existing per-key metadata is unchanged


def test_airflow_task_id_is_last_key_segment_and_non_json_return_left_out(mod, fx, instance, io_manager):
    _, md = _run(_comp(mod, "d/t", "record_args_kwargs", context_mode="none", kwargs={"x": object()}),
                 instance, io_manager)
    assert md["airflow/task_id"] == "t"
    assert md["airflow/xcom"] == {}


def test_copied_airflow3_consumer_reads_other_dag_asset(mod, fx, instance, io_manager):
    _produce_zen(mod, instance, io_manager)
    result, _ = _run(_comp(mod, "zen_report", "pulls_zen_like_airflow3"), instance, io_manager)
    assert fx.CALLS["quotes"] == QUOTES
    assert result.output_for_node("zen_report") == 2


def test_list_task_ids_pushed_keys_and_missing_values(mod, fx, instance, io_manager):
    _produce_zen(mod, instance, io_manager)
    _run(_comp(mod, "zen_checks", "pulls_list_and_keys"), instance, io_manager)
    assert fx.CALLS["list"] == [QUOTES, None]
    assert fx.CALLS["count"] == 2
    assert fx.CALLS["missing"] is None
    assert fx.CALLS["missing_default"] == "dflt"


def test_reads_step_output_of_another_job_run_by_task_id(mod, fx, instance, io_manager):
    # The producer's asset key ('src/src_task') matches neither '<dag_id>/<task_id>' nor
    # '<task_id>', so the value can only come from the job-run (STEP_OUTPUT metadata) lookup.
    result, _ = _run(_comp(mod, "src/src_task", "returns_seven", context_mode="none"), instance, io_manager)
    fx.CALLS["job_name"] = result.dagster_run.job_name
    fx.CALLS["run_id"] = result.run_id
    _run(_comp(mod, "d/consumer", "pulls_from_job_runs"), instance, io_manager)
    assert fx.CALLS["from_job"] == 7
    assert fx.CALLS["from_run"] == 7


def test_include_prior_dates_falls_back_to_io_manager_value_of_plain_asset(mod, fx, instance):
    # A producer that records no `airflow/xcom` (a plain asset): its value is loaded through its IO
    # manager, which Dagster allows for an asset the consumer lists in `deps` (or `inputs`).
    @dg.asset(key="plain_src")
    def plain_src():
        return 41

    assert dg.materialize([plain_src], instance=instance).success
    (consumer,) = _comp(mod, "d/reads_plain", "pulls_plain_asset", deps=["plain_src"]).build_defs(context=None).assets
    assert dg.materialize([consumer], instance=instance).success
    assert fx.CALLS["plain"] == 41


def test_without_dag_id_or_prior_dates_undeclared_task_still_raises(mod, fx, instance, io_manager):
    c = _comp(mod, "d/t", "pulls_undeclared_xcom")
    (asset_def,) = c.build_defs(context=None).assets
    result = dg.materialize([asset_def], instance=instance, resources={"io_manager": io_manager},
                            raise_on_error=False)
    assert not result.success
