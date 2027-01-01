"""Two jobs may have steps with the same id, and a python step may use a shared connection."""
import importlib.util
import pathlib
import sys

import dagster as dg
import pytest
from pydantic import ValidationError

TESTS_DIR = pathlib.Path(__file__).resolve().parent
MODULE = "test_names_and_connections"
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))


def _load():
    spec = importlib.util.spec_from_file_location("task_graph_job_names", TESTS_DIR.parent / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load()


class Shop(dg.ConfigurableResource):
    address: str


def start():
    return "go"


def read(shop: Shop, table):
    return f"{shop.address}/{table}"


def _job(name, **more):
    steps = [
        {"id": "start", "callable_path": f"{MODULE}:start"},
        {"id": "load.read", "callable_path": f"{MODULE}:read", "kwargs": {"table": name}, "resources": {"shop": "shop_db"}, "depends_on": ["start"]},
        {"id": "load.finish", "callable_path": f"{MODULE}:start", "depends_on": ["load.read"]},
    ]
    return mod.TaskGraphJobComponent(job_name=name, steps=steps, **more)


def _defs(*jobs, **resources):
    return dg.Definitions.merge(*(j.build_defs(None) for j in jobs), dg.Definitions(resources=resources))


def test_two_jobs_with_the_same_step_ids_load_and_keep_their_step_names():
    defs = _defs(_job("en"), _job("pl"), shop_db=Shop(address="here"))
    dg.Definitions.validate_loadable(defs)
    for name in ("en", "pl"):
        result = defs.resolve_job_def(name).execute_in_process()
        assert {e.step_key for e in result.all_events if e.is_step_success} == {"start", "load.read", "load.finish"}
        assert result.output_for_node("load.read") == f"here/{name}"


def test_a_schedule_of_a_job_with_a_connection_loads():
    defs = _defs(_job("en", cron_schedule="0 6 * * *"), shop_db=Shop(address="here"))
    dg.Definitions.validate_loadable(defs)
    assert defs.resolve_schedule_def("en_schedule").job.name == "en"


def test_a_connection_that_is_not_in_the_project_is_named_when_it_loads():
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="shop_db"):
        dg.Definitions.validate_loadable(_defs(_job("en")))


@pytest.mark.parametrize("step, says", [
    ({"id": "a", "command": "echo", "resources": {"x": "y"}}, "python steps"),
    ({"id": "a", "callable_path": "m:f", "resources": {"x": "params"}}, "another resource key"),
    ({"id": "a", "callable_path": "m:f", "resources": {"x": "not a key"}}, "resource key"),
    ({"id": "a", "callable_path": "m:f", "kwargs": {"x": 1}, "resources": {"x": "y"}}, "are given in"),
])
def test_wrong_use_is_refused(step, says):
    with pytest.raises(ValidationError, match=says):
        mod.TaskGraphJobComponent(job_name="j", steps=[step])


def rebuilt():
    return _defs(_job("en", params={"day": "1"}), shop_db=Shop(address="here")).resolve_job_def("en")


def test_a_real_run_with_params_and_a_connection(tmp_path):
    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        job = dg.reconstructable(sys.modules[MODULE].rebuilt)
        config = {"resources": {"params": {"config": {"day": "2"}}}, "execution": {"config": {"in_process": {}}}}
        with dg.execute_job(job, instance, run_config=config) as result:
            assert result.success and result.output_for_node("load.read") == "here/en"
