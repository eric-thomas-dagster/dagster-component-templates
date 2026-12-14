"""conf / conf_to (Airflow row 23): Airflow's TriggerDagRunOperator(conf=...) becomes config of the target's
ops, merged into run_config and validated against the target job before the run is launched."""
import json

import dagster as dg
import pytest

from .conftest import IN_PROCESS_RUN_CONFIG


def _trigger(mod, instance, partition_key=None, **attrs):
    component = mod.TriggerJobAssetComponent(asset_key="d/trigger", job_name="conf_job",
                                             run_config=IN_PROCESS_RUN_CONFIG, **attrs)
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, instance=instance,
                          partition_key=partition_key, raise_on_error=False)


def _conf_job_runs(instance):
    return instance.get_runs(filters=dg.RunsFilter(job_name="conf_job"))


def test_conf_reaches_the_target_as_config_and_a_tag(mod, instance, defs_module_spec):
    result = _trigger(mod, instance, definitions_module=defs_module_spec, template_vars=True,
                      conf={"table": "orders", "day": "{ds}"}, conf_to=["conf_reader"],
                      partition_type="daily", partition_start="2026-01-01", partition_key="2026-03-04")
    assert result.success
    run_id = result.asset_materializations_for_node("d__trigger")[0].metadata["triggered_run_id"].value
    run = instance.get_run_by_id(run_id)
    assert run.run_config["ops"]["conf_reader"]["config"] == {"table": "orders", "day": "2026-03-04"}
    assert json.loads(run.tags["dagster-community/conf"]) == {"day": "2026-03-04", "table": "orders"}
    mat = instance.get_latest_materialization_event(dg.AssetKey("conf_reader")).asset_materialization
    assert mat.metadata["table"].value == "orders" and mat.metadata["day"].value == "2026-03-04"


def test_a_key_the_target_rejects_fails_before_launch(mod, instance, defs_module_spec):
    result = _trigger(mod, instance, definitions_module=defs_module_spec,
                      conf={"table": "orders", "not_a_field": 1}, conf_to=["conf_reader"])
    assert not result.success
    assert "not_a_field" in str(result.get_step_failure_events()[0].event_specific_data.error)
    assert _conf_job_runs(instance) == []


def test_unknown_conf_to_fails_before_launch(mod, instance, defs_module_spec):
    result = _trigger(mod, instance, definitions_module=defs_module_spec, conf={"table": "x"}, conf_to=["nope"])
    assert not result.success
    assert "conf_to: 'nope'" in str(result.get_step_failure_events()[0].event_specific_data.error)
    assert _conf_job_runs(instance) == []


def test_conf_and_conf_to_go_together(mod, defs_module_spec):
    with pytest.raises(Exception, match="conf_to"):
        mod.TriggerJobAssetComponent(asset_key="t", definitions_module=defs_module_spec, job_name="conf_job", conf={"a": 1})
