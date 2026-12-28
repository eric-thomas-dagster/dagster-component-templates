"""DBT8 tags_from_env and DBT9 asset_checks: all | listed."""
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("asset_job_component_dbt", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
AssetJobComponent = _mod.AssetJobComponent


@dg.asset
def customers():
    return 1


@dg.asset(deps=[customers])
def orders():
    return 1


@dg.asset_check(asset=orders, name="row_count")
def row_count():
    return dg.AssetCheckResult(passed=True)


@dg.asset_check(asset=orders, name="relationships_to_customers", additional_deps=[customers])
def relationships_to_customers():
    return dg.AssetCheckResult(passed=True)


def _job_check_keys(comp):
    (job,) = comp.build_defs(None).jobs
    defs = dg.Definitions(assets=[customers, orders], asset_checks=[row_count, relationships_to_customers], jobs=[job])
    return {k.name for k in _selected_checks(defs, job)}


def _selected_checks(defs, job):
    graph = defs.resolve_asset_graph()
    return job.selection.resolve_checks(graph)


def test_default_all_runs_every_check_on_the_selected_assets():
    comp = AssetJobComponent(job_name="j", asset_keys=["orders"])
    assert _job_check_keys(comp) == {"row_count", "relationships_to_customers"}


def test_listed_runs_exactly_the_listed_checks():
    comp = AssetJobComponent(job_name="j", asset_keys=["orders"], asset_checks="listed",
                             asset_check_keys=["orders:row_count"])
    assert _job_check_keys(comp) == {"row_count"}


def test_listed_with_no_check_keys_runs_no_checks_and_materializes():
    comp = AssetJobComponent(job_name="j", asset_keys=["orders"], asset_checks="listed")
    assert _job_check_keys(comp) == set()
    (job,) = comp.build_defs(None).jobs
    defs = dg.Definitions(assets=[customers, orders], asset_checks=[row_count, relationships_to_customers], jobs=[job])
    result = defs.get_job_def("j").execute_in_process()
    assert result.success
    assert result.get_asset_check_evaluations() == []
    assert [m.asset_key for m in result.get_asset_materialization_events()] == [dg.AssetKey("orders")]


def test_bad_asset_checks_value():
    with pytest.raises(Exception, match="asset_checks"):
        AssetJobComponent(job_name="j", asset_keys=["orders"], asset_checks="some")


def test_tags_from_env_resolved_at_load(monkeypatch):
    monkeypatch.setenv("FIN_JOB_WAREHOUSE", "wh_finance_prod")
    comp = AssetJobComponent(job_name="j", asset_keys=["orders"], tags={"team": "fin"},
                             tags_from_env={"warehouse": "FIN_JOB_WAREHOUSE"})
    (job,) = comp.build_defs(None).jobs
    assert job.tags == {"team": "fin", "warehouse": "wh_finance_prod"}
    assert "wh_finance_prod" not in comp.model_dump_json()  # the value lives only in the env


def test_tags_from_env_unset_variable_leaves_tag_off(monkeypatch, caplog):
    monkeypatch.delenv("NOT_SET_ANYWHERE_123", raising=False)
    comp = AssetJobComponent(job_name="j", asset_keys=["orders"], tags_from_env={"warehouse": "NOT_SET_ANYWHERE_123"})
    (job,) = comp.build_defs(None).jobs
    assert "warehouse" not in (job.tags or {})
    assert any("NOT_SET_ANYWHERE_123" in r.getMessage() for r in caplog.records)
