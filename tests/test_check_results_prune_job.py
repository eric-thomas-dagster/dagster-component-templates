"""The job really deletes old check results, and never a check's newest one."""
import importlib.util
import pathlib

import dagster as dg
import pytest
import sqlalchemy as db

ROOT = pathlib.Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("check_results_prune", ROOT / "jobs/dagster_check_results_prune_job/component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


@dg.asset_check(asset="orders", name="fine")
def fine():
    return dg.AssetCheckResult(passed=True)


@dg.asset
def orders():
    return 1


def _history(instance):
    return instance.event_log_storage.get_asset_check_execution_history(dg.AssetCheckKey(dg.AssetKey("orders"), "fine"), limit=10)


def _job(**settings):
    return mod.DagsterCheckResultsPruneJobComponent(job_name="prune", **settings).build_defs(None).resolve_job_def("prune")


@pytest.mark.parametrize("dry_run, left", [(True, 3), (False, 1)])
def test_old_results_go_and_the_newest_stays(tmp_path, dry_run, left):
    from dagster._core.storage.event_log.schema import AssetCheckExecutionsTable as Results

    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        for _ in range(3):
            dg.materialize([orders, fine], instance=instance)
        with instance.event_log_storage.index_connection() as conn:
            conn.execute(Results.update().values(create_timestamp=db.text("datetime('now', '-90 days')")))
        out = _job(dry_run=dry_run, asset_keys=["orders"]).execute_in_process(instance=instance).output_for_node("prune_op")
        assert out["total_found"] == 2 and out["total_deleted"] == (0 if dry_run else 2)
        assert len(_history(instance)) == left


def test_what_is_recent_or_about_something_else_stays(tmp_path):
    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        for _ in range(2):
            dg.materialize([orders, fine], instance=instance)
        out = _job(dry_run=False).execute_in_process(instance=instance).output_for_node("prune_op")
        assert out["total_found"] == 0 and len(_history(instance)) == 2
