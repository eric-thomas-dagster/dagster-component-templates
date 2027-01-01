"""`asset_updated` and `job_succeeded`: what Airflow's ExternalTaskSensor waits for."""
import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import dagster as dg
import pytest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("wait_for_another_job", HERE.parent / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
DAYS = dg.DailyPartitionsDefinition("2026-01-01")


def _wait(instance, key="2026-01-05", **given):
    made = mod.WaitUntilAssetComponent(
        asset_name="wait", poll_seconds=0.05, timeout_seconds=0.2, template_vars=True, partition_type="daily", partition_start="2026-01-01", **given)
    return dg.materialize([made.build_defs(None).assets[0]], instance=instance, partition_key=key, raise_on_error=False).success


def _now(**shift):
    return (datetime.now(timezone.utc) + timedelta(**shift)).isoformat()


def test_an_asset_of_somebody_else():
    with dg.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(dg.AssetMaterialization("finance/orders".split("/"), partition="2026-01-05"))
        ask = dict(condition="asset_updated", wait_for_asset="finance/orders")
        assert _wait(instance, wait_partition="{partition_key}", **ask)
        assert not _wait(instance, key="2026-01-06", wait_partition="{partition_key}", **ask)
        assert _wait(instance, wait_since=_now(minutes=-5), **ask)
        assert not _wait(instance, wait_since=_now(minutes=5), **ask)
        assert _wait(instance, wait_since=_now(minutes=5), wait_since_offset_seconds=-600, **ask)
        assert _wait(instance, wait_since="{data_interval_end}", **ask)          # a day that ended before it was made


def test_a_run_of_another_job():
    @dg.op
    def work(context):
        if context.partition_key == "2026-01-06":
            raise Exception("no")

    @dg.job(partitions_def=DAYS)
    def nightly():
        work()

    with dg.DagsterInstance.ephemeral() as instance:
        for day in ("2026-01-05", "2026-01-06"):
            nightly.execute_in_process(instance=instance, partition_key=day, raise_on_error=False)
        ask = dict(condition="job_succeeded", wait_for_job="nightly", wait_partition="{partition_key}")
        assert _wait(instance, **ask)
        assert not _wait(instance, key="2026-01-07", **ask)
        made = mod.WaitUntilAssetComponent(asset_name="wait", poll_seconds=0.05, timeout_seconds=60, wait_fail_if_failed=True, **{**ask, "wait_partition": "2026-01-06"})
        with pytest.raises(dg.Failure, match="ended FAILURE"):                   # at once, not after a minute
            dg.materialize([made.build_defs(None).assets[0]], instance=instance)


def test_it_needs_a_partition_or_a_time():
    with pytest.raises(Exception, match="wait_partition"):
        mod.WaitUntilAssetComponent(asset_name="w", condition="asset_updated", wait_for_asset="a")
