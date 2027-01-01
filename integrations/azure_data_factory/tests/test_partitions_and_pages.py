"""Another partition's run is not a duplicate, every page of runs is read, and a run is written down once."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import dagster as dg
import pytest

pytest.importorskip("azure.mgmt.datafactory.models")

from .. import component as mod  # noqa: E402


def _run(run_id, status, **parameters):
    now = datetime.now(timezone.utc)
    return SimpleNamespace(run_id=run_id, status=status, pipeline_name="load", parameters=parameters, run_start=now - timedelta(minutes=1), run_end=now, message="boom")


class _Factory:
    """Two runs to a page."""

    def __init__(self, *runs):
        self.runs, self.started, self.triggers_started = list(runs), [], []
        self.pipelines = SimpleNamespace(create_run=self._start)
        self.pipeline_runs = SimpleNamespace(get=lambda rg, f, run_id: next((_run(r.run_id, "Succeeded", **r.parameters) for r in self.runs if r.run_id == run_id)), query_by_factory=self._page)
        self.trigger_runs = SimpleNamespace(query_by_factory=lambda *a: SimpleNamespace(value=[], continuation_token=None))
        self.triggers = SimpleNamespace(
            get=lambda *a: SimpleNamespace(runtime_state="Stopped", type="ScheduleTrigger"),
            begin_start=lambda rg, f, name: SimpleNamespace(result=lambda: self.triggers_started.append(name)))

    def _start(self, rg, factory, name, parameters=None):
        self.runs.append(_run(f"new-{len(self.started)}", "Succeeded", **(parameters or {})))
        self.started.append(parameters)
        return self.runs[-1]

    def _page(self, rg, factory, query):
        at = int(getattr(query, "continuation_token", None) or 0)
        return SimpleNamespace(value=self.runs[at:at + 2], continuation_token=str(at + 2) if at + 2 < len(self.runs) else None)


def _defs(factory, **settings):
    daily = dg.DailyPartitionsDefinition("2026-01-01")
    return mod._build_adf_defs(**{**dict(
        pipelines=[{"name": "load"}], trigger_names=["every_night"], subscription_id="s", resource_group_name="rg", factory_name="f",
        tenant_id=None, client_id=None, client_secret=None, group_name="adf", import_pipelines=True, import_triggers=False,
        generate_sensor=True, poll_interval_seconds=60, filter_by_name_pattern=None, exclude_name_pattern=None,
        run_poll_interval_seconds=0, capture_activity_metadata=False, partitions_def=daily, get_client_fn=lambda *a: factory), **settings})


def test_another_partition_still_running_does_not_count_as_done():
    factory = _Factory(_run("a", "Succeeded"), _run("b", "Succeeded"), _run("jan5", "InProgress", partition_key="2026-01-05"))
    asset = _defs(factory, pipeline_parameters={"folder": "in/{partition_key}"}).assets[0]
    assert dg.materialize([asset], partition_key="2026-01-06").success
    assert factory.started == [{"folder": "in/2026-01-06", "partition_key": "2026-01-06"}]


def test_the_same_partition_still_running_is_waited_for():
    factory = _Factory(_run("a", "Succeeded"), _run("b", "Succeeded"), _run("jan5", "InProgress", partition_key="2026-01-05"))
    result = dg.materialize([_defs(factory).assets[0]], partition_key="2026-01-05")
    assert factory.started == []
    assert result.get_asset_materialization_events()[0].materialization.metadata["run_id"].value == "jan5"


def test_sensor_reads_every_page_and_writes_a_run_down_once():
    factory = _Factory(_run("a", "Succeeded", partition_key="2026-01-01"), _run("b", "Failed", partition_key="2026-01-02"), _run("c", "Succeeded", partition_key="2026-01-03"))
    defs = _defs(factory)
    with dg.DagsterInstance.ephemeral() as instance:
        assert dg.materialize([defs.assets[0]], partition_key="2026-01-06", instance=instance).success
        with dg.build_sensor_context(instance=instance) as context:
            events = defs.sensors[0](context).asset_events
    assert [(type(e).__name__, e.partition, e.metadata["run_id"].value) for e in events] == [
        ("AssetMaterialization", "2026-01-01", "a"), ("AssetObservation", "2026-01-02", "b"), ("AssetMaterialization", "2026-01-03", "c")]


def test_trigger_asset_has_no_made_up_upstreams():
    factory = _Factory()
    trigger = _defs(factory, import_pipelines=False, import_triggers=True, generate_sensor=False).assets[0]
    assert trigger.keys_by_input_name == {}
    assert dg.materialize([trigger]).success and factory.triggers_started == ["every_night"]
