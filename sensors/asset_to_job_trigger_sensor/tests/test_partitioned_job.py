"""A partitioned job is started once per partition, when the assets have that same partition."""
import importlib.util
import pathlib

import dagster as dg

DAYS = dg.DailyPartitionsDefinition("2026-01-01", end_date="2026-01-10")


def _module():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("asset_to_job_trigger_sensor_partitions", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _module()


class World:
    def __init__(self, parts=(DAYS, DAYS), job_parts=DAYS, **attrs):
        self.keys = [dg.AssetKey(k) for k in ("a", "b")]
        self.assets = [dg.asset(name=k.to_user_string(), partitions_def=p)(lambda: 1) for k, p in zip(self.keys, parts)]
        out = dg.asset(name="out", partitions_def=job_parts)(lambda: 1)
        job = dg.define_asset_job("down", selection=["out"])
        (sensor,) = mod.AssetToJobTriggerSensorComponent(
            sensor_name="s", monitored_selection=["a", "b"], job_name="down", **attrs
        ).build_defs(context=None).sensors
        self.defs = dg.Definitions(assets=[*self.assets, out], jobs=[job], sensors=[sensor])
        self.instance, self.cursor = dg.DagsterInstance.ephemeral(), None

    def make(self, which, day=None):
        assert dg.materialize([self.assets[which]], instance=self.instance, partition_key=day).success

    def tick(self):
        ctx = dg.build_multi_asset_sensor_context(monitored_assets=self.keys, instance=self.instance, definitions=self.defs, cursor=self.cursor)
        r = self.defs.get_repository_def().get_sensor_def("s").evaluate_tick(ctx)
        self.cursor = r.cursor or self.cursor
        return [q.partition_key for q in r.run_requests or []], r


def test_waits_until_every_asset_has_the_same_day():
    w = World(require_all=True)
    w.make(0, "2026-01-02")
    w.make(1, "2026-01-03")
    days, r = w.tick()
    assert days == [] and "2026-01-02 has only a" in r.skip_message and "2026-01-03 has only b" in r.skip_message
    w.make(1, "2026-01-02")
    days, r = w.tick()
    assert days == ["2026-01-02"]
    assert r.run_requests[0].tags["dagster/partition"] == "2026-01-02"
    # The other day is still waiting for its first table, and the one that started doesn't start again.
    assert w.tick()[0] == []
    w.make(0, "2026-01-03")
    assert w.tick()[0] == ["2026-01-03"]


def test_any_starts_each_day_once():
    w = World()
    w.make(0, "2026-01-02")
    w.make(0, "2026-01-04")
    assert w.tick()[0] == ["2026-01-02", "2026-01-04"]
    assert w.tick()[0] == []
    w.make(1, "2026-01-02")
    assert w.tick()[0] == ["2026-01-02"]


def test_condition_is_checked_per_day():
    w = World(condition="a & b")
    w.make(0, "2026-01-02")
    assert w.tick()[0] == []
    w.make(1, "2026-01-02")
    assert w.tick()[0] == ["2026-01-02"]


def test_an_asset_without_partitions_counts_for_every_day():
    w = World(parts=(DAYS, None), require_all=True)
    w.make(0, "2026-01-02")
    assert w.tick()[0] == []
    w.make(1)
    assert w.tick()[0] == ["2026-01-02"]


def test_says_why_it_cant_start():
    w = World(parts=(None, None))
    w.make(0)
    assert "no telling which partition" in w.tick()[1].skip_message
    w = World(job_parts=dg.StaticPartitionsDefinition(["x"]))
    w.make(0, "2026-01-02")
    assert "no partition 2026-01-02" in w.tick()[1].skip_message


def test_a_job_without_partitions_starts_as_before():
    w = World(job_parts=None)
    w.make(0, "2026-01-02")
    assert w.tick()[0] == [None]
