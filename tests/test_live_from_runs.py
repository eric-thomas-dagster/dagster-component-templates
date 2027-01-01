"""tools/live_from_runs.py: only what Dagster recorded as done counts as live."""
import importlib.util
import sqlite3
from pathlib import Path

import dagster as dg
import yaml

spec = importlib.util.spec_from_file_location("live_from_runs", Path(__file__).parent.parent / "tools" / "live_from_runs.py")
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)
TYPES = {"OneComponent": "one", "TwoComponent": "two", "WatchComponent": "watch", "CheckComponent": "check"}


def _step(root, name, kind, **settings):
    (root / "defs" / name).mkdir(parents=True)
    (root / "defs" / name / "defs.yaml").write_text(yaml.safe_dump({"type": f"x.{kind}", "attributes": settings}), encoding="utf-8")


def test_reads_dagsters_own_history(tmp_path):
    @dg.asset
    def orders(): ...

    @dg.asset
    def broken():
        raise ValueError

    (tmp_path / "home").mkdir()
    with dg.DagsterInstance.local_temp(str(tmp_path / "home")) as instance:
        dg.materialize([orders], instance=instance, tags={"dagster/sensor_name": "new_files"})
        dg.materialize([broken], instance=instance, tags={"dagster/sensor_name": "never"}, raise_on_error=False)
    made, started = tool.history(tmp_path)
    assert list(made) == ["orders"] and list(started) == ["new_files"]
    _step(tmp_path, "a", "OneComponent", asset_name="orders")
    _step(tmp_path, "b", "TwoComponent", asset_name="broken")
    _step(tmp_path, "c", "WatchComponent", sensor_name="new_files")
    _step(tmp_path, "d", "CheckComponent", asset_key="orders")
    assert set(tool.proven(tmp_path, made, started, TYPES)) == {"one", "watch"}


def test_a_stand_in_proves_nothing(tmp_path):
    _step(tmp_path, "a", "OneComponent", asset_name="orders", url="http://127.0.0.1:9000")
    assert tool.proven(tmp_path, {"orders": "2026-12-31"}, {}, TYPES) == {}


def test_nothing_is_lowered_and_dates_only_go_forward():
    cs = [{"id": "one", "validation": {"level": "code"}}, {"id": "two", "validation": {"level": "live", "evidence": "a", "last_validated": "2026-05-01"}},
          {"id": "three", "validation": {"level": "live", "last_validated": "2027-05-01"}}, {"id": "four"}]
    assert tool.mark(cs, {"one": "2026-12-31", "two": "2026-12-31", "three": "2026-12-31"}, "ran") == ["one"]
    assert cs[0]["validation"] == {"level": "live", "evidence": "ran", "last_validated": "2026-12-31"}
    assert cs[1]["validation"] == {"level": "live", "evidence": "a", "last_validated": "2026-12-31"}
    assert cs[2]["validation"]["last_validated"] == "2027-05-01" and "validation" not in cs[3]


def test_an_unreadable_history_is_no_history(tmp_path):
    (tmp_path / "home/history/runs").mkdir(parents=True)
    (tmp_path / "home/history/runs/x.db").write_bytes(b"no")
    sqlite3.connect(tmp_path / "home/history/runs.db").close()
    assert tool.history(tmp_path) == ({}, {})
