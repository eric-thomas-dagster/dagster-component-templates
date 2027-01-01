"""The message queue component against queues in memory: nothing is lost, and each message goes to one place."""
import importlib.util
import json
import sys
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest
import sqlalchemy as sa

HERE = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("message_queue_component", HERE / "component.py")
mq = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = mq
spec.loader.exec_module(mq)


class FakeQueue:
    ready, held, made = [], [], False

    def __init__(self, component, connection):
        pass

    def waiting(self):
        return len(self.ready)

    def receive(self, most, hide_seconds):
        for _ in range(most):
            if not self.ready:
                return
            text = self.ready.pop(0)
            self.held.append(text)
            yield mq._Message(f"id-{text}", text, text)

    def remove(self, messages):
        for m in messages:
            self.held.remove(m.handle)

    def give_back(self, messages):
        self.ready.extend(m.handle for m in messages)
        self.held.clear()

    def create(self):
        type(self).made = True

    def send(self, texts):
        self.ready.extend(texts)

    def close(self):
        pass


@pytest.fixture(autouse=True)
def queue(monkeypatch):
    FakeQueue.ready, FakeQueue.held, FakeQueue.made = [], [], False
    monkeypatch.setitem(mq._SERVICES, "sqs", FakeQueue)
    return FakeQueue


def _defs(**settings):
    return mq.MessageQueueComponent(service="sqs", queue_name="orders", **settings).build_defs(None)


def _look(defs, instance=None):
    with dg.instance_for_test() as own:
        (sensor,) = defs.sensors
        return sensor(dg.build_sensor_context(instance=instance or own))


def test_messages_are_saved_and_then_leave_the_queue(queue, tmp_path, monkeypatch):
    monkeypatch.setenv("DB", f"sqlite:///{(tmp_path / 'a.db').as_posix()}")
    queue.ready = ['{"id": 1}', '[{"id": 2}, {"id": 3}]', "plain text"]
    defs = _defs(action="save_to_table", table_name="t", database_url_env_var="DB")
    assert _look(defs).run_requests[0].asset_selection == [dg.AssetKey("t")]
    assert dg.materialize(list(defs.assets)).success
    got = pd.read_sql("select * from t", sa.create_engine(f"sqlite:///{(tmp_path / 'a.db').as_posix()}"))
    assert len(got) == 4 and got["message"].tolist()[-1] == "plain text" and not queue.ready and not queue.held
    assert "waiting" in _look(defs).skip_reason.skip_message


def test_messages_go_back_when_saving_fails(queue, tmp_path, monkeypatch):
    monkeypatch.setenv("DB", f"sqlite:///{(tmp_path / 'no' / 'a.db').as_posix()}")
    queue.ready = ['{"id": 1}', '{"id": 2}']
    assert not dg.materialize(list(_defs(action="save_to_table", table_name="t", database_url_env_var="DB").assets), raise_on_error=False).success
    assert len(queue.ready) == 2


def test_no_second_run_while_one_is_going(queue, monkeypatch):
    queue.ready = ["{}"]
    defs = _defs(action="save_to_table", table_name="t", database_url_env_var="DB")
    with dg.instance_for_test() as instance:
        instance.create_run_for_job(dg.job(name="j")(lambda: None), tags={"message_queue": "orders_messages"}, status=dg.DagsterRunStatus.STARTED)
        assert "still going" in _look(defs, instance).skip_reason.skip_message


def test_one_run_per_message(queue):
    queue.ready = ['{"id": 1}', "hello"]
    first, second = _look(_defs(action="start_runs", job_name="j")).run_requests
    assert json.loads(first.tags["sensor/event"])["body"] == '{"id": 1}' and first.run_config == {} and not queue.held
    queue.ready = ["hello"]
    (run,) = _look(_defs(action="start_runs", asset_keys=["agent/a"])).run_requests
    assert run.tags["agentic/input"] == "hello" and run.asset_selection == [dg.AssetKey(["agent", "a"])]


@pytest.mark.parametrize("partition, settings, ids", [
    ("2026-01-02", {"partition_type": "daily", "partition_start": "2026-01-01", "partition_date_column": "at"}, [1, 2]),
    ("2026-01-02-23:00", {"partition_type": "hourly", "partition_start": "2026-01-01-00:00", "partition_date_column": "at"}, [2]),
    ("north", {"partition_type": "static", "partition_values": "north,south", "partition_static_column": "region"}, [0, 3]),
    (None, {}, [0, 1, 2, 3]),
])
def test_only_the_rows_of_the_partition_are_sent(queue, partition, settings, ids):
    @dg.asset
    def rows():
        return pd.DataFrame({
            "id": range(4), "region": ["north", "south", "south", "north"],
            "at": pd.to_datetime(["2026-01-01 05:00", "2026-01-02 00:00", "2026-01-02 23:59", "2026-01-03 00:00"]),
        })

    defs = _defs(action="send_rows", upstream_asset_key="rows", **settings)
    assert dg.materialize([rows, *defs.assets], partition_key=partition).success
    assert [json.loads(t)["id"] for t in queue.ready] == ids and queue.made


@pytest.mark.parametrize("settings, says", [
    ({}, "action"),
    ({"action": "send_rows"}, "needs upstream_asset_key"),
    ({"action": "start_runs", "job_name": "j", "asset_keys": ["a"]}, "not both"),
    ({"action": "start_runs", "job_name": "j", "table_name": "t", "database_url_env_var": "DB"}, "does not go with"),
    ({"action": "save_to_table", "table_name": "t"}, "needs a database"),
])
def test_settings_that_do_not_fit_are_refused(settings, says):
    with pytest.raises(Exception, match=says):
        _defs(**settings)


def test_base64_json_is_unpacked():
    assert mq._unpacked("eyJhIjogMX0=") == '{"a": 1}' and mq._unpacked("test") == "test" and mq._unpacked('{"a": 1}') == '{"a": 1}'
