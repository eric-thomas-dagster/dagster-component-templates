"""Event Hubs: rows go out under their own partition key, and a run goes on where the last one stopped."""
import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import dagster as dg
import pandas as pd
import pytest
import sqlalchemy as sa

ROOT = Path(__file__).resolve().parent.parent


def _component(path, **attributes):
    spec = importlib.util.spec_from_file_location(path.replace("/", "_"), ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    cls = next(c for c in vars(module).values() if isinstance(c, type) and issubclass(c, dg.Component) and c.__module__ == module.__name__)
    return cls(connection_string_env_var="HUB", **attributes).build_defs(None).assets


@pytest.fixture
def hub(monkeypatch):
    """A hub with two partitions; `sent` are the batches put in it."""
    partitions, sent = {"0": [], "1": []}, []

    class Batch(list):
        def __init__(self, key):
            self.key = key

        def add(self, event):
            self.append(event)

    class Client:
        @classmethod
        def from_connection_string(cls, *_, **__):
            return cls()

        __enter__ = lambda self: self
        __exit__ = lambda self, *_: None
        create_batch = lambda self, partition_key=None: Batch(partition_key)
        send_batch = lambda self, batch: sent.append((batch.key, [json.loads(e) for e in batch]))
        get_partition_ids = lambda self: list(partitions)
        get_partition_properties = lambda self, p: {"last_enqueued_sequence_number": len(partitions[p]) - 1}

        def receive_batch(self, on_event_batch, partition_id, starting_position, starting_position_inclusive=False, max_batch_size=300, **_):
            self.open, at = True, -1 if starting_position == "-1" else starting_position - bool(starting_position_inclusive)
            while self.open:
                found = [SimpleNamespace(body_as_str=lambda t=t: t, sequence_number=n) for n, t in enumerate(partitions[partition_id]) if n > at][:max_batch_size]
                at = found[-1].sequence_number if found else at
                on_event_batch(SimpleNamespace(partition_id=partition_id), found)

        def close(self):
            self.open = False

    azure, module = ModuleType("azure"), ModuleType("azure.eventhub")
    module.EventHubConsumerClient = module.EventHubProducerClient = Client
    module.EventData = lambda text: text
    azure.eventhub = module
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.eventhub", module)
    monkeypatch.setenv("HUB", "x")
    return SimpleNamespace(partitions=partitions, sent=sent)


def test_rows_go_out_under_their_own_key_and_empty_cells_as_null(hub):
    @dg.asset
    def up():
        return pd.DataFrame({"id": range(5), "who": ["a", "b", "a", "b", "a"], "price": [1.5, None, 1.5, None, 1.5]})

    [sink] = _component("assets/sinks/dataframe_to_eventhub", asset_name="w", upstream_asset_key="up", eventhub_name="h", partition_key_column="who", batch_size=2)
    assert dg.materialize([up, sink]).success
    assert [(key, [r["id"] for r in rows]) for key, rows in hub.sent] == [("a", [0, 2]), ("a", [4]), ("b", [1, 3])]
    assert hub.sent[-1][1][0]["price"] is None


def test_a_run_goes_on_where_the_last_one_stopped(hub, tmp_path):
    url = f"sqlite:///{tmp_path / 'x.db'}"
    [reader] = _component("assets/ingestion/eventhubs_to_database_asset", asset_name="r", eventhub_name="h", database_url=url, table_name="t", max_events=3)
    add = lambda p, *ids: hub.partitions[p].extend(json.dumps({"id": i}) for i in ids)
    add("0", 1, 2)
    add("1", 3, 4, 5)
    with dg.DagsterInstance.ephemeral() as instance:
        for _ in range(3):
            assert dg.materialize([reader], instance=instance).success
        add("0", 6)
        assert dg.materialize([reader], instance=instance).success
        assert sorted(pd.read_sql("select id from t", sa.create_engine(url))["id"]) == [1, 2, 3, 4, 5, 6]
        hub.partitions["1"][:] = [json.dumps({"id": 7})]  # the hub was made anew
        assert dg.materialize([reader], instance=instance).success
        assert sorted(pd.read_sql("select id from t", sa.create_engine(url))["id"]) == [1, 2, 3, 4, 5, 6, 7]
