"""EventGridSensorComponent against faked azure.storage.queue / azure.servicebus modules
(no live Azure): decoding (base64 / plain JSON, Event Grid and CloudEvents schemas),
subject/type filters, run_config_template, message deletion."""
import base64
import json
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module


def _blob_event(i, path, etype="Microsoft.Storage.BlobCreated", container="landing"):
    return {
        "id": f"evt-{i}",
        "eventType": etype,
        "subject": f"/blobServices/default/containers/{container}/blobs/{path}",
        "eventTime": "2026-12-12T10:00:00Z",
        "topic": "/subscriptions/x/resourceGroups/rg/providers/Microsoft.Storage/storageAccounts/acct",
        "dataVersion": "",
        "data": {"url": f"https://acct.blob.core.windows.net/{container}/{path}", "contentLength": 100 + i},
    }


def _b64(obj):
    return base64.b64encode(json.dumps(obj).encode()).decode()


class _Msg:
    def __init__(self, content):
        self.content = content


class _FakeQueueClient:
    instances: list = []
    messages: list = []

    def __init__(self, account_url=None, queue_name=None, credential=None):
        self.account_url, self.queue_name = account_url, queue_name
        self.deleted = []
        self.receive_kwargs = None
        type(self).instances.append(self)

    @classmethod
    def from_connection_string(cls, conn_str, queue_name):
        inst = cls(queue_name=queue_name)
        inst.conn_str = conn_str
        return inst

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def receive_messages(self, **kw):
        self.receive_kwargs = kw
        return list(type(self).messages)

    def delete_message(self, msg):
        self.deleted.append(msg)


class _SbMsg:
    def __init__(self, body: bytes):
        self.body = iter([body])


class _FakeReceiver:
    def __init__(self, msgs):
        self.msgs, self.completed, self.abandoned = msgs, [], []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def receive_messages(self, max_message_count, max_wait_time):
        return list(self.msgs)

    def complete_message(self, m):
        self.completed.append(m)

    def abandon_message(self, m):
        self.abandoned.append(m)


class _FakeSbClient:
    receiver = None
    calls: list = []

    @classmethod
    def from_connection_string(cls, conn_str):
        return cls()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def get_queue_receiver(self, queue_name):
        type(self).calls.append(("queue", queue_name))
        return type(self).receiver

    def get_subscription_receiver(self, topic_name, subscription_name):
        type(self).calls.append(("sub", topic_name, subscription_name))
        return type(self).receiver


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


@pytest.fixture()
def fake_azure(monkeypatch):
    _FakeQueueClient.instances, _FakeQueueClient.messages = [], []
    _FakeSbClient.receiver, _FakeSbClient.calls = None, []
    azure = sys.modules.get("azure") or types.ModuleType("azure")
    storage = sys.modules.get("azure.storage") or types.ModuleType("azure.storage")
    queue = types.ModuleType("azure.storage.queue")
    queue.QueueClient = _FakeQueueClient
    sb = types.ModuleType("azure.servicebus")
    sb.ServiceBusClient = _FakeSbClient
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.storage", storage)
    monkeypatch.setitem(sys.modules, "azure.storage.queue", queue)
    monkeypatch.setitem(sys.modules, "azure.servicebus", sb)
    monkeypatch.setenv("FAKE_AZ_CONN", "UseDevelopmentStorage=true")


def _tick(mod, instance, **kw):
    base = dict(sensor_name="eg", job_name="ingest_job", connection_string_env_var="FAKE_AZ_CONN")
    base.update(kw)
    comp = mod.EventGridSensorComponent(**base)
    s = list(comp.build_defs(None).sensors)[0]
    return s(dg.build_sensor_context(instance=instance))


def test_storage_queue_filters_and_template(mod, instance, fake_azure):
    keep = _Msg(_b64(_blob_event(1, "2026/orders.csv")))
    wrong_type = _Msg(_b64(_blob_event(2, "x.csv", etype="Microsoft.Storage.BlobDeleted")))
    wrong_suffix = _Msg(_b64(_blob_event(3, "x.json")))
    wrong_container = _Msg(_b64(_blob_event(4, "y.csv", container="other")))
    _FakeQueueClient.messages = [keep, wrong_type, wrong_suffix, wrong_container]
    res = _tick(
        mod, instance, queue_name="eg-events",
        event_types=["Microsoft.Storage.BlobCreated"],
        subject_begins_with="/blobServices/default/containers/landing/blobs/",
        subject_ends_with=".csv",
        run_config_template={"ops": {"ingest": {"config": {
            "url": "{data.url}", "name": "{file_name}", "size": "{data.contentLength}",
            "where": "{container}:{blob_path}", "kind": "{event_type}",
        }}}},
    )
    assert len(res.run_requests) == 1
    rr = res.run_requests[0]
    assert rr.run_key == "evt-1"
    assert rr.run_config == {"ops": {"ingest": {"config": {
        "url": "https://acct.blob.core.windows.net/landing/2026/orders.csv",
        "name": "orders.csv", "size": 101, "where": "landing:2026/orders.csv",
        "kind": "Microsoft.Storage.BlobCreated",
    }}}}
    client = _FakeQueueClient.instances[0]
    assert client.queue_name == "eg-events"
    # delete_unmatched default: every message removed (matched or filtered out).
    assert len(client.deleted) == 4


def test_delete_unmatched_false_keeps_filtered_messages(mod, instance, fake_azure):
    keep = _Msg(_b64(_blob_event(1, "a.csv")))
    other = _Msg(_b64(_blob_event(2, "a.json")))
    _FakeQueueClient.messages = [keep, other]
    res = _tick(mod, instance, queue_name="q", subject_ends_with=".csv", delete_unmatched=False)
    assert [r.run_key for r in res.run_requests] == ["evt-1"]
    assert _FakeQueueClient.instances[0].deleted == [keep]


def test_plain_json_array_and_cloudevents_schema(mod, instance, fake_azure):
    cloud = {
        "specversion": "1.0", "id": "ce-1", "type": "Contoso.Items.ItemReceived",
        "source": "/contoso/items", "subject": "items/42", "time": "2026-12-12T11:00:00Z",
        "data": {"itemId": 42},
    }
    _FakeQueueClient.messages = [_Msg(json.dumps([cloud, _blob_event(5, "z.csv")]))]
    res = _tick(mod, instance, queue_name="q", event_types=["Contoso.*"], target_op_name="load")
    assert len(res.run_requests) == 1
    cfg = res.run_requests[0].run_config["ops"]["load"]["config"]
    assert cfg["id"] == "ce-1" and cfg["event_type"] == "Contoso.Items.ItemReceived"
    assert cfg["topic"] == "/contoso/items" and cfg["data"] == {"itemId": 42}


def test_subject_pattern_and_validation_event_ignored(mod, instance, fake_azure):
    validation = {"id": "v", "eventType": "Microsoft.EventGrid.SubscriptionValidationEvent",
                  "subject": "", "data": {"validationCode": "abc"}}
    _FakeQueueClient.messages = [
        _Msg(_b64(validation)),
        _Msg(_b64(_blob_event(1, "2026/12/a.csv"))),
        _Msg(_b64(_blob_event(2, "misc/a.csv"))),
        _Msg("not json at all"),
    ]
    res = _tick(mod, instance, queue_name="q", subject_pattern=r"/blobs/\d{4}/")
    assert [r.run_key for r in res.run_requests] == ["evt-1"]


def test_service_bus_subscription_completes_matches(mod, instance, fake_azure):
    m1 = _SbMsg(json.dumps(_blob_event(1, "a.csv")).encode())
    m2 = _SbMsg(json.dumps(_blob_event(2, "a.txt")).encode())
    _FakeSbClient.receiver = _FakeReceiver([m1, m2])
    res = _tick(
        mod, instance, source="service_bus", topic_name="t", subscription_name="s",
        subject_ends_with=".csv", delete_unmatched=False,
    )
    assert [r.run_key for r in res.run_requests] == ["evt-1"]
    assert json.loads(res.run_requests[0].tags["sensor/event"])["subject"].endswith("a.csv")
    assert _FakeSbClient.calls == [("sub", "t", "s")]
    assert _FakeSbClient.receiver.completed == [m1]
    assert _FakeSbClient.receiver.abandoned == [m2]


def test_no_events_skips(mod, instance, fake_azure):
    res = _tick(mod, instance, queue_name="q")
    assert res.run_requests == [] and "No matching" in str(res.skip_reason)


def test_missing_sdk_skips_with_message(mod, instance, monkeypatch):
    monkeypatch.setitem(sys.modules, "azure.storage.queue", None)
    monkeypatch.setenv("FAKE_AZ_CONN", "x")
    res = _tick(mod, instance, queue_name="q")
    assert "pip install azure-storage-queue" in str(res.skip_reason)


def test_config_validation(mod):
    with pytest.raises(Exception, match="needs queue_name"):
        mod.EventGridSensorComponent(sensor_name="a", job_name="j", storage_account_name="s")
    with pytest.raises(Exception, match="topic_name"):
        mod.EventGridSensorComponent(
            sensor_name="a", job_name="j", source="service_bus", fully_qualified_namespace="n",
        )
    with pytest.raises(Exception, match="regular expression"):
        mod.EventGridSensorComponent(
            sensor_name="a", job_name="j", queue_name="q", storage_account_name="s", subject_pattern="(",
        )
