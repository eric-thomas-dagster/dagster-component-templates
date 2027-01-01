"""Faults found by running components against Azurite and the AWS Emulator, kept from coming back."""
import importlib.util
import sys
import types
from decimal import Decimal
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


def _module(path):
    spec = importlib.util.spec_from_file_location("emulator_" + path.replace("/", "_"), ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _boto3(monkeypatch, **made):
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(
        client=lambda *a, **k: types.SimpleNamespace(**made), resource=lambda *a, **k: types.SimpleNamespace(**made)))


def _run(defs, df):
    @dg.asset
    def up():
        return df

    return dg.materialize([up, *defs.assets], raise_on_error=False)


@pytest.mark.parametrize("service, address", [("table", "endpoint"), ("queue", "account_url"), ("blob", "account_url")])
def test_one_azure_connection_reaches_every_service(service, address):
    got = {}
    connection = _module("resources/adls_resource").AdlsResource(storage_account_name="shop", sas_token="sv=1")
    try:
        connection._connect(lambda **k: got.update(k), service)
    except ImportError:
        pytest.skip("needs azure-core")
    assert got[address] == f"https://shop.{service}.core.windows.net"


def _publish(monkeypatch, refuse):
    def publish_batch(TopicArn, PublishBatchRequestEntries):
        if any(refuse in str(e) for e in PublishBatchRequestEntries):
            raise RuntimeError("An error occurred (InvalidParameter) when calling the PublishBatch operation")
        return {"Successful": [{"Id": e["Id"], "MessageId": "m"} for e in PublishBatchRequestEntries], "Failed": []}

    _boto3(monkeypatch, publish_batch=publish_batch)
    module = _module("assets/sinks/sns_publish_asset")
    component = next(v for v in vars(module).values() if isinstance(v, type) and issubclass(v, dg.Component) and v.__module__ == module.__name__)
    return component(asset_name="w", upstream_asset_key="up", topic_arn="arn:t", aws_region="us-east-1").build_defs(None)


def test_sns_sends_the_rest_when_one_message_is_refused(monkeypatch):
    result = _run(_publish(monkeypatch, "bad"), pd.DataFrame({"city": ["a", "bad", "c"]}))
    assert result.success and result.asset_materializations_for_node("w")[0].metadata["messages_sent"].value == 2


def test_sns_fails_when_nothing_was_sent(monkeypatch):
    assert not _run(_publish(monkeypatch, "city"), pd.DataFrame({"city": ["a", "b"]})).success


def test_a_folder_is_copied_without_a_wildcard():
    module = _module("assets/infrastructure/object_store_copy_asset")
    folder = module.ObjectStoreCopyAssetComponent(asset_name="a", source_url="s3://b/in/", dest_url="s3://b/out/")
    assert folder.wildcard == "*" and folder.recursive
    assert module.ObjectStoreCopyAssetComponent(asset_name="a", source_url="s3://b/in/a.csv", dest_url="s3://b/out/").wildcard is None


def test_kinesis_latest_remembers_where_it_started(monkeypatch):
    asked = []

    class Client:
        def get_paginator(self, name):
            return types.SimpleNamespace(paginate=lambda **k: [{"Shards": [{"ShardId": "s-0"}]}])

        def list_shards(self, **k):
            return {"Shards": [{"ShardId": "s-0"}]}

        def describe_stream(self, **k):
            return {"StreamDescription": {"Shards": [{"ShardId": "s-0"}], "HasMoreShards": False, "StreamStatus": "ACTIVE"}}

        def get_shard_iterator(self, **k):
            asked.append(k)
            return {"ShardIterator": "i"}

        def get_records(self, **k):
            return {"Records": [], "MillisBehindLatest": 0}

    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda *a, **k: Client()))
    module = _module("sensors/kinesis_monitor")
    component = next(v for v in vars(module).values() if isinstance(v, type) and issubclass(v, dg.Component) and v.__module__ == module.__name__)
    (sensor,) = component(sensor_name="s", stream_name="k", job_name="j", region_name="us-east-1").build_defs(None).sensors
    with dg.instance_for_test() as instance:
        first = sensor(dg.build_sensor_context(instance=instance))
        sensor(dg.build_sensor_context(instance=instance, cursor=first.cursor))
    assert [k["ShardIteratorType"] for k in asked] == ["AT_TIMESTAMP"] * 2
    assert asked[0]["Timestamp"] == asked[1]["Timestamp"]


def test_dynamodb_takes_dates_and_gives_plain_numbers(monkeypatch):
    kept = []

    class Table:
        def batch_writer(self, **k):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def put_item(self, Item):
            kept.append(Item)

        def scan(self, **k):
            return {"Items": [{"id": Decimal("1"), "price": Decimal("1.5"), "tags": [Decimal("2")]}]}

    _boto3(monkeypatch, Table=lambda name: Table())
    writer = _module("assets/sinks/dynamodb_writer")
    component = next(v for v in vars(writer).values() if isinstance(v, type) and issubclass(v, dg.Component) and v.__module__ == writer.__name__)
    df = pd.DataFrame({"id": [1], "at": [pd.Timestamp("2026-01-02")], "price": [1.5], "none": [float("nan")]})
    assert _run(component(asset_name="w", upstream_asset_key="up", table="t", aws_region="us-east-1").build_defs(None), df).success
    assert kept[0]["at"] == "2026-01-02T00:00:00" and kept[0]["price"] == Decimal("1.5") and not kept[0].get("none")
    reader = _module("assets/sources/dynamodb_reader")
    component = next(v for v in vars(reader).values() if isinstance(v, type) and issubclass(v, dg.Component) and v.__module__ == reader.__name__)
    result = dg.materialize(list(component(asset_name="r", table_name="t", aws_region="us-east-1").build_defs(None).assets))
    assert result.output_for_node("r").to_dict("records") == [{"id": 1, "price": 1.5, "tags": [2]}]


def test_logs_query_asks_for_the_last_minutes_in_any_time_zone():
    """utcnow().timestamp() is hours off on a machine that isn't on UTC."""
    for path in ("assets/sources/aws_cloudwatch_logs_insights_query", "assets/sources/dataframe_from_prometheus", "integrations/aws_sagemaker"):
        assert "utcnow()" not in (ROOT / path / "component.py").read_text(encoding="utf-8")
