"""Committed tests for SnsPublishAssetComponent: batching, entry-building, FIFO validation,
partial-batch-failure handling. Only the external service (boto3 SNS client) is faked; the
component runs for real under dg.materialize()."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import install_fake_boto3, load_component_module, upstream_asset


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake(monkeypatch):
    created, _fail_ids = install_fake_boto3(monkeypatch)
    return created


@pytest.fixture()
def fake_with_fail_ids(monkeypatch):
    return install_fake_boto3(monkeypatch)


def _component(mod, **kw):
    kw.setdefault("asset_name", "to_sns")
    kw.setdefault("upstream_asset_key", "orders_src")
    kw.setdefault("topic_arn", "arn:aws:sns:us-east-1:123456789012:orders")
    return mod.SnsPublishAssetComponent(**kw)


def test_publishes_one_message_per_row_as_json_body(mod, fake):
    up = upstream_asset(rows=[{"id": 1, "status": "ok"}, {"id": 2, "status": "bad"}])
    sink = _component(mod).build_defs(None).assets[0]
    result = dg.materialize([up, sink])
    assert result.success
    (client,) = fake
    assert len(client.calls) == 1
    entries = client.calls[0]["PublishBatchRequestEntries"]
    assert len(entries) == 2
    assert '"id": 1' in entries[0]["Message"] and '"status": "ok"' in entries[0]["Message"]


def test_message_column_publishes_only_that_column(mod, fake):
    up = upstream_asset(rows=[{"id": 1, "body": "hello"}, {"id": 2, "body": "world"}])
    sink = _component(mod, message_column="body").build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    messages = [e["Message"] for e in client.calls[0]["PublishBatchRequestEntries"]]
    assert messages == ["hello", "world"]


def test_attribute_columns_become_string_message_attributes(mod, fake):
    up = upstream_asset(rows=[{"id": 1, "region": "us"}, {"id": 2, "region": "eu"}])
    sink = _component(mod, attribute_columns=["region"]).build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    entries = client.calls[0]["PublishBatchRequestEntries"]
    assert entries[0]["MessageAttributes"] == {"region": {"DataType": "String", "StringValue": "us"}}
    assert entries[1]["MessageAttributes"] == {"region": {"DataType": "String", "StringValue": "eu"}}
    # dropped from the JSON body, not duplicated
    assert "region" not in entries[0]["Message"]


def test_subject_applied_to_every_entry(mod, fake):
    up = upstream_asset(rows=[{"id": 1}])
    sink = _component(mod, subject="Order update").build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    assert client.calls[0]["PublishBatchRequestEntries"][0]["Subject"] == "Order update"


def test_batches_split_at_configured_batch_size(mod, fake):
    rows = [{"id": i} for i in range(25)]
    up = upstream_asset(rows=rows)
    sink = _component(mod, batch_size=10).build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    assert len(client.calls) == 3  # 10 + 10 + 5
    assert [len(c["PublishBatchRequestEntries"]) for c in client.calls] == [10, 10, 5]


def test_batch_size_over_aws_limit_is_a_validation_error(mod):
    with pytest.raises(ValueError, match="batch_size must be between 1 and 10"):
        _component(mod, batch_size=11)


def test_batch_size_zero_is_a_validation_error(mod):
    with pytest.raises(ValueError, match="batch_size must be between 1 and 10"):
        _component(mod, batch_size=0)


def test_fifo_topic_without_message_group_id_column_is_a_validation_error(mod):
    with pytest.raises(ValueError, match="requires message_group_id_column"):
        _component(mod, topic_arn="arn:aws:sns:us-east-1:123456789012:orders.fifo")


def test_fifo_topic_with_message_group_id_column_builds_real_fifo_entries(mod, fake):
    up = upstream_asset(rows=[{"id": 1, "customer": "acme"}, {"id": 2, "customer": "acme"}])
    sink = _component(
        mod, topic_arn="arn:aws:sns:us-east-1:123456789012:orders.fifo",
        message_group_id_column="customer",
    ).build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    entries = client.calls[0]["PublishBatchRequestEntries"]
    assert all(e["MessageGroupId"] == "acme" for e in entries)
    assert "customer" not in entries[0]["Message"]  # dropped from body, not duplicated


def test_message_deduplication_id_column_is_threaded_through(mod, fake):
    up = upstream_asset(rows=[{"id": 1, "customer": "acme", "dedup": "d1"}])
    sink = _component(
        mod, topic_arn="arn:aws:sns:us-east-1:123456789012:orders.fifo",
        message_group_id_column="customer", message_deduplication_id_column="dedup",
    ).build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    assert client.calls[0]["PublishBatchRequestEntries"][0]["MessageDeduplicationId"] == "d1"


def test_partial_batch_failure_is_recorded_per_row_not_a_hard_crash(mod, fake_with_fail_ids):
    created, fail_ids = fake_with_fail_ids
    up = upstream_asset(rows=[{"id": 1}, {"id": 2}, {"id": 3}])
    sink = _component(mod).build_defs(None).assets[0]
    fail_ids.add("1")  # fail the entry at local batch index 1 (the row with id=2)

    result = dg.materialize([up, sink])
    assert result.success
    md = result.asset_materializations_for_node("to_sns")[0].metadata
    assert md["messages_sent"].value == 2
    assert md["messages_failed"].value == 1
    (client,) = created
    assert len(client.calls) == 1  # one batch covers all 3 rows (under the default batch_size=10)


def test_missing_column_raises_a_clear_error(mod, fake):
    up = upstream_asset(rows=[{"id": 1}])
    sink = _component(mod, message_column="nope").build_defs(None).assets[0]
    result = dg.materialize([up, sink], raise_on_error=False)
    assert not result.success


def test_aws_credentials_threaded_through_to_boto3_client(mod, fake, monkeypatch):
    monkeypatch.setenv("AK", "key")
    monkeypatch.setenv("SK", "secret")
    up = upstream_asset(rows=[{"id": 1}])
    sink = _component(
        mod, aws_region="eu-west-1", aws_access_key_env_var="AK", aws_secret_key_env_var="SK",
    ).build_defs(None).assets[0]
    assert dg.materialize([up, sink]).success
    (client,) = fake
    assert client.region_name == "eu-west-1"
    assert client.aws_access_key_id == "key"
    assert client.aws_secret_access_key == "secret"


def test_empty_upstream_sends_nothing(mod, fake):
    @dg.asset(name="orders_src")
    def _up() -> pd.DataFrame:
        return pd.DataFrame(columns=["id"])

    sink = _component(mod).build_defs(None).assets[0]
    result = dg.materialize([_up, sink])
    assert result.success
    (client,) = fake
    assert client.calls == []


def test_owners_asset_tags_kinds_actually_reach_the_asset(mod):
    sink = _component(
        mod, owners=["team:ops"], asset_tags={"domain": "ops"}, kinds=["aws", "sns", "python"],
    ).build_defs(None).assets[0]
    spec = next(iter(sink.specs))
    assert spec.owners == ["team:ops"]
    assert spec.tags.get("domain") == "ops"
    assert spec.kinds == {"aws", "sns", "python"}


def test_default_kinds_is_aws_sns(mod):
    sink = _component(mod).build_defs(None).assets[0]
    spec = next(iter(sink.specs))
    assert spec.kinds == {"aws", "sns"}
