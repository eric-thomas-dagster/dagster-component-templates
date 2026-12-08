"""Committed tests for DynamodbReaderComponent's backfill_policy retrofit, and the
filter_expression field fix: it was declared (described as a boto3 conditions DSL
expression string, e.g. 'Attr("status").eq("active")') but never evaluated or passed to
table.scan() at all -- a silently dead field on every real scan."""
import dagster as dg

from .conftest import load_component_module

mod = load_component_module()
DynamodbReaderComponent = mod.DynamodbReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="dynamo_orders", table_name="orders",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return DynamodbReaderComponent(**attrs)


def test_single_run_backfill_policy_wired():
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired():
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=5
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=5)


class _FakeTable:
    def __init__(self):
        self.scan_kwargs = None

    def scan(self, **kwargs):
        self.scan_kwargs = kwargs
        return {"Items": [{"id": "1"}]}


class _FakeDynamoDBResource:
    def __init__(self, **kwargs):
        self.table = _FakeTable()

    def Table(self, name):
        return self.table


def test_filter_expression_evaluated_and_passed_to_scan_with_partition_token(monkeypatch):
    import boto3

    resource = _FakeDynamoDBResource()
    monkeypatch.setattr(boto3, "resource", lambda service, **kw: resource)

    comp = _component(filter_expression='Attr("event_date").eq("{partition_date}")')
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-05")
    assert result.success

    from boto3.dynamodb.conditions import Attr

    assert resource.table.scan_kwargs["FilterExpression"] == Attr("event_date").eq("2026-01-05")
