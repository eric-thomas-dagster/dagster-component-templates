"""Real tests for AWSRedshiftComponent.

`_get_scheduled_query_assets` used to unconditionally return `[]` (a
placeholder -- "Redshift scheduled queries are managed via EventBridge
Scheduler... implementation would require EventBridge integration"), making
`import_scheduled_queries: true` a silent no-op. These tests cover the real
discovery (via the `events` client's ListRules/ListTargetsByRule, confirmed
against the installed botocore service model to carry a
`RedshiftDataParameters` target block -- the actual documented mechanism,
which turned out to be the classic EventBridge Rules service, not the newer
EventBridge Scheduler service a first pass assumed) and re-execution
behavior, plus an independently-found closure-capture bug shared with
`aws_sagemaker`'s fix in this same pass: `@asset`-decorated functions using
`x=x`-style loop-variable default params get a PHANTOM upstream asset
dependency from Dagster, not a plain closure.

Mocks only the unavoidable boto3 `events`/`redshift-data` client calls.
"""
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
AWSRedshiftComponent = mod.AWSRedshiftComponent


def _component(**overrides):
    attrs = dict(aws_region="us-east-1", cluster_identifier="c1", database="db1", db_user="admin")
    attrs.update(overrides)
    return AWSRedshiftComponent(**attrs)


def _events_client(rules_and_targets):
    """rules_and_targets: list of (rule_dict, [target_dict, ...])."""
    client = MagicMock()
    rule_pages = [{"Rules": [r for r, _ in rules_and_targets]}]
    client.get_paginator.side_effect = lambda op: _FakePaginator(op, rules_and_targets)
    return client


class _FakePaginator:
    def __init__(self, op_name, rules_and_targets):
        self.op_name = op_name
        self.rules_and_targets = rules_and_targets

    def paginate(self, **kwargs):
        if self.op_name == "list_rules":
            return [{"Rules": [r for r, _ in self.rules_and_targets]}]
        if self.op_name == "list_targets_by_rule":
            rule_name = kwargs.get("Rule")
            for r, targets in self.rules_and_targets:
                if r["Name"] == rule_name:
                    return [{"Targets": targets}]
            return [{"Targets": []}]
        raise AssertionError(f"unexpected paginator op: {self.op_name}")


# --------------------------------------------------------------------------
# Scheduled-query discovery
# --------------------------------------------------------------------------


def test_list_scheduled_queries_skips_event_pattern_rules():
    comp = _component()
    rules_and_targets = [
        ({"Name": "not-scheduled"}, [{"Id": "t1", "RedshiftDataParameters": {"Database": "db1", "Sql": "select 1;"}}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    assert comp._list_scheduled_queries(session) == []


def test_list_scheduled_queries_skips_targets_without_redshift_data_parameters():
    comp = _component()
    rules_and_targets = [
        ({"Name": "daily", "ScheduleExpression": "rate(1 day)"}, [{"Id": "t1", "Arn": "arn:aws:lambda:..."}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    assert comp._list_scheduled_queries(session) == []


def test_list_scheduled_queries_skips_non_matching_database():
    comp = _component(database="db1")
    rules_and_targets = [
        ({"Name": "daily", "ScheduleExpression": "rate(1 day)"},
         [{"Id": "t1", "RedshiftDataParameters": {"Database": "other_db", "Sql": "select 1;"}}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    assert comp._list_scheduled_queries(session) == []


def test_list_scheduled_queries_matches_real_shape():
    comp = _component(database="db1")
    rules_and_targets = [
        ({"Name": "daily-rollup", "ScheduleExpression": "rate(1 day)"},
         [{"Id": "t1", "RedshiftDataParameters": {"Database": "db1", "DbUser": "admin", "Sql": "CALL rollup();"}}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    result = comp._list_scheduled_queries(session)
    assert len(result) == 1
    assert result[0]["rule_name"] == "daily-rollup"
    assert result[0]["redshift_data_parameters"]["Sql"] == "CALL rollup();"


def test_list_scheduled_queries_applies_name_filters():
    comp = _component(database="db1", filter_by_name_pattern="^prod-")
    rules_and_targets = [
        ({"Name": "prod-daily", "ScheduleExpression": "rate(1 day)"},
         [{"Id": "t1", "RedshiftDataParameters": {"Database": "db1", "Sql": "select 1;"}}]),
        ({"Name": "dev-daily", "ScheduleExpression": "rate(1 day)"},
         [{"Id": "t2", "RedshiftDataParameters": {"Database": "db1", "Sql": "select 1;"}}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    result = comp._list_scheduled_queries(session)
    assert [r["rule_name"] for r in result] == ["prod-daily"]


# --------------------------------------------------------------------------
# No phantom asset-input dependencies on any of the three asset types
# --------------------------------------------------------------------------


def test_no_asset_has_phantom_input_dependencies():
    comp = _component(database="db1")
    sq = {
        "rule_name": "daily-rollup",
        "schedule_expression": "rate(1 day)",
        "target_id": "t1",
        "redshift_data_parameters": {"Database": "db1", "Sql": "select 1;"},
    }
    scheduled_asset = comp._make_scheduled_query_asset(sq, "scheduled_query_daily-rollup", [])
    proc_asset = comp._make_procedure_asset("my_proc", "procedure_my_proc", [])
    matview_asset = comp._make_matview_asset("public.my_view", "matview_my_view", [])

    for a in (scheduled_asset, proc_asset, matview_asset):
        assert a.keys_by_input_name == {}, f"{a.key} has phantom input deps: {a.keys_by_input_name}"
        assert [i.name for i in a.op.input_defs] == []


# --------------------------------------------------------------------------
# Real re-execution behavior
# --------------------------------------------------------------------------


def test_scheduled_query_asset_executes_single_sql_via_target_params():
    comp = _component(cluster_identifier="c1", database="db1", db_user="admin")
    sq = {
        "rule_name": "daily-rollup",
        "schedule_expression": "rate(1 day)",
        "target_id": "t1",
        "redshift_data_parameters": {"Database": "db1", "DbUser": "target_user", "Sql": "CALL rollup();"},
    }
    a = comp._make_scheduled_query_asset(sq, "scheduled_query_daily-rollup", [])

    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt-1"}
    client.describe_statement.return_value = {"Status": "FINISHED", "Duration": 1000000, "ResultRows": 3}

    with patch.object(AWSRedshiftComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([a])

    assert result.success
    kwargs = client.execute_statement.call_args.kwargs
    assert kwargs["Sql"] == "CALL rollup();"
    assert kwargs["DbUser"] == "target_user"  # target's own DbUser wins over component default
    assert kwargs["Database"] == "db1"
    assert kwargs["ClusterIdentifier"] == "c1"


def test_scheduled_query_asset_uses_batch_execute_for_sqls():
    comp = _component(database="db1")
    sq = {
        "rule_name": "daily-batch",
        "schedule_expression": "rate(1 day)",
        "target_id": "t1",
        "redshift_data_parameters": {"Database": "db1", "Sqls": ["select 1;", "select 2;"]},
    }
    a = comp._make_scheduled_query_asset(sq, "scheduled_query_daily-batch", [])

    client = MagicMock()
    client.batch_execute_statement.return_value = {"Id": "batch-1"}
    client.describe_statement.return_value = {"Status": "FINISHED", "Duration": 2000000, "ResultRows": 0}

    with patch.object(AWSRedshiftComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([a])

    assert result.success
    client.batch_execute_statement.assert_called_once()
    assert client.batch_execute_statement.call_args.kwargs["Sqls"] == ["select 1;", "select 2;"]
    client.execute_statement.assert_not_called()


def test_scheduled_query_asset_raises_when_target_has_no_sql():
    comp = _component(database="db1")
    sq = {
        "rule_name": "broken",
        "schedule_expression": "rate(1 day)",
        "target_id": "t1",
        "redshift_data_parameters": {"Database": "db1"},
    }
    a = comp._make_scheduled_query_asset(sq, "scheduled_query_broken", [])

    with patch.object(AWSRedshiftComponent, "_get_boto3_session"):
        with pytest.raises(Exception, match="neither Sql nor Sqls"):
            dg.materialize([a])
