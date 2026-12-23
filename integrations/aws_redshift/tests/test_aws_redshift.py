"""Real tests for AWSRedshiftComponent.

Covers both the pre-existing scheduled-query behavior (discovery via the
`events` client's ListRules/ListTargetsByRule, confirmed against the
installed botocore service model to carry a `RedshiftDataParameters` target
block; re-execution; the closure-capture-vs-phantom-input-dependency fix)
AND the gaps confirmed in a customer demo report that motivated converting
this component to StateBackedComponent:

  1. build_defs used to query pg_proc/pg_matviews LIVE at every code-location
     load. Discovery now happens once in write_state_to_path and is cached
     (same pattern as sql_server_stored_procedure_workspace).
  2. Procedure/matview assets had no partitions_def. Now share the same
     partition_type/partition_start/... fields as every other partitioned
     workspace component in this registry.
  3. `CALL schema.proc()` was always zero-argument. Now
     procedures_by_name[...].params binds named Redshift Data API
     Parameters (never string-interpolated), with {partition_key}/{run_id}
     substitution.
  4. asset_overrides only supported `depends_on`. procedures_by_name /
     matviews_by_name now support the full AssetSpec override shape
     (key/group_name/description/deps/metadata/tags/kinds/owners) --
     asset_overrides is kept, but scoped to scheduled-query assets only
     (unchanged, not asked to change by this fix).
  5. New: asset_checks_by_name -- a SQL query returning a violation count,
     run via the Redshift Data API, wrapped as a blocking/non-blocking
     AssetCheckResult.

Mocks only the unavoidable boto3 `events`/`redshift-data` client calls;
`demo_mode=True` exercises the real write_state_to_path/build_defs_from_state
path with zero AWS calls, same convention as this registry's other
StateBackedComponent workspace components.
"""
import json
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
AWSRedshiftComponent = mod.AWSRedshiftComponent


def _component(**overrides):
    attrs = dict(aws_region="us-east-1", cluster_identifier="c1", database="db1", db_user="admin", demo_mode=True)
    attrs.update(overrides)
    return AWSRedshiftComponent(**attrs)


def _write_state(tmp_path, state: dict):
    p = tmp_path / "state.json"
    p.write_text(json.dumps(state), encoding="utf-8")
    return p


def _events_client(rules_and_targets):
    """rules_and_targets: list of (rule_dict, [target_dict, ...])."""
    client = MagicMock()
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
# Scheduled-query discovery (unchanged logic/signature)
# --------------------------------------------------------------------------


def test_list_scheduled_queries_skips_event_pattern_rules():
    comp = _component(demo_mode=False)
    rules_and_targets = [
        ({"Name": "not-scheduled"}, [{"Id": "t1", "RedshiftDataParameters": {"Database": "db1", "Sql": "select 1;"}}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    assert comp._list_scheduled_queries(session) == []


def test_list_scheduled_queries_skips_targets_without_redshift_data_parameters():
    comp = _component(demo_mode=False)
    rules_and_targets = [
        ({"Name": "daily", "ScheduleExpression": "rate(1 day)"}, [{"Id": "t1", "Arn": "arn:aws:lambda:..."}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    assert comp._list_scheduled_queries(session) == []


def test_list_scheduled_queries_skips_non_matching_database():
    comp = _component(demo_mode=False, database="db1")
    rules_and_targets = [
        ({"Name": "daily", "ScheduleExpression": "rate(1 day)"},
         [{"Id": "t1", "RedshiftDataParameters": {"Database": "other_db", "Sql": "select 1;"}}]),
    ]
    session = MagicMock()
    session.client.return_value = _events_client(rules_and_targets)
    assert comp._list_scheduled_queries(session) == []


def test_list_scheduled_queries_matches_real_shape():
    comp = _component(demo_mode=False, database="db1")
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
    comp = _component(demo_mode=False, database="db1", filter_by_name_pattern="^prod-")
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
    comp = _component(demo_mode=False, database="db1")
    sq = {
        "rule_name": "daily-rollup", "schedule_expression": "rate(1 day)", "target_id": "t1",
        "redshift_data_parameters": {"Database": "db1", "Sql": "select 1;"},
    }
    scheduled_asset = comp._make_scheduled_query_asset(sq, "scheduled_query_daily-rollup", [])
    proc_spec = comp._procedure_spec("my_proc", None)
    proc_asset = comp._make_procedure_asset(proc_spec, "my_proc")
    matview_spec = comp._matview_spec("public.my_view", None)
    matview_asset = comp._make_matview_asset(matview_spec, "public.my_view")

    for a in (scheduled_asset, proc_asset, matview_asset):
        assert a.keys_by_input_name == {}, f"{a.key} has phantom input deps: {a.keys_by_input_name}"
        assert [i.name for i in a.op.input_defs] == []


# --------------------------------------------------------------------------
# Real re-execution behavior (scheduled queries -- unchanged)
# --------------------------------------------------------------------------


def test_scheduled_query_asset_executes_single_sql_via_target_params():
    comp = _component(demo_mode=False, cluster_identifier="c1", database="db1", db_user="admin")
    sq = {
        "rule_name": "daily-rollup", "schedule_expression": "rate(1 day)", "target_id": "t1",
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
    assert kwargs["DbUser"] == "target_user"
    assert kwargs["Database"] == "db1"
    assert kwargs["ClusterIdentifier"] == "c1"


def test_scheduled_query_asset_uses_batch_execute_for_sqls():
    comp = _component(demo_mode=False, database="db1")
    sq = {
        "rule_name": "daily-batch", "schedule_expression": "rate(1 day)", "target_id": "t1",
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
    comp = _component(demo_mode=False, database="db1")
    sq = {
        "rule_name": "broken", "schedule_expression": "rate(1 day)", "target_id": "t1",
        "redshift_data_parameters": {"Database": "db1"},
    }
    a = comp._make_scheduled_query_asset(sq, "scheduled_query_broken", [])

    with patch.object(AWSRedshiftComponent, "_get_boto3_session"):
        with pytest.raises(Exception, match="neither Sql nor Sqls"):
            dg.materialize([a])


# --------------------------------------------------------------------------
# StateBackedComponent: discovery moved out of build-time, demo_mode shape
# --------------------------------------------------------------------------


def test_demo_mode_write_state_to_path_caches_a_synthetic_catalog(tmp_path):
    comp = _component()
    state_path = tmp_path / "state.json"
    comp.write_state_to_path(state_path)
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["procedures"] == ["load_silver_claims"]
    assert state["matviews"] == ["public.customer_summary"]
    assert state["scheduled_queries"] == []


def test_write_state_to_path_falls_back_to_empty_state_on_error(tmp_path, monkeypatch):
    comp = _component(demo_mode=False)

    def boom(*a, **k):
        raise Exception("cluster unreachable")

    monkeypatch.setattr(comp, "_get_boto3_session", boom)
    state_path = tmp_path / "state.json"
    comp.write_state_to_path(state_path)  # must not raise
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state == {"procedures": [], "matviews": [], "scheduled_queries": []}


def test_build_defs_from_state_with_missing_state_returns_empty_defs(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, tmp_path / "does-not-exist.json")
    assert list(defs.resolve_all_asset_specs()) == []


def test_build_defs_from_state_builds_procedure_and_matview_assets(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "procedures": ["load_silver_claims"], "matviews": ["public.customer_summary"], "scheduled_queries": [],
    }))
    keys = {s.key for s in defs.resolve_all_asset_specs()}
    assert dg.AssetKey(["procedure_load_silver_claims"]) in keys
    assert dg.AssetKey(["matview_customer_summary"]) in keys


def test_demo_mode_procedure_and_matview_materialize_without_error(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "procedures": ["load_silver_claims"], "matviews": ["public.customer_summary"], "scheduled_queries": [],
    }))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success
    assert len(result.get_asset_materialization_events()) == 2


# --------------------------------------------------------------------------
# procedures_by_name / matviews_by_name overrides
# --------------------------------------------------------------------------


def test_procedures_by_name_overrides_key_group_tags_owners_kinds(tmp_path):
    comp = _component(procedures_by_name={
        "load_silver_claims": {
            "key": "silver/claims", "group_name": "silver", "tags": {"tier": "gold"},
            "owners": ["team:data"], "kinds": ["redshift", "procedure"],
        },
    })
    spec = comp._procedure_spec("load_silver_claims", None)
    assert spec.key == dg.AssetKey(["silver", "claims"])
    assert spec.group_name == "silver"
    assert spec.tags.get("tier") == "gold"
    assert spec.owners == ["team:data"]
    assert spec.kinds == {"redshift", "procedure"}


def test_matviews_by_name_overrides_key_and_deps():
    comp = _component(matviews_by_name={
        "customer_summary": {"key": "marts/customer_summary", "deps": ["silver/customers"]},
    })
    spec = comp._matview_spec("public.customer_summary", None)
    assert spec.key == dg.AssetKey(["marts", "customer_summary"])
    assert dg.AssetKey(["silver", "customers"]) in {d.asset_key for d in spec.deps}


# --------------------------------------------------------------------------
# params: named Redshift Data API Parameters, {partition_key}/{run_id} substitution
# --------------------------------------------------------------------------


def test_procedure_params_bind_as_named_parameters_not_string_interpolation(tmp_path):
    comp = _component(
        demo_mode=False,
        procedures_by_name={"load_silver_claims": {"params": {"business_date": "{partition_key}"}}},
        partition_type="daily", partition_start="2024-01-01",
    )
    partitions_def = mod._build_partitions_def(
        comp.partition_type, comp.partition_start, comp.partition_values,
        comp.dynamic_partition_name, comp.partition_cron_schedule, comp.partition_cron_fmt or "%Y-%m-%d",
    )
    spec = comp._procedure_spec("load_silver_claims", partitions_def)
    asset = comp._make_procedure_asset(spec, "load_silver_claims")

    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt-1"}
    client.describe_statement.return_value = {"Status": "FINISHED", "Duration": 1000000, "ResultRows": 1}

    with patch.object(AWSRedshiftComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([asset], partition_key="2024-01-03", raise_on_error=True)

    assert result.success
    kwargs = client.execute_statement.call_args.kwargs
    assert kwargs["Sql"] == "CALL public.load_silver_claims(:business_date);"
    assert kwargs["Parameters"] == [{"name": "business_date", "value": "2024-01-03"}]


def test_procedure_with_no_params_calls_with_empty_arg_list(tmp_path):
    comp = _component(demo_mode=False)
    spec = comp._procedure_spec("load_silver_claims", None)
    asset = comp._make_procedure_asset(spec, "load_silver_claims")

    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt-1"}
    client.describe_statement.return_value = {"Status": "FINISHED", "Duration": 1000000, "ResultRows": 0}

    with patch.object(AWSRedshiftComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([asset], raise_on_error=True)

    assert result.success
    kwargs = client.execute_statement.call_args.kwargs
    assert kwargs["Sql"] == "CALL public.load_silver_claims();"
    assert "Parameters" not in kwargs


# --------------------------------------------------------------------------
# partitions_def shared across procedures and matviews
# --------------------------------------------------------------------------


def test_partition_type_daily_applies_to_every_entity(tmp_path):
    comp = _component(partition_type="daily", partition_start="2024-01-01")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "procedures": ["load_silver_claims"], "matviews": ["public.customer_summary"], "scheduled_queries": [],
    }))
    for spec in defs.resolve_all_asset_specs():
        assert isinstance(spec.partitions_def, dg.DailyPartitionsDefinition)


# --------------------------------------------------------------------------
# asset_checks_by_name
# --------------------------------------------------------------------------


def test_asset_check_passes_when_violation_count_is_zero(tmp_path):
    comp = _component(asset_checks_by_name={"load_silver_claims": {"sql": "SELECT COUNT(*) FROM x WHERE y IS NULL", "blocking": True}})
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "procedures": ["load_silver_claims"], "matviews": [], "scheduled_queries": [],
    }))
    assert len(list(defs.asset_checks)) == 1
    result = dg.materialize(list(defs.assets) + list(defs.asset_checks), raise_on_error=True)
    assert result.success
    check_evals = result.get_asset_check_evaluations()
    assert len(check_evals) == 1
    assert check_evals[0].passed


def test_no_asset_check_without_asset_checks_by_name(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "procedures": ["load_silver_claims"], "matviews": [], "scheduled_queries": [],
    }))
    assert not defs.asset_checks


# --------------------------------------------------------------------------
# demo_mode backstop
# --------------------------------------------------------------------------


def test_get_boto3_session_raises_loudly_if_called_while_demo_mode():
    comp = _component()
    with pytest.raises(RuntimeError, match="demo_mode=true"):
        comp._get_boto3_session()
