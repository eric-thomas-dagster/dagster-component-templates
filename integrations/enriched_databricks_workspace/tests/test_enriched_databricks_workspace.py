"""Real, committed tests for EnrichedDatabricksWorkspaceComponent -- confirmed
gaps in the native dagster_databricks.DatabricksWorkspaceComponent (0.29.31,
read directly from the installed package source, not assumed):

  1. One @multi_asset PER JOB, not per task -- a blocking check on one task
     can't stop a downstream task in the same job, and a task can't retry
     independently. `execution: per_task` fixes this.
  2. `run_now` never receives `job_parameters` -- a partitioned asset's
     partition value never reaches the actual Databricks job run.
     `partition_parameters` fixes this (confirmed `job_parameters` is a
     real, documented `run_now` kwarg via the installed SDK signature).
  3. No check surface at all. `checks_by_asset` adds SQL-warehouse checks via
     `WorkspaceClient.statement_execution`.

`job`/`task` are duck-typed `SimpleNamespace` stand-ins (this component's own
code only accesses .job_id/.name/.tasks/.task_key -- confirmed against the
real DatabricksJob/DatabricksBaseTask field shapes directly) rather than the
real (partly-abstract) dataclasses, since build_defs_from_state's own
state-file deserialization is upstream's own tested code path, not this
subclass's. `workspace` is ALSO a duck-typed stand-in -- the real
`DatabricksWorkspace` is a frozen pydantic resource
(`ConfigurableResourceFactory`), so monkeypatching `.get_client` on a real
instance raises; the stand-in provides the same `.host`/`.get_client()`
surface this component's own code actually uses. Only the (fake) Databricks
SDK client is mocked -- the paid/external call.
"""
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
EnrichedDatabricksWorkspaceComponent = mod.EnrichedDatabricksWorkspaceComponent


def _fake_workspace(client=None):
    return SimpleNamespace(host="https://x.databricks.com", get_client=lambda: client)


def _component(client=None, **overrides):
    attrs = dict(workspace=_fake_workspace(client))
    attrs.update(overrides)
    return EnrichedDatabricksWorkspaceComponent(**attrs)


def _job(job_id=1, name="my_job"):
    return SimpleNamespace(job_id=job_id, name=name)


def _task(task_key="my_task"):
    return SimpleNamespace(task_key=task_key)


def _spec(key):
    return dg.AssetSpec(key=dg.AssetKey.from_user_string(key))


# ── _resolve_partition_parameters ────────────────────────────────────────

def test_resolve_partition_parameters_single_axis_uses_plain_partition_key():
    class _Ctx:
        has_partition_key = True
        partition_key = "2024-01-01"

    resolved = mod._resolve_partition_parameters({"business_date": "date"}, _Ctx())
    assert resolved == {"business_date": "2024-01-01"}


def test_resolve_partition_parameters_multi_axis_uses_keys_by_dimension():
    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"})

    resolved = mod._resolve_partition_parameters({"business_date": "date", "site_code": "site"}, _Ctx())
    assert resolved == {"business_date": "2024-01-01", "site_code": "dc_01"}


def test_resolve_partition_parameters_rejects_unknown_dimension():
    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"})

    with pytest.raises(ValueError, match="is not a real partition dimension"):
        mod._resolve_partition_parameters({"x": "region"}, _Ctx())


def test_resolve_partition_parameters_none_without_partition_key():
    class _Ctx:
        has_partition_key = False

    assert mod._resolve_partition_parameters({"x": "date"}, _Ctx()) is None


def test_resolve_partition_parameters_none_without_config():
    class _Ctx:
        has_partition_key = True
        partition_key = "x"

    assert mod._resolve_partition_parameters(None, _Ctx()) is None


# ── per_job asset: job_parameters wired, one step per job ────────────────

def test_per_job_asset_reports_every_selected_spec():
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=999)
    client.jobs.get_run.return_value = SimpleNamespace(
        state=SimpleNamespace(result_state=mod.RunResultState.SUCCESS), run_id=999, tasks=[],
    )
    comp = _component(client=client, partition_parameters={"business_date": "date"})
    job = _job(job_id=42, name="etl_job")
    specs = [_spec("silver/claims"), _spec("silver/customers")]
    task_key_map = {specs[0].key: "task_a", specs[1].key: "task_b"}
    asset_def = comp._make_per_job_asset_def(job, specs, task_key_map)

    result = dg.materialize([asset_def], raise_on_error=True)
    assert result.success
    assert len(result.get_asset_materialization_events()) == 2
    assert client.jobs.run_now.call_args.kwargs["job_id"] == 42


def test_per_job_asset_job_parameters_reach_run_now_when_partitioned():
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=1)
    client.jobs.get_run.return_value = SimpleNamespace(state=SimpleNamespace(result_state=mod.RunResultState.SUCCESS), tasks=[])
    comp = _component(client=client, partition_parameters={"business_date": "date"})
    job = _job(job_id=42, name="etl_job")
    partitioned_spec = dg.AssetSpec(
        key=dg.AssetKey.from_user_string("silver/claims"),
        partitions_def=dg.DailyPartitionsDefinition(start_date="2024-01-01"),
    )
    asset_def = comp._make_per_job_asset_def(job, [partitioned_spec], {partitioned_spec.key: "task_a"})

    dg.materialize([asset_def], partition_key="2024-01-05", raise_on_error=True)
    assert client.jobs.run_now.call_args.kwargs["job_parameters"] == {"business_date": "2024-01-05"}


def test_per_job_asset_without_partition_parameters_passes_none():
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=1)
    client.jobs.get_run.return_value = SimpleNamespace(state=SimpleNamespace(result_state=mod.RunResultState.SUCCESS), tasks=[])
    comp = _component(client=client)
    job = _job()
    specs = [_spec("a/b")]
    asset_def = comp._make_per_job_asset_def(job, specs, {specs[0].key: "task_a"})

    dg.materialize([asset_def], raise_on_error=True)
    assert client.jobs.run_now.call_args.kwargs["job_parameters"] is None


def test_per_job_asset_raises_on_job_failure():
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=1)
    client.jobs.get_run.return_value = SimpleNamespace(state=SimpleNamespace(result_state=mod.RunResultState.FAILED), tasks=[])
    comp = _component(client=client)
    job = _job()
    specs = [_spec("a/b")]
    asset_def = comp._make_per_job_asset_def(job, specs, {specs[0].key: "task_a"})

    result = dg.materialize([asset_def], raise_on_error=False)
    assert not result.success


# ── per_task asset: one step per task, checks the TASK's own result state ──

def test_per_task_asset_calls_run_now_with_only_this_task():
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=1)
    client.jobs.get_run.return_value = SimpleNamespace(
        tasks=[SimpleNamespace(task_key="load_silver", state=SimpleNamespace(result_state=mod.RunResultState.SUCCESS))],
    )
    comp = _component(client=client, execution="per_task")
    job = _job(job_id=7, name="etl_job")
    task = _task(task_key="load_silver")
    specs = [_spec("silver/claims")]
    asset_def = comp._make_per_task_asset_def(job, task, specs)

    result = dg.materialize([asset_def], raise_on_error=True)
    assert result.success
    assert client.jobs.run_now.call_args.kwargs["only"] == ["load_silver"]


def test_per_task_asset_checks_the_specific_tasks_result_state_not_the_jobs():
    """Even if other tasks in the run list are present, only THIS task's state matters."""
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=1)
    client.jobs.get_run.return_value = SimpleNamespace(
        tasks=[
            SimpleNamespace(task_key="other_task", state=SimpleNamespace(result_state=mod.RunResultState.FAILED)),
            SimpleNamespace(task_key="load_silver", state=SimpleNamespace(result_state=mod.RunResultState.SUCCESS)),
        ],
    )
    comp = _component(client=client, execution="per_task")
    job = _job(job_id=7, name="etl_job")
    task = _task(task_key="load_silver")
    specs = [_spec("silver/claims")]
    asset_def = comp._make_per_task_asset_def(job, task, specs)

    result = dg.materialize([asset_def], raise_on_error=True)
    assert result.success


def test_per_task_asset_raises_when_its_own_task_fails():
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(run_id=1)
    client.jobs.get_run.return_value = SimpleNamespace(
        tasks=[SimpleNamespace(task_key="load_silver", state=SimpleNamespace(result_state=mod.RunResultState.FAILED))],
    )
    comp = _component(client=client, execution="per_task")
    job = _job(job_id=7, name="etl_job")
    task = _task(task_key="load_silver")
    specs = [_spec("silver/claims")]
    asset_def = comp._make_per_task_asset_def(job, task, specs)

    result = dg.materialize([asset_def], raise_on_error=False)
    assert not result.success


# ── build_defs_from_state: execution mode validation ─────────────────────

def test_invalid_execution_value_rejected(tmp_path):
    comp = _component(execution="bogus")
    state_path = tmp_path / "state.json"
    state_path.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="execution must be"):
        comp.build_defs_from_state(None, state_path)


def test_missing_state_returns_empty_defs(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, tmp_path / "does-not-exist.json")
    assert list(defs.resolve_all_asset_specs()) == []


# ── checks_by_asset: SQL-warehouse check ──────────────────────────────────

def test_sql_warehouse_check_passes_when_violation_count_is_zero():
    client = MagicMock()
    client.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="s1", status=SimpleNamespace(state=mod.StatementState.SUCCEEDED),
        result=SimpleNamespace(data_array=[[0]]),
    )
    comp = _component(client=client, checks_by_asset={"a/b": {"sql": "SELECT COUNT(*) FROM t", "sql_warehouse_id": "wh-1"}})
    check_def = mod._make_sql_warehouse_check(comp, dg.AssetKey.from_user_string("a/b"), comp.checks_by_asset["a/b"])

    @dg.asset(key=dg.AssetKey.from_user_string("a/b"))
    def _a():
        return 1

    result = dg.materialize([_a, check_def], raise_on_error=True)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed
    assert evals[0].metadata["violation_count"].value == 0
    client.statement_execution.execute_statement.assert_called_once()
    assert client.statement_execution.execute_statement.call_args.kwargs["warehouse_id"] == "wh-1"


def test_sql_warehouse_check_fails_on_violations():
    client = MagicMock()
    client.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="s1", status=SimpleNamespace(state=mod.StatementState.SUCCEEDED),
        result=SimpleNamespace(data_array=[[3]]),
    )
    comp = _component(client=client, checks_by_asset={"a/b": {"sql": "SELECT COUNT(*) FROM t", "sql_warehouse_id": "wh-1"}})
    check_def = mod._make_sql_warehouse_check(comp, dg.AssetKey.from_user_string("a/b"), comp.checks_by_asset["a/b"])

    @dg.asset(key=dg.AssetKey.from_user_string("a/b"))
    def _a():
        return 1

    result = dg.materialize([_a, check_def], raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert not evals[0].passed
    assert evals[0].metadata["violation_count"].value == 3


def test_sql_warehouse_check_polls_until_succeeded(monkeypatch):
    client = MagicMock()
    client.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="s1", status=SimpleNamespace(state=mod.StatementState.PENDING), result=None,
    )
    client.statement_execution.get_statement.return_value = SimpleNamespace(
        statement_id="s1", status=SimpleNamespace(state=mod.StatementState.SUCCEEDED),
        result=SimpleNamespace(data_array=[[0]]),
    )
    comp = _component(client=client, checks_by_asset={"a/b": {"sql": "SELECT COUNT(*) FROM t", "sql_warehouse_id": "wh-1"}})
    check_def = mod._make_sql_warehouse_check(comp, dg.AssetKey.from_user_string("a/b"), comp.checks_by_asset["a/b"])
    monkeypatch.setattr(mod.time, "sleep", lambda *_: None)

    @dg.asset(key=dg.AssetKey.from_user_string("a/b"))
    def _a():
        return 1

    result = dg.materialize([_a, check_def], raise_on_error=True)
    assert result.success
    client.statement_execution.get_statement.assert_called_once_with("s1")


def test_sql_warehouse_check_requires_warehouse_id():
    client = MagicMock()
    comp = _component(client=client, checks_by_asset={"a/b": {"sql": "SELECT 1"}})  # no sql_warehouse_id, no env var fallback
    check_def = mod._make_sql_warehouse_check(comp, dg.AssetKey.from_user_string("a/b"), comp.checks_by_asset["a/b"])

    @dg.asset(key=dg.AssetKey.from_user_string("a/b"))
    def _a():
        return 1

    result = dg.materialize([_a, check_def], raise_on_error=False)
    assert not result.success
    client.statement_execution.execute_statement.assert_not_called()


def test_sql_warehouse_check_falls_back_to_env_var(monkeypatch):
    monkeypatch.setenv("TEST_DATABRICKS_WAREHOUSE_ID", "wh-from-env")
    client = MagicMock()
    client.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="s1", status=SimpleNamespace(state=mod.StatementState.SUCCEEDED),
        result=SimpleNamespace(data_array=[[0]]),
    )
    comp = _component(
        client=client, checks_by_asset={"a/b": {"sql": "SELECT COUNT(*) FROM t"}},
        sql_warehouse_id_env_var="TEST_DATABRICKS_WAREHOUSE_ID",
    )
    check_def = mod._make_sql_warehouse_check(comp, dg.AssetKey.from_user_string("a/b"), comp.checks_by_asset["a/b"])

    @dg.asset(key=dg.AssetKey.from_user_string("a/b"))
    def _a():
        return 1

    dg.materialize([_a, check_def], raise_on_error=True)
    assert client.statement_execution.execute_statement.call_args.kwargs["warehouse_id"] == "wh-from-env"
