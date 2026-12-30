"""databricks_resource's job-run helpers (run_now_and_wait, submit_run_and_wait,
repair_run_and_wait) and its unified-auth fields (host optional, auth_profile,
client_id_env_var/client_secret_env_var). Only the databricks-sdk WorkspaceClient
boundary is faked."""
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


class _State:
    def __init__(self, life_cycle_state="TERMINATED", result_state="SUCCESS", state_message=None):
        self.life_cycle_state = life_cycle_state
        self.result_state = result_state
        self.state_message = state_message


class _Run:
    def __init__(self, run_page_url="https://dbc.example/run/1", tasks=None, **state):
        self.run_page_url = run_page_url
        self.state = _State(**state)
        self.tasks = tasks or []


class _Wait:
    def __init__(self, run_id):
        self.response = type("R", (), {"run_id": run_id})()


class _Jobs:
    def __init__(self, final_run=None, jobs_by_name=None, pending_runs=0):
        self.calls = {"run_now": [], "submit": [], "repair_run": [], "get_run": []}
        self._final = final_run or _Run()
        self._jobs_by_name = jobs_by_name or {}
        self._pending = pending_runs

    def run_now(self, **kw):
        self.calls["run_now"].append(kw)
        return _Wait(999)

    def submit(self, **kw):
        self.calls["submit"].append(kw)
        return _Wait(999)

    def repair_run(self, **kw):
        self.calls["repair_run"].append(kw)
        return _Wait(999)

    def list(self, name=None):
        return iter([type("J", (), {"job_id": j})() for j in self._jobs_by_name.get(name, [])])

    def get_run(self, run_id=None):
        self.calls["get_run"].append(run_id)
        if self._pending:
            self._pending -= 1
            return _Run(life_cycle_state="RUNNING", result_state=None)
        return self._final

    def get_run_output(self, run_id=None):
        return {"notebook_output": {"result": "42"}}


class _Workspace:
    def __init__(self, **kw):
        self.jobs = _Jobs(**kw)


def _resource(**attrs):
    component = mod.DatabricksResourceComponent(**attrs)
    return component.build_defs(context=None).resources[component.resource_key]


def _with_workspace(monkeypatch, resource, ws):
    monkeypatch.setattr(type(resource), "_client", lambda self: ws)
    return resource


def test_resource_is_still_a_dagster_databricks_client_resource():
    from dagster_databricks import DatabricksClientResource
    resource = _resource(host="https://dbc.example", token_env_var="TOK")
    assert isinstance(resource, DatabricksClientResource)
    assert resource.token == "TOK"  # an EnvVar, resolved by Dagster at run time


def test_host_is_optional_now():
    resource = _resource()
    assert resource.host is None


def test_run_now_and_wait_returns_result_and_output(monkeypatch):
    ws = _Workspace()
    resource = _with_workspace(monkeypatch, _resource(host="https://dbc.example"), ws)
    result = resource.run_now_and_wait(job_id=123, job_parameters={"n": 3})
    assert result["run_id"] == 999
    assert result["result_state"] == "SUCCESS"
    assert result["notebook_output"] == "42"
    assert ws.jobs.calls["run_now"][0] == {"job_id": 123, "job_parameters": {"n": "3"}}


def test_run_now_and_wait_by_job_name(monkeypatch):
    ws = _Workspace(jobs_by_name={"nightly": [456]})
    resource = _with_workspace(monkeypatch, _resource(), ws)
    resource.run_now_and_wait(job_name="nightly", fetch_output=False)
    assert ws.jobs.calls["run_now"][0]["job_id"] == 456


def test_failed_run_raises_unless_disabled(monkeypatch):
    ws = _Workspace(final_run=_Run(result_state="FAILED", state_message="boom"))
    resource = _with_workspace(monkeypatch, _resource(), ws)
    with pytest.raises(dg.Failure, match="boom"):
        resource.run_now_and_wait(job_id=1, fetch_output=False)
    assert resource.run_now_and_wait(job_id=1, fetch_output=False, fail_on_non_success=False)["result_state"] == "FAILED"


def test_poll_interval_is_honoured(monkeypatch):
    ws = _Workspace(pending_runs=2)
    resource = _with_workspace(monkeypatch, _resource(), ws)
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    resource.run_now_and_wait(job_id=1, poll_interval_seconds=7, fetch_output=False)
    assert sleeps == [7, 7]


def test_submit_run_and_wait_converts_tasks(monkeypatch):
    from databricks.sdk.service.jobs import SubmitTask
    ws = _Workspace()
    resource = _with_workspace(monkeypatch, _resource(), ws)
    resource.submit_run_and_wait(
        {"run_name": "adhoc", "tasks": [{"task_key": "t1", "notebook_task": {"notebook_path": "/x"}}]},
        idempotency_token="tok", fetch_output=False,
    )
    call = ws.jobs.calls["submit"][0]
    assert isinstance(call["tasks"][0], SubmitTask)
    assert call["idempotency_token"] == "tok"


def test_repair_run_and_wait_passes_rerun_tasks(monkeypatch):
    ws = _Workspace()
    resource = _with_workspace(monkeypatch, _resource(), ws)
    resource.repair_run_and_wait(run_id=5, rerun_tasks=["a"], fetch_output=False)
    assert ws.jobs.calls["repair_run"][0] == {"run_id": 5, "rerun_tasks": ["a"]}


def test_unified_auth_builds_workspace_client_from_profile_and_oauth(monkeypatch):
    monkeypatch.setenv("CID", "client-id")
    monkeypatch.setenv("CSECRET", "client-secret")
    resource = _resource(host="https://dbc.example", auth_profile="prod",
                         client_id_env_var="CID", client_secret_env_var="CSECRET")
    fake_ws = MagicMock(name="WorkspaceClient")
    with patch("databricks.sdk.WorkspaceClient", return_value=fake_ws) as ctor:
        client = resource.get_client()
    ctor.assert_called_once_with(host="https://dbc.example", profile="prod",
                                 client_id="client-id", client_secret="client-secret")
    assert client.workspace_client is fake_ws
    assert client.host == "https://dbc.example"


def test_unified_auth_with_nothing_configured_passes_no_kwargs():
    resource = _resource()
    with patch("databricks.sdk.WorkspaceClient") as ctor:
        resource.get_client()
    ctor.assert_called_once_with()


def test_token_wins_over_unified_auth_fields(monkeypatch):
    resource = _resource(host="https://dbc.example", token_env_var="TOK", auth_profile="prod")
    assert resource.auth_profile is None
    fake = MagicMock(name="DatabricksClient")
    with patch("dagster_databricks.DatabricksClientResource.get_client", return_value=fake):
        assert resource.get_client() is fake


def test_missing_client_secret_env_var_is_actionable(monkeypatch):
    monkeypatch.delenv("NOPE", raising=False)
    resource = _resource(client_id_env_var="NOPE")
    with pytest.raises(KeyError, match="NOPE"):
        resource.get_client()


def test_cluster_id_is_kept_on_the_resource():
    assert _resource(cluster_id="0101-abc").cluster_id == "0101-abc"


def test_job_run_signatures_match_databricks_jobs_resource():
    import importlib.util
    import inspect
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[2] / "databricks_jobs_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("databricks_jobs_resource_for_sig", path)
    old = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(old)
    new = type(_resource())
    for name in ("run_now_and_wait", "submit_run_and_wait", "repair_run_and_wait"):
        assert inspect.signature(getattr(new, name)) == inspect.signature(getattr(old.DatabricksJobsResource, name)), name


def test_the_documented_example_reaches_the_resource_and_not_the_client(monkeypatch):
    """`context.resources.<key>` is the dagster-databricks client; a parameter named after the key is the registered resource."""
    import dagster as dg

    monkeypatch.setattr("dagster_databricks.DatabricksClientResource.get_client", lambda self: object())
    monkeypatch.setenv("DBX_TOKEN_FOR_TEST", "x")
    resources = mod.DatabricksResourceComponent(host="https://example.test", token_env_var="DBX_TOKEN_FOR_TEST").build_defs(context=None).resources
    seen = {}

    @dg.asset
    def by_parameter(databricks_resource: dg.ResourceParam[object]):
        seen["parameter"] = hasattr(databricks_resource, "run_now_and_wait")

    @dg.asset(required_resource_keys={"databricks_resource"})
    def by_context(context):
        seen["client"] = hasattr(context.resources.databricks_resource, "run_now_and_wait")
        seen["original"] = hasattr(context.resources.original_resource_dict["databricks_resource"], "run_now_and_wait")

    assert dg.materialize([by_parameter, by_context], resources=resources).success
    assert seen == {"parameter": True, "client": False, "original": True}
