"""databricks-sdk unified auth (no token required) and notebook/task output in the result."""
import sys
import types

import pytest

from .conftest import load_component_module
from .test_databricks_jobs_resource import FakeDatabricksClient, _FakeRun, _resource

mod = load_component_module()


class _Task:
    def __init__(self, task_key, run_id):
        self.task_key = task_key
        self.run_id = run_id


def _with_output(client, outputs):
    calls = []

    def get_run_output(run_id=None):
        calls.append(run_id)
        out = outputs[run_id]
        if isinstance(out, Exception):
            raise out
        return out

    client.jobs.get_run_output = get_run_output
    return calls


@pytest.fixture
def fake_sdk(monkeypatch):
    built = []

    class FakeWorkspaceClient:
        def __init__(self, **kwargs):
            built.append(kwargs)

    sdk = types.ModuleType("databricks.sdk")
    sdk.WorkspaceClient = FakeWorkspaceClient
    pkg = types.ModuleType("databricks")
    pkg.sdk = sdk
    monkeypatch.setitem(sys.modules, "databricks", pkg)
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    return built


def test_notebook_output_returned_from_run_now(monkeypatch):
    client = FakeDatabricksClient()
    calls = _with_output(client, {999: {"notebook_output": {"result": "42"}}})
    result = _resource(monkeypatch, client).run_now_and_wait(job_id=1)
    assert result["notebook_output"] == "42"
    assert result["task_outputs"] == {}
    assert calls == [999]


def test_notebook_output_returned_from_submit(monkeypatch):
    client = FakeDatabricksClient()
    _with_output(client, {999: {"notebook_output": {"result": "42"}}})
    result = _resource(monkeypatch, client).submit_run_and_wait({"run_name": "x", "tasks": []})
    assert result["notebook_output"] == "42"


def test_multi_task_outputs_per_task(monkeypatch):
    run = _FakeRun()
    run.tasks = [_Task("extract", 11), _Task("load", 12)]
    client = FakeDatabricksClient(final_run=run)
    _with_output(client, {
        11: types.SimpleNamespace(notebook_output=types.SimpleNamespace(result="rows=5", truncated=False), error=None, error_trace=None, logs=None),
        12: RuntimeError("no output for a spark_python_task"),
    })
    result = _resource(monkeypatch, client).run_now_and_wait(job_id=1)
    assert result["task_outputs"]["extract"]["notebook_output"] == "rows=5"
    assert "output_error" in result["task_outputs"]["load"]
    assert result["notebook_output"] is None  # more than one task: read task_outputs


def test_single_task_run_sets_notebook_output(monkeypatch):
    run = _FakeRun()
    run.tasks = [_Task("only", 21)]
    client = FakeDatabricksClient(final_run=run)
    _with_output(client, {21: {"notebook_output": {"result": "done"}}})
    result = _resource(monkeypatch, client).run_now_and_wait(job_id=1)
    assert result["notebook_output"] == "done"
    assert result["task_outputs"]["only"]["notebook_output"] == "done"


def test_output_failure_never_fails_the_run(monkeypatch):
    client = FakeDatabricksClient()  # no get_run_output at all
    result = _resource(monkeypatch, client).run_now_and_wait(job_id=1)
    assert result["result_state"] == "SUCCESS"
    assert result["notebook_output"] is None
    assert "output_error" in result


def test_fetch_output_false_skips(monkeypatch):
    client = FakeDatabricksClient()
    calls = _with_output(client, {999: {"notebook_output": {"result": "42"}}})
    result = _resource(monkeypatch, client).run_now_and_wait(job_id=1, fetch_output=False)
    assert "notebook_output" not in result
    assert calls == []


def test_token_unset_builds_client_without_token(fake_sdk, monkeypatch):
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    mod.DatabricksJobsResource(workspace_host="https://dbc.example")._client()
    assert fake_sdk == [{"host": "https://dbc.example"}]
    fake_sdk.clear()
    mod.DatabricksJobsResource()._client()
    assert fake_sdk == [{}]


def test_profile_and_oauth_m2m(fake_sdk, monkeypatch):
    monkeypatch.setenv("DBX_CID", "cid")
    monkeypatch.setenv("DBX_SEC", "sec")
    mod.DatabricksJobsResource(workspace_host="h", auth_profile="prod", client_id_env_var="DBX_CID", client_secret_env_var="DBX_SEC")._client()
    assert fake_sdk == [{"host": "h", "profile": "prod", "client_id": "cid", "client_secret": "sec"}]


def test_token_set_unchanged(fake_sdk, monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "t")
    mod.DatabricksJobsResource(workspace_host="h", workspace_token_env_var="DATABRICKS_TOKEN", auth_profile="ignored")._client()
    assert fake_sdk == [{"host": "h", "token": "t"}]


def test_component_without_token_registers_resource():
    comp = mod.DatabricksJobsResourceComponent(workspace_host="https://dbc.example", auth_profile="prod")
    res = comp.build_defs(None).resources["databricks_jobs_resource"]
    assert res.workspace_token_env_var is None and res.auth_profile == "prod"
