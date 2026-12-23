"""Each backend end to end through the component's real asset + sensor.

dbt Cloud runs against a real local HTTP server standing in for the Administrative API v2.
Databricks and Snowflake use their real SDK types behind a stubbed client (skipped when the SDK
isn't installed). Pipes replay runs real dagster_pipes code writing to a real file.
"""
import http.server
import io
import json
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
from dagster_pipes import PipesMappingParamsLoader, open_dagster_pipes

from .conftest import Harness, load_component_module

mod = load_component_module()


def _cycle(h, partition_key=None, between=None):
    assert h.run(partition_key=partition_key).success
    if between:
        between()
    for _ in range(5):
        requests = h.tick()
        if requests:
            return h.collect(requests[0])
    raise AssertionError("no collect run requested")


# --- dbt Cloud ---------------------------------------------------------------


class _DbtCloud(http.server.BaseHTTPRequestHandler):
    polls = 0
    posted = None
    auth = None

    def _send(self, body):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_POST(self):
        _DbtCloud.auth = self.headers.get("Authorization")
        _DbtCloud.posted = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        self._send({"data": {"id": 555}})

    def do_GET(self):
        if self.path.endswith("/artifacts/run_results.json"):
            self._send({"results": [{"status": "success"}, {"status": "success"}, {"status": "skipped"}]})
            return
        _DbtCloud.polls += 1
        status = 3 if _DbtCloud.polls == 1 else 10
        self._send({"data": {"status": status, "href": "https://dbt.example/run/555"}})

    def log_message(self, *a):
        pass


@pytest.fixture
def dbt_cloud_url():
    _DbtCloud.polls = 0
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _DbtCloud)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


def test_dbt_cloud_end_to_end(instance, dbt_cloud_url, monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_TOKEN", "secret")
    h = Harness(
        mod, instance, asset_name="dbt/daily", backend="dbt_cloud",
        dbt_cloud={
            "base_url": dbt_cloud_url, "account_id": 1, "job_id": 9,
            "auth_token_env_var": "DBT_CLOUD_TOKEN",
            "steps_override": ["dbt build --vars '{day: {partition_date}}'"],
        },
        partition_type="daily", partition_start="2026-12-01",
    )
    collect = _cycle(h, partition_key="2026-12-01")
    assert collect.success
    assert _DbtCloud.auth == "Token secret"
    assert _DbtCloud.posted["steps_override"] == ["dbt build --vars '{day: 2026-12-01}'"]
    [mat] = h.materializations("2026-12-01")
    md = mat.asset_materialization.metadata
    assert md["dbt_nodes"].value == 3 and md["dbt_nodes_skipped"].value == 1
    assert md["dbt_cloud_run_url"].value == "https://dbt.example/run/555"


@pytest.mark.parametrize(("code", "status"), [(1, "RUNNING"), (3, "RUNNING"), (10, "SUCCEEDED"), (20, "FAILED"), (30, "CANCELED")])
def test_dbt_cloud_status_codes(code, status, monkeypatch):
    backend = mod._DbtCloudBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_request", lambda method, path, **kw: {"data": {"status": code}})
    assert backend.poll({"run_id": 1}).status == status


# --- Pipes replay (no vendor SDK needed) -------------------------------------


def test_pipes_messages_written_after_the_submit_run_land_on_the_collect_run(instance, tmp_path, monkeypatch):
    submitted = {}

    class FilePipes(mod._Backend):
        kind = "file"

        def __init__(self, component):
            pass

        def submit(self, context, tokens):
            path = str(tmp_path / f"{context.run.run_id}.jsonl")
            submitted["params"] = mod._pipes_bootstrap_params(context, path)
            return {"messages_path": path}

        def poll(self, handle):
            done = Path(handle["messages_path"]).exists()
            return mod.JobState(mod.SUCCEEDED if done else mod.RUNNING, metadata={"job": "x"})

        def collect(self, context, handle, state):
            lines = Path(handle["messages_path"]).read_text(encoding="utf-8").splitlines()
            return mod._merge_metadata(mod._replay_pipes_messages(context, lines), state.metadata)

    monkeypatch.setitem(mod._BACKENDS, "databricks", FilePipes)
    h = Harness(mod, instance, asset_name="events", backend="databricks", databricks={},
                partition_type="static", partition_values="nyse,nasdaq")

    def external_job():
        with open_dagster_pipes(params_loader=PipesMappingParamsLoader(submitted["params"])) as pipes:
            pipes.log.info(f"processing {pipes.partition_key}")
            pipes.report_asset_materialization(metadata={"rows": 42, "venue": pipes.partition_key})

    collect = _cycle(h, partition_key="nyse", between=external_job)
    assert collect.success
    [mat] = h.materializations("nyse")
    md = mat.asset_materialization.metadata
    assert md["rows"].value == 42 and md["venue"].value == "nyse" and md["job"].value == "x"
    assert mat.run_id == collect.run_id


# --- Databricks --------------------------------------------------------------


def _db_run(life, result=None):
    jobs = pytest.importorskip("databricks.sdk.service.jobs")
    return jobs.Run(
        run_id=7, run_page_url="https://dbc.example/run/7",
        state=jobs.RunState(
            life_cycle_state=jobs.RunLifeCycleState(life),
            result_state=jobs.RunResultState(result) if result else None,
            state_message="msg",
        ),
    )


@pytest.mark.parametrize(("life", "result", "status"), [
    ("PENDING", None, "RUNNING"), ("RUNNING", None, "RUNNING"), ("TERMINATING", None, "RUNNING"),
    ("TERMINATED", "SUCCESS", "SUCCEEDED"), ("TERMINATED", "FAILED", "FAILED"), ("TERMINATED", "TIMEDOUT", "FAILED"),
    ("TERMINATED", "CANCELED", "CANCELED"), ("INTERNAL_ERROR", None, "FAILED"), ("SKIPPED", None, "FAILED"),
])
def test_databricks_state_mapping(life, result, status, monkeypatch):
    client = MagicMock()
    client.jobs.get_run.return_value = _db_run(life, result)
    backend = mod._DatabricksBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    assert backend.poll({"run_id": 7}).status == status


def test_databricks_with_pipes_end_to_end(instance, tmp_path, monkeypatch):
    pytest.importorskip("databricks.sdk")
    client = MagicMock()
    client.jobs.run_now.return_value = SimpleNamespace(response=SimpleNamespace(run_id=7))
    client.jobs.get_run.return_value = _db_run("RUNNING")
    client.files.download.side_effect = lambda path: SimpleNamespace(contents=io.BytesIO(Path(path).read_bytes()))
    monkeypatch.setattr(mod._DatabricksBackend, "_client", lambda self: client)

    h = Harness(mod, instance, asset_name="trades", backend="databricks",
                databricks={
                    "host": "https://dbc", "token_env_var": "DATABRICKS_TOKEN", "job_id": 1,
                    "job_parameters": {"run_date": "{partition_date}", "env": "prod"},
                    "pipes_volume": str(tmp_path),
                },
                partition_type="daily", partition_start="2026-12-01")

    def databricks_runs_the_job():
        params = client.jobs.run_now.call_args.kwargs["job_parameters"]
        assert params["run_date"] == "2026-12-01" and params["env"] == "prod" and params["partition_key"] == "2026-12-01"
        with open_dagster_pipes(params_loader=PipesMappingParamsLoader(params)) as pipes:
            pipes.report_asset_materialization(metadata={"rows": 7})
        client.jobs.get_run.return_value = _db_run("TERMINATED", "SUCCESS")

    collect = _cycle(h, partition_key="2026-12-01", between=databricks_runs_the_job)
    assert collect.success
    assert len(client.jobs.run_now.call_args.kwargs["idempotency_token"]) == 40
    [mat] = h.materializations("2026-12-01")
    md = mat.asset_materialization.metadata
    assert md["rows"].value == 7 and md["databricks_run_url"].value == "https://dbc.example/run/7"


# --- Snowflake ---------------------------------------------------------------


class _FakeConn:
    def __init__(self, statuses):
        from snowflake.connector.connection import SnowflakeConnection

        self.is_still_running = SnowflakeConnection.is_still_running
        self.is_an_error = SnowflakeConnection.is_an_error
        self.statuses = list(statuses)
        self.executed = []

    def close(self):
        pass

    def cursor(self):
        conn = self

        class _Cursor:
            sfqid = "01b-q"
            rowcount = 1234

            def execute_async(self, sql, params, num_statements=1):
                conn.executed.append((sql, params))

            def get_results_from_sfqid(self, qid):
                pass

            def execute(self, sql, params):
                conn.executed.append((sql, params))

        return _Cursor()

    def get_query_status(self, qid):
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]

    def get_query_status_throw_if_error(self, qid):
        raise RuntimeError("SQL compilation error: table T does not exist")


def test_snowflake_end_to_end(instance, monkeypatch):
    QueryStatus = pytest.importorskip("snowflake.connector.constants").QueryStatus
    conn = _FakeConn([QueryStatus.RUNNING, QueryStatus.SUCCESS])
    monkeypatch.setattr(mod._SnowflakeBackend, "_connect", lambda self: conn)
    h = Harness(mod, instance, asset_name="snow", backend="snowflake",
                snowflake={
                    "account": "a", "user": "u",
                    "sql": "insert into t select * from s where d = %(partition_date)s",
                },
                partition_type="daily", partition_start="2026-12-01")
    assert _cycle(h, partition_key="2026-12-01").success
    assert conn.executed[0][1]["partition_date"] == "2026-12-01"
    [mat] = h.materializations("2026-12-01")
    assert mat.asset_materialization.metadata["rows_affected"].value == 1234


def test_snowflake_error_text_reaches_the_failure(monkeypatch):
    QueryStatus = pytest.importorskip("snowflake.connector.constants").QueryStatus
    backend = mod._SnowflakeBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_connect", lambda: _FakeConn([QueryStatus.FAILED_WITH_ERROR]))
    state = backend.poll({"query_id": "q"})
    assert state.status == "FAILED" and "does not exist" in state.message


# --- Shared AWS client helper -------------------------------------------------


def test_aws_client_requires_a_region():
    pytest.importorskip("boto3")
    with pytest.raises(ValueError):
        mod._aws_client("glue", None, None, None, None, None)


def test_aws_client_omits_credential_kwargs_when_unset(monkeypatch):
    boto3 = pytest.importorskip("boto3")
    captured = {}

    class _FakeSession:
        def __init__(self, **kw):
            captured.update(kw)

        def client(self, service):
            return SimpleNamespace(service=service)

    monkeypatch.setattr(boto3, "Session", _FakeSession)
    mod._aws_client("glue", "us-east-1", None, None, None, None)
    assert captured == {"region_name": "us-east-1"}


def test_aws_client_reads_explicit_credentials_from_env(monkeypatch):
    boto3 = pytest.importorskip("boto3")
    captured = {}

    class _FakeSession:
        def __init__(self, **kw):
            captured.update(kw)

        def client(self, service):
            return SimpleNamespace(service=service)

    monkeypatch.setattr(boto3, "Session", _FakeSession)
    monkeypatch.setenv("AK", "ak-val")
    monkeypatch.setenv("SK", "sk-val")
    mod._aws_client("glue", "us-east-1", None, "AK", "SK", None)
    assert captured == {"region_name": "us-east-1", "aws_access_key_id": "ak-val", "aws_secret_access_key": "sk-val"}


# --- Kubernetes Jobs -----------------------------------------------------------


def _k8s_job_status(conditions=None, succeeded=0, failed=0, active=0):
    k8s_client = pytest.importorskip("kubernetes.client")
    return k8s_client.V1JobStatus(
        succeeded=succeeded, failed=failed, active=active,
        conditions=[k8s_client.V1JobCondition(type=t, status=s, message=m) for (t, s, m) in (conditions or [])],
    )


@pytest.mark.parametrize(("conditions", "succeeded", "failed", "active", "status"), [
    ([("Complete", "True", "")], 0, 0, 0, "SUCCEEDED"),
    ([("Failed", "True", "backoff limit exceeded")], 0, 0, 0, "FAILED"),
    ([], 1, 0, 0, "SUCCEEDED"),
    ([], 0, 1, 0, "FAILED"),
    ([], 0, 0, 1, "RUNNING"),
    ([], 0, 0, 0, "RUNNING"),
])
def test_kubernetes_job_state_mapping(conditions, succeeded, failed, active, status, monkeypatch):
    pytest.importorskip("kubernetes")
    batch = MagicMock()
    batch.read_namespaced_job_status.return_value = SimpleNamespace(status=_k8s_job_status(conditions, succeeded, failed, active))
    backend = mod._KubernetesJobBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_apis", lambda: (batch, MagicMock()))
    assert backend.poll({"job_name": "j", "namespace": "ns"}).status == status


def test_kubernetes_job_submit_requires_image():
    pytest.importorskip("kubernetes")
    backend = mod._KubernetesJobBackend(SimpleNamespace(kubernetes_job=SimpleNamespace(image=None)))
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_kubernetes_job_submit_builds_the_job_spec(monkeypatch):
    pytest.importorskip("kubernetes")
    batch = MagicMock()
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="kubernetes_job",
        kubernetes_job={
            "image": "repo/img:1", "namespace": "batch",
            "env_vars": {"RUN_DATE": "{partition_date}"}, "cpu_limit": "1000m",
        },
    )
    backend = mod._KubernetesJobBackend(c)
    monkeypatch.setattr(backend, "_apis", lambda: (batch, MagicMock()))
    handle = backend.submit(
        SimpleNamespace(run=SimpleNamespace(run_id="abcdef12-xxxx")),
        {"partition_key": "2026-12-01", "partition_date": "2026-12-01"},
    )
    assert handle["namespace"] == "batch"
    job = batch.create_namespaced_job.call_args.kwargs["body"]
    assert batch.create_namespaced_job.call_args.kwargs["namespace"] == "batch"
    assert job.spec.template.spec.containers[0].image == "repo/img:1"
    env = {e.name: e.value for e in job.spec.template.spec.containers[0].env}
    assert env["RUN_DATE"] == "2026-12-01"
    assert job.spec.template.spec.containers[0].resources.limits["cpu"] == "1000m"
    assert handle["job_name"] == job.metadata.name


def test_kubernetes_job_collect_fetches_pod_log_tail(monkeypatch):
    pytest.importorskip("kubernetes")
    batch, core = MagicMock(), MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[SimpleNamespace(metadata=SimpleNamespace(name="pod-1"))])
    core.read_namespaced_pod_log.return_value = "line one\nline two\n"
    backend = mod._KubernetesJobBackend(SimpleNamespace(kubernetes_job=SimpleNamespace(fetch_pod_logs=True, log_tail_lines=200)))
    monkeypatch.setattr(backend, "_apis", lambda: (batch, core))
    [result] = backend.collect(
        SimpleNamespace(log=MagicMock()), {"job_name": "j", "namespace": "ns"},
        mod.JobState(mod.SUCCEEDED, metadata={"a": 1}),
    )
    assert result.metadata["kubernetes_pod_log_tail"].text == "line one\nline two\n"
    core.read_namespaced_pod_log.assert_called_once_with(name="pod-1", namespace="ns", tail_lines=200)


def test_kubernetes_job_cancel_deletes_with_background_propagation(monkeypatch):
    pytest.importorskip("kubernetes")
    batch = MagicMock()
    backend = mod._KubernetesJobBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_apis", lambda: (batch, MagicMock()))
    backend.cancel({"job_name": "j", "namespace": "ns"})
    kwargs = batch.delete_namespaced_job.call_args.kwargs
    assert kwargs["name"] == "j" and kwargs["namespace"] == "ns"
    assert kwargs["body"].propagation_policy == "Background"


def test_kubernetes_job_end_to_end(instance, monkeypatch):
    pytest.importorskip("kubernetes")
    batch, core = MagicMock(), MagicMock()
    running_status = _k8s_job_status([], active=1)
    done_status = _k8s_job_status([("Complete", "True", "")])
    calls = {"n": 0}

    def _read_status(*a, **kw):
        calls["n"] += 1
        return SimpleNamespace(status=running_status if calls["n"] == 1 else done_status)

    batch.read_namespaced_job_status.side_effect = _read_status
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    monkeypatch.setattr(mod._KubernetesJobBackend, "_apis", lambda self: (batch, core))

    h = Harness(mod, instance, asset_name="k8s_batch", backend="kubernetes_job",
                kubernetes_job={"image": "repo/img:1", "namespace": "batch"})
    collect = _cycle(h)
    assert collect.success
    assert batch.create_namespaced_job.call_args.kwargs["namespace"] == "batch"
    [mat] = h.materializations()
    assert mat.asset_materialization.metadata["kubernetes_job_name"].text


# --- AWS Step Functions ----------------------------------------------------------


@pytest.mark.parametrize(("status", "mapped"), [
    ("RUNNING", "RUNNING"), ("PENDING_REDRIVE", "RUNNING"), ("SUCCEEDED", "SUCCEEDED"),
    ("FAILED", "FAILED"), ("TIMED_OUT", "TIMED_OUT"), ("ABORTED", "CANCELED"),
])
def test_step_functions_status_mapping(status, mapped, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_execution.return_value = {"status": status}
    backend = mod._StepFunctionsBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    assert backend.poll({"execution_arn": "arn:x"}).status == mapped


def test_step_functions_submit_requires_state_machine_arn():
    pytest.importorskip("boto3")
    backend = mod._StepFunctionsBackend(SimpleNamespace(step_functions=SimpleNamespace(state_machine_arn=None)))
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_step_functions_submit_renders_input_and_substitutes_partitions(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.start_execution.return_value = {"executionArn": "arn:aws:states:us-east-1:1:execution:sm:run1"}
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="step_functions",
        step_functions={
            "state_machine_arn": "arn:aws:states:us-east-1:1:stateMachine:sm",
            "input": {"date": "{partition_date}", "n": 3},
        },
    )
    backend = mod._StepFunctionsBackend(c)
    monkeypatch.setattr(backend, "_client", lambda: client)
    handle = backend.submit(SimpleNamespace(run=SimpleNamespace(run_id="run-id-1234")), {"partition_date": "2026-12-01"})
    sent = json.loads(client.start_execution.call_args.kwargs["input"])
    assert sent == {"date": "2026-12-01", "n": 3}
    assert handle == {"execution_arn": "arn:aws:states:us-east-1:1:execution:sm:run1"}


def test_step_functions_collect_parses_output(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_execution.return_value = {"status": "SUCCEEDED", "output": json.dumps({"rows": 5})}
    backend = mod._StepFunctionsBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    [result] = backend.collect(SimpleNamespace(), {"execution_arn": "arn:x"}, mod.JobState(mod.SUCCEEDED, metadata={}))
    assert result.metadata["step_functions_output"].data == {"rows": 5}


def test_step_functions_cancel_stops_execution(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    backend = mod._StepFunctionsBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    backend.cancel({"execution_arn": "arn:x"})
    client.stop_execution.assert_called_once_with(executionArn="arn:x")


def test_step_functions_end_to_end(instance, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.start_execution.return_value = {"executionArn": "arn:aws:states:us-east-1:1:execution:sm:x"}
    calls = {"n": 0}

    def _describe(**kw):
        calls["n"] += 1
        if calls["n"] == 1:
            return {"status": "RUNNING"}
        return {"status": "SUCCEEDED", "output": json.dumps({"rows": 9})}

    client.describe_execution.side_effect = _describe
    monkeypatch.setattr(mod._StepFunctionsBackend, "_client", lambda self: client)

    h = Harness(mod, instance, asset_name="sfn_pipeline", backend="step_functions",
                step_functions={
                    "state_machine_arn": "arn:aws:states:us-east-1:1:stateMachine:sm",
                    "input": {"d": "{partition_date}"},
                },
                partition_type="daily", partition_start="2026-12-01")
    collect = _cycle(h, partition_key="2026-12-01")
    assert collect.success
    [mat] = h.materializations("2026-12-01")
    assert mat.asset_materialization.metadata["step_functions_output"].data == {"rows": 9}


# --- AWS Glue ------------------------------------------------------------------


@pytest.mark.parametrize(("state", "mapped"), [
    ("STARTING", "RUNNING"), ("RUNNING", "RUNNING"), ("WAITING", "RUNNING"), ("STOPPING", "RUNNING"),
    ("SUCCEEDED", "SUCCEEDED"), ("STOPPED", "CANCELED"), ("TIMEOUT", "TIMED_OUT"),
    ("FAILED", "FAILED"), ("ERROR", "FAILED"), ("EXPIRED", "FAILED"),
])
def test_glue_state_mapping(state, mapped, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.get_job_run.return_value = {"JobRun": {"JobRunState": state, "ErrorMessage": "boom"}}
    backend = mod._GlueJobBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    result = backend.poll({"job_name": "j", "run_id": "r1"})
    assert result.status == mapped
    if mapped == "FAILED":
        assert result.message == "boom"


def test_glue_submit_requires_job_name():
    pytest.importorskip("boto3")
    backend = mod._GlueJobBackend(SimpleNamespace(glue_job=SimpleNamespace(job_name=None)))
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_glue_submit_renders_arguments_and_substitutes_partitions(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.start_job_run.return_value = {"JobRunId": "jr_123"}
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="glue_job",
        glue_job={"job_name": "my-job", "arguments": {"--run_date": "{partition_date}"}},
    )
    backend = mod._GlueJobBackend(c)
    monkeypatch.setattr(backend, "_client", lambda: client)
    handle = backend.submit(SimpleNamespace(), {"partition_date": "2026-12-01"})
    assert client.start_job_run.call_args.kwargs["Arguments"] == {"--run_date": "2026-12-01"}
    assert handle == {"job_name": "my-job", "run_id": "jr_123"}


def test_glue_collect_records_execution_metadata(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.get_job_run.return_value = {"JobRun": {
        "JobRunState": "SUCCEEDED", "ExecutionTime": 42, "MaxCapacity": 2.0,
        "WorkerType": "G.1X", "NumberOfWorkers": 5,
    }}
    backend = mod._GlueJobBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    [result] = backend.collect(
        SimpleNamespace(), {"job_name": "j", "run_id": "r1"},
        mod.JobState(mod.SUCCEEDED, metadata={"glue_job_run_id": "r1"}),
    )
    assert result.metadata["glue_execution_time_seconds"] == 42
    assert result.metadata["glue_worker_type"] == "G.1X"


def test_glue_cancel_batch_stops_the_run(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    backend = mod._GlueJobBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    backend.cancel({"job_name": "j", "run_id": "r1"})
    client.batch_stop_job_run.assert_called_once_with(JobName="j", JobRunIds=["r1"])


def test_glue_job_end_to_end(instance, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.start_job_run.return_value = {"JobRunId": "jr_1"}
    calls = {"n": 0}

    def _get_job_run(**kw):
        calls["n"] += 1
        state = "RUNNING" if calls["n"] == 1 else "SUCCEEDED"
        return {"JobRun": {"JobRunState": state, "ExecutionTime": 12}}

    client.get_job_run.side_effect = _get_job_run
    monkeypatch.setattr(mod._GlueJobBackend, "_client", lambda self: client)

    h = Harness(mod, instance, asset_name="glue_etl", backend="glue_job",
                glue_job={"job_name": "my-etl", "arguments": {"--d": "{partition_date}"}},
                partition_type="daily", partition_start="2026-12-01")
    collect = _cycle(h, partition_key="2026-12-01")
    assert collect.success
    [mat] = h.materializations("2026-12-01")
    assert mat.asset_materialization.metadata["glue_execution_time_seconds"].value == 12


# --- AWS Batch -----------------------------------------------------------------


@pytest.mark.parametrize(("status", "mapped"), [
    ("SUBMITTED", "RUNNING"), ("PENDING", "RUNNING"), ("RUNNABLE", "RUNNING"),
    ("STARTING", "RUNNING"), ("RUNNING", "RUNNING"), ("SUCCEEDED", "SUCCEEDED"), ("FAILED", "FAILED"),
])
def test_aws_batch_status_mapping(status, mapped, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_jobs.return_value = {"jobs": [{"jobId": "j1", "status": status, "statusReason": "boom"}]}
    backend = mod._AwsBatchBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    result = backend.poll({"job_id": "j1"})
    assert result.status == mapped
    if mapped == "FAILED":
        assert result.message == "boom"


def test_aws_batch_submit_requires_queue_and_definition():
    pytest.importorskip("boto3")
    backend = mod._AwsBatchBackend(SimpleNamespace(aws_batch=SimpleNamespace(job_queue=None, job_definition=None)))
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_aws_batch_submit_renders_parameters_and_overrides(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.submit_job.return_value = {"jobId": "jr_1"}
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="aws_batch",
        aws_batch={
            "job_queue": "q", "job_definition": "d",
            "parameters": {"run_date": "{partition_date}"},
            "command_override": ["run.sh", "{partition_date}"],
            "environment_overrides": {"RUN_DATE": "{partition_date}"},
        },
    )
    backend = mod._AwsBatchBackend(c)
    monkeypatch.setattr(backend, "_client", lambda: client)
    handle = backend.submit(SimpleNamespace(run=SimpleNamespace(run_id="run-id-1234")), {"partition_date": "2026-12-01"})
    kwargs = client.submit_job.call_args.kwargs
    assert kwargs["jobQueue"] == "q" and kwargs["jobDefinition"] == "d"
    assert kwargs["parameters"] == {"run_date": "2026-12-01"}
    assert kwargs["containerOverrides"]["command"] == ["run.sh", "2026-12-01"]
    assert kwargs["containerOverrides"]["environment"] == [{"name": "RUN_DATE", "value": "2026-12-01"}]
    assert handle == {"job_id": "jr_1"}


def test_aws_batch_collect_records_container_metadata(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_jobs.return_value = {"jobs": [{
        "jobId": "j1", "status": "SUCCEEDED",
        "container": {"exitCode": 0}, "startedAt": 1000, "stoppedAt": 2000,
    }]}
    backend = mod._AwsBatchBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    [result] = backend.collect(SimpleNamespace(), {"job_id": "j1"}, mod.JobState(mod.SUCCEEDED, metadata={"aws_batch_job_id": "j1"}))
    assert result.metadata["aws_batch_exit_code"] == 0
    assert result.metadata["aws_batch_started_at"] == 1000
    assert result.metadata["aws_batch_stopped_at"] == 2000


def test_aws_batch_cancel_terminates_the_job(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    backend = mod._AwsBatchBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    backend.cancel({"job_id": "j1"})
    assert client.terminate_job.call_args.kwargs["jobId"] == "j1"


def test_aws_batch_poll_many_batches_describe_jobs_in_one_call(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_jobs.return_value = {
        "jobs": [{"jobId": f"j{i}", "status": "SUCCEEDED"} for i in range(5)]
    }
    backend = mod._AwsBatchBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    handles = [{"job_id": f"j{i}"} for i in range(5)]
    states = backend.poll_many(handles)
    assert len(states) == 5 and all(s.status == "SUCCEEDED" for s in states)
    # One real batched DescribeJobs call for all 5 job ids, not 5 individual polls.
    assert client.describe_jobs.call_count == 1
    assert client.describe_jobs.call_args.kwargs["jobs"] == [f"j{i}" for i in range(5)]


def test_aws_batch_poll_many_chunks_over_100_job_ids(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()

    def _describe_jobs(jobs):
        return {"jobs": [{"jobId": j, "status": "SUCCEEDED"} for j in jobs]}

    client.describe_jobs.side_effect = _describe_jobs
    backend = mod._AwsBatchBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    handles = [{"job_id": f"j{i}"} for i in range(150)]
    states = backend.poll_many(handles)
    assert len(states) == 150 and all(s.status == "SUCCEEDED" for s in states)
    assert client.describe_jobs.call_count == 2
    assert len(client.describe_jobs.call_args_list[0].kwargs["jobs"]) == 100
    assert len(client.describe_jobs.call_args_list[1].kwargs["jobs"]) == 50


def test_aws_batch_end_to_end(instance, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.submit_job.return_value = {"jobId": "jr_1"}
    calls = {"n": 0}

    def _describe_jobs(jobs):
        calls["n"] += 1
        status = "RUNNING" if calls["n"] == 1 else "SUCCEEDED"
        return {"jobs": [{"jobId": "jr_1", "status": status, "container": {"exitCode": 0 if status == "SUCCEEDED" else None}}]}

    client.describe_jobs.side_effect = _describe_jobs
    monkeypatch.setattr(mod._AwsBatchBackend, "_client", lambda self: client)

    h = Harness(mod, instance, asset_name="batch_etl", backend="aws_batch",
                aws_batch={"job_queue": "q", "job_definition": "d", "parameters": {"--d": "{partition_date}"}},
                partition_type="daily", partition_start="2026-12-01")
    collect = _cycle(h, partition_key="2026-12-01")
    assert collect.success
    [mat] = h.materializations("2026-12-01")
    assert mat.asset_materialization.metadata["aws_batch_exit_code"].value == 0


# --- BigQuery --------------------------------------------------------------------


@pytest.mark.parametrize(("state", "error_result", "status"), [
    ("PENDING", None, "RUNNING"), ("RUNNING", None, "RUNNING"),
    ("DONE", None, "SUCCEEDED"), ("DONE", {"message": "bad sql"}, "FAILED"),
])
def test_bigquery_status_mapping(state, error_result, status, monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    job = SimpleNamespace(state=state, error_result=error_result)
    client = MagicMock()
    client.get_job.return_value = job
    backend = mod._BigQueryBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    result = backend.poll({"job_id": "job1"})
    assert result.status == status
    if status == "FAILED":
        assert result.message == "bad sql"


def test_bigquery_submit_requires_sql():
    pytest.importorskip("google.cloud.bigquery")
    backend = mod._BigQueryBackend(SimpleNamespace(bigquery=SimpleNamespace(sql=None)))
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_bigquery_submit_binds_named_query_parameters(monkeypatch):
    bigquery = pytest.importorskip("google.cloud.bigquery")
    client = MagicMock()
    client.project = "proj"
    submitted_job = SimpleNamespace(job_id="job1", project="proj", location="US")
    client.query.return_value = submitted_job
    c = mod.DeferredExternalJobComponent(asset_name="x", backend="bigquery", bigquery={"sql": "select @partition_date"})
    backend = mod._BigQueryBackend(c)
    monkeypatch.setattr(backend, "_client", lambda: client)
    handle = backend.submit(SimpleNamespace(), {"partition_date": "2026-12-01", "partition_key": "2026-12-01"})
    job_config = client.query.call_args.kwargs["job_config"]
    params = {p.name: p.value for p in job_config.query_parameters}
    assert params["partition_date"] == "2026-12-01"
    assert params["partition_start"] is None  # not applicable to this run -- bound as a null param, not omitted
    assert all(isinstance(p, bigquery.ScalarQueryParameter) for p in job_config.query_parameters)
    assert handle == {"job_id": "job1", "project": "proj", "location": "US"}


def test_bigquery_collect_records_bytes_and_row_count(monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    job = SimpleNamespace(
        total_bytes_processed=1024, total_bytes_billed=2048,
        result=lambda: SimpleNamespace(total_rows=7),
    )
    client = MagicMock()
    client.get_job.return_value = job
    backend = mod._BigQueryBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    [result] = backend.collect(SimpleNamespace(log=MagicMock()), {"job_id": "job1"}, mod.JobState(mod.SUCCEEDED, metadata={}))
    assert result.metadata["bigquery_bytes_processed"] == 1024
    assert result.metadata["bigquery_bytes_billed"] == 2048
    assert result.metadata["bigquery_total_rows"] == 7


def test_bigquery_cancel_calls_cancel_job(monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    client = MagicMock()
    backend = mod._BigQueryBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    backend.cancel({"job_id": "job1", "project": "proj", "location": "US"})
    client.cancel_job.assert_called_once_with("job1", project="proj", location="US")


def test_bigquery_end_to_end(instance, monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    client = MagicMock()
    client.project = "proj"
    client.query.return_value = SimpleNamespace(job_id="job1", project="proj", location="US")
    calls = {"n": 0}

    def _get_job(job_id, project=None, location=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return SimpleNamespace(state="RUNNING", error_result=None)
        return SimpleNamespace(
            state="DONE", error_result=None, total_bytes_processed=99, total_bytes_billed=100,
            result=lambda: SimpleNamespace(total_rows=3),
        )

    client.get_job.side_effect = _get_job
    monkeypatch.setattr(mod._BigQueryBackend, "_client", lambda self: client)

    h = Harness(mod, instance, asset_name="bq_rollup", backend="bigquery",
                bigquery={"sql": "select * from t where d = @partition_date"},
                partition_type="daily", partition_start="2026-12-01")
    collect = _cycle(h, partition_key="2026-12-01")
    assert collect.success
    [mat] = h.materializations("2026-12-01")
    assert mat.asset_materialization.metadata["bigquery_total_rows"].value == 3


# --- Redshift Data API -------------------------------------------------------------


@pytest.mark.parametrize(("status", "mapped"), [
    ("SUBMITTED", "RUNNING"), ("PICKED", "RUNNING"), ("STARTED", "RUNNING"),
    ("FINISHED", "SUCCEEDED"), ("ABORTED", "CANCELED"), ("FAILED", "FAILED"),
])
def test_redshift_data_status_mapping(status, mapped, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_statement.return_value = {"Status": status, "Error": "boom"}
    backend = mod._RedshiftDataBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    result = backend.poll({"statement_id": "s1"})
    assert result.status == mapped
    if mapped == "FAILED":
        assert result.message == "boom"


def test_redshift_data_submit_requires_sql_and_database():
    pytest.importorskip("boto3")
    backend = mod._RedshiftDataBackend(SimpleNamespace(redshift_data=SimpleNamespace(sql=None, database=None)))
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_redshift_data_submit_requires_exactly_one_of_cluster_or_workgroup():
    pytest.importorskip("boto3")
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="redshift_data",
        redshift_data={
            "sql": "select 1", "database": "db",
            "cluster_identifier": "c1", "workgroup_name": "wg1", "db_user": "u",
        },
    )
    backend = mod._RedshiftDataBackend(c)
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_redshift_data_cluster_requires_db_user_or_secret_arn():
    pytest.importorskip("boto3")
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="redshift_data",
        redshift_data={"sql": "select 1", "database": "db", "cluster_identifier": "c1"},
    )
    backend = mod._RedshiftDataBackend(c)
    with pytest.raises(ValueError):
        backend.submit(SimpleNamespace(), {})


def test_redshift_data_submit_binds_only_present_partition_tokens(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt1"}
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="redshift_data",
        redshift_data={
            "sql": "select * from t where d = :partition_date",
            "database": "db", "workgroup_name": "wg1",
        },
    )
    backend = mod._RedshiftDataBackend(c)
    monkeypatch.setattr(backend, "_client", lambda: client)
    handle = backend.submit(SimpleNamespace(), {"partition_date": "2026-12-01", "partition_key": "2026-12-01"})
    kwargs = client.execute_statement.call_args.kwargs
    assert kwargs["WorkgroupName"] == "wg1" and "ClusterIdentifier" not in kwargs
    assert sorted(kwargs["Parameters"], key=lambda p: p["name"]) == [
        {"name": "partition_date", "value": "2026-12-01"}, {"name": "partition_key", "value": "2026-12-01"},
    ]
    assert handle == {"statement_id": "stmt1"}


def test_redshift_data_submit_with_cluster_and_secret_arn(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt1"}
    c = mod.DeferredExternalJobComponent(
        asset_name="x", backend="redshift_data",
        redshift_data={
            "sql": "select 1", "database": "db",
            "cluster_identifier": "c1", "secret_arn": "arn:aws:secretsmanager:1",
        },
    )
    backend = mod._RedshiftDataBackend(c)
    monkeypatch.setattr(backend, "_client", lambda: client)
    backend.submit(SimpleNamespace(), {})
    kwargs = client.execute_statement.call_args.kwargs
    assert kwargs["ClusterIdentifier"] == "c1" and kwargs["SecretArn"] == "arn:aws:secretsmanager:1"
    assert "Parameters" not in kwargs


def test_redshift_data_collect_records_row_and_size_counts(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.describe_statement.return_value = {"Status": "FINISHED", "ResultRows": 42, "ResultSize": 2048}
    backend = mod._RedshiftDataBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    [result] = backend.collect(SimpleNamespace(), {"statement_id": "s1"}, mod.JobState(mod.SUCCEEDED, metadata={}))
    assert result.metadata["redshift_data_result_rows"] == 42
    assert result.metadata["redshift_data_result_size"] == 2048


def test_redshift_data_cancel_calls_cancel_statement(monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    backend = mod._RedshiftDataBackend(SimpleNamespace())
    monkeypatch.setattr(backend, "_client", lambda: client)
    backend.cancel({"statement_id": "s1"})
    client.cancel_statement.assert_called_once_with(Id="s1")


def test_redshift_data_end_to_end(instance, monkeypatch):
    pytest.importorskip("boto3")
    client = MagicMock()
    client.execute_statement.return_value = {"Id": "stmt1"}
    calls = {"n": 0}

    def _describe_statement(Id):
        calls["n"] += 1
        if calls["n"] == 1:
            return {"Status": "STARTED"}
        return {"Status": "FINISHED", "ResultRows": 5, "ResultSize": 512}

    client.describe_statement.side_effect = _describe_statement
    monkeypatch.setattr(mod._RedshiftDataBackend, "_client", lambda self: client)

    h = Harness(mod, instance, asset_name="redshift_rollup", backend="redshift_data",
                redshift_data={
                    "sql": "insert into t select * from s where d = :partition_date",
                    "database": "analytics", "workgroup_name": "wg1",
                },
                partition_type="daily", partition_start="2026-12-01")
    collect = _cycle(h, partition_key="2026-12-01")
    assert collect.success
    [mat] = h.materializations("2026-12-01")
    assert mat.asset_materialization.metadata["redshift_data_result_rows"].value == 5


def test_unknown_backend_is_rejected_by_the_schema():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        mod.DeferredExternalJobComponent(asset_name="x", backend="airflow")


def test_component_loads_through_yaml_type_string(tmp_path):
    """example.yaml parses and builds (the same check the manifest validator runs)."""
    import yaml

    doc = yaml.safe_load((Path(mod.__file__).parent / "example.yaml").read_text(encoding="utf-8"))
    component = mod.DeferredExternalJobComponent(**doc["attributes"])
    repo = component.build_defs(None).get_repository_def()
    assert dg.AssetKey(["analytics", "daily_trades"]) in repo.assets_defs_by_key


# ── Nested config blocks: real Resolver YAML-loading path ───────────────────
#
# A nested dg.Model's own @model_validator(mode="before") runs on the raw dict Dagster's
# Resolver hands it from YAML (confirmed live, same question this repo already confirmed
# matters for soda_check and sql_server_stored_procedure_workspace's own Resolver quirks).
# This exercises that for real -- not just by constructing DeferredExternalJobComponent
# directly in Python (which every other test above does, and which would pass even if the
# nested model_validator never fired through the real component-loading path).


def test_nested_databricks_job_parameters_coerced_through_real_yaml_resolver(tmp_path):
    """databricks.job_parameters is Dict[str, str]; YAML naturally gives an int/bool for an
    unquoted numeric-looking or boolean-looking scalar value. DatabricksConfig's own
    @model_validator(mode="before") must coerce those BEFORE Pydantic's own Dict[str, str]
    validation rejects them -- confirmed through the real Dagster Components/Resolver
    YAML-loading path (dagster.components.testing.create_defs_folder_sandbox + build_all_defs),
    not just a direct Python construction of the component."""
    import sys

    from dagster.components.testing import create_defs_folder_sandbox

    shim_name = "_deferred_external_job_nested_coercion_shim"
    comp_path = Path(mod.__file__).resolve()
    shim_path = tmp_path / f"{shim_name}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{shim_name}_real', {str(comp_path)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "DeferredExternalJobComponent = mod.DeferredExternalJobComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))

    try:
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "nested_coercion"
            d.mkdir()
            (d / "defs.yaml").write_text(
                "type: " + f"{shim_name}.DeferredExternalJobComponent\n"
                "attributes:\n"
                "  asset_name: probe/x\n"
                "  backend: databricks\n"
                "  databricks:\n"
                "    host: https://dbc\n"
                "    token_env_var: TOK\n"
                "    job_id: 123\n"
                "    job_parameters:\n"
                "      retries: 3\n"
                "      overwrite: true\n", encoding="utf-8"
            )
            # Without DatabricksConfig's own model_validator(mode="before") coercing `retries: 3`
            # and `overwrite: true` to strings first, Pydantic's Dict[str, str] field validation
            # on job_parameters would reject these raw int/bool values and build_all_defs would
            # raise a ValidationError here -- so a clean build is the real, through-the-Resolver
            # confirmation that the nested coercion fired.
            with sb.build_all_defs() as defs:
                repo = defs.get_repository_def()
                assert dg.AssetKey(["probe", "x"]) in repo.assets_defs_by_key
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop(f"{shim_name}_real", None)
