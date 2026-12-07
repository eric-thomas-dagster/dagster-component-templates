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
        mod, instance, asset_name="dbt/daily", backend="dbt_cloud", dbt_cloud_base_url=dbt_cloud_url,
        dbt_cloud_account_id=1, dbt_cloud_job_id=9, dbt_cloud_auth_token_env_var="DBT_CLOUD_TOKEN",
        dbt_cloud_steps_override=["dbt build --vars '{day: {partition_date}}'"],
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
            lines = Path(handle["messages_path"]).read_text().splitlines()
            return mod._merge_metadata(mod._replay_pipes_messages(context, lines), state.metadata)

    monkeypatch.setitem(mod._BACKENDS, "databricks", FilePipes)
    h = Harness(mod, instance, asset_name="events", backend="databricks",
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

    h = Harness(mod, instance, asset_name="trades", backend="databricks", databricks_host="https://dbc",
                databricks_token_env_var="DATABRICKS_TOKEN", databricks_job_id=1,
                databricks_job_parameters={"run_date": "{partition_date}", "env": "prod"},
                databricks_pipes_volume=str(tmp_path), partition_type="daily", partition_start="2026-12-01")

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
    h = Harness(mod, instance, asset_name="snow", backend="snowflake", snowflake_account="a", snowflake_user="u",
                snowflake_sql="insert into t select * from s where d = %(partition_date)s",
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


def test_unknown_backend_is_rejected_by_the_schema():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        mod.DeferredExternalJobComponent(asset_name="x", backend="airflow")


def test_component_loads_through_yaml_type_string(tmp_path):
    """example.yaml parses and builds (the same check the manifest validator runs)."""
    import yaml

    doc = yaml.safe_load((Path(mod.__file__).parent / "example.yaml").read_text())
    component = mod.DeferredExternalJobComponent(**doc["attributes"])
    repo = component.build_defs(None).get_repository_def()
    assert dg.AssetKey(["analytics", "daily_trades"]) in repo.assets_defs_by_key
