"""Components that start something elsewhere (a container, a function, a stored procedure, a file transfer) can run once
per partition, and the partition's date reaches what they start. Each runs for real against a fake of its one outside service."""
import importlib.util
import json
import re
import sys
import types
from pathlib import Path
from types import SimpleNamespace as NS

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
INFRA = "assets/infrastructure/"
DAILY = {"partition_type": "daily", "partition_start": "2026-01-01"}
DAY = "{partition_date}"
NAMES = [INFRA + n for n in (
    "http_file_download_asset", "fsspec_delete_asset", "azure_batch_task_asset", "python_asset", "s3_create_object_asset",
    "supabase_edge_function_trigger", "cloud_run_job_trigger_asset", "cloud_functions_invoke_asset", "docker_container_asset",
    "temporal_workflow_trigger", "ftp_transfer_asset", "spark_k8s_operator_asset", "precisely_connect_job_trigger",
    "azure_ml_pipeline_job_asset", "webhook_callback_asset", "temporal_query_asset", "temporal_signal_asset", "wait_until_asset")] + ["assets/data-warehouse/snowflake_stored_procedure_call_asset"]


def _component(rel):
    p = ROOT / rel / "component.py"
    spec = importlib.util.spec_from_file_location("run_step_" + p.parent.name, p)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return next(v for k, v in vars(mod).items() if isinstance(v, type) and v.__module__ == spec.name and issubclass(v, dg.Component))


def _run(rel, resources=None, **attributes):
    """One partitioned run and one without partitions; the materialization metadata of each."""
    out = []
    for extra, key in ((DAILY, "2026-01-03"), ({}, None)):
        asset = next(a for a in _component(rel)(**attributes, **extra).build_defs(None).assets if hasattr(a, "node_def"))
        result = dg.materialize([asset], partition_key=key, resources=resources or {})
        assert result.success
        out.append(result.asset_materializations_for_node(asset.node_def.name)[0].metadata)
    return out


def _modules(monkeypatch, **modules):
    for name, values in modules.items():
        name = name.replace("__", ".")
        module = types.ModuleType(name)
        vars(module).update(values)
        monkeypatch.setitem(sys.modules, name, module)
        parent, _, child = name.rpartition(".")
        if parent in sys.modules:
            monkeypatch.setattr(sys.modules[parent], child, module, raising=False)


@pytest.mark.parametrize("rel", NAMES)
def test_partition_settings_are_in_the_form(rel):
    schema = json.loads((ROOT / rel / "schema.json").read_text(encoding="utf-8"))["attributes"]
    fields = _component(rel).model_fields
    for name in ("partition_type", "partition_start", "partition_values", "dynamic_partition_name", "partition_dimensions",
                 "partition_cron_schedule", "partition_cron_fmt", "partition_end_offset", "partition_timezone"):
        assert name in schema and name in fields, name


def test_download_url_and_destination():
    day, plain = _run(INFRA + "http_file_download_asset", asset_name="a", url=f"https://x.test/{DAY}.csv", dest_url=f"memory://in/{DAY}.csv", dry_run=True)
    assert (day["url"].value, day["destination"].value) == ("https://x.test/2026-01-03.csv", "memory://in/2026-01-03.csv")
    assert plain["url"].value == f"https://x.test/{DAY}.csv"


def test_file_transfer_paths():
    day, _ = _run(INFRA + "ftp_transfer_asset", asset_name="a", resource_key="ftp", operation="receive", remote_path=f"/out/{DAY}/*.csv", local_dir=f"in/{DAY}", dry_run=True)
    assert "/out/2026-01-03/*.csv -> in/2026-01-03" in day["plan"].value


def test_delete_only_touches_the_partition(tmp_path):
    for d in ("2026-01-02", "2026-01-03"):
        (tmp_path / d).mkdir()
        (tmp_path / d / "a.txt").write_text("x", encoding="utf-8")
    _run(INFRA + "fsspec_delete_asset", asset_name="a", path=f"{tmp_path.as_posix()}/{DAY}", wildcard="*.txt")
    assert [p.parent.name for p in tmp_path.rglob("*.txt")] == ["2026-01-02"]


def test_python_params(tmp_path):
    out = tmp_path / "seen.txt"
    _run(INFRA + "python_asset", asset_name="a", params={"day": DAY, "out": out.as_posix()},
         code="with open(params['out'], 'a', encoding='utf-8') as f:\n    f.write(params['day'] + '\\n')")
    assert out.read_text(encoding="utf-8").split() == ["2026-01-03", DAY]


def test_s3_key_and_contents(monkeypatch):
    put = []
    _modules(monkeypatch, boto3={"client": lambda *a, **k: NS(put_object=lambda **kw: put.append(kw))})
    _run(INFRA + "s3_create_object_asset", asset_name="a", bucket="b", key=f"done/{DAY}", data=f"finished {DAY}", replace=True)
    assert [(p["Key"], p["Body"]) for p in put] == [("done/2026-01-03", b"finished 2026-01-03"), (f"done/{DAY}", f"finished {DAY}".encode())]


def test_supabase_payload_and_headers():
    sent = []
    client = NS(functions=NS(invoke=lambda name, options: sent.append(options) or {"ok": True}))
    _run(INFRA + "supabase_edge_function_trigger", resources={"supabase": NS(get_client=lambda: client)}, asset_key="a",
         function_name="f", resource_key="supabase", payload={"days": [DAY]}, headers={"x-day": DAY})
    assert sent[0]["body"] == {"days": ["2026-01-03"]} and sent[0]["headers"] == {"x-day": "2026-01-03"}
    assert sent[1]["body"] == {"days": [DAY]}


def test_docker_command_and_environment(monkeypatch):
    calls = []
    _modules(monkeypatch, dagster_docker={"execute_docker_container": lambda **k: calls.append(k)})
    _run(INFRA + "docker_container_asset", asset_name="a", image="i", command=["run", "--day", DAY], env_vars={"DAY": DAY})
    assert calls[0]["command"] == ["run", "--day", "2026-01-03"]
    assert {"DAY=2026-01-03", "DAGSTER_PARTITION_KEY=2026-01-03"} <= set(calls[0]["env_vars"])
    assert calls[1]["command"] == ["run", "--day", DAY] and calls[1]["env_vars"] == [f"DAY={DAY}"]


def test_snowflake_arguments(monkeypatch):
    sql = []
    cursor = NS(execute=lambda q, *a: sql.append(q), fetchone=lambda: None, close=lambda: None, sfqid="q", description=[])
    connector = {"connect": lambda **k: NS(cursor=lambda: cursor, close=lambda: None)}
    _modules(monkeypatch, snowflake={}, snowflake__connector=connector)
    monkeypatch.setenv("SNOW", "x")
    cls = _component(NAMES[-1])
    needed = {n: "SNOW" if n.endswith("_env_var") else "x" for n, f in cls.model_fields.items() if f.is_required()}
    _run(NAMES[-1], **{**needed, "asset_key": "a", "arguments": [DAY, 3]})
    calls = [q for q in sql if q.startswith("CALL")]
    assert calls[0].endswith("('2026-01-03', 3)") and calls[1].endswith(f"('{DAY}', 3)")


def test_temporal_id_and_arguments(monkeypatch):
    started = []

    class Client:
        @staticmethod
        async def connect(**k):
            return Client()

        async def start_workflow(self, name, args, **k):
            started.append((k["id"], args))
            return NS(result_run_id="r", first_execution_run_id="r")

    _modules(monkeypatch, temporalio={}, temporalio__client={"Client": Client}, temporalio__service={"TLSConfig": object})
    _run(INFRA + "temporal_workflow_trigger", asset_key="a", target_host="h:1", namespace="n", workflow_type="W", task_queue="q",
         workflow_id="load-{partition_date}", workflow_args=[DAY], workflow_arg={"day": DAY}, wait_for_result=False)
    assert started[0] == ("load-2026-01-03", ["2026-01-03", {"day": "2026-01-03"}])


@pytest.mark.parametrize("kind", ["query", "signal"])
def test_temporal_query_and_signal(monkeypatch, kind):
    seen = []

    class Client:
        @staticmethod
        async def connect(**k):
            return Client()

        def get_workflow_handle(self, workflow_id, **k):
            async def call(name, *args, **kw):
                seen.append((workflow_id, list(kw.get("args") or args)))
                return 1
            return NS(query=call, signal=call)

    _modules(monkeypatch, temporalio={}, temporalio__client={"Client": Client}, temporalio__service={"TLSConfig": object})
    _run(INFRA + f"temporal_{kind}_asset", asset_key="a", target_host="h:1", namespace="n", workflow_id="load-{partition_date}",
         **{f"{kind}_name": "q", f"{kind}_args": [DAY]})
    assert seen[0] == ("load-2026-01-03", ["2026-01-03"])


def test_precisely_parameters(monkeypatch):
    sent = []
    _modules(monkeypatch, requests={"post": lambda url, **k: sent.append(k["json"]) or NS(raise_for_status=lambda: None, text="1", json=lambda: {"jobRunId": "1"})})
    _run(INFRA + "precisely_connect_job_trigger", resources={"p": NS(host="https://p.test", api_token="t")}, asset_key="a", job_id="j", resource_key="p", parameters={"day": DAY})
    assert [b["parameters"] for b in sent] == [{"day": "2026-01-03"}, {"day": DAY}]


def test_spark_application(monkeypatch):
    import subprocess

    applied = []

    def kubectl(args, **k):
        if "apply" in args:
            applied.append(Path(args[-1]).read_text(encoding="utf-8"))
        return NS(returncode=0, stdout=json.dumps({"status": {"applicationState": {"state": "COMPLETED"}}}), stderr="")

    monkeypatch.setattr(subprocess, "run", kubectl)
    _run(INFRA + "spark_k8s_operator_asset", asset_name="a", group_name="g", spark_application_name="load-{partition_date}", namespace="n",
         spark_application_body={"arguments": [DAY]}, poll_interval_seconds=0)
    assert "name: load-2026-01-03" in applied[0] and "- '2026-01-03'" in applied[0] and DAY in applied[1]


def test_azure_ml_parameters(monkeypatch):
    sent = []
    cls = _component(INFRA + "azure_ml_pipeline_job_asset")
    monkeypatch.setattr(cls, "credential", lambda self: NS(get_token=lambda scope: NS(token="t")))
    _modules(monkeypatch, requests={"post": lambda url, **k: sent.append(k["json"]) or NS(status_code=200, content=b"x", json=lambda: {"Id": "1"})})
    asset = cls(asset_name="a", subscription_id="s", resource_group="r", workspace_name="w", region="e", published_pipeline_id="p", experiment_name="x",
                parameters={"day": DAY}, wait_for_completion=False, **DAILY).build_defs(None).assets[0]
    assert dg.materialize([asset], partition_key="2026-01-03").success
    assert "2026-01-03" in json.dumps(sent[0]) and DAY not in json.dumps(sent[0])


def test_webhook_url():
    day, plain = _run(INFRA + "webhook_callback_asset", asset_name="a", url=f"https://x.test/{DAY}", body={"day": DAY}, dry_run=True)
    assert (day["url"].value, plain["url"].value) == ("https://x.test/2026-01-03", f"https://x.test/{DAY}")


def test_wait_for_the_partitions_file(tmp_path):
    (tmp_path / "2026-01-03.csv").write_text("x", encoding="utf-8")
    cls = _component(INFRA + "wait_until_asset")
    for key, found in (("2026-01-03", True), ("2026-01-04", False)):
        asset = cls(asset_name="a", condition="file_exists", file_pattern=f"{tmp_path.as_posix()}/{DAY}.csv", template_vars=True,
                    poll_seconds=0.05, timeout_seconds=0.3, **DAILY).build_defs(None).assets[0]
        assert dg.materialize([asset], partition_key=key, raise_on_error=False).success is found


def test_azure_batch_command(monkeypatch):
    cls = _component(INFRA + "azure_batch_task_asset")
    seen = []
    task = NS(state="completed", execution_info=NS(exit_code=0, result="success", failure_info=None))
    client = NS(job=NS(add=lambda j: None, delete=lambda j: None), file=NS(get_from_task=lambda *a: [b""]),
                task=NS(add=lambda job_id, task: seen.append(task), get=lambda *a: task))
    _modules(monkeypatch, azure={}, azure__batch={}, azure__batch__models={"JobAddParameter": lambda **k: k, "PoolInformation": lambda **k: k})
    monkeypatch.setattr(cls, "client", lambda self: client)
    monkeypatch.setattr(cls, "task_parameter", lambda self, *a, **k: (self.command_line, self.environment))
    needed = {n: "x" for n, f in cls.model_fields.items() if f.is_required()}
    asset = cls(**{**needed, "asset_name": "a", "pool_id": "p", "command_line": f"run {DAY}", "environment": {"DAY": DAY}, **DAILY}).build_defs(None).assets[0]
    assert dg.materialize([asset], partition_key="2026-01-03").success
    assert seen == [("run 2026-01-03", {"DAY": "2026-01-03"})]


def _google(monkeypatch, **more):
    creds = NS(from_service_account_info=lambda *a, **k: NS(refresh=lambda r: None, token="t"))
    _modules(monkeypatch, google={}, google__oauth2={}, google__oauth2__service_account={"Credentials": creds, "IDTokenCredentials": creds},
             google__oauth2__id_token={"fetch_id_token": None}, google__auth={}, google__auth__transport={},
             google__auth__transport__requests={"Request": object, "AuthorizedSession": object}, **more)


def test_cloud_run_arguments(monkeypatch):
    sent = []
    done = NS(done=lambda: True, result=lambda: NS(name="e"))
    client = NS(job_path=lambda *a: "/".join(a), run_job=lambda request: sent.append(request) or done)
    request = type("RunJobRequest", (dict,), {"Overrides": type("Overrides", (dict,), {"ContainerOverride": dict})})
    _google(monkeypatch, google__cloud={}, google__cloud__run_v2={"JobsClient": lambda credentials: client, "RunJobRequest": request, "EnvVar": dict},
            google__api_core={}, google__api_core__exceptions={"NotFound": KeyError, "PermissionDenied": PermissionError})
    _run(INFRA + "cloud_run_job_trigger_asset", asset_name="a", credentials={"project_id": "p"}, location="l", job_name="j",
         container_overrides=[{"args": ["--day", DAY], "env": [{"name": "DAY", "value": DAY}]}])
    override = sent[0]["overrides"]["container_overrides"][0]
    assert override["args"] == ["--day", "2026-01-03"] and override["env"][0]["value"] == "2026-01-03"


def test_cloud_function_payload(monkeypatch):
    sent = []
    _google(monkeypatch)
    _modules(monkeypatch, requests={"request": lambda m, u, **k: sent.append(k) or NS(status_code=200, json=lambda: {}, text="")})
    _run(INFRA + "cloud_functions_invoke_asset", asset_name="a", credentials={"project_id": "p"}, function_url="https://f.test", payload={"day": DAY}, headers={"x-day": DAY})
    assert sent[0]["json"] == {"day": "2026-01-03"} and sent[0]["headers"]["x-day"] == "2026-01-03"


def test_shared_blocks_are_identical_copies():
    for block in ("partitions-def builder", "partition-vars helper"):
        texts = {re.search(rf"# BEGIN {block}.*?# END {block}", (ROOT / rel / "component.py").read_text(encoding="utf-8"), re.S).group(0)
                 for rel in NAMES + [INFRA + "abinitio_run_asset"]}
        assert len(texts) == 1, block
