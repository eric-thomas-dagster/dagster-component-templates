"""Task add + poll with azure.batch faked at its boundary (models as kwargs records, a recording
client). The model names / kwargs were checked against azure-batch 14.2's real models; nothing ran
against a live Batch account."""
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()

BASE = dict(asset_name="batch/score", batch_account_url="https://b.eastus.batch.azure.com", batch_account_name="b",
            batch_account_key_env_var="T_BATCH_KEY", pool_id="pool1", command_line="python score.py")


class _Rec:
    def __init__(self, **kw):
        self.__dict__.update(kw)


class _Enum:
    def __init__(self, value):
        self.value = value


def _vm_pool(sku):
    return types.SimpleNamespace(virtual_machine_configuration=types.SimpleNamespace(node_agent_sku_id=sku),
                                 cloud_service_configuration=None)


@pytest.fixture
def batch(monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setenv("T_BATCH_KEY", "key")
    models = types.ModuleType("azure.batch.models")
    for n in ("ResourceFile", "TaskConstraints", "UserIdentity", "AutoUserSpecification", "TaskAddParameter",
              "EnvironmentSetting", "JobAddParameter", "PoolInformation"):
        setattr(models, n, type(n, (_Rec,), {}))
    models.AutoUserScope = types.SimpleNamespace(pool="pool", task="task")
    models.ElevationLevel = types.SimpleNamespace(admin="admin", non_admin="nonadmin")
    state = types.SimpleNamespace(calls=[], states=["active", "running", "completed"], exit_code=0, result="success",
                                  failure=None, files={"stdout.txt": b"scored 3 files"},
                                  pool=_vm_pool("batch.node.ubuntu 22.04"), job=None)

    class Client:
        def __init__(self, creds, batch_url):
            state.calls.append(("client", creds.args, batch_url))
            self.job = types.SimpleNamespace(add=lambda p: state.calls.append(("job.add", p)),
                                             delete=lambda j: state.calls.append(("job.delete", j)),
                                             get=lambda j: (state.calls.append(("job.get", j)), state.job)[1])
            self.pool = types.SimpleNamespace(get=lambda p: (state.calls.append(("pool.get", p)), state.pool)[1])
            self.task = types.SimpleNamespace(
                add=lambda job_id, task: state.calls.append(("task.add", job_id, task)),
                get=lambda job_id, task_id: types.SimpleNamespace(
                    state=_Enum(state.states.pop(0)),
                    execution_info=types.SimpleNamespace(exit_code=state.exit_code, result=_Enum(state.result), failure_info=state.failure)),
                terminate=lambda j, t: state.calls.append(("task.terminate", j, t)),
            )
            self.file = types.SimpleNamespace(get_from_task=lambda j, t, name: iter([state.files[name]]) if name in state.files else (_ for _ in ()).throw(KeyError(name)))

    batch_pkg = types.ModuleType("azure.batch")
    batch_pkg.BatchServiceClient = Client
    auth = types.ModuleType("azure.batch.batch_auth")
    auth.SharedKeyCredentials = type("SharedKeyCredentials", (), {"__init__": lambda self, *a: setattr(self, "args", a)})
    for name, m in {"azure": types.ModuleType("azure"), "azure.batch": batch_pkg, "azure.batch.models": models, "azure.batch.batch_auth": auth}.items():
        monkeypatch.setitem(sys.modules, name, m)
    return state


def _run(**kw):
    comp = mod.AzureBatchTaskAssetComponent(**{**BASE, **kw})
    return dg.materialize(comp.build_defs(context=None).assets, raise_on_error=False)


def _call(state, name):
    return [c for c in state.calls if c[0] == name]


def test_creates_a_job_adds_the_task_waits_and_deletes_the_job(batch, monkeypatch):
    monkeypatch.setenv("T_SAS_URL", "https://st.blob.core.windows.net/scripts?sv=x")
    result = _run(resource_files=[{"storage_container_url_env_var": "T_SAS_URL", "blob_prefix": "score/"}, {"http_url": "https://x/a.py", "file_path": "a.py"}],
                  environment={"MODE": "full"}, extended_properties={"date": "2026-12-14"}, retention_days=1, max_task_retry_count=2)
    assert result.success
    assert _call(batch, "client")[0][1:] == (("b", "key"), "https://b.eastus.batch.azure.com")
    (job_add,) = _call(batch, "job.add")
    assert job_add[1].pool_info.pool_id == "pool1"
    (task_add,) = _call(batch, "task.add")
    job_id, task = task_add[1], task_add[2]
    assert job_id == job_add[1].id and task.command_line == "python score.py"
    assert task.resource_files[0].storage_container_url.endswith("?sv=x") and task.resource_files[0].blob_prefix == "score/"
    assert task.resource_files[1].http_url == "https://x/a.py"
    env = {e.name: e.value for e in task.environment_settings}
    assert env == {"MODE": "full", "ACTIVITY_EXTENDED_PROPERTIES": '{"date": "2026-12-14"}'}
    assert task.constraints.max_task_retry_count == 2 and task.constraints.retention_time.days == 1
    assert task.user_identity.auto_user.elevation_level == "nonadmin"
    assert _call(batch, "job.delete") == [("job.delete", job_id)]
    assert result.asset_materializations_for_node("batch__score")[0].metadata["exit_code"].value == 0


def test_non_zero_exit_fails_and_still_deletes_the_job(batch):
    batch.exit_code, batch.result = 3, "failure"
    assert not _run().success
    assert len(_call(batch, "job.delete")) == 1


def test_existing_job_is_not_created_or_deleted(batch):
    assert _run(pool_id=None, job_id="adf-job").success
    assert _call(batch, "job.add") == [] and _call(batch, "job.delete") == []
    assert _call(batch, "task.add")[0][1] == "adf-job"


def test_timeout_terminates_the_task(batch):
    batch.states = ["running"] * 10
    assert not _run(timeout_seconds=30, poll_interval_seconds=15).success
    assert len(_call(batch, "task.terminate")) == 1


def test_needs_a_pool_or_job():
    with pytest.raises(ValueError):
        mod.AzureBatchTaskAssetComponent(**{**BASE, "pool_id": None}).build_defs(context=None)


def test_dry_run_sends_nothing(batch):
    assert _run(dry_run=True).success
    assert batch.calls == []


def test_batch_id():
    assert mod.batch_id("batch/score", "abc") == "batch-score-abc"
    assert len(mod.batch_id("x" * 100)) == 64


# ── reference_files (ADF activity.json / linkedServices.json / datasets.json) ──────────────────
import base64
import json
import shlex
import shutil
import subprocess

LS = [{"name": "BlobStore", "properties": {"type": "AzureBlobStorage", "typeProperties": {"serviceEndpoint": "https://st.blob.core.windows.net"}}}]
DS = [{"name": "InputFiles", "properties": {"type": "Binary", "linkedServiceName": {"referenceName": "BlobStore", "type": "LinkedServiceReference"}}}]


def test_default_command_line_and_files_unchanged_without_reference_files(batch):
    assert _run(extended_properties={"a": 1}).success
    task = _call(batch, "task.add")[0][2]
    assert task.command_line == "python score.py" and task.resource_files is None


def test_activity_json_has_adfs_custom_activity_shape():
    comp = mod.AzureBatchTaskAssetComponent(**BASE, extended_properties={"date": "d"}, retention_days=2,
                                            reference_files={"activity_name": "ScoreFiles", "linked_services": LS, "datasets": DS})
    files = comp.reference_file_contents()
    assert set(files) == {"activity.json", "linkedServices.json", "datasets.json"}
    activity = json.loads(files["activity.json"])
    assert activity == {"name": "ScoreFiles", "type": "Custom", "typeProperties": {
        "command": "python score.py", "extendedProperties": {"date": "d"}, "retentionTimeInDays": 2,
        "referenceObjects": {"linkedServices": [{"referenceName": "BlobStore", "type": "LinkedServiceReference"}],
                             "datasets": [{"referenceName": "InputFiles", "type": "DatasetReference"}]}}}
    assert json.loads(files["linkedServices.json"]) == LS and json.loads(files["datasets.json"]) == DS


def test_activity_only_and_activity_off():
    comp = mod.AzureBatchTaskAssetComponent(**BASE, reference_files={})
    assert list(comp.reference_file_contents()) == ["activity.json"]
    assert json.loads(comp.reference_file_contents()["activity.json"])["name"] == "batch/score"
    comp = mod.AzureBatchTaskAssetComponent(**BASE, reference_files={"activity": False, "datasets": DS})
    assert list(comp.reference_file_contents()) == ["datasets.json"]


def test_upload_delivery_puts_blobs_and_attaches_resource_files(batch, monkeypatch):
    monkeypatch.setenv("T_REF_SAS", "https://st.blob.core.windows.net/refs?sv=1&sig=abc")
    puts = []
    monkeypatch.setattr(mod, "_put_blob", lambda url, data: puts.append((url, data)))
    assert _run(reference_files={"linked_services": LS, "upload_container_url_env_var": "T_REF_SAS"},
                resource_files=[{"http_url": "https://x/a.py", "file_path": "a.py"}]).success
    task_add = _call(batch, "task.add")[0]
    job_id, task = task_add[1], task_add[2]
    assert task.command_line == "python score.py"
    assert [u.split("?")[0].rsplit("/", 1)[1] for u, _ in puts] == ["activity.json", "linkedServices.json"]
    for url, _ in puts:
        assert url.startswith(f"https://st.blob.core.windows.net/refs/dagster-reference-files/{job_id}/{task.id}/")
        assert url.endswith("?sv=1&sig=abc")
    assert json.loads(puts[1][1]) == LS
    assert [(f.http_url, f.file_path) for f in task.resource_files] == [
        ("https://x/a.py", "a.py"), (puts[0][0], "activity.json"), (puts[1][0], "linkedServices.json")]


def test_upload_delivery_needs_its_env_var(batch, monkeypatch):
    monkeypatch.delenv("T_REF_MISSING", raising=False)
    assert not _run(reference_files={"upload_container_url_env_var": "T_REF_MISSING"}).success


def test_linux_command_line_delivery_writes_the_files_then_runs_the_command(batch, tmp_path):
    assert _run(command_line="cat activity.json", reference_files={"datasets": DS}).success
    cmd = _call(batch, "task.add")[0][2].command_line
    assert cmd.startswith("/bin/sh -c '") and cmd.endswith("cat activity.json'")
    sh = shutil.which("sh")
    if not sh or not shutil.which("base64"):
        pytest.skip("no sh/base64 here")
    argv = shlex.split(cmd)
    out = subprocess.run([sh, *argv[1:]], cwd=tmp_path, capture_output=True, text=True, check=True, encoding="utf-8").stdout
    assert json.loads(out)["typeProperties"]["command"] == "cat activity.json"
    assert json.loads((tmp_path / "datasets.json").read_text(encoding="utf-8")) == DS


def test_linux_wrapper_quotes_single_quotes_and_keeps_the_exit_code(tmp_path):
    cmd = mod.wrap_command_line("echo 'it''s' && exit 3", {"a.json": b'{"x": "y\'z"}'}, "linux")
    sh = shutil.which("sh")
    if not sh or not shutil.which("base64"):
        pytest.skip("no sh/base64 here")
    proc = subprocess.run([sh, *shlex.split(cmd)[1:]], cwd=tmp_path, capture_output=True, text=True, encoding="utf-8", errors="replace")
    assert proc.returncode == 3 and proc.stdout.strip() == "its"
    assert (tmp_path / "a.json").read_bytes() == b'{"x": "y\'z"}'


def test_windows_command_line_delivery_is_an_encoded_powershell_script():
    cmd = mod.wrap_command_line('run.bat "a b" it\'s', {"activity.json": b"{}"}, "windows")
    assert cmd.startswith("powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -EncodedCommand ")
    script = base64.b64decode(cmd.rsplit(" ", 1)[1]).decode("utf-16-le")
    assert "[IO.File]::WriteAllBytes((Join-Path (Get-Location) 'activity.json'), [Convert]::FromBase64String('e30='))" in script
    assert "-ArgumentList ('/c ' + 'run.bat \"a b\" it''s')" in script
    assert script.rstrip().endswith("exit $p.ExitCode")


@pytest.mark.parametrize("bad", [
    {"linked_services": [{"name": "S", "properties": {"typeProperties": {"connectionString": "DefaultEndpointsProtocol=https;AccountKey=x"}}}]},
    {"datasets": [{"name": "D", "properties": {"password": "p"}}]},
    {"linked_services": [{"name": "S", "properties": {"typeProperties": {"accountKey": "k"}}}]},
    {"unknown_key": 1},
    {"os": "mac"},
    {"datasets": {"name": "not a list"}},
])
def test_reference_files_validation(bad):
    with pytest.raises(ValueError):
        mod.AzureBatchTaskAssetComponent(**BASE, reference_files=bad).build_defs(context=None)


def test_key_vault_reference_objects_are_allowed():
    ls = [{"name": "S", "properties": {"typeProperties": {"accountKey": {"type": "AzureKeyVaultSecret", "secretName": "k"}}}}]
    mod.AzureBatchTaskAssetComponent(**BASE, reference_files={"linked_services": ls}).build_defs(context=None)


def test_windows_wrapper_runs_under_real_powershell(tmp_path):
    if sys.platform != "win32" or not shutil.which("powershell.exe"):
        pytest.skip("Windows PowerShell only")
    cmd = mod.wrap_command_line('type activity.json & echo "a b" & exit /b 4', {"activity.json": b'{"k": 1}'}, "windows")
    proc = subprocess.run(cmd, cwd=tmp_path, capture_output=True, text=True, encoding="utf-8", errors="replace")
    assert proc.returncode == 4
    assert '{"k": 1}' in proc.stdout and '"a b"' in proc.stdout
    assert (tmp_path / "activity.json").read_bytes() == b'{"k": 1}'


# --- reference_files.os: auto -- the pool's OS read from Batch -----------------------------------

def test_os_auto_reads_a_windows_pool(batch):
    batch.pool = _vm_pool("batch.node.windows amd64")
    res = _run(command_line="run.bat", reference_files={"datasets": DS, "os": "auto"})
    assert res.success
    assert _call(batch, "pool.get") == [("pool.get", "pool1")]
    assert _call(batch, "task.add")[0][2].command_line.startswith("powershell.exe ")
    md = res.asset_materializations_for_node(res.all_node_events[0].node_name)[0].metadata
    assert md["pool_os"].value == "windows"


def test_os_auto_reads_a_linux_pool(batch):
    assert _run(command_line="cat activity.json", reference_files={"datasets": DS, "os": "auto"}).success
    assert _call(batch, "task.add")[0][2].command_line.startswith("/bin/sh -c '")


def test_os_auto_with_an_existing_job_reads_its_pool(batch):
    batch.pool = _vm_pool("batch.node.windows amd64")
    batch.job = types.SimpleNamespace(pool_info=types.SimpleNamespace(pool_id="win-pool", auto_pool_specification=None))
    assert _run(pool_id=None, job_id="adf-job", command_line="run.bat", reference_files={"datasets": DS, "os": "auto"}).success
    assert _call(batch, "job.get") == [("job.get", "adf-job")]
    assert _call(batch, "pool.get") == [("pool.get", "win-pool")]
    assert _call(batch, "task.add")[0][2].command_line.startswith("powershell.exe ")


def test_os_auto_with_an_auto_pool_job_reads_its_specification(batch):
    spec = types.SimpleNamespace(pool=_vm_pool("batch.node.windows amd64"))
    batch.job = types.SimpleNamespace(pool_info=types.SimpleNamespace(pool_id=None, auto_pool_specification=spec))
    assert _run(pool_id=None, job_id="adf-job", command_line="run.bat", reference_files={"datasets": DS, "os": "auto"}).success
    assert _call(batch, "pool.get") == []
    assert _call(batch, "task.add")[0][2].command_line.startswith("powershell.exe ")


def test_cloud_services_pool_is_windows():
    pool = types.SimpleNamespace(virtual_machine_configuration=None, cloud_service_configuration=object())
    assert mod._os_family_of_pool(pool) == "windows"


def test_os_auto_fails_when_the_pool_os_is_unknown(batch):
    batch.pool = types.SimpleNamespace(virtual_machine_configuration=None, cloud_service_configuration=None)
    res = _run(command_line="run.bat", reference_files={"datasets": DS, "os": "auto"})
    assert not res.success
    assert _call(batch, "task.add") == []


def test_os_auto_reads_nothing_with_upload_delivery_or_by_default(batch, monkeypatch):
    monkeypatch.setenv("T_REF_SAS", "https://st.blob.core.windows.net/refs?sv=1&sig=abc")
    monkeypatch.setattr(mod, "_put_blob", lambda url, data: None)
    assert _run(reference_files={"datasets": DS, "os": "auto", "upload_container_url_env_var": "T_REF_SAS"}).success
    batch.states = ["completed"]
    assert _run(reference_files={"datasets": DS}).success
    assert _call(batch, "pool.get") == [] and _call(batch, "job.get") == []
