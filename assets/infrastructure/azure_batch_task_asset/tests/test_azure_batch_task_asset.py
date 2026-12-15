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
                                  failure=None, files={"stdout.txt": b"scored 3 files"})

    class Client:
        def __init__(self, creds, batch_url):
            state.calls.append(("client", creds.args, batch_url))
            self.job = types.SimpleNamespace(add=lambda p: state.calls.append(("job.add", p)),
                                             delete=lambda j: state.calls.append(("job.delete", j)))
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
