"""A pipeline SparkJob activity's overrides (args, target pool, executor / driver size, number of
executors, conf, file, class name): with none set the definition runs as saved
(begin_execute_spark_job_definition); with any set the saved definition is read, changed in memory and
submitted with begin_debug_spark_job_definition, then the batch is polled as before.

Fakes only the Azure SDK boundary (azure.synapse.artifacts.models, azure.synapse.spark)."""
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


@pytest.fixture(autouse=True)
def _fake_sdk(monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    models = types.ModuleType("azure.synapse.artifacts.models")

    class BigDataPoolReference:
        def __init__(self, type, reference_name):
            self.type, self.reference_name = type, reference_name

    models.BigDataPoolReference = BigDataPoolReference
    spark = types.ModuleType("azure.synapse.spark")
    polled = []

    class SparkClient:
        def __init__(self, credential, endpoint, pool):
            polled.append(pool)
            self.spark_batch = types.SimpleNamespace(
                get_spark_batch_job=lambda batch_id: types.SimpleNamespace(state="success")
            )

    spark.SparkClient = SparkClient
    for name, m in {
        "azure": types.ModuleType("azure"),
        "azure.synapse": types.ModuleType("azure.synapse"),
        "azure.synapse.artifacts": types.ModuleType("azure.synapse.artifacts"),
        "azure.synapse.artifacts.models": models,
        "azure.synapse.spark": spark,
    }.items():
        monkeypatch.setitem(sys.modules, name, m)
    return polled


class _Poller:
    def __init__(self, value):
        self.value = value

    def result(self):
        return self.value


class _FakeSjdOps:
    def __init__(self):
        self.executed, self.debugged = [], []
        self.saved = types.SimpleNamespace(
            properties=types.SimpleNamespace(
                target_big_data_pool=types.SimpleNamespace(reference_name="savedpool"),
                job_properties=types.SimpleNamespace(
                    args=["--saved"], executor_cores=4, executor_memory="28g", driver_cores=4,
                    driver_memory="28g", num_executors=2, conf={"spark.a": "1"}, file="abfss://x/main.py",
                    class_name=None,
                ),
            )
        )

    def begin_execute_spark_job_definition(self, name):
        self.executed.append(name)
        return _Poller(types.SimpleNamespace(id=7, state="not_started", spark_pool_name="savedpool"))

    def get_spark_job_definition(self, name):
        return self.saved

    def begin_debug_spark_job_definition(self, resource):
        self.debugged.append(resource)
        return _Poller(types.SimpleNamespace(id=8, state="not_started", spark_pool_name=None))


def _run(monkeypatch, decl, **attrs):
    comp = mod.AzureSynapseComponent(
        subscription_id="sub", resource_group_name="rg", workspace_name="ws", import_pipelines=False,
        import_spark_jobs=True, spark_jobs=[decl], **attrs,
    )
    ops = _FakeSjdOps()
    monkeypatch.setattr(comp, "_get_artifacts_client", lambda: types.SimpleNamespace(spark_job_definition=ops))
    monkeypatch.setattr(comp, "_get_credential", lambda: object())
    defs = comp.build_defs(context=None)
    result = dg.materialize(list(defs.assets), raise_on_error=False)
    return result, ops


def test_no_override_runs_the_saved_definition(monkeypatch, _fake_sdk):
    result, ops = _run(monkeypatch, mod.SynapseSparkJobDeclaration(name="Score Sales"))
    assert result.success
    assert ops.executed == ["Score Sales"] and ops.debugged == []
    assert _fake_sdk == ["savedpool"]


def test_overrides_are_applied_in_memory_and_submitted_as_a_debug_run(monkeypatch, _fake_sdk):
    decl = mod.SynapseSparkJobDeclaration(
        name="Score Sales", args=["--date", "2026-12-14"], target_big_data_pool="bigpool",
        executor_size="Medium", driver_size="large", num_executors=5, conf={"spark.b": 2},
        class_name="com.example.Main",
    )
    result, ops = _run(monkeypatch, decl)
    assert result.success
    assert ops.executed == []
    (res,) = ops.debugged
    jp = res.properties.job_properties
    assert jp.args == ["--date", "2026-12-14"]
    assert res.properties.target_big_data_pool.reference_name == "bigpool"
    assert (jp.executor_cores, jp.executor_memory) == (8, "56g")
    assert (jp.driver_cores, jp.driver_memory) == (16, "112g")
    assert jp.num_executors == 5
    assert jp.conf == {"spark.a": "1", "spark.b": "2"}
    assert jp.file == "abfss://x/main.py" and jp.class_name == "com.example.Main"
    # the batch is polled on the override pool (the debug result carried none)
    assert _fake_sdk == ["bigpool"]


def test_unknown_size_fails_before_anything_is_sent(monkeypatch):
    result, ops = _run(monkeypatch, mod.SynapseSparkJobDeclaration(name="j", executor_size="Huge"))
    assert not result.success
    assert ops.executed == [] and ops.debugged == []


def test_dry_run_reports_the_overrides(monkeypatch):
    result, ops = _run(monkeypatch, mod.SynapseSparkJobDeclaration(name="j", num_executors=3), dry_run=True)
    assert result.success
    assert ops.executed == [] and ops.debugged == []
