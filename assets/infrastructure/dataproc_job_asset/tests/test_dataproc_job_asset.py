"""Dataproc is faked at the resource boundary: a stand-in for DataprocResource records the calls the asset makes
(the resource's own Google-client handling is covered by resources/dataproc_resource/tests)."""
import dagster as dg
import pytest

from .conftest import materialize, metadata_of


class FakeDataproc:
    def __init__(self, fail=None):
        self.calls = []
        self.fail = fail

    def submit_job_and_wait(self, project_id, region, cluster_name, job_type, job_config, poll_interval_seconds=10.0, timeout_seconds=3600, log=None):
        self.calls.append(("submit", project_id, region, cluster_name, job_type, job_config, timeout_seconds))
        if self.fail:
            raise self.fail
        return {"job_id": "job-123", "job_status": "DONE", "driver_output_uri": "gs://staging/driveroutput"}

    def run_on_ephemeral_cluster(self, project_id, region, cluster_name, job_type, job_config, **kwargs):
        self.calls.append(("ephemeral", project_id, region, cluster_name, job_type, job_config, kwargs))
        return {"job_id": "job-9", "job_status": "DONE", "cluster_action": "created"}

    def create_batch_and_wait(self, project_id, region, batch_id, batch_config, timeout_seconds=3600, log=None):
        self.calls.append(("batch", project_id, region, batch_id, batch_config))
        if self.fail:
            raise self.fail
        return {"batch_id": batch_id, "state": "SUCCEEDED"}


BASE = dict(asset_name="sessions", project_id="proj", region="us-central1")


def test_pyspark_job_on_existing_cluster(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(
        **BASE, cluster_name="etl", main_python_file_uri="gs://b/job.py", args=["--date", "2026-12-12", "--n", 3],
        python_file_uris="gs://b/lib.zip", properties={"spark.executor.memory": "4g"}, labels={"team": "data"}, timeout_seconds=600,
    )
    md = metadata_of(materialize(comp, resources={"dataproc_resource": fake}))
    kind, project, region, cluster, job_type, cfg, timeout = fake.calls[0]
    assert (kind, project, region, cluster, job_type, timeout) == ("submit", "proj", "us-central1", "etl", "pyspark", 600)
    assert cfg == {
        "main_python_file_uri": "gs://b/job.py", "args": ["--date", "2026-12-12", "--n", "3"], "python_file_uris": ["gs://b/lib.zip"],
        "properties": {"spark.executor.memory": "4g"}, "labels": {"team": "data"},
    }
    assert md["job_id"].value == "job-123" and md["job_status"].value == "DONE"
    assert md["driver_output_uri"].value == "gs://staging/driveroutput"
    assert "jobs/job-123" in md["console_url"].value


def test_job_config_is_accepted_by_the_real_resource_body_builder(mod):
    """The job_config the asset builds is what DataprocResource._build_job_body understands (incl. spark_sql)."""
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[4] / "resources" / "dataproc_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("dataproc_resource_for_asset_test", path)
    res = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(res)
    comp = mod.DataprocJobAssetComponent(**BASE, cluster_name="c", job_type="spark_sql", query_list=["SELECT 1", "SELECT 2"], script_variables={"ds": "2026-12-12"})
    body = res._build_job_body("c", "spark_sql", mod.build_job_config(comp))
    assert body["spark_sql_job"]["query_list"] == {"queries": ["SELECT 1", "SELECT 2"]}
    assert body["spark_sql_job"]["script_variables"] == {"ds": "2026-12-12"}
    hive = mod.DataprocJobAssetComponent(**BASE, cluster_name="c", job_type="hive", query_file_uri="gs://b/q.hql", continue_on_failure=True)
    body = res._build_job_body("c", "hive", mod.build_job_config(hive))
    assert body["hive_job"]["query_file_uri"] == "gs://b/q.hql" and body["hive_job"]["continue_on_failure"] is True


def test_ephemeral_cluster_derives_a_per_run_name(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(
        **BASE, ephemeral_cluster=True, job_type="spark", main_class="com.acme.Main", jar_file_uris=["gs://b/app.jar"],
        cluster_config={"num_workers": 2}, keep_preexisting_cluster=False,
    )
    result = materialize(comp, resources={"dataproc_resource": fake})
    kind, _, _, cluster, job_type, cfg, kwargs = fake.calls[0]
    assert kind == "ephemeral" and job_type == "spark"
    assert cluster.startswith("sessions-") and len(cluster) == len("sessions-") + 8
    assert cfg == {"main_class": "com.acme.Main", "jar_file_uris": ["gs://b/app.jar"]}
    assert kwargs["cluster_config"] == {"num_workers": 2} and kwargs["keep_preexisting"] is False
    assert metadata_of(result)["cluster_action"].value == "created"


def test_serverless_pyspark_batch(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(
        **BASE, mode="serverless", main_python_file_uri="gs://b/job.py", args=["x"], runtime_version="2.2",
        properties={"spark.executor.instances": "4"}, batch_id="Daily_Sessions",
        batch_overrides={"environment_config": {"execution_config": {"subnetwork_uri": "default"}}},
    )
    md = metadata_of(materialize(comp, resources={"dataproc_resource": fake}))
    kind, _, _, batch_id, batch = fake.calls[0]
    assert kind == "batch" and batch_id.startswith("daily-sessions-")
    assert batch == {
        "pyspark_batch": {"main_python_file_uri": "gs://b/job.py", "args": ["x"]},
        "runtime_config": {"version": "2.2", "properties": {"spark.executor.instances": "4"}},
        "environment_config": {"execution_config": {"subnetwork_uri": "default"}},
    }
    assert md["state"].value == "SUCCEEDED" and "batches/us-central1/" in md["console_url"].value


def test_serverless_spark_sql_batch(mod):
    comp = mod.DataprocJobAssetComponent(**BASE, mode="serverless", job_type="spark-sql", query_file_uri="gs://b/q.sql", script_variables={"ds": "x"})
    assert mod.build_batch_config(comp) == {"spark_sql_batch": {"query_file_uri": "gs://b/q.sql", "query_variables": {"ds": "x"}}}


def test_job_failure_fails_asset(mod):
    fake = FakeDataproc(fail=RuntimeError("Dataproc job 'j' finished with status='ERROR': boom"))
    result = materialize(mod.DataprocJobAssetComponent(**BASE, cluster_name="c", main_python_file_uri="gs://b/j.py"), resources={"dataproc_resource": fake}, raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "status='ERROR'" in failure.event_specific_data.error.message


def test_dry_run_calls_nothing(mod):
    fake = FakeDataproc()
    md = metadata_of(materialize(mod.DataprocJobAssetComponent(**BASE, cluster_name="c", main_python_file_uri="gs://b/j.py", dry_run=True), resources={"dataproc_resource": fake}))
    assert fake.calls == [] and md["job_config"].value == {"main_python_file_uri": "gs://b/j.py"}


def test_custom_resource_key(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(**BASE, resource_key="gcp_dataproc", cluster_name="c", main_python_file_uri="gs://b/j.py")
    assert comp.build_defs(None).assets[0].required_resource_keys >= {"gcp_dataproc"}
    assert materialize(comp, resources={"gcp_dataproc": fake}).success


def test_validation(mod):
    with pytest.raises(Exception, match="needs cluster_name"):
        mod.DataprocJobAssetComponent(**BASE, main_python_file_uri="gs://b/j.py")
    with pytest.raises(Exception, match="job_type for mode 'serverless'"):
        mod.DataprocJobAssetComponent(**BASE, mode="serverless", job_type="hive", query_file_uri="gs://b/q.hql")
    with pytest.raises(Exception, match="needs main_python_file_uri"):
        mod.DataprocJobAssetComponent(**BASE, cluster_name="c")
    with pytest.raises(Exception, match="query_file_uri or query_list"):
        mod.DataprocJobAssetComponent(**BASE, cluster_name="c", job_type="pig")


def test_default_kinds(mod):
    spec = next(iter(mod.DataprocJobAssetComponent(**BASE, cluster_name="c", job_type="hive", query_list=["SELECT 1"]).build_defs(None).assets[0].specs))
    assert set(spec.kinds) == {"dataproc", "hive"}
    assert spec.key == dg.AssetKey("sessions")
