"""template_vars and the partition fields: Airflow-templated Dataproc arguments ({{ ds }} written {ds}) reach the
job config at run time. Dataproc is faked at the resource boundary, as in test_dataproc_job_asset.py."""
import dagster as dg
import pytest

from .conftest import materialize, metadata_of
from .test_dataproc_job_asset import FakeDataproc

BASE = dict(asset_name="sessions", project_id="proj", region="us-central1")


def test_daily_partition_fills_args_properties_and_uri(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(
        **BASE, cluster_name="etl", main_python_file_uri="gs://b/jobs/{ds_nodash}/job.py",
        args=["--date", "{ds}", "--hour", "{ts:%H}", "{print $1}"], properties={"spark.app.name": "sessions-{ds}"},
        labels={"run": "r-{ds_nodash}"}, template_vars=True,
        partition_type="daily", partition_start="2026-01-01", backfill_policy="multi_run",
    )
    asset_def = comp.build_defs(context=None).assets[0]
    assert asset_def.partitions_def is not None and asset_def.backfill_policy == dg.BackfillPolicy.multi_run(1)
    materialize(comp, resources={"dataproc_resource": fake}, partition_key="2026-12-12")
    cfg = fake.calls[0][5]
    assert cfg["main_python_file_uri"] == "gs://b/jobs/20261212/job.py"
    assert cfg["args"] == ["--date", "2026-12-12", "--hour", "00", "{print $1}"]
    assert cfg["properties"] == {"spark.app.name": "sessions-2026-12-12"}
    assert cfg["labels"] == {"run": "r-20261212"}


def test_hive_query_list_and_script_variables(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(
        **BASE, cluster_name="etl", job_type="hive", template_vars=True,
        query_list=["ALTER TABLE t ADD PARTITION (dt='{partition_key}')"], script_variables={"DT": "{partition_key}"},
        partition_type="static", partition_values="2026-12-01,2026-12-02",
    )
    materialize(comp, resources={"dataproc_resource": fake}, partition_key="2026-12-02")
    cfg = fake.calls[0][5]
    assert cfg["query_list"] == ["ALTER TABLE t ADD PARTITION (dt='2026-12-02')"]
    assert cfg["script_variables"] == {"DT": "2026-12-02"}


def test_serverless_batch_and_dry_run_are_rendered(mod):
    comp = mod.DataprocJobAssetComponent(
        **BASE, mode="serverless", job_type="spark_sql", query_file_uri="gs://b/q/{ds}.sql",
        script_variables={"d": "{ds}"}, template_vars=True, dry_run=True,
        partition_type="daily", partition_start="2026-01-01",
    )
    md = metadata_of(materialize(comp, resources={"dataproc_resource": FakeDataproc()}, partition_key="2026-02-03"))
    body = md["batch"].value["spark_sql_batch"]
    assert body == {"query_file_uri": "gs://b/q/2026-02-03.sql", "query_variables": {"d": "2026-02-03"}}


def test_without_template_vars_values_are_literal(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(**BASE, cluster_name="etl", main_python_file_uri="gs://b/j.py", args=["{ds}"])
    materialize(comp, resources={"dataproc_resource": fake})
    assert fake.calls[0][5]["args"] == ["{ds}"]


def test_partition_on_unpartitioned_run_fails(mod):
    comp = mod.DataprocJobAssetComponent(
        **BASE, cluster_name="etl", main_python_file_uri="gs://b/j.py", args=["{partition_key}"], template_vars=True,
    )
    result = materialize(comp, resources={"dataproc_resource": FakeDataproc()}, raise_on_error=False)
    assert not result.success


def test_bad_partition_config_rejected_at_load(mod):
    comp = mod.DataprocJobAssetComponent(**BASE, cluster_name="etl", main_python_file_uri="gs://b/j.py", partition_type="daily")
    with pytest.raises(ValueError, match="partition_start"):
        comp.build_defs(context=None)


def test_depends_on_past_waits_for_the_previous_partition(mod):
    fake = FakeDataproc()
    comp = mod.DataprocJobAssetComponent(
        **BASE, cluster_name="etl", main_python_file_uri="gs://b/j.py", args=["{ds}"], template_vars=True,
        partition_type="daily", partition_start="2026-01-01", depends_on_past=True,
    )
    asset_def = comp.build_defs(context=None).assets[0]
    key = dg.AssetKey("sessions")
    assert key in asset_def.dependency_keys
    instance = dg.DagsterInstance.ephemeral()

    def run(pk):
        return dg.materialize([asset_def], partition_key=pk, instance=instance, raise_on_error=False,
                              resources={"io_manager": dg.InMemoryIOManager(), "dataproc_resource": fake})

    assert not run("2026-01-02").success and fake.calls == []  # fails before submitting anything
    assert run("2026-01-01").success and run("2026-01-02").success
    assert [c[5]["args"] for c in fake.calls] == [["2026-01-01"], ["2026-01-02"]]
