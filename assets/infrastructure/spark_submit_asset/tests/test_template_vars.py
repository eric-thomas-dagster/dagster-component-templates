"""template_vars and partition fields: Airflow's {{ ds }} / {{ logical_date.strftime(...) }} in a spark-submit
command, and a ds-partitioned asset. dry_run records the command without running spark-submit."""
import dagster as dg

from .conftest import materialize, metadata_of


def _cmd(result):
    return metadata_of(result)["spark_submit_command"].value


def test_partitioned_command_gets_ds_and_format_tokens(mod):
    component = mod.SparkSubmitAssetComponent.resolve_from_yaml(
        "asset_name: s\napplication: /jobs/{ds_nodash}/run.py\nname: sessions_{ds}\ndry_run: true\n"
        "template_vars: true\npartition_type: daily\npartition_start: '2026-01-01'\n"
        "application_args: ['--date', '{ds}', '--hour', '{ts:%H}', '--path', 'out/{logical_date:%Y/%m/%d}']\n"
        "conf:\n  spark.app.ds: '{prev_ds}'\nenv:\n  RUN: '{run_id}'\n")
    asset_def = component.build_defs(context=None).assets[0]
    assert isinstance(asset_def.partitions_def, dg.DailyPartitionsDefinition)
    result = materialize(component, partition_key="2026-01-03")
    cmd = _cmd(result)
    assert "/jobs/20260103/run.py --date 2026-01-03 --hour 00 --path out/2026/01/03" in cmd
    assert "--name sessions_2026-01-03" in cmd and "--conf spark.app.ds=2026-01-02" in cmd


def test_off_by_default_args_pass_as_written(mod):
    component = mod.SparkSubmitAssetComponent(asset_name="s", application="a.py", application_args=["{ds}"], dry_run=True)
    assert component.build_defs(context=None).assets[0].partitions_def is None
    assert _cmd(materialize(component)).endswith("a.py '{ds}'")


def test_unpartitioned_run_uses_schedule_tick_hour(mod):
    component = mod.SparkSubmitAssetComponent(
        asset_name="s", application="a.py", application_args=["{ts:%Y%m%d%H}"], dry_run=True, template_vars=True)
    result = materialize(component, tags={"dagster/scheduled_execution_time": "2026-03-09T07:00:00+00:00"})
    assert _cmd(result).endswith("a.py 2026030907")
