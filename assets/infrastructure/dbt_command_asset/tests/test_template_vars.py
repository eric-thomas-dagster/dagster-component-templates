"""Partition fields and template_vars on dbt_command_asset: Airflow's
`dbt run --vars '{"ds": "{{ ds }}"}'` as a ds-partitioned asset. dry_run records the command only."""
import json
import shlex

import dagster as dg

from .conftest import materialize, metadata_of


def test_partitioned_vars_and_select(mod):
    component = mod.DbtCommandAssetComponent(
        asset_name="d", command="run", project_dir="/p", dry_run=True, template_vars=True,
        partition_type="daily", partition_start="2026-01-01", backfill_policy="single_run",
        vars={"ds": "{ds}", "hour": "{logical_date:%H}", "n": 3}, select="tag:{ds_nodash}",
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert isinstance(asset_def.partitions_def, dg.DailyPartitionsDefinition)
    assert asset_def.backfill_policy == dg.BackfillPolicy.single_run()
    args = shlex.split(metadata_of(materialize(component, partition_key="2026-01-03"))["dbt_command"].value)
    assert json.loads(args[args.index("--vars") + 1]) == {"ds": "2026-01-03", "hour": "00", "n": 3}
    assert args[args.index("--select") + 1] == "tag:20260103"


def test_partitioned_without_template_vars_keeps_vars(mod):
    component = mod.DbtCommandAssetComponent(
        asset_name="d", command="run", project_dir="/p", dry_run=True, vars={"ds": "{ds}"},
        partition_type="daily", partition_start="2026-01-01")
    args = shlex.split(metadata_of(materialize(component, partition_key="2026-01-03"))["dbt_command"].value)
    assert json.loads(args[args.index("--vars") + 1]) == {"ds": "{ds}"}


def test_unpartitioned_by_default(mod):
    component = mod.DbtCommandAssetComponent(asset_name="d", project_dir="/p", dry_run=True)
    assert component.build_defs(context=None).assets[0].partitions_def is None
