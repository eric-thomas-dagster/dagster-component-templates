"""template_vars and partition fields on hive_query_asset: run-time values in the HiveQL, in params feeding
Hive's own ${name}, and in hiveconf. dry_run records the statements without connecting."""
import dagster as dg

from .conftest import materialize, metadata_of


def test_partitioned_hql_params_and_hiveconf(mod):
    component = mod.HiveQueryAssetComponent(
        asset_name="h", host="hive", dry_run=True, template_vars=True,
        partition_type="daily", partition_start="2026-01-01",
        hql="INSERT OVERWRITE TABLE t PARTITION (ds='{ds}', hr='{ts:%H}') SELECT * FROM e WHERE ds='${ds}' AND x='${y}'",
        params={"ds": "{prev_ds}", "y": "${keep}"}, hiveconf={"etl.run": "{run_id}"},
    )
    assert isinstance(component.build_defs(context=None).assets[0].partitions_def, dg.DailyPartitionsDefinition)
    result = materialize(component, partition_key="2026-01-03")
    statements = metadata_of(result)["statements"].value
    assert f"SET etl.run={result.run_id}" in statements
    assert "PARTITION (ds='2026-01-03', hr='00') SELECT * FROM e WHERE ds='2026-01-02' AND x='${keep}'" in statements


def test_off_by_default(mod):
    component = mod.HiveQueryAssetComponent(asset_name="h", host="hive", dry_run=True, hql="SELECT '{ds}'")
    assert "SELECT '{ds}'" in metadata_of(materialize(component))["statements"].value
