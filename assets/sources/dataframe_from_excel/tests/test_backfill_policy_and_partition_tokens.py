"""Committed tests for DataframeFromExcelComponent's backfill_policy retrofit."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module


def test_single_run_backfill_policy_wired(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.xlsx"
    pd.DataFrame({"a": [1]}).to_excel(f, index=False)
    comp = mod.DataframeFromExcelComponent(
        asset_name="x", file_path=str(f), partition_type="daily", partition_start="2024-01-01",
        backfill_policy="single_run",
    )
    asset = comp.build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.xlsx"
    pd.DataFrame({"a": [1]}).to_excel(f, index=False)
    comp = mod.DataframeFromExcelComponent(
        asset_name="x", file_path=str(f), partition_type="daily", partition_start="2024-01-01",
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2,
    )
    asset = comp.build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_partition_date_token_substituted_into_file_path(tmp_path):
    mod = load_component_module()
    pd.DataFrame({"a": [1, 2]}).to_excel(tmp_path / "2026-01-02.xlsx", index=False)
    pd.DataFrame({"a": [9]}).to_excel(tmp_path / "2026-01-03.xlsx", index=False)
    comp = mod.DataframeFromExcelComponent(
        asset_name="x", file_path=str(tmp_path / "{partition_date}.xlsx"),
        partition_type="daily", partition_start="2026-01-01",
    )
    r = dg.materialize(comp.build_defs(None).assets, partition_key="2026-01-02",
                        resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    assert len(r.output_for_node("x")) == 2
