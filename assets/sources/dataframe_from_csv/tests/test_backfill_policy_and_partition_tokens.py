"""Committed tests for DataframeFromCsvComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import load_component_module


def test_single_run_backfill_policy_wired(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.csv"
    f.write_text("a\n1\n", encoding="utf-8")
    comp = mod.DataframeFromCsvComponent(
        asset_name="x", file_path=str(f), partition_type="daily", partition_start="2024-01-01",
        backfill_policy="single_run",
    )
    asset = comp.build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.csv"
    f.write_text("a\n1\n", encoding="utf-8")
    comp = mod.DataframeFromCsvComponent(
        asset_name="x", file_path=str(f), partition_type="daily", partition_start="2024-01-01",
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2,
    )
    asset = comp.build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_partition_date_token_substituted_into_file_path(tmp_path):
    mod = load_component_module()
    (tmp_path / "2026-01-02.csv").write_text("a\n1\n2\n", encoding="utf-8")
    (tmp_path / "2026-01-03.csv").write_text("a\n9\n", encoding="utf-8")
    comp = mod.DataframeFromCsvComponent(
        asset_name="x", file_path=str(tmp_path / "{partition_date}.csv"),
        partition_type="daily", partition_start="2026-01-01",
    )
    r = dg.materialize(comp.build_defs(None).assets, partition_key="2026-01-02",
                        resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    assert len(r.output_for_node("x")) == 2
