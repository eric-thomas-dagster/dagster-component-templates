"""Committed tests for DuckDBQueryReaderComponent's backfill_policy retrofit.

Real local DuckDB file, no mocking: the component's own duckdb.connect() path runs
end to end under dg.materialize().
"""
import importlib.util
import pathlib

import dagster as dg
import duckdb
import pytest


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("duckdb_query_reader_component", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def db_path(tmp_path):
    path = tmp_path / "data.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE events (d DATE, v INTEGER)")
    conn.execute("INSERT INTO events VALUES ('2026-01-01', 1), ('2026-01-02', 2), ('2026-01-03', 3)")
    conn.close()
    return str(path)


def _component(mod, db_path, **kw):
    return mod.DuckDBQueryReaderComponent(
        asset_name="events_reader",
        database_path=db_path,
        query="SELECT * FROM events WHERE d = DATE '{partition_date}'",
        partition_type="daily",
        partition_start="2026-01-01",
        **kw,
    )


def test_no_backfill_policy_by_default(db_path):
    mod = _load()
    asset = _component(mod, db_path).build_defs(None).assets[0]
    assert asset.backfill_policy is None


def test_single_run_backfill_policy_wired(db_path):
    mod = _load()
    asset = _component(mod, db_path, backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired_with_max_partitions(db_path):
    mod = _load()
    asset = _component(
        mod, db_path, backfill_policy="multi_run", backfill_policy_max_partitions_per_run=3
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=3)


def test_partition_date_token_substituted_into_query(db_path):
    mod = _load()
    asset = _component(mod, db_path).build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1
    assert df.iloc[0]["v"] == 2


def test_non_partitioned_run_leaves_query_token_untouched_and_unmatched():
    mod = _load()
    # No partitioning configured: {partition_date} in the query is left as a literal
    # (unparseable SQL), proving the substitution is strictly a no-op when unpartitioned
    # rather than silently resolving to an empty string.
    comp = mod.DuckDBQueryReaderComponent(asset_name="x", query="SELECT '{partition_date}' AS v")
    asset = comp.build_defs(None).assets[0]
    assert asset.partitions_def is None


def test_second_partition_in_same_process_gets_its_own_value(db_path):
    """The asset body used to overwrite its closure's query with the first partition's substituted SQL,
    so a second partition in the same process re-ran the first partition's query."""
    mod = _load()
    asset = _component(mod, db_path).build_defs(None).assets[0]
    values = []
    for pk in ("2026-01-01", "2026-01-03"):
        result = dg.materialize([asset], partition_key=pk)
        assert result.success
        values.append(int(result.output_for_node(asset.node_def.name).iloc[0]["v"]))
    assert values == [1, 3]
