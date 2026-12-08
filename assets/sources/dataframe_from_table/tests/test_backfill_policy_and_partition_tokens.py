"""Committed tests for DataframeFromTableComponent's backfill_policy retrofit.

Real local SQLite file via sqlalchemy, no mocking.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest
import sqlalchemy


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("dataframe_from_table_component", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def db_env(tmp_path, monkeypatch):
    db_path = tmp_path / "data.sqlite"
    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(sqlalchemy.text("CREATE TABLE events (d TEXT, v INTEGER)"))
        conn.execute(sqlalchemy.text(
            "INSERT INTO events VALUES ('2026-01-01', 1), ('2026-01-02', 2), ('2026-01-03', 3)"
        ))
    monkeypatch.setenv("TEST_SQL_DB_URL", f"sqlite:///{db_path}")
    return db_path


def _component(mod, **kw):
    return mod.DataframeFromTableComponent(
        asset_name="events_reader",
        database_url_env_var="TEST_SQL_DB_URL",
        table_name="events",
        where_clause="d = '{partition_date}'",
        partition_type="daily",
        partition_start="2026-01-01",
        **kw,
    )


def test_single_run_backfill_policy_wired(db_env):
    mod = _load()
    asset = _component(mod, backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(db_env):
    mod = _load()
    asset = _component(
        mod, backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_partition_date_token_substituted_into_where_clause(db_env):
    mod = _load()
    asset = _component(mod).build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1
    assert df.iloc[0]["v"] == 2
