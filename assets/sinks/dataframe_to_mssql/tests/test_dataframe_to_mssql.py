"""Real SQLAlchemy writes against a real SQLite engine (standing in for a real SQL Server
connection, which isn't available in CI) -- the only thing faked is the MssqlResourceComponent
instance itself (`get_engine()`), matching this repo's "mock only the paid/external call"
convention. Everything downstream (to_sql, inspect, etc.) runs for real."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect

from .conftest import load_component_module


class _FakeMssqlResource:
    def __init__(self, engine):
        self._engine = engine

    def get_engine(self):
        return self._engine


@pytest.fixture()
def mod():
    return load_component_module()


def _build(mod, engine, **kwargs):
    comp = mod.DataframeToMssqlComponent(
        asset_name="x", upstream_asset_key="src", resource_key="mssql_resource", table="orders", **kwargs,
    )
    defs = comp.build_defs(None)

    @dg.asset
    def src() -> pd.DataFrame:
        return pd.DataFrame({"a": [1, 2], "b": [3, 4]})

    return dg.materialize(
        [src, *defs.assets],
        resources={"io_manager": dg.InMemoryIOManager(), "mssql_resource": _FakeMssqlResource(engine)},
        raise_on_error=False,
    )


def test_writes_real_rows_via_a_real_sqlalchemy_engine(tmp_path):
    mod = load_component_module()
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    r = _build(mod, engine)
    assert r.success
    with engine.connect() as conn:
        rows = conn.exec_driver_sql("SELECT * FROM orders").fetchall()
    assert len(rows) == 2


def test_if_exists_append_adds_to_existing_rows(tmp_path):
    mod = load_component_module()
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    _build(mod, engine, if_exists="append")
    r2 = _build(mod, engine, if_exists="append")
    assert r2.success
    with engine.connect() as conn:
        rows = conn.exec_driver_sql("SELECT * FROM orders").fetchall()
    assert len(rows) == 4


def test_if_exists_replace_drops_and_recreates(tmp_path):
    mod = load_component_module()
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    _build(mod, engine, if_exists="append")
    r2 = _build(mod, engine, if_exists="replace")
    assert r2.success
    with engine.connect() as conn:
        rows = conn.exec_driver_sql("SELECT * FROM orders").fetchall()
    assert len(rows) == 2


def test_if_exists_fail_raises_when_table_already_exists(tmp_path):
    mod = load_component_module()
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    _build(mod, engine, if_exists="append")
    r2 = _build(mod, engine, if_exists="fail")
    assert not r2.success


def test_if_exists_fail_succeeds_on_first_write(tmp_path):
    mod = load_component_module()
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    r = _build(mod, engine, if_exists="fail")
    assert r.success


def test_invalid_if_exists_raises_clear_error(tmp_path):
    mod = load_component_module()
    comp = mod.DataframeToMssqlComponent(
        asset_name="x", upstream_asset_key="src", resource_key="mssql_resource",
        table="orders", if_exists="upsert",
    )
    with pytest.raises(ValueError, match="if_exists must be"):
        comp.build_defs(None)


def test_schema_name_field_round_trips_via_alias(tmp_path):
    mod = load_component_module()
    comp = mod.DataframeToMssqlComponent(
        asset_name="x", upstream_asset_key="src", resource_key="mssql_resource",
        table="orders", schema="dbo",
    )
    assert comp.schema_name == "dbo"


def test_partitioned_run_filters_to_the_current_partition(tmp_path):
    mod = load_component_module()
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    comp = mod.DataframeToMssqlComponent(
        asset_name="x", upstream_asset_key="src", resource_key="mssql_resource", table="orders",
        partition_type="daily", partition_start="2024-01-01", partition_date_column="d",
    )
    defs = comp.build_defs(None)

    @dg.asset
    def src() -> pd.DataFrame:
        return pd.DataFrame({"d": ["2024-01-01", "2024-01-02"], "v": [1, 2]})

    r = dg.materialize(
        [src, *defs.assets], partition_key="2024-01-02",
        resources={"io_manager": dg.InMemoryIOManager(), "mssql_resource": _FakeMssqlResource(engine)},
    )
    assert r.success
    with engine.connect() as conn:
        rows = conn.exec_driver_sql("SELECT * FROM orders").fetchall()
    assert len(rows) == 1
