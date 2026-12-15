"""dry_run: pivot runs normally (no side effects) and records dry_run; a source query is not run."""
import dagster as dg
import pandas as pd
import pytest
import sqlalchemy

from .conftest import load_component_module

LONG = pd.DataFrame({"id": [1, 1, 2], "k": ["a", "b", "a"], "v": [1, 2, 3]})


@pytest.fixture
def no_db(monkeypatch):
    def _boom(*a, **k):
        raise AssertionError("dry_run must not open a connection")
    monkeypatch.setattr(sqlalchemy, "create_engine", _boom)
    monkeypatch.setattr(pd, "read_sql", _boom)
    monkeypatch.delenv("FAKE_CONVERTER_URL", raising=False)


def test_dry_run_upstream_pivots_normally(no_db):
    mod = load_component_module()

    @dg.asset(name="long")
    def _long():
        return LONG

    comp = mod.PivotComponent(asset_name="wide", upstream_asset_key="long", index_columns=["id"],
                              pivot_column="k", value_column="v", dry_run=True)
    res = dg.materialize([_long, *comp.build_defs(None).assets])
    assert res.success
    out = res.output_for_node("wide")
    assert list(out.columns) == ["id", "a", "b"] and len(out) == 2
    assert res.asset_materializations_for_node("wide")[0].metadata["dry_run"].value is True


def test_dry_run_source_is_not_queried(no_db):
    mod = load_component_module()
    comp = mod.PivotComponent(
        asset_name="wide", index_columns=["id"], pivot_column="k", value_column="v", dry_run=True,
        source={"kind": "warehouse_query", "database_url_env_var": "FAKE_CONVERTER_URL", "sql": "SELECT * FROM t"},
    )
    res = dg.materialize(comp.build_defs(None).assets)
    assert res.success
    out = res.output_for_node("wide")
    assert len(out) == 0 and "id" in out.columns
