"""dry_run: log the target and what would be written; no engine, no env var, no write."""
import dagster as dg
import pandas as pd
import pytest
import sqlalchemy

from .conftest import load_component_module


@pytest.fixture
def no_db(monkeypatch):
    def _boom(*a, **k):
        raise AssertionError("dry_run must not open a connection")
    monkeypatch.setattr(sqlalchemy, "create_engine", _boom)
    monkeypatch.setattr(pd.DataFrame, "to_sql", _boom)
    monkeypatch.delenv("FAKE_CONVERTER_URL", raising=False)


def _upstream():
    @dg.asset(name="rows")
    def _a():
        return pd.DataFrame({"id": [1, 2, 3], "v": ["a", "b", "c"]})
    return _a


@pytest.mark.parametrize("extra", [{}, {"operation": "upsert", "key_columns": ["id"]}, {"resource_key": "wh"}])
def test_dry_run_writes_nothing(no_db, extra):
    mod = load_component_module()
    comp = mod.DataframeToTableComponent(
        asset_name="rows_out", upstream_asset_key="rows", table="target", schema="dbo",
        database_url_env_var="FAKE_CONVERTER_URL", dry_run=True, **extra,
    )
    res = dg.materialize([_upstream(), *comp.build_defs(None).assets])  # no "wh" resource needed
    assert res.success
    md = res.asset_materializations_for_node("rows_out")[0].metadata
    assert md["dry_run"].value is True
    assert md["target_table"].value == "dbo.target"
    assert md["dagster/row_count"].value == 3
