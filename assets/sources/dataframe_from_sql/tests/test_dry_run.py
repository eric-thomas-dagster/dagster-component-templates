"""dry_run: log the query, return an empty DataFrame, never create an engine or read the URL env var."""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd
import pytest
import sqlalchemy


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("dataframe_from_sql_component_dry", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def no_db(monkeypatch):
    def _boom(*a, **k):
        raise AssertionError("dry_run must not open a connection")
    monkeypatch.setattr(sqlalchemy, "create_engine", _boom)
    monkeypatch.setattr(pd, "read_sql", _boom)
    monkeypatch.delenv("FAKE_CONVERTER_URL", raising=False)


def _materialize(comp):
    asset = comp.build_defs(None).assets[0]
    res = dg.materialize([asset])
    assert res.success
    return res.output_for_node(asset.node_def.name), res.asset_materializations_for_node(asset.node_def.name)[0].metadata


def test_dry_run_returns_empty_frame_without_connecting(no_db):
    mod = _load()
    df, md = _materialize(mod.DataframeFromSqlComponent(
        asset_name="orders", query="SELECT * FROM orders", database_url_env_var="FAKE_CONVERTER_URL", dry_run=True,
    ))
    assert isinstance(df, pd.DataFrame) and df.empty and list(df.columns) == []
    assert md["dry_run"].value is True


def test_dry_run_uses_declared_columns(no_db):
    mod = _load()
    df, _ = _materialize(mod.DataframeFromSqlComponent(
        asset_name="orders", query="SELECT id, amount FROM orders", database_url_env_var="FAKE_CONVERTER_URL",
        column_lineage={"id": ["id"], "amount": ["amount"]}, dry_run=True,
    ))
    assert df.empty and list(df.columns) == ["id", "amount"]


def test_default_still_requires_the_env_var(no_db):
    mod = _load()
    asset = mod.DataframeFromSqlComponent(
        asset_name="orders", query="SELECT 1", database_url_env_var="FAKE_CONVERTER_URL",
    ).build_defs(None).assets[0]
    with pytest.raises(Exception, match="FAKE_CONVERTER_URL"):
        dg.materialize([asset])
