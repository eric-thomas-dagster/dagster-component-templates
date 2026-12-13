"""operation update/delete/upsert by key_columns (real SQLite, nothing mocked)."""
import dagster as dg
import pandas as pd
import pytest
import sqlalchemy

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def url(tmp_path):
    u = f"sqlite:///{tmp_path / 't.db'}"
    eng = sqlalchemy.create_engine(u)
    pd.DataFrame({"id": [1, 2], "v": ["a", "b"], "keep": ["x", "y"]}).to_sql("out", eng, index=False)
    eng.dispose()
    return u


def _rows(url):
    eng = sqlalchemy.create_engine(url)
    try:
        return {r["id"]: r for r in pd.read_sql_table("out", eng).to_dict("records")}
    finally:
        eng.dispose()


def _up(df):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return df
    return src


def _run(mod, url, df, **kw):
    comp = mod.DataframeToTableComponent(asset_name="out_asset", upstream_asset_key="src", table="out",
                                         database_url=url, **kw)
    res = dg.materialize([_up(df), *comp.build_defs(None).assets],
                         resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    return res.asset_materializations_for_node("out_asset")[0].metadata


def test_upsert_updates_one_row_and_inserts_one(mod, url):
    md = _run(mod, url, pd.DataFrame({"id": [2, 3], "v": ["B", "c"]}), operation="upsert", key_columns=["id"])
    rows = _rows(url)
    assert sorted(rows) == [1, 2, 3]
    assert rows[2]["v"] == "B" and rows[2]["keep"] == "y"  # only DataFrame columns updated
    assert rows[3]["v"] == "c"
    assert md["rows_updated"].value == 1 and md["rows_inserted"].value == 1


def test_update_skips_rows_without_a_match(mod, url):
    _run(mod, url, pd.DataFrame({"id": [1, 9], "v": ["A", "z"]}), operation="update", key_columns=["id"])
    rows = _rows(url)
    assert sorted(rows) == [1, 2] and rows[1]["v"] == "A"


def test_delete_by_key(mod, url):
    md = _run(mod, url, pd.DataFrame({"id": [1, 9]}), operation="delete", key_columns=["id"])
    assert sorted(_rows(url)) == [2]
    assert md["rows_deleted"].value == 1


def test_upsert_creates_missing_table(mod, tmp_path):
    u = f"sqlite:///{tmp_path / 'new.db'}"
    _run(mod, u, pd.DataFrame({"id": [1, 2], "v": ["a", "b"]}), operation="upsert", key_columns=["id"])
    assert sorted(_rows(u)) == [1, 2]


def test_default_operation_is_insert_and_operation_needs_keys(mod):
    comp = mod.DataframeToTableComponent(asset_name="a", upstream_asset_key="src", table="out")
    assert comp.operation == "insert" and comp.key_columns is None
    with pytest.raises(Exception, match="key_columns"):
        mod.DataframeToTableComponent(asset_name="a", upstream_asset_key="src", table="out", operation="upsert")
