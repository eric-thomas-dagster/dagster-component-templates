"""key_columns: auto (reflected primary key) and operation_column / operation_codes / delete_column
(real SQLite, nothing mocked)."""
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
    with eng.begin() as c:
        c.execute(sqlalchemy.text("CREATE TABLE out (id INTEGER PRIMARY KEY, v TEXT, keep TEXT)"))
        c.execute(sqlalchemy.text("INSERT INTO out VALUES (1, 'a', 'x'), (2, 'b', 'y'), (3, 'c', 'z')"))
    eng.dispose()
    return u


def _rows(url, table="out"):
    eng = sqlalchemy.create_engine(url)
    try:
        return {r["id"]: r for r in pd.read_sql_table(table, eng).to_dict("records")}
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


def test_key_columns_auto_reflects_primary_key(mod, url):
    md = _run(mod, url, pd.DataFrame({"id": [2, 4], "v": ["B", "d"]}), operation="upsert", key_columns="auto")
    rows = _rows(url)
    assert sorted(rows) == [1, 2, 3, 4] and rows[2]["v"] == "B" and rows[2]["keep"] == "y"
    assert md["rows_updated"].value == 1 and md["rows_inserted"].value == 1


def test_key_columns_auto_without_primary_key_fails(mod, tmp_path):
    u = f"sqlite:///{tmp_path / 'nopk.db'}"
    eng = sqlalchemy.create_engine(u)
    pd.DataFrame({"id": [1], "v": ["a"]}).to_sql("out", eng, index=False)
    eng.dispose()
    comp = mod.DataframeToTableComponent(asset_name="out_asset", upstream_asset_key="src", table="out",
                                         database_url=u, operation="update", key_columns="auto")
    with pytest.raises(ValueError, match="no primary key"):
        dg.materialize([_up(pd.DataFrame({"id": [1], "v": ["A"]})), *comp.build_defs(None).assets])


def test_operation_column_streamsets_codes(mod, url):
    # 1=insert, 2=delete, 3=update, 4=upsert; update of a missing row (9) is skipped.
    df = pd.DataFrame({"id": [5, 1, 2, 9, 3], "v": ["e", None, "B", "z", "C"], "op": [1, 2, 3, 3, 4]})
    md = _run(mod, url, df, key_columns="auto", operation_column="op", strip_delete_column=True)
    rows = _rows(url)
    assert sorted(rows) == [2, 3, 5]
    assert rows[2]["v"] == "B" and rows[3]["v"] == "C" and rows[5]["v"] == "e"
    assert md["rows_inserted"].value == 1 and md["rows_deleted"].value == 1 and md["rows_updated"].value == 2
    assert md["operation"].value == "per_row"


def test_operation_codes_merge_and_yaml_int_keys(mod, url):
    comp = mod.DataframeToTableComponent(asset_name="a", upstream_asset_key="src", table="out",
                                         key_columns=["id"], operation_column="op",
                                         operation_codes={7: "delete", "X": "upsert"})
    assert comp.operation_codes == {"7": "delete", "X": "upsert"}
    df = pd.DataFrame({"id": [1, 4], "v": ["a", "d"], "op": [7, "x"]})
    _run(mod, url, df, key_columns=["id"], operation_column="op", operation_codes={7: "delete", "X": "upsert"},
         strip_delete_column=True)
    assert sorted(_rows(url)) == [2, 3, 4]


def test_unmapped_code_fails(mod, url):
    comp = mod.DataframeToTableComponent(asset_name="out_asset", upstream_asset_key="src", table="out",
                                         database_url=url, key_columns=["id"], operation_column="op")
    with pytest.raises(ValueError, match="no operation for code"):
        dg.materialize([_up(pd.DataFrame({"id": [1], "op": [99]})), *comp.build_defs(None).assets])


def test_delete_column_deletes_flagged_and_upserts_rest(mod, url):
    df = pd.DataFrame({"id": [1, 2, 6], "v": ["A", "B", "f"], "is_deleted": [True, "no", 0]})
    _run(mod, url, df, key_columns="auto", delete_column="is_deleted", strip_delete_column=True)
    rows = _rows(url)
    assert sorted(rows) == [2, 3, 6] and rows[2]["v"] == "B"


def test_operation_column_kept_with_match_table_columns(mod, url):
    # match_table_columns drops the op column (not in the table) but the ops were already read;
    # it also filters the UPDATE (extra column never written).
    df = pd.DataFrame({"id": [1, 2], "v": ["A", "B"], "extra": [0, 0], "op": [3, 2]})
    _run(mod, url, df, key_columns="auto", operation_column="op", match_table_columns=True)
    rows = _rows(url)
    assert sorted(rows) == [1, 3] and rows[1]["v"] == "A"


def test_operation_column_new_table_skips_deletes_and_updates(mod, tmp_path):
    u = f"sqlite:///{tmp_path / 'new.db'}"
    df = pd.DataFrame({"id": [1, 2, 3, 4], "v": list("abcd"), "op": [1, 2, 3, 4]})
    _run(mod, u, df, key_columns=["id"], operation_column="op", strip_delete_column=True)
    rows = _rows(u)
    assert sorted(rows) == [1, 4] and "op" not in rows[1]


def test_validation(mod):
    with pytest.raises(Exception, match="key_columns"):
        mod.DataframeToTableComponent(asset_name="a", upstream_asset_key="src", table="out", operation_column="op")
    with pytest.raises(Exception, match="not both"):
        mod.DataframeToTableComponent(asset_name="a", upstream_asset_key="src", table="out", key_columns=["id"],
                                      operation_column="op", delete_column="d")
    comp = mod.DataframeToTableComponent(asset_name="a", upstream_asset_key="src", table="out", key_columns="auto",
                                         operation="delete")
    assert comp.key_columns == "auto"


@pytest.mark.parametrize("df", [pd.DataFrame(), pd.DataFrame({"id": [], "v": []})])
def test_upsert_empty_dataframe_is_noop(mod, url, df):
    md = _run(mod, url, df, operation="upsert", key_columns=["id"])
    assert md["row_count"].value == 0 and md["rows_inserted"].value == 0
    assert set(_rows(url)) == {1, 2, 3}


def test_delete_column_empty_dataframe_is_noop(mod, url):
    md = _run(mod, url, pd.DataFrame(), key_columns=["id"], delete_column="is_deleted")
    assert md["operation"].value == "per_row"
    assert set(_rows(url)) == {1, 2, 3}
