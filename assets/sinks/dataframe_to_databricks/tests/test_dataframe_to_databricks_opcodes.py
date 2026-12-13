"""strip_delete_column and operation_column (CDC op codes, e.g. StreamSets sdc.operation.type)."""
import dagster as dg
import pandas as pd
import pytest

from .test_dataframe_to_databricks import _comp
from .test_dataframe_to_databricks_upsert import dbx  # noqa: F401 -- reuse the fixture


@pytest.fixture()
def mod():
    from .conftest import load_component_module
    return load_component_module()


def _up(df):
    @dg.asset(name="orders_flat")
    def orders_flat() -> pd.DataFrame:
        return df
    return orders_flat


def _ops_frame():
    return pd.DataFrame({"id": [1, 2, 3, 4], "v": list("abcd"), "op": [1, 2, 3, 4]})


def test_row_operations_mapping(mod):
    s = mod._row_operations(pd.Series([1, "2", 3.0, "4", "D", "update"]))
    assert list(s) == ["insert", "delete", "update", "upsert", "delete", "update"]
    assert list(mod._row_operations(pd.Series(["X"]), {"X": "delete"})) == ["delete"]
    with pytest.raises(ValueError, match="no operation for code"):
        mod._row_operations(pd.Series([9]))


def test_yaml_int_keys_accepted(mod):
    comp = _comp(mod, mode="upsert", upsert_key_columns=["id"], operation_column="op",
                 operation_codes={5: "delete"})
    assert comp.operation_codes == {"5": "delete"}


def test_operation_column_existing_table_deletes_updates_and_merges(mod, dbx):
    dbx["target_exists"] = True
    comp = _comp(mod, mode="upsert", upsert_key_columns=["id"], operation_column="op")
    assert dg.materialize([_up(_ops_frame()), *comp.build_defs(None).assets]).success
    st = dbx["conns"][0].statements
    target_del = [s for s in st if s.startswith("DELETE FROM main.sc.out WHERE")]
    assert len(target_del) == 1 and "`__dagster_delete` = 1" in target_del[0]
    upd = [s for s in st if "`__dagster_update` = 1 AND NOT EXISTS" in s]
    assert len(upd) == 1
    (merge,) = [s for s in st if s.startswith("MERGE INTO")]
    assert "__dagster" not in merge and "`op`" in merge  # op column kept (not stripped)


def test_strip_delete_column_keeps_flag_out_of_target(mod, dbx):
    dbx["target_exists"] = True
    df = pd.DataFrame({"id": [1, 2], "v": ["a", "b"], "is_deleted": [False, True]})
    comp = _comp(mod, mode="upsert", upsert_key_columns=["id"], delete_column="is_deleted",
                 strip_delete_column=True)
    assert dg.materialize([_up(df), *comp.build_defs(None).assets]).success
    (merge,) = [s for s in dbx["conns"][0].statements if s.startswith("MERGE INTO")]
    assert "is_deleted" not in merge


def test_operation_column_new_table_skips_deletes_and_updates_and_strips(mod, dbx):
    dbx["target_exists"] = False
    comp = _comp(mod, mode="upsert", upsert_key_columns=["id"], operation_column="op", strip_delete_column=True)
    assert dg.materialize([_up(_ops_frame()), *comp.build_defs(None).assets]).success
    conn = dbx["conns"][0]
    (create,) = [s for s in conn.statements if s.startswith("CREATE OR REPLACE TABLE")]
    assert "`op`" not in create and "__dagster" not in create
    assert sorted(r[0] for r in conn.rows) == [1, 4]  # insert + upsert only


def test_both_delete_and_operation_column_rejected(mod, dbx):
    df = pd.DataFrame({"id": [1], "op": [1], "d": [0]})
    comp = _comp(mod, mode="upsert", upsert_key_columns=["id"], operation_column="op", delete_column="d")
    with pytest.raises(ValueError, match="not both"):
        dg.materialize([_up(df), *comp.build_defs(None).assets])
