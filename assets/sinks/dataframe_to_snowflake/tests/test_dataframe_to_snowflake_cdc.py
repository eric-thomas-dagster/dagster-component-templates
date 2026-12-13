"""delete_column, strip_delete_column and operation_column (CDC op codes) for if_exists='upsert'."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module
from .test_dataframe_to_snowflake_upsert import _comp, sf  # noqa: F401 -- reuse fixture


@pytest.fixture()
def mod():
    return load_component_module()


def _up(df):
    @dg.asset(name="orders_flat")
    def orders_flat() -> pd.DataFrame:
        return df
    return orders_flat


OPS = pd.DataFrame({"id": [1, 2, 3, 4], "amount": [1, 2, 3, 4], "op": [1, 2, 3, 4]})


def test_operation_column_existing_table(mod, sf):
    sf["target_exists"] = True
    comp = _comp(mod, upsert_key_columns=["id"], operation_column="op")
    assert dg.materialize([_up(OPS), *comp.build_defs(None).assets]).success
    ex = sf["conns"][0].executed
    assert any('"__DAGSTER_UPDATE" = 1 AND NOT EXISTS' in s for s in ex)
    assert any(s.startswith('DELETE FROM OUT AS t USING') and '"__DAGSTER_DELETE" = 1' in s for s in ex)
    (merge,) = [s for s in ex if s.startswith("MERGE INTO")]
    assert "__DAGSTER" not in merge and '"OP"' in merge
    staged, _ = sf["writes"][0]
    assert list(staged["__DAGSTER_DELETE"]) == [0, 1, 0, 0]


def test_operation_column_new_table_writes_only_inserts_and_upserts_and_strips(mod, sf):
    sf["target_exists"] = False
    comp = _comp(mod, upsert_key_columns=["id"], operation_column="op", strip_delete_column=True)
    assert dg.materialize([_up(OPS), *comp.build_defs(None).assets]).success
    staged, _ = sf["writes"][0]
    assert list(staged["ID"]) == [1, 4]
    assert list(staged.columns) == ["ID", "AMOUNT"]


def test_delete_column_strip(mod, sf):
    sf["target_exists"] = True
    df = pd.DataFrame({"id": [1, 2], "amount": [1, 2], "is_deleted": ["N", "D"]})
    comp = _comp(mod, upsert_key_columns=["id"], delete_column="is_deleted", strip_delete_column=True)
    assert dg.materialize([_up(df), *comp.build_defs(None).assets]).success
    staged, _ = sf["writes"][0]
    assert list(staged["__DAGSTER_DELETE"]) == [0, 1]
    (merge,) = [s for s in sf["conns"][0].executed if s.startswith("MERGE INTO")]
    assert "IS_DELETED" not in merge


def test_plain_upsert_unchanged(mod, sf):
    sf["target_exists"] = True
    comp = _comp(mod, upsert_key_columns=["id"])
    assert dg.materialize([_up(OPS), *comp.build_defs(None).assets]).success
    ex = sf["conns"][0].executed
    assert not any(s.startswith("DELETE") for s in ex)
    assert "__DAGSTER_DELETE" not in sf["writes"][0][0].columns
