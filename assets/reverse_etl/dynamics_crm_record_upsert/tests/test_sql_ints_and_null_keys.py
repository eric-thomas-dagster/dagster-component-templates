"""SQL source keeps integer columns that hold NULLs as integers (no 5.0), and fail_on_row_error
fails on a null alternate key (ADF fails the copy). Real temp-file SQLite source, fake resource."""
import json
import sqlite3

import dagster as dg
import pandas as pd
import pytest

from .conftest import FakeDynamicsCrmResource, load_component_module, make_upstream_asset


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db_url(tmp_path, monkeypatch):
    db_path = tmp_path / "src.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE t (k INTEGER, qty INTEGER, price REAL, name TEXT)")
    conn.execute("INSERT INTO t VALUES (1, 5, 1.5, 'a'), (2, NULL, NULL, 'b'), (3, 7, 2.0, NULL)")
    conn.commit()
    conn.close()
    monkeypatch.setenv("DYN_SQL_INTS_DB_URL", f"sqlite:///{db_path}")
    return "DYN_SQL_INTS_DB_URL"


def _sql_comp(mod, db_url, **kw):
    args = dict(
        asset_name="out", entity_set_name="accounts", alternate_key_field="k",
        source={"kind": "sql", "database_url_env_var": db_url, "query": "SELECT * FROM t ORDER BY k"},
    )
    args.update(kw)
    return mod.DynamicsCrmRecordUpsertComponent(**args)


def test_sql_source_null_holding_int_column_sent_as_int(mod, db_url):
    resource = FakeDynamicsCrmResource()
    result = dg.materialize(_sql_comp(mod, db_url).build_defs(context=None).assets,
                            resources={"dynamics_crm": resource})
    assert result.success
    bodies = [c["body"] for c in resource.calls]
    assert [c["key_value"] for c in resource.calls] == [1, 2, 3]
    assert bodies[0] == {"qty": 5, "price": 1.5, "name": "a"}
    assert type(bodies[0]["qty"]) is int and type(bodies[2]["qty"]) is int
    assert "qty" not in bodies[1]  # NULL left out (send_nulls False)
    assert json.dumps(bodies[2]) == '{"qty": 7, "price": 2.0}'  # REAL stays float


def test_sql_source_send_nulls_sends_json_null(mod, db_url):
    resource = FakeDynamicsCrmResource()
    dg.materialize(_sql_comp(mod, db_url, send_nulls=True).build_defs(context=None).assets,
                   resources={"dynamics_crm": resource})
    assert resource.calls[1]["body"] == {"qty": None, "price": None, "name": "b"}


def test_read_sql_nullable_ints_dbapi_connection(mod, tmp_path):
    db_path = tmp_path / "d.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE t (a INTEGER, b INTEGER)")
    conn.execute("INSERT INTO t VALUES (1, NULL), (NULL, 2)")
    df = mod._read_sql_nullable_ints("SELECT a, b FROM t", conn)
    conn.close()
    assert str(df["a"].dtype) == "Int64" and df["a"].tolist()[0] == 1 and df["a"].isna().tolist() == [False, True]


def _upstream_run(mod, df, resource, **kw):
    comp = mod.DynamicsCrmRecordUpsertComponent(
        asset_name="out", upstream_asset_key="up", entity_set_name="accounts",
        alternate_key_field="k", fields_map={"id": "k", "name": "name"}, **kw,
    )
    return dg.materialize(
        [list(comp.build_defs(context=None).assets)[0], make_upstream_asset("up", df)],
        resources={"dynamics_crm": resource}, raise_on_error=False,
    )


def test_null_alternate_key_fails_with_fail_on_row_error(mod):
    df = pd.DataFrame({"id": ["1", None, "3"], "name": ["a", "b", "c"]})
    resource = FakeDynamicsCrmResource()
    result = _upstream_run(mod, df, resource, fail_on_row_error=True)
    assert not result.success
    assert [c["key_value"] for c in resource.calls] == ["1"]  # row 3 never sent
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "null alternate key" in failure.event_specific_data.error.message


def test_null_alternate_key_fails_in_dry_run_with_fail_on_row_error(mod):
    df = pd.DataFrame({"id": ["1", None], "name": ["a", "b"]})
    resource = FakeDynamicsCrmResource()
    result = _upstream_run(mod, df, resource, fail_on_row_error=True, dry_run=True)
    assert not result.success and resource.calls == []


def test_null_alternate_key_skipped_by_default(mod):
    df = pd.DataFrame({"id": ["1", None, "3"], "name": ["a", "b", "c"]})
    resource = FakeDynamicsCrmResource()
    result = _upstream_run(mod, df, resource)
    assert result.success
    md = result.asset_materializations_for_node("out")[0].metadata
    assert md["rows_skipped_no_key"].value == 1
    assert [c["key_value"] for c in resource.calls] == ["1", "3"]
