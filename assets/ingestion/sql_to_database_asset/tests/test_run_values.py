"""Run dates, values from an earlier asset and a day-by-day delete: what Airflow's database-to-database transfers do."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from .conftest import load_component_module
from .test_sql_to_database_asset import _make_component

QUERY = "SELECT id, :audit_id AS audit_id, :day AS day FROM orders WHERE updated >= '{ds}' AND updated < '{next_ds}' ORDER BY id"
DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-25", end_date="2026-12-29")


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def dbs(tmp_path):
    src, dst = (f"sqlite:///{tmp_path / n}.db" for n in ("src", "dst"))
    e = create_engine(src)
    pd.DataFrame({"id": [1, 2, 3, 4], "updated": ["2026-12-25", "2026-12-26", "2026-12-26", "2026-12-27"]}).to_sql("orders", e, index=False)
    e.dispose()
    e = create_engine(dst)
    with e.begin() as c:
        c.execute(text("CREATE TABLE staged (id INTEGER, audit_id INTEGER, day TEXT)"))
    e.dispose()
    return src, dst


def _rows(url):
    e = create_engine(url)
    try:
        with e.connect() as c:
            return [tuple(r) for r in c.execute(text("SELECT id, audit_id, day FROM staged ORDER BY day, id"))]
    finally:
        e.dispose()


def _copy(mod, dbs, monkeypatch, **more):
    return _make_component(mod, *dbs, monkeypatch, asset_name="staging/orders", source_table=None, source_query=QUERY, destination_table="staged", template_vars=True,
                           pre_copy_script="DELETE FROM staged WHERE day = '{ds}'", add_partition_key_column=False, partition_type="daily", partition_start="2026-12-25",
                           source_parameters={"audit_id": {"upstream": "staging/audit", "field": "audit_id"}, "day": "{ds}"}, **more).build_defs(None).assets[0]


def _audit(value):
    @dg.asset(key=["staging", "audit"], partitions_def=dg.DailyPartitionsDefinition(start_date="2026-12-25"))
    def audit(context):
        return value(context.partition_key)
    return audit


def test_a_day_is_loaded_with_its_own_dates_and_the_earlier_steps_value(mod, dbs, monkeypatch):
    audit, copy = _audit(lambda day: {"audit_id": int(day[-2:])}), _copy(mod, dbs, monkeypatch)
    for day in ("2026-12-25", "2026-12-26", "2026-12-26"):  # the second time replaces that day, and only that day
        assert dg.materialize([audit, copy], partition_key=day).success
    assert _rows(dbs[1]) == [(1, 25, "2026-12-25"), (2, 26, "2026-12-26"), (3, 26, "2026-12-26")]


def test_a_range_of_days_in_one_run_keeps_every_day_apart(mod, dbs, monkeypatch):
    audit, copy = _audit(lambda day: {"audit_id": int(day[-2:])}), _copy(mod, dbs, monkeypatch, backfill_policy="single_run")
    with dg.DagsterInstance.ephemeral() as instance:
        for day in ("2026-12-25", "2026-12-26"):
            assert dg.materialize([audit], partition_key=day, instance=instance).success
        tags = {"dagster/asset_partition_range_start": "2026-12-25", "dagster/asset_partition_range_end": "2026-12-26"}
        assert dg.materialize([audit, copy], selection=[copy], tags=tags, instance=instance).success
    assert _rows(dbs[1]) == [(1, 25, "2026-12-25"), (2, 26, "2026-12-26"), (3, 26, "2026-12-26")]


@pytest.mark.parametrize("loaded, field, want", [
    (7, None, 7), ({"a": 1}, "a", 1), ([{"a": 2}], "a", 2), (pd.DataFrame({"a": [3, 4]}), "a", 3),
])
def test_what_an_earlier_asset_may_return(mod, loaded, field, want):
    got = mod._upstream_value(loaded, "p", {"upstream": "x", **({"field": field} if field else {})})
    assert got == want and type(got) is int


def test_says_which_field_the_earlier_asset_lacks(mod):
    with pytest.raises(ValueError, match="reads 'b' from 'x', which gave \\['a'\\]"):
        mod._upstream_value({"a": 1}, "p", {"upstream": "x", "field": "b"})


def test_without_template_vars_braces_stay_as_written(mod, dbs, monkeypatch):
    c = _make_component(mod, *dbs, monkeypatch, source_table=None, source_query="SELECT id, 1 AS audit_id, '{ds}' AS day FROM orders WHERE id = 1", destination_table="staged")
    assert dg.materialize(c.build_defs(None).assets).success
    assert _rows(dbs[1]) == [(1, 1, "{ds}")]


def test_a_bare_postgres_address_uses_the_driver_that_is_there(mod, monkeypatch):
    there = {"psycopg2"}
    monkeypatch.setattr("importlib.util.find_spec", lambda n: n in there or None)
    assert mod._with_installed_driver("postgresql://u@h/d") == "postgresql+psycopg2://u@h/d"
    there.add("psycopg")
    assert mod._with_installed_driver("postgresql://u@h/d") == "postgresql://u@h/d"
    assert mod._with_installed_driver("sqlite:///x.db") == "sqlite:///x.db"
