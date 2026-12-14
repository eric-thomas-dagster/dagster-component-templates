"""source_parameters (bound to source_query :name markers; literal / env / run_config values) and
destination_options (fast-load options), on real temp-file SQLite databases."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from .conftest import load_component_module
from .test_sql_to_database_asset import _make_component, _materialize


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def src_db(tmp_path):
    url = f"sqlite:///{tmp_path / 'src.db'}"
    e = create_engine(url)
    pd.DataFrame({"id": [1, 2, 3, 4], "city": ["a", "b", None, "d"], "v": [10, 20, 30, 40]}).to_sql("cities", e, index=False)
    e.dispose()
    return url


def _read(url, sql):
    e = create_engine(url)
    try:
        return pd.read_sql(sql, e)
    finally:
        e.dispose()


Q = "SELECT * FROM cities WHERE id >= :lo AND id <= :hi ORDER BY id"


def test_literal_and_env_parameters_bind(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    monkeypatch.setenv("HI_ID", "3")
    c = _make_component(mod, src_db, dst, monkeypatch, source_table=None, source_query=Q,
                        destination_table="out", source_parameters={"lo": 2, "hi": {"env": "HI_ID"}})
    assert _materialize(c).success
    assert _read(dst, "select id from out")["id"].tolist() == [2, 3]


def test_run_config_parameter(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    c = _make_component(mod, src_db, dst, monkeypatch, source_table=None, source_query=Q,
                        destination_table="out",
                        source_parameters={"lo": {"run_config": "lo"}, "hi": {"run_config": "hi", "default": 4}})
    asset_def = c.build_defs(None).assets[0]
    res = dg.materialize([asset_def], run_config={"ops": {asset_def.op.name: {"config": {"source_parameters": {"lo": "3"}}}}})
    assert res.success
    assert _read(dst, "select id from out")["id"].tolist() == [3, 4]


def test_missing_run_config_parameter_fails(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    c = _make_component(mod, src_db, dst, monkeypatch, source_table=None, source_query=Q,
                        destination_table="out", source_parameters={"lo": {"run_config": "lo"}, "hi": 9})
    with pytest.raises(Exception, match="run config key 'lo'"):
        _materialize(c)


def test_source_parameters_need_source_query(mod, src_db, tmp_path, monkeypatch):
    c = _make_component(mod, src_db, src_db, monkeypatch, source_table="cities", source_parameters={"x": 1})
    with pytest.raises(ValueError, match="needs source_query"):
        c.build_defs(None)


def test_batch_size_and_not_applicable_options_on_sqlite(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    c = _make_component(mod, src_db, dst, monkeypatch, source_table="cities", destination_table="out",
                        destination_options={"batch_size": 1, "table_lock": True, "keep_identity": True})
    assert _materialize(c).success
    assert len(_read(dst, "select * from out")) == 4
    e = create_engine(dst)
    applied, na = mod.write_with_destination_options(
        pd.DataFrame({"id": [9]}), "out2", e, None, "append", 100,
        {"batch_size": 1, "table_lock": True, "keep_identity": True})
    assert applied == ["batch_size=1"]
    assert any(x.startswith("table_lock") for x in na) and any(x.startswith("keep_identity") for x in na)


def test_keep_nulls_false_lets_column_default_apply(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    e = create_engine(dst)
    with e.begin() as conn:
        conn.execute(text("CREATE TABLE out (id INTEGER, city TEXT DEFAULT 'unknown', v INTEGER)"))
    e.dispose()
    c = _make_component(mod, src_db, dst, monkeypatch, source_table="cities", destination_table="out",
                        destination_options={"keep_nulls": False})
    assert _materialize(c).success
    got = _read(dst, "select id, city from out order by id")
    assert got["city"].tolist() == ["a", "b", "unknown", "d"]


def test_default_keeps_nulls(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    e = create_engine(dst)
    with e.begin() as conn:
        conn.execute(text("CREATE TABLE out (id INTEGER, city TEXT DEFAULT 'unknown', v INTEGER)"))
    e.dispose()
    assert _materialize(_make_component(mod, src_db, dst, monkeypatch, source_table="cities", destination_table="out")).success
    assert _read(dst, "select city from out order by id")["city"].isna().sum() == 1


def test_check_constraints_false_skips_check_on_sqlite(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    e = create_engine(dst)
    with e.begin() as conn:
        conn.execute(text("CREATE TABLE out (id INTEGER, city TEXT, v INTEGER CHECK (v < 25))"))
    e.dispose()
    failing = _make_component(mod, src_db, dst, monkeypatch, source_table="cities", destination_table="out",
                              destination_options={"check_constraints": True})
    with pytest.raises(Exception):
        _materialize(failing)
    ok = _make_component(mod, src_db, dst, monkeypatch, source_table="cities", destination_table="out",
                         destination_options={"check_constraints": False})
    assert _materialize(ok).success
    assert len(_read(dst, "select * from out")) == 4


def test_unknown_option_rejected(mod, src_db, tmp_path, monkeypatch):
    dst = f"sqlite:///{tmp_path / 'dst.db'}"
    c = _make_component(mod, src_db, dst, monkeypatch, source_table="cities", destination_table="out",
                        destination_options={"tablock": True})
    with pytest.raises(Exception, match="unknown destination_options"):
        _materialize(c)


def test_mssql_tablock_sql():
    mod = load_component_module()
    assert mod.mssql_tablock_insert_sql("[dbo].[t]", ["[a]", "[b]"]) == \
        "INSERT INTO [dbo].[t] WITH (TABLOCK) ([a], [b]) VALUES (:p0, :p1)"
