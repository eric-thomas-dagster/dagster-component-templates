"""nullable_integers (an integer column holding NULLs stays integer: CSV '5', not '5.0') and
csv_line_terminator given in defs.yaml ('lf' / 'crlf' names, or escape text). Real temp-file SQLite
source, real local-file sink, real Dagster YAML resolution."""
import json
import sqlite3

import dagster as dg
import pytest
import yaml

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def db_url(tmp_path, monkeypatch):
    db_path = tmp_path / "src.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE t (id INTEGER, qty INTEGER, price REAL)")
    conn.execute("INSERT INTO t VALUES (1, 5, 1.5), (2, NULL, NULL), (3, 7, 2.0)")
    conn.commit()
    conn.close()
    monkeypatch.setenv("S2F_INTS_DB_URL", f"sqlite:///{db_path}")
    return "S2F_INTS_DB_URL"


def _run(comp):
    result = dg.materialize(comp.build_defs(context=None).assets)
    assert result.success


def _comp(mod, db_url, out, **kw):
    return mod.SqlToFileAssetComponent(
        asset_key="e", database_url_env_var=db_url, query="SELECT id, qty, price FROM t ORDER BY id",
        sink_path=str(out), sink_format=kw.pop("sink_format", "csv"), **kw,
    )


def test_nullable_integers_csv_keeps_ints(mod, tmp_path, db_url):
    out = tmp_path / "o.csv"
    _run(_comp(mod, db_url, out, nullable_integers=True, csv_line_terminator="lf"))
    assert out.read_bytes() == b"id,qty,price\n1,5,1.5\n2,,\n3,7,2.0\n"


def test_default_unchanged_float(mod, tmp_path, db_url):
    out = tmp_path / "o.csv"
    _run(_comp(mod, db_url, out, csv_line_terminator="lf"))
    assert out.read_bytes() == b"id,qty,price\n1,5.0,1.5\n2,,\n3,7.0,2.0\n"


def test_nullable_integers_json_and_parquet(mod, tmp_path, db_url):
    import pandas as pd
    out = tmp_path / "o.json"
    _run(_comp(mod, db_url, out, nullable_integers=True, sink_format="json"))
    assert json.loads(out.read_text(encoding="utf-8")) == [
        {"id": 1, "qty": 5, "price": 1.5}, {"id": 2, "qty": None, "price": None}, {"id": 3, "qty": 7, "price": 2.0},
    ]
    assert '"qty":5,' in out.read_text(encoding="utf-8")
    pytest.importorskip("pyarrow")
    pq = tmp_path / "o.parquet"
    _run(_comp(mod, db_url, pq, nullable_integers=True, sink_format="parquet"))
    df = pd.read_parquet(pq)
    assert str(df["qty"].dtype) == "Int64" and df["qty"].tolist()[0] == 5


def test_nullable_integers_with_query_params(mod, tmp_path, db_url):
    out = tmp_path / "o.csv"
    _run(_comp(mod, db_url, out, nullable_integers=True, csv_line_terminator="lf",
               query_params={"m": 2}).model_copy(update={"query": "SELECT id, qty FROM t WHERE id >= :m ORDER BY id"}))
    assert out.read_bytes() == b"id,qty\n2,\n3,7\n"


def test_frame_with_nullable_ints_leaves_bools_and_mixed(mod):
    df = mod._frame_with_nullable_ints([(True, 1, "a"), (None, 2.5, None)], ["b", "m", "s"])
    assert str(df["b"].dtype) != "Int64" and str(df["m"].dtype) == "float64"


@pytest.mark.parametrize("value,expected", [
    ("lf", "\n"), ("LF", "\n"), ("crlf", "\r\n"), ("CRLF", "\r\n"), ("cr", "\r"),
    ("\\n", "\n"), ("\\r\\n", "\r\n"), ("\n", "\n"), ("\r\n", "\r\n"), (None, None), ("|", "|"),
])
def test_resolve_line_terminator(mod, value, expected):
    assert mod._resolve_line_terminator(value) == expected


@pytest.mark.parametrize("yaml_value,expected", [
    ("lf", b"id\n1\n2\n3\n"), ("crlf", b"id\r\n1\r\n2\r\n3\r\n"), ("'\\r\\n'", b"id\r\n1\r\n2\r\n3\r\n"),
])
def test_line_terminator_from_defs_yaml(mod, tmp_path, db_url, yaml_value, expected):
    out = tmp_path / "o.csv"
    attrs = yaml.safe_load(
        f"asset_key: e\ndatabase_url_env_var: {db_url}\nquery: SELECT id FROM t ORDER BY id\n"
        f"sink_path: '{out.as_posix()}'\nsink_format: csv\ncsv_line_terminator: {yaml_value}\n"
    )
    comp = mod.SqlToFileAssetComponent.resolve_from_dict(attrs)
    _run(comp)
    assert out.read_bytes() == expected
