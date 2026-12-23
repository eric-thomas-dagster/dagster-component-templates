"""preserve_decimals, json_force_ascii, json_escape_slashes for SqlToFileAssetComponent. A real SQLite
database whose DECIMAL column comes back as decimal.Decimal (a registered converter), as SQL Server /
Postgres drivers return DECIMAL/NUMERIC/MONEY."""
import contextlib
import json
import sqlite3
from decimal import Decimal

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

sqlite3.register_converter("DECTEXT", lambda b: Decimal(b.decode()))


@pytest.fixture
def mod():
    return load_component_module()


class _DecimalDb(dg.ConfigurableResource):
    path: str

    @contextlib.contextmanager
    def get_connection(self):
        conn = sqlite3.connect(self.path, detect_types=sqlite3.PARSE_DECLTYPES)
        try:
            yield conn
        finally:
            conn.close()


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "dec.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE t (id INTEGER, amount DECTEXT, url TEXT, city TEXT)")
    conn.execute("INSERT INTO t VALUES (1, '10.50', 'https://x.io/a', 'Zürich'), (2, NULL, NULL, 'Köln'), (3, '0.100', 'b/c', 'Oslo')")
    conn.commit()
    conn.close()
    return str(path)


def _run(mod, db_path, **kwargs):
    comp = mod.SqlToFileAssetComponent(asset_key="d", resource_key="db", query="SELECT id, amount, url, city FROM t ORDER BY id", **kwargs)
    defs = comp.build_defs(context=None)
    result = dg.materialize(defs.assets, resources={"db": _DecimalDb(path=db_path)})
    assert result.success


def test_default_converts_decimals_to_float(mod, db_path, tmp_path):
    out = tmp_path / "o.csv"
    _run(mod, db_path, sink_path=str(out), sink_format="csv")
    assert "10.5," in out.read_text(encoding="utf-8") and "10.50" not in out.read_text(encoding="utf-8")


def test_preserve_decimals_csv(mod, db_path, tmp_path):
    out = tmp_path / "o.csv"
    _run(mod, db_path, sink_path=str(out), sink_format="csv", preserve_decimals=True)
    lines = out.read_text(encoding="utf-8").splitlines()
    assert lines[1].startswith("1,10.50,") and lines[3].startswith("3,0.100,")


def test_preserve_decimals_jsonl_number_literals(mod, db_path, tmp_path):
    out = tmp_path / "o.jsonl"
    _run(mod, db_path, sink_path=str(out), sink_format="jsonl", preserve_decimals=True)
    lines = out.read_text(encoding="utf-8").splitlines()
    assert lines[0] == '{"id":1,"amount":10.50,"url":"https:\\/\\/x.io\\/a","city":"Z\\u00fcrich"}'
    assert json.loads(lines[1]) == {"id": 2, "amount": None, "url": None, "city": "Köln"}
    assert '"amount":0.100' in lines[2]


def test_json_writer_options_without_decimals(mod, db_path, tmp_path):
    out = tmp_path / "o.json"
    _run(mod, db_path, sink_path=str(out), sink_format="json", json_force_ascii=False, json_escape_slashes=False)
    text = out.read_text(encoding="utf-8")
    assert '"url":"https://x.io/a"' in text and '"city":"Zürich"' in text
    assert '"amount":10.5,' in text  # float conversion unchanged without preserve_decimals
    assert len(json.loads(text)) == 3


def test_preserve_decimals_parquet_decimal_column(mod, db_path, tmp_path):
    pytest.importorskip("pyarrow")
    out = tmp_path / "o.parquet"
    _run(mod, db_path, sink_path=str(out), sink_format="parquet", preserve_decimals=True)
    df = pd.read_parquet(out)
    assert df["amount"].iloc[0] == Decimal("10.50")


def test_json_token_dates(mod):
    ts = pd.Timestamp("2026-01-02 03:04:05")
    assert mod._json_token(ts, None, True, True) == str(int(ts.value // 1_000_000))
    assert mod._json_token(ts, "iso", True, True) == '"2026-01-02T03:04:05.000"'
    assert mod._json_token(float("nan"), None, True, True) == "null"
    assert mod._json_token(Decimal("NaN"), None, True, True) == "null"
