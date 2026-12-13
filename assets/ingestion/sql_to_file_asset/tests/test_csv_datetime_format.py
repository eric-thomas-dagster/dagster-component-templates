"""csv_datetime_format for SqlToFileAssetComponent: a real SQLite database whose TIMESTAMP column comes
back as datetime values (PARSE_DECLTYPES), one with fractional seconds and one without."""
import contextlib
import csv
import datetime as dt
import io
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


class _Db(dg.ConfigurableResource):
    path: str

    @contextlib.contextmanager
    def get_connection(self):
        conn = sqlite3.connect(self.path, detect_types=sqlite3.PARSE_DECLTYPES)
        try:
            yield conn
        finally:
            conn.close()


ROWS = [
    (1, dt.datetime(2024, 1, 2, 3, 4, 5), "a"),
    (2, dt.datetime(2024, 1, 2, 3, 4, 5, 500000), "b"),
    (3, None, "c"),
]


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "ts.db"
    conn = sqlite3.connect(path, detect_types=sqlite3.PARSE_DECLTYPES)
    conn.execute("CREATE TABLE t (id INTEGER, ts TIMESTAMP, name TEXT)")
    conn.executemany("INSERT INTO t VALUES (?, ?, ?)", ROWS)
    conn.commit()
    conn.close()
    return str(path)


def _run(mod, db_path, out, **kwargs):
    comp = mod.SqlToFileAssetComponent(
        asset_key="d", resource_key="db", query="SELECT id, ts, name FROM t ORDER BY id",
        sink_path=str(out), sink_format="csv", csv_line_terminator="crlf", **kwargs,
    )
    result = dg.materialize(comp.build_defs(context=None).assets, resources={"db": _Db(path=db_path)})
    assert result.success
    return out.read_bytes()


def _inline_copy(rows):
    """What a Python csv.writer copy (ADF converter's inline code) writes: each value's str()."""
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\r\n")
    w.writerow(["id", "ts", "name"])
    for r in rows:
        w.writerow(["" if v is None else v for v in r])
    return buf.getvalue().encode()


def test_default_pads_the_whole_column(mod, db_path, tmp_path):
    text = _run(mod, db_path, tmp_path / "o.csv").decode()
    assert "2024-01-02 03:04:05.000," in text  # pandas' column-wide format, unchanged by default


def test_str_writes_each_value_as_python_str(mod, db_path, tmp_path):
    data = _run(mod, db_path, tmp_path / "o.csv", csv_datetime_format="str")
    assert data == _inline_copy(ROWS)
    assert b"2024-01-02 03:04:05,a" in data and b"2024-01-02 03:04:05.500000,b" in data


def test_strftime_pattern_per_value_and_null_value(mod, db_path, tmp_path):
    text = _run(mod, db_path, tmp_path / "o.csv", csv_datetime_format="%Y-%m-%dT%H:%M:%S", csv_null_value="\\N").decode()
    assert text.splitlines()[1:] == ["1,2024-01-02T03:04:05,a", "2,2024-01-02T03:04:05,b", "3,\\N,c"]


def test_datetime64_frame_helper(mod):
    import pandas as pd
    df = pd.DataFrame({"ts": pd.to_datetime(["2024-01-02 03:04:05", "2024-01-02 03:04:05.5", None], format="ISO8601"), "n": [1, 2, 3]})
    out = mod._datetimes_as_text(df, "str")
    assert list(out["ts"]) == ["2024-01-02 03:04:05", "2024-01-02 03:04:05.500000", None]
    assert list(out["n"]) == [1, 2, 3]
