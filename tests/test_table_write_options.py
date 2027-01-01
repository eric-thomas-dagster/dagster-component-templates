"""The inlined table-writing blocks: copies stay identical, and do what databases need."""
import ast
import re
from collections import defaultdict
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
COMPONENTS = [
    p for folder in ("assets", "ingestion", "integrations", "io_managers", "resources", "sensors", "observations", "external_assets", "jobs")
    for p in (ROOT / folder).glob("**/component.py")
]
SOURCES = {p: p.read_text(encoding="utf-8") for p in COMPONENTS}
BLOCKS = ("table-write options", "message store", "nested cells", "nats connect")


def _copies(name):
    found = defaultdict(list)
    for path, text in SOURCES.items():
        for m in re.finditer(rf"^# BEGIN {name} .*?^# END {name}$", text, re.S | re.M):
            found[m.group(0)].append(path.parent.name)
    return found


@pytest.mark.parametrize("name", BLOCKS)
def test_copies_are_identical(name):
    found = _copies(name)
    assert len(found) == 1, f"{name}: {len(found)} versions: {list(found.values())}"


def _load(name):
    scope = {}
    exec(next(iter(_copies(name))), scope)
    return scope


class _Engine:
    def __init__(self, name):
        self.dialect = type("D", (), {"name": name})()


def test_sql_server_limits_and_letters():
    options = _load("table-write options")["_table_write_options"]
    wide = pd.DataFrame([{f"c{i}": i for i in range(60)} | {"city": "Köln 😀"}] * 3)
    got = options(_Engine("mssql"), wide, 10000)
    assert got["chunksize"] * 61 <= 2100
    assert list(got["dtype"]) == ["city"] and "NVARCHAR" in str(got["dtype"]["city"])
    assert options(_Engine("mssql"), wide[["c0"]], 10000)["chunksize"] == 1000
    assert "dtype" not in options(_Engine("postgresql"), wide)
    assert options(_Engine("sqlite"), wide)["chunksize"] * 61 <= 32766


@pytest.mark.parametrize("server, text, rows", [
    ("x.datawarehouse.fabric.microsoft.com", "VARCHAR(max)", "multi"), ("x.sql.azuresynapse.net", "NVARCHAR(4000)", None), ("x.database.windows.net", "NVARCHAR(max)", "multi")])
def test_fabric_and_synapse_types(server, text, rows):
    from urllib.parse import quote_plus

    from sqlalchemy.dialects import mssql

    for url in (f"mssql+pyodbc://u:p@{server}/w", f"mssql+pyodbc:///?odbc_connect={quote_plus(f'Driver=x;Server={server};')}"):
        engine = _Engine("mssql")
        engine.url = url
        got = _load("table-write options")["_table_write_options"](engine, pd.DataFrame({"city": ["Köln"], "at": pd.to_datetime(["2026-01-01"])}))
        types = {c: t.compile(dialect=mssql.dialect()) for c, t in got["dtype"].items()}
        assert types == ({"city": text, "at": "DATETIME2(6)"} if "fabric" in server else {"city": text}) and got["method"] == rows


def test_clickhouse_gets_a_table_engine_and_columns_that_may_be_empty():
    import sqlalchemy as sa

    engine, asked = sa.create_engine("sqlite://"), []
    engine.dialect.name = "clickhouse"
    sa.event.listen(engine, "before_cursor_execute", lambda conn, cur, text, *_: asked.append(text))
    df = pd.DataFrame({"id": [1], "price": [1.5], "city": ["Köln"], "50%": [True], "at": pd.to_datetime(["2026-01-01"])})
    with pytest.raises(sa.exc.OperationalError):  # SQLite doesn't know these types
        df.to_sql("t", engine, index=False, **_load("table-write options")["_table_write_options"](engine, df))
    made = next(a for a in asked if a.startswith("CREATE TABLE"))
    for part in ("Nullable(Int64)", "Nullable(Float64)", "Nullable(String)", '"50%" Nullable(Bool)', "Nullable(DateTime64(6))", "ENGINE = MergeTree ORDER BY tuple()"):
        assert part in made, made


def test_nested_cells_become_text():
    cells = _load("nested cells")["_cells_as_text"]
    got = cells(pd.DataFrame({"id": [1, 2], "more": [{"a": "ö"}, None], "tags": [["x"], ["y"]]}))
    assert got["more"][0] == '{"a": "ö"}' and pd.isna(got["more"][1]) and got["tags"].tolist() == ['["x"]', '["y"]']


def test_no_import_hidden_in_a_branch():
    """`import pandas as pd` inside an `if` makes pd local to the whole function: every other use fails when the branch is not taken."""
    wrong = []
    for path, text in SOURCES.items():
        tree = ast.parse(text)
        top = {(a.asname or a.name.split(".")[0]) for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            found = defaultdict(list)

            def walk(node, branch):
                for child in ast.iter_child_nodes(node):
                    if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
                        continue
                    inside = branch or (child if isinstance(child, (ast.If, ast.For, ast.While)) else None)
                    if isinstance(child, (ast.Import, ast.ImportFrom)):
                        for a in child.names:
                            found[a.asname or a.name.split(".")[0]].append(inside)
                    walk(child, inside)

            walk(fn, None)
            for name, branches in found.items():
                if name not in top or None in branches:
                    continue
                uses = {u.lineno for s in fn.body for u in ast.walk(s) if isinstance(u, ast.Name) and u.id == name and isinstance(u.ctx, ast.Load)}
                if any(not any(b.lineno <= line <= b.end_lineno for b in branches) for line in uses):
                    wrong.append(f"{path.parent.name}: {name}")
    assert not wrong, wrong
