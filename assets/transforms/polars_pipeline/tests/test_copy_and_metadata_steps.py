"""ADF-shaped steps: copy, get_metadata, quoted @{...} in SQL, keyed table writes. The same file runs on pandas_pipeline and
polars_pipeline."""
import sqlite3

import dagster as dg
import pytest

from .pipeline_helpers import metadata, run


class Db(dg.ConfigurableResource):
    path: str

    def get_engine(self):
        from sqlalchemy import create_engine
        return create_engine(f"sqlite:///{self.path}")

    def execute(self, query, params=None):
        with self.get_engine().begin() as c:
            from sqlalchemy import text
            c.execute(text(query), params or {})


@pytest.fixture()
def db(tmp_path):
    path = (tmp_path / "t.db").as_posix()
    con = sqlite3.connect(path)
    con.executescript("CREATE TABLE src(id INT, region TEXT, amount REAL); INSERT INTO src VALUES (1,'EU',1.5),(2,'O''Hara',2),(3,'EU',3);"
                      "CREATE TABLE dst(id INT, total REAL); INSERT INTO dst VALUES (99, 0); CREATE TABLE log(name TEXT, n INT, status TEXT);")
    con.commit()

    def rows(q):
        with sqlite3.connect(path) as c:
            return c.execute(q).fetchall()
    return Db(path=path), rows


def _c(mod, **attrs):
    cls = next(v for k, v in vars(mod).items() if k in ("PandasPipelineComponent", "PolarsPipelineComponent"))
    return cls(asset_name="p", **attrs)


def _outputs(result):
    return next(v for k, v in metadata(result, "p").items() if k.endswith("outputs"))


def _copy(**kw):
    return {"name": "c", "op": "copy", "source": {"kind": "sql", "resource_key": "db", "query": "SELECT * FROM src WHERE region = '@{pipeline().parameters.r}'"},
            "operations": [{"op": "rename", "mapping": {"amount": "total"}}, {"op": "select", "columns": ["id", "total"]}],
            "sink": {"kind": "table", "resource_key": "db", "table": "dst"}, **kw}


@pytest.mark.parametrize("region,ids", [("EU", [1, 3]), ("O'Hara", [2]), ("' OR '1'='1", [])])
def test_copy_with_adf_quoted_sql_and_pre_copy_script(mod, db, region, ids):
    res, rows = db
    r = run(_c(mod, parameters={"r": region}, steps=[_copy(pre_copy_script="DELETE FROM dst", asset_key="dst")],
               outputs={"n": "@activity('c').output.rowsCopied"}), resources={"db": res})
    assert [x[0] for x in rows("SELECT id FROM dst ORDER BY id")] == ids
    assert _outputs(r) == {"n": len(ids)}
    assert {e.asset_key.to_user_string() for e in r.get_asset_materialization_events()} == {"p", "dst"}


def test_a_failed_copy_has_one_status_and_leaves_the_target_alone(mod, db):
    res, rows = db
    bad = _copy(pre_copy_script="DELETE FROM dst")
    bad["operations"][1] = {"op": "select", "columns": ["id", "missing"]}
    r = run(_c(mod, parameters={"r": "EU"}, steps=[bad, {"name": "log", "op": "call_resource", "resource_key": "db", "method": "execute", "depends_on": {"c": "Completed"},
        "kwargs": {"query": "INSERT INTO log VALUES ('c', :n, :s)", "params": {"n": "@coalesce(activity('c').output?.rowsCopied, 0)", "s": "@activity('c').Status"}}}]), resources={"db": res})
    assert r.success and rows("SELECT * FROM log") == [("c", 0, "Failed")] and rows("SELECT id FROM dst") == [(99,)]


@pytest.mark.parametrize("change,message", [({"sink": {"kind": "table"}}, "copy needs source"),
                                            ({"sink": {"kind": "csv", "path": "x.csv"}, "pre_copy_script": "DELETE"}, "pre_copy_script")])
def test_copy_is_checked_at_load(mod, change, message):
    with pytest.raises(ValueError, match=message):
        _c(mod, parameters={"r": "EU"}, steps=[_copy(**change)]).build_defs(None)


@pytest.mark.parametrize("template,want", [
    ("a = '@{x}'", "a = 'O''H'"), ("a = @{x}", "a = 'O''H'"), ("a LIKE '%@{x}%'", "a LIKE '%O''H%'"),
    ("a = '@{x}' AND b = '@{x}' AND c = @{x}", "a = 'O''H' AND b = 'O''H' AND c = 'O''H'"),
    ("-- don't\na = @{x}", "-- don't\na = 'O''H'"), ("/* it's */ a = @{x}", "/* it's */ a = 'O''H'"), ('"it\'s" = @{x}', '"it\'s" = \'O\'\'H\''),
    ("[it's] = @{x}", "[it's] = 'O''H'"), ("a = 'it''s @{x}'", "a = 'it''s O''H'")])
def test_values_in_sql_text(mod, template, want):
    run_, scope = mod.Run("p", {"x": "O'H"}, {}, None, print, "run"), mod.Scope()
    assert mod._resolve_sql(template.replace("@{x}", "@{pipeline().parameters.x}"), run_, scope, "standard") == want


@pytest.mark.parametrize("remote", [False, True])
def test_get_metadata(mod, tmp_path, remote):
    d = tmp_path / "in"
    (d / "sub").mkdir(parents=True)
    (d / "b.csv").write_text("12345", encoding="utf-8")
    (d / "A.csv").write_text("", encoding="utf-8")
    base = ("file://" if remote else "") + d.as_posix()
    out = _outputs(run(_c(mod, steps=[{"name": "f", "op": "get_metadata", "path": base}, {"name": "b", "op": "get_metadata", "path": base + "/b.csv"},
        {"name": "m", "op": "get_metadata", "path": base + "/nope", "field_list": ["exists"]}],
        outputs={"f": "@activity('f').output", "b": "@activity('b').output", "m": "@activity('m').output"})))
    assert out["f"]["childItems"] == [{"name": "A.csv", "type": "File"}, {"name": "b.csv", "type": "File"}, {"name": "sub", "type": "Folder"}]
    assert (out["f"]["itemName"], out["f"]["itemType"], out["b"]["size"], out["b"]["itemType"], out["m"]) == ("in", "Folder", 5, "File", {"exists": False})
    assert out["b"]["lastModified"].endswith("Z")


def test_get_metadata_fails_on_a_missing_path_unless_exists_is_asked_for(mod, tmp_path):
    c = _c(mod, steps=[{"name": "f", "op": "get_metadata", "path": str(tmp_path / "nope"), "field_list": ["childItems"]}])
    assert not run(c, raise_on_error=False).success


@pytest.mark.parametrize("match", [["id"], ["id", "region"]])
def test_keyed_writes_through_an_engine_only_resource(mod, db, match):
    res, rows = db
    src = {"kind": "sql", "resource_key": "db", "query": "SELECT 1 AS id, 'EU' AS region, 10.0 AS amount UNION ALL SELECT 7, 'US', 7.0"}
    sink = {"op": "write", "kind": "table", "resource_key": "db", "table": "src", "match": match}
    run(_c(mod, steps=[{"id": "d", "source": src, "operations": []}, {**sink, "name": "w", "input": "d", "mode": "upsert_on_match"}]), resources={"db": res})
    assert rows("SELECT * FROM src ORDER BY id") == [(1, "EU", 10.0), (2, "O'Hara", 2.0), (3, "EU", 3.0), (7, "US", 7.0)]
    acts = [{"op": "alter_row", "policies": [{"action": "delete", "condition": "id = 1"}, {"action": "upsert", "condition": "TRUE"}]}]
    run(_c(mod, steps=[{"id": "d", "source": src, "operations": acts}, {**sink, "name": "w", "input": "d", "row_action_column": "_row_action"}]), resources={"db": res})
    assert [x[0] for x in rows("SELECT id FROM src ORDER BY id")] == [2, 3, 7]


def test_key_batches_stay_under_the_sql_server_parameter_limit(mod):
    import pandas as pd
    for cols in (["a"], ["a", "b", "c", "d", "e"]):
        batches = list(mod._key_filters(pd.DataFrame({c: range(1000) for c in cols}), cols))
        assert all(len(p) <= 2000 for _, p in batches) and sum(len(p) for _, p in batches) == 1000 * len(cols)
        assert "(a, b" not in batches[0][0]


def test_looked_up_timestamps_keep_every_digit(mod):
    from datetime import date, datetime, timezone
    f = mod._json_value
    assert f(datetime(2026, 1, 3, 9, 30, 0, 457123)) == "2026-01-03T09:30:00.457123"
    assert f(datetime(2026, 1, 3, 9, 30, 0, 457000)) == "2026-01-03T09:30:00.457" and f(datetime(2026, 1, 3)) == "2026-01-03T00:00:00"
    assert f(datetime(2026, 1, 3, 1, 0, 0, 500000, tzinfo=timezone.utc)) == "2026-01-03T01:00:00.5+00:00" and f(date(2026, 1, 3)) == "2026-01-03"


def test_pipeline_name_and_a_procedure_that_is_an_asset(mod, db):
    res, rows = db
    call = {"name": "merge", "op": "call_resource", "resource_key": "db", "method": "execute", "asset_key": "log",
            "kwargs": {"query": "INSERT INTO log VALUES (:p, 1, 'x')", "params": {"p": "@pipeline().Pipeline"}}}
    r = run(_c(mod, pipeline_name="LoadSales", steps=[call]), resources={"db": res})
    assert rows("SELECT name FROM log") == [("LoadSales",)]
    (event,) = [e for e in r.get_asset_materialization_events() if e.asset_key == dg.AssetKey("log")]
    assert "rows_written" not in event.materialization.metadata
    run(_c(mod, steps=[call]), resources={"db": res})
    assert rows("SELECT name FROM log") == [("LoadSales",), ("p",)]


def test_a_failed_procedure_does_not_materialize_its_asset(mod, db):
    call = {"name": "merge", "op": "call_resource", "resource_key": "db", "method": "execute", "asset_key": "log", "kwargs": {"query": "INSERT INTO nope VALUES (1)"}}
    r = run(_c(mod, steps=[call]), resources={"db": db[0]}, raise_on_error=False)
    assert not r.success and not r.get_asset_materialization_events()


def test_a_copy_keeps_big_integers_and_late_values(mod, db):
    """A column that is NULL for its first 200 rows, then holds an integer float64 can't."""
    res, rows = db
    big = 2 ** 60 + 1
    query = f"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 201) SELECT CASE WHEN i = 201 THEN {big} END AS id, i * 1.0 AS total FROM n"
    run(_c(mod, steps=[{"name": "c", "op": "copy", "source": {"kind": "sql", "resource_key": "db", "query": query}, "operations": [],
                        "pre_copy_script": "DELETE FROM dst", "sink": {"kind": "table", "resource_key": "db", "table": "dst"}}]), resources={"db": res})
    assert rows("SELECT COUNT(*), COUNT(id), MAX(id) FROM dst") == [(201, 1, big)]


@pytest.mark.parametrize("match", [["id"], ["id", "region"]])
def test_a_row_action_sink_takes_an_empty_window_and_null_keys(mod, db, match):
    res, rows = db
    before = rows("SELECT * FROM src ORDER BY id")
    acts = [{"op": "alter_row", "policies": [{"action": "delete", "condition": "region = 'CLOSED'"}, {"action": "upsert", "condition": "TRUE"}]}]

    def go(query, more=()):
        steps = [{"id": "d", "source": {"kind": "sql", "resource_key": "db", "query": query}, "operations": [*more, *acts]},
                 {"name": "w", "op": "write", "input": "d", "kind": "table", "resource_key": "db", "table": "src", "match": match, "row_action_column": "_row_action"}]
        assert run(_c(mod, steps=steps), resources={"db": res}).success
    go("SELECT * FROM src WHERE id > 100")
    assert rows("SELECT * FROM src ORDER BY id") == before
    go("SELECT CAST(NULL AS INT) AS id, 'EU' AS region, 1.0 AS amount UNION ALL SELECT 8, 'EU', 8.0")
    assert rows("SELECT id FROM src ORDER BY id") == [(None,), (1,), (2,), (3,), (8,)]


def test_a_text_group_key_with_only_nulls_stays_comparable_with_text(mod, db):
    res, rows = db
    steps = [{"id": "d", "source": {"kind": "sql", "resource_key": "db", "query": "SELECT id, NULL AS region, amount FROM src"}, "operations": [
        {"op": "with_columns", "expressions": {"region": "CAST(region AS VARCHAR)"}}, {"op": "group_by", "group_by": ["id", "region"], "aggregations": {"total": {"col": "amount", "agg": "sum"}}},
        {"op": "filter", "predicate": "COALESCE(region, '') <> 'CLOSED'"}, {"op": "select", "columns": ["id", "total"]}]},
        {"name": "w", "op": "write", "input": "d", "kind": "table", "resource_key": "db", "table": "dst"}]
    run(_c(mod, steps=steps), resources={"db": res})
    assert rows("SELECT COUNT(*) FROM dst") == [(4,)]


def test_env_default_and_pool(mod, monkeypatch):
    c = _c(mod, pool="adf_x", steps=[{"name": "s", "op": "set_variable", "variable": "v", "value": "@env('NOT_SET_X', 'fallback')"}], variables={"v": ""}, outputs={"v": "@variables('v')"})
    assert _outputs(run(c)) == {"v": "fallback"}
    monkeypatch.setenv("NOT_SET_X", "set")
    assert _outputs(run(c)) == {"v": "set"}
    (asset,) = c.build_defs(None).assets
    assert asset.op.pool == "adf_x"


def test_escape_char_and_exact_decimals_from_a_file(mod, tmp_path):
    f = tmp_path / "a.csv"
    f.write_bytes('no;name;amount\n001;"The \\"Big\\" Shop; Ltd";1234567890123.4567\n002;"C:\\dir\\x";1.5\n003;"end\\\\";\n004;"d""q";2\n'.encode("utf-8"))
    c = _c(mod, steps=[{"id": "d", "source": {"kind": "file", "path": str(f), "format": "csv", "delimiter": ";", "escape_char": "\\", "read_as_text": True, "null_value": ""},
                       "operations": [{"op": "with_columns", "expressions": {"amount": "CAST(amount AS DECIMAL(19,4))"}}, {"op": "filter", "predicate": "no <> '000'"}]}])
    r = run(c)
    out = r.output_for_node(r.job_def.nodes[0].name)
    out = out.collect() if hasattr(out, "collect") else out
    rows = out.to_dict("records") if hasattr(out, "iloc") else out.to_dicts()
    assert [x["no"] for x in rows] == ["001", "002", "003", "004"]
    assert [x["name"] for x in rows] == ['The "Big" Shop; Ltd', "C:\\dir\\x", "end\\", 'd"q']
    assert str(rows[0]["amount"]) == "1234567890123.4567" and float(rows[1]["amount"]) == 1.5


@pytest.mark.parametrize("escape", [None, "\\"])
@pytest.mark.parametrize("text", ["a,b\n0,2,3\n1,5,6\n", "a,b\n1,2\n4,5,6\n"])
def test_rows_longer_than_the_header_fail(mod, tmp_path, text, escape):
    f = tmp_path / "a.csv"
    f.write_text(text, encoding="utf-8")
    c = _c(mod, steps=[{"id": "d", "source": {"kind": "file", "path": str(f), **({"escape_char": escape} if escape else {})}, "operations": []}])
    with pytest.raises(Exception, match="(?i)header|fields|ragged|columns"):
        run(c)


def test_a_long_decimal_still_writes_to_sqlite(mod, db, tmp_path):
    res, rows = db
    f = tmp_path / "a.csv"
    f.write_text("id,amount\n1,1234567890123.4567\n2,1.5\n", encoding="utf-8")
    c = _c(mod, steps=[{"id": "d", "source": {"kind": "file", "path": str(f), "read_as_text": True},
                        "operations": [{"op": "with_columns", "expressions": {"amount": "CAST(amount AS DECIMAL(19,4))"}}]},
                       {"name": "w", "op": "write", "input": "d", "kind": "table", "resource_key": "db", "table": "long_t"}])
    assert run(c, resources={"db": res}).success
    assert [r[0] for r in rows("SELECT amount FROM long_t ORDER BY id")] == [pytest.approx(1234567890123.4567), 1.5]


def _frame(r):
    out = r.output_for_node(r.job_def.nodes[0].name)
    out = out.collect() if hasattr(out, "collect") else out
    return out.to_dict("records") if hasattr(out, "iloc") else out.to_dicts()


def test_wildcard_source_with_the_file_name(mod, tmp_path):
    (tmp_path / "o_2.csv").write_text("b,a\nx,002\n", encoding="utf-8")
    (tmp_path / "o_1.csv").write_text("a,b\n001,ü\n", encoding="utf-8")
    (tmp_path / "other.csv").write_text("a\n9\n", encoding="utf-8")
    src = {"kind": "file", "path": (tmp_path / "o_*.csv").as_posix(), "read_as_text": True, "file_name_field": "f"}
    step = lambda **k: _c(mod, steps=[{"id": "d", "source": {**src, **k}, "operations": []}])
    assert _frame(run(step())) == [{"a": "001", "b": "ü", "f": "o_1.csv"}, {"a": "002", "b": "x", "f": "o_2.csv"}]
    assert [x["f"] for x in _frame(run(step(file_name_format="stem")))] == ["o_1", "o_2"]
    assert [x["f"] for x in _frame(run(step(path=str(tmp_path / "other.csv"))))] == ["other.csv"]
    for bad in ({"path": str(tmp_path / "none_*.csv")}, {"file_name_format": "nope"}):
        with pytest.raises(Exception, match="no file matches|file_name_format"):
            run(step(**bad))


def test_one_file_per_value(mod, tmp_path):
    f = tmp_path / "a.csv"
    f.write_text("country,n\nDE,1\nFR,2\nDE,3\n,4\n", encoding="utf-8")
    out = tmp_path / "out"
    out.mkdir()
    c = lambda **k: _c(mod, steps=[{"id": "d", "source": {"kind": "file", "path": str(f)}, "operations": k.pop("ops", [])}],
                       sinks=[{"from": "d", "kind": "csv", "path": (out / "i_{country}.csv").as_posix(), "split_by": "country", **k}])
    run(c(ops=[{"op": "filter", "predicate": "n > 9"}]))
    assert list(out.iterdir()) == []
    r = run(c())
    assert {p.name: p.read_text(encoding="utf-8").split() for p in out.iterdir()} == {"i_DE.csv": ["n", "1", "3"], "i_FR.csv": ["n", "2"], "i_.csv": ["n", "4"]}
    assert next(v for k, v in metadata(r, "p").items() if k.endswith("file_count")) == 3
    run(c(keep_split_columns=True))
    assert (out / "i_FR.csv").read_text(encoding="utf-8").split() == ["country,n", "FR,2"]
    for bad in ({"path": str(out / "same.csv")}, {"split_by": "nope"}, {"ops": [{"op": "with_columns", "expressions": {"country": "'../x'::VARCHAR"}}]}):
        with pytest.raises(Exception, match="path must contain|not in the data|file name"):
            run(c(**bad))


def test_delete_and_append_reloads_a_table(mod, db, tmp_path):
    res, rows = db
    f = tmp_path / "a.csv"
    f.write_text("total,id\n1.5,1\n2.5,2\n", encoding="utf-8")
    c = lambda **k: _c(mod, steps=[{"id": "d", "source": {"kind": "file", "path": str(f)}, "operations": k.pop("ops", [])}],
                       sinks=[{"from": "d", "kind": "table", "resource_key": "db", "table": "dst", "mode": "delete_and_append", **k}])
    for _ in range(2):
        assert run(c(), resources={"db": res}).success and rows("SELECT id, total FROM dst ORDER BY id") == [(1, 1.5), (2, 2.5)]
    with pytest.raises(Exception):                      # a failed write keeps the old rows
        run(c(ops=[{"op": "rename", "mapping": {"total": "no_such_column"}}]), resources={"db": res})
    assert rows("SELECT count(*) FROM dst") == [(2,)]
    with pytest.raises(Exception, match="mode must be one of"):
        run(c(mode="overwrite"), resources={"db": res})


def test_delete_and_append_on_duckdb(mod, tmp_path):
    import duckdb

    class Duck(dg.ConfigurableResource):
        path: str

        def get_connection(self):
            return duckdb.connect(self.path)
    path = (tmp_path / "d.duckdb").as_posix()
    with duckdb.connect(path) as con:
        con.execute("CREATE TABLE dst(id INT NOT NULL, total DOUBLE); INSERT INTO dst VALUES (99, 0)")
    f = tmp_path / "a.csv"
    f.write_text("total,id\n1.5,1\n", encoding="utf-8")
    run(_c(mod, steps=[{"id": "d", "source": {"kind": "file", "path": str(f)}, "operations": []}],
           sinks=[{"from": "d", "kind": "table", "resource_key": "db", "table": "dst", "mode": "delete_and_append"}]), resources={"db": Duck(path=path)})
    with duckdb.connect(path) as con:
        assert con.execute("SELECT id, total FROM dst").fetchall() == [(1, 1.5)]


def test_inline_source(mod):
    get = lambda src: _frame(run(_c(mod, steps=[{"id": "d", "source": {"kind": "inline", **src}, "operations": []}])))
    assert get({"rows": [{"sku": "A-1", "price": 2.5}, {"sku": "ü", "price": None}]})[0] == {"sku": "A-1", "price": 2.5}
    assert get({"text": "sku;n\nü;7\n", "delimiter": ";"}) == [{"sku": "ü", "n": 7}]
    with pytest.raises(Exception, match="rows"):
        get({})


def test_call_python_takes_datasets(mod, monkeypatch):
    import sys
    import types
    helper = types.ModuleType("frames_demo")
    helper.add = lambda df, n, other=None: df.assign(x=df["x"] + n + (0 if other is None else len(other)))
    monkeypatch.setitem(sys.modules, "frames_demo", helper)
    data = {"id": "a", "source": {"kind": "inline", "rows": [{"x": 1}, {"x": 2}]}, "operations": []}
    out = {"id": "out", "source": {"kind": "ref", "ref": "b"}, "operations": []}
    for step, want in (({"input": "a", "args": [5]}, [6, 7]), ({"input": "a", "kwargs": {"n": 5}, "inputs": {"other": "a"}}, [8, 9])):
        got = _frame(run(_c(mod, steps=[data, {"name": "b", "op": "call_python", "function": "frames_demo:add", **step}, out])))
        assert [r["x"] for r in got] == want
    assert "nope" in str(pytest.raises(Exception, lambda: run(_c(mod, steps=[data, {"name": "b", "op": "call_python", "function": "frames_demo:add", "input": "nope", "args": [1]}, out]))).value)


def test_same_file_in_both_components():
    from pathlib import Path
    here = Path(__file__).resolve()
    texts = {(here.parents[2] / f"{e}_pipeline/tests" / here.name).read_text(encoding="utf-8") for e in ("pandas", "polars")}
    assert len(texts) == 1
