"""CSV options (encoding, read_as_text, null_value, quote_all, delimiter, line_ending) and the `kind: sql` source.

This file is the same in pandas_pipeline and polars_pipeline, on purpose: both must take the same option names and give
the same result. Change one, copy it to the other (test_same_file_in_both_components checks)."""
import pathlib
import sqlite3
from contextlib import contextmanager

import dagster as dg
import pytest

HERE = pathlib.Path(__file__).resolve()


@pytest.fixture
def component(mod):
    return getattr(mod, "PandasPipelineComponent", None) or mod.PolarsPipelineComponent


def rows(frame):
    recs = frame.to_dicts() if hasattr(frame, "to_dicts") else frame.astype(object).where(frame.notna(), None).to_dict("records")
    return [tuple(r.values()) for r in recs]


def run(component, resources=None, **attrs):
    attrs.setdefault("operations", None if "steps" in attrs else [])
    defs = component(asset_name="out", **attrs).build_defs(None)
    result = dg.materialize([defs.get_assets_def(dg.AssetKey("out"))], resources=resources)
    return result.output_for_node("out", "result") if attrs.get("steps") and any("op" in s for s in attrs["steps"]) else result.output_for_node("out")


def read(component, path, **options):
    return rows(run(component, source={"kind": "file", "path": str(path), "format": "csv", **options}))


@pytest.fixture
def crm(tmp_path):
    path = tmp_path / "in.csv"
    path.write_bytes('code;name;amount\r\n001;"Café; Zürich";1.50\r\n002;;\r\nNA;"";NULL\r\n'.encode("cp1252"))
    return path


def test_read_as_text_keeps_every_value_as_it_is_in_the_file(component, crm):
    got = read(component, crm, delimiter=";", encoding="cp1252", read_as_text=True)
    assert got == [("001", "Café; Zürich", "1.50"), ("002", "", ""), ("NA", "", "NULL")]


def test_null_value_says_which_text_is_null(component, crm):
    got = read(component, crm, delimiter=";", encoding="cp1252", read_as_text=True, null_value="NULL")
    assert got == [("001", "Café; Zürich", "1.50"), ("002", "", ""), ("NA", "", None)]
    got = read(component, crm, delimiter=";", encoding="cp1252", read_as_text=True, null_value=["", "NULL"])
    assert [r[2] for r in got] == ["1.50", None, None]
    assert got[1] == ("002", None, None)
    assert got[2][0] == "NA"


def test_encoding_without_read_as_text_still_infers_types(component, tmp_path):
    path = tmp_path / "in.csv"
    path.write_bytes("name,qty\nÅse,2\n".encode("latin-1"))
    assert read(component, path, encoding="latin-1") == [("Åse", 2)]


def test_utf8_file_with_a_byte_order_mark(component, tmp_path):
    path = tmp_path / "in.csv"
    path.write_bytes("name,qty\nÅse,2\n".encode("utf-8-sig"))
    out = run(component, source={"kind": "file", "path": str(path), "encoding": "utf-8-sig"})
    assert list(out.columns) == ["name", "qty"]


def write(component, tmp_path, src_text, **options):
    src, out = tmp_path / "src.csv", tmp_path / "out.csv"
    src.write_text(src_text, encoding="utf-8")
    run(component, steps=[{"id": "s", "source": {"kind": "file", "path": str(src), "read_as_text": True, "null_value": ""}, "operations": []}],
        sinks=[{"from": "s", "kind": "csv", "path": str(out), **options}])
    return out.read_bytes()


def test_quote_all_delimiter_encoding_and_line_ending(component, tmp_path):
    got = write(component, tmp_path, "id,name\n1,Café\n2,\n", quote_all=True, delimiter=";", encoding="cp1252", line_ending="crlf")
    assert got == '"id";"name"\r\n"1";"Café"\r\n"2";""\r\n'.encode("cp1252")


def test_null_value_quote_char_and_no_header(component, tmp_path):
    got = write(component, tmp_path, "id,name\n1,\"a,b\"\n2,\n", null_value="NULL", quote_char="'", has_header=False, line_ending="lf")
    assert got == b"1,'a,b'\n2,NULL\n"


def test_append_keeps_the_rows_already_in_the_file(component, tmp_path):
    opts = {"mode": "append", "delimiter": ";", "encoding": "cp1252", "line_ending": "lf"}
    write(component, tmp_path, "id,name\n001,Café\n", **opts)
    assert write(component, tmp_path, "id,name\n002,\n", **opts) == "id;name\n001;Café\n002;\n".encode("cp1252")


def test_bad_line_ending_is_refused(component, tmp_path):
    with pytest.raises(Exception, match="line_ending must be 'lf' or 'crlf'"):
        write(component, tmp_path, "id\n1\n", line_ending="cr")


# ---- kind: sql

@pytest.fixture
def db(tmp_path, monkeypatch):
    path = tmp_path / "wh.db"
    with sqlite3.connect(path) as c:
        c.execute("create table cat (code text, k integer)")
        c.executemany("insert into cat values (?, ?)", [("A", 1), ("B", 2)])
    c.close()
    monkeypatch.setenv("WH_URL", f"sqlite:///{path.as_posix()}")
    return path


class EngineResource(dg.ConfigurableResource):
    path: str

    def get_engine(self):
        from sqlalchemy import create_engine
        return create_engine(f"sqlite:///{pathlib.Path(self.path).as_posix()}")


class ConnectionResource(EngineResource):
    @contextmanager
    def get_connection(self):
        with self.get_engine().connect() as c:
            yield c


@pytest.mark.parametrize("source", [{"query": "SELECT code, k FROM cat WHERE k > 1"}, {"table": "cat"}])
def test_sql_source_from_a_url_in_an_env_var(component, db, source):
    want = [("B", 2)] if "query" in source else [("A", 1), ("B", 2)]
    assert rows(run(component, source={"kind": "sql", "url_env_var": "WH_URL", **source})) == want


@pytest.mark.parametrize("resource", [EngineResource, ConnectionResource])
def test_sql_source_from_a_resource(component, db, resource):
    """The asset must declare the resource itself: nothing else in this pipeline names it."""
    out = run(component, resources={"wh": resource(path=str(db))}, source={"kind": "sql", "resource_key": "wh", "query": "SELECT k FROM cat"})
    assert rows(out) == [(1,), (2,)]


def test_sql_source_feeds_a_join_in_pipeline_mode(component, db, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("code,qty\nB,5\nZ,1\n", encoding="utf-8")
    out = run(component, resources={"wh": EngineResource(path=str(db))}, steps=[
        {"id": "cat", "source": {"kind": "sql", "resource_key": "wh", "query": "SELECT code, k FROM cat WHERE k <= @{variables('top')}"}, "operations": []},
        {"id": "orders", "depends_on": ["cat"], "source": {"kind": "file", "path": str(src)},
         "operations": [{"op": "join", "right": {"ref": "cat"}, "on": ["code"], "how": "inner"}]},
        {"name": "done", "op": "wait", "seconds": 0, "depends_on": ["orders"]},
    ], variables={"top": {"type": "int", "default": 2}})
    assert rows(out) == [("B", 5, 2)]


@pytest.mark.parametrize("source,message", [
    ({"query": "SELECT 1"}, "requires 'resource_key' or 'url_env_var'"),
    ({"url_env_var": "WH_URL"}, "requires 'query' or 'table'"),
])
def test_incomplete_sql_source_fails_when_the_project_loads(component, source, message):
    with pytest.raises(ValueError, match=message):
        component(asset_name="out", source={"kind": "sql", **source}, operations=[]).build_defs(None)


def test_a_constant_that_lost_its_quotes_gets_a_useful_error(component, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("a\n1\n", encoding="utf-8")
    attrs = {"source": {"kind": "file", "path": str(src)}}
    with pytest.raises(Exception, match="::VARCHAR"):
        run(component, **attrs, operations=[{"op": "with_columns", "expressions": {"x": "no list price or"}}])
    out = run(component, **attrs, operations=[{"op": "with_columns", "expressions": {"x": "'no list price'::VARCHAR"}}])
    assert rows(out) == [(1, "no list price")]


def test_lookup_never_matches_a_null_key(component, tmp_path):
    left, right = tmp_path / "l.csv", tmp_path / "r.csv"
    left.write_text("k,v\nx,1\n,2\nz,3\n", encoding="utf-8")
    right.write_text("k,n\nx,first\nx,second\n,nullref\n", encoding="utf-8")

    def src(p):
        return {"kind": "file", "path": str(p), "read_as_text": True, "null_value": ""}

    for mode, want in (({}, [("x", "1", "first"), (None, "2", None), ("z", "3", None)]),
                       ({"output_mode": "is_match"}, [("x", "1", True), (None, "2", False), ("z", "3", False)])):
        out = run(component, steps=[{"id": "r", "source": src(right), "operations": []},
                                    {"id": "m", "source": src(left), "operations": [{"op": "lookup", "right": {"ref": "r"}, "on_columns": ["k"], **mode}]}])
        assert rows(out) == want


def test_sort_takes_a_direction_and_null_position_per_column(component, tmp_path):
    path = tmp_path / "in.csv"
    path.write_text("n,name\n1,b\n2,z\n1,a\n2,\n", encoding="utf-8")

    def go(**op):
        return rows(run(component, source={"kind": "file", "path": str(path)}, operations=[{"op": "sort", **op}]))

    want = [(2, None), (2, "z"), (1, "a"), (1, "b")]
    assert go(by=["n", "name"], descending=[True, False], nulls_last=False) == want
    assert go(by=["n", "name"], descending=[True, False], na_position="first") == want
    assert go(by=["n", "name"], descending=[True, False], na_position_per_column=["last", "last"]) == [(2, "z"), (2, None), (1, "a"), (1, "b")]
    assert go(by="n", descending=True) == [(2, "z"), (2, None), (1, "b"), (1, "a")]          # ties keep their order
    with pytest.raises(Exception, match="descending length"):
        go(by=["n", "name"], descending=[True])


def test_count_all_counts_rows_and_count_skips_nulls(component, tmp_path):
    path = tmp_path / "in.csv"
    path.write_text("k,v\na,1\na,\n,2\n", encoding="utf-8")
    out = run(component, source={"kind": "file", "path": str(path)},
              operations=[{"op": "group_by", "group_by": ["k"], "aggregations": {"n": {"agg": "count_all"}, "v": {"col": "v", "agg": "count"}}}])
    assert rows(out) == [("a", 2, 1), (None, 1, 1)]


def test_same_file_in_both_components():
    texts = {(HERE.parents[2] / d / "tests" / HERE.name).read_text(encoding="utf-8") for d in ("pandas_pipeline", "polars_pipeline")}
    assert len(texts) == 1
