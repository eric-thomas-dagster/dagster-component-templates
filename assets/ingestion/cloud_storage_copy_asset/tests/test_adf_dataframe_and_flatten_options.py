"""0.10.228 ADF gaps: dataframe-mode sink CSV/JSON writer options, headerless_column_prefix (ADF's Prop_0,
Prop_1 names), dataframe-mode wildcard (one output per input / merge / sink_table), flatten_name_conflict:
rename (ADF-style unique names) and wildcard_question_mark: zero_or_one. Real local files and a real
file-backed DuckDB; nothing mocked."""
import json

import dagster as dg
import duckdb
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(component, resources=None):
    asset_def = component.build_defs(None).assets[0]
    result = dg.materialize([asset_def], resources=resources or {})
    assert result.success
    return result.asset_materializations_for_node(asset_def.op.name)[0].metadata


def _df_copy(mod, tmp_path, src_text, **kw):
    src = tmp_path / "in.csv"
    src.write_bytes(src_text.encode("utf-8"))
    out = tmp_path / "out.csv"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), copy_mode="dataframe", sink_path=str(out),
        sink_format=kw.pop("sink_format", "csv"), **kw,
    ))
    return out


# ── B5: sink CSV options ────────────────────────────────────────────────────────────────────────────────

def test_sink_csv_options(mod, tmp_path):
    out = _df_copy(
        mod, tmp_path, "id,name,note\n1,a,\n2,b,x\n",
        sink_csv_delimiter="|", sink_csv_quote_all=True, sink_csv_line_terminator="crlf", sink_null_value="NULL",
    )
    assert out.read_bytes() == b'"id"|"name"|"note"\r\n"1"|"a"|"NULL"\r\n"2"|"b"|"x"\r\n'


def test_sink_csv_no_header_lf_and_escapechar(mod, tmp_path):
    out = _df_copy(
        mod, tmp_path, 'id,name\n1,"say ""hi"""\n', read_as_text=True,
        sink_csv_header=False, sink_csv_line_terminator="lf", sink_csv_escapechar="\\", sink_csv_quotechar="'",
    )
    assert out.read_bytes() == b'1,say "hi"\n'


@pytest.mark.parametrize("value, expected", [("lf", "\n"), ("CRLF", "\r\n"), ("cr", "\r"), ("\\r\\n", "\r\n"), ("\n", "\n"), (None, None)])
def test_line_terminator_names(mod, value, expected):
    assert mod._line_terminator(value) == expected


def test_sink_encoding(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "name\ncafé\n", sink_encoding="latin-1", sink_csv_line_terminator="lf")
    assert out.read_bytes() == "name\ncafé\n".encode("latin-1")


def test_csv_defaults_unchanged(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "id,name\n1,a\n")
    assert out.read_text(encoding="utf-8") == "id,name\n1,a\n"


# ── B5: sink JSON options ───────────────────────────────────────────────────────────────────────────────

def test_sink_json_utf8_unescaped_slashes(mod, tmp_path):
    out = _df_copy(
        mod, tmp_path, "path,name\na/b,café\n", sink_format="json",
        sink_json_force_ascii=False, sink_json_escape_slashes=False,
    )
    text = out.read_text(encoding="utf-8")
    assert text == '[{"path":"a/b","name":"café"}]'


def test_sink_jsonl_unescaped_slashes_keeps_ascii_escapes(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "path,name\na/b,café\nc/d,x\n", sink_format="jsonl", sink_json_escape_slashes=False)
    assert out.read_text(encoding="utf-8") == '{"path":"a/b","name":"caf\\u00e9"}\n{"path":"c/d","name":"x"}\n'


def test_sink_json_force_ascii_false_via_pandas(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "name\ncafé\n", sink_format="json", sink_json_force_ascii=False)
    assert json.loads(out.read_text(encoding="utf-8")) == [{"name": "café"}]
    assert "café" in out.read_text(encoding="utf-8")


def test_sink_json_defaults_unchanged(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "path\na/b\n", sink_format="json")
    assert out.read_text(encoding="utf-8") == '[{"path":"a\\/b"}]'


# ── B5: headerless_column_prefix ────────────────────────────────────────────────────────────────────────

def test_headerless_prop_names(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "1,a\n2,b\n", header_row=None, headerless_column_prefix="Prop_", sink_format="json")
    assert json.loads(out.read_text(encoding="utf-8")) == [{"Prop_0": 1, "Prop_1": "a"}, {"Prop_0": 2, "Prop_1": "b"}]


def test_headerless_default_numeric_names(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "1,a\n", header_row=None, sink_format="json")
    assert json.loads(out.read_text(encoding="utf-8")) == [{"0": 1, "1": "a"}]


def test_prefix_ignored_with_a_header_row(mod, tmp_path):
    out = _df_copy(mod, tmp_path, "id\n1\n", headerless_column_prefix="Prop_", sink_format="json")
    assert json.loads(out.read_text(encoding="utf-8")) == [{"id": 1}]


# ── B5: dataframe-mode wildcard ─────────────────────────────────────────────────────────────────────────

def _src_tree(tmp_path):
    src = tmp_path / "src"
    (src / "a").mkdir(parents=True)
    (src / "b").mkdir(parents=True)
    (src / "a" / "x.csv").write_text("id,v\n1,p\n", encoding="utf-8")
    (src / "b" / "y.csv").write_text("id,v\n2,q\n3,r\n", encoding="utf-8")
    (src / "b" / "skip.txt").write_text("nope", encoding="utf-8")
    return src


def test_dataframe_wildcard_one_output_per_input(mod, tmp_path):
    src = _src_tree(tmp_path)
    sink = tmp_path / "sink"
    md = _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True,
        copy_mode="dataframe", sink_path=str(sink), sink_format="jsonl",
    ))
    assert sorted(str(p.relative_to(sink)).replace("\\", "/") for p in sink.rglob("*") if p.is_file()) == ["a/x.jsonl", "b/y.jsonl"]
    assert (sink / "b" / "y.jsonl").read_text(encoding="utf-8") == '{"id":2,"v":"q"}\n{"id":3,"v":"r"}\n'
    assert md["files_copied"].value == 2 and md["num_rows"].value == 3
    assert md["copy_mode"].value == "dataframe"


def test_dataframe_wildcard_source_name_and_flatten(mod, tmp_path):
    src = _src_tree(tmp_path)
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, copy_behavior="flatten",
        copy_mode="dataframe", sink_path=str(sink), sink_format="csv", sink_file_naming="source_name",
        sink_csv_delimiter=";", sink_csv_line_terminator="lf",
    ))
    assert sorted(p.name for p in sink.iterdir()) == ["x.csv", "y.csv"]
    assert (sink / "y.csv").read_text(encoding="utf-8") == "id;v\n2;q\n3;r\n"


def test_dataframe_wildcard_merge(mod, tmp_path):
    src = _src_tree(tmp_path)
    out = tmp_path / "merged.parquet"
    md = _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, copy_behavior="merge",
        copy_mode="dataframe", sink_path=str(out), sink_format="parquet",
    ))
    import pandas as pd
    assert pd.read_parquet(out)["id"].tolist() == [1, 2, 3]
    assert md["num_rows"].value == 3


class _Duck:
    def __init__(self, conn):
        self._conn = conn

    def get_connection(self):
        return self._conn


def test_dataframe_wildcard_into_sink_table(mod, tmp_path):
    src = _src_tree(tmp_path)
    db = str(tmp_path / "t.duckdb")
    conn = duckdb.connect(db)
    md = _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, copy_mode="dataframe",
        sink_table={"resource_key": "duck", "table": "t"},
    ), resources={"duck": _Duck(conn)})
    conn.close()
    verify = duckdb.connect(db)
    assert verify.execute("SELECT id FROM t ORDER BY id").fetchall() == [(1,), (2,), (3,)]
    verify.close()
    assert md["files_copied"].value == 2 and md["sink_table"].value == "t"


def test_dataframe_wildcard_delete_source_and_modified_filter(mod, tmp_path):
    src = _src_tree(tmp_path)
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, copy_mode="dataframe",
        sink_path=str(tmp_path / "sink"), sink_format="csv", delete_source_after_copy=True,
    ))
    assert not (src / "a" / "x.csv").exists() and (src / "b" / "skip.txt").exists()


def test_merge_skip_header_rows_rejected_in_dataframe_mode(mod):
    with pytest.raises(Exception, match="merge_skip_header_rows is for copy_mode='binary'"):
        mod.CloudStorageCopyAssetComponent(
            asset_key="c", source_path="x", wildcard="*.csv", copy_mode="dataframe", sink_path="y",
            sink_format="csv", copy_behavior="merge", merge_skip_header_rows=True,
        )


# ── B6: flatten_name_conflict and wildcard_question_mark ────────────────────────────────────────────────

def _dupe_tree(tmp_path):
    src = tmp_path / "src"
    for d in ("a", "b"):
        (src / d).mkdir(parents=True)
        (src / d / "data.csv").write_text(f"from {d}\n", encoding="utf-8")
    (src / "a" / "solo.csv").write_text("solo\n", encoding="utf-8")
    return src


def test_flatten_rename_gives_duplicates_unique_stable_names(mod, tmp_path):
    src = _dupe_tree(tmp_path)
    sink = tmp_path / "sink"
    component = mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True,
        sink_path=str(sink), copy_behavior="flatten", flatten_name_conflict="rename",
    )
    _materialize(component)
    names = sorted(p.name for p in sink.iterdir())
    assert len(names) == 3 and "solo.csv" in names
    renamed = [n for n in names if n.startswith("data_")]
    assert len(renamed) == 2 and all(len(n) == len("data_12345678.csv") and n.endswith(".csv") for n in renamed)
    assert sorted((sink / n).read_text(encoding="utf-8") for n in renamed) == ["from a\n", "from b\n"]
    # Same names on a rerun.
    _materialize(component)
    assert sorted(p.name for p in sink.iterdir()) == names


def test_flatten_names_helper(mod):
    out = mod._flatten_names(["a/x.csv.gz", "b/x.csv.gz", "c/y.csv"], "rename", "sink")
    assert out[2] == "y.csv"
    assert out[0] != out[1] and all(n.startswith("x_") and n.endswith(".csv.gz") for n in out[:2])
    with pytest.raises(ValueError, match="flatten_name_conflict: rename"):
        mod._flatten_names(["a/x.csv", "b/x.csv"], "fail", "sink")


def test_flatten_rename_in_dataframe_mode(mod, tmp_path):
    src = tmp_path / "src"
    for d in ("a", "b"):
        (src / d).mkdir(parents=True)
        (src / d / "data.csv").write_text(f"id\n{1 if d == 'a' else 2}\n", encoding="utf-8")
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, copy_mode="dataframe",
        sink_path=str(sink), sink_format="json", copy_behavior="flatten", flatten_name_conflict="rename",
    ))
    names = sorted(p.name for p in sink.iterdir())
    assert len(names) == 2 and all(n.startswith("data_") and n.endswith(".json") for n in names)


def _qm_tree(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    for n in ("file.csv", "file1.csv", "file12.csv"):
        (src / n).write_text("x\n", encoding="utf-8")
    return src


def test_question_mark_default_is_exactly_one(mod, tmp_path):
    src = _qm_tree(tmp_path)
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="file?.csv", sink_path=str(sink)))
    assert sorted(p.name for p in sink.iterdir()) == ["file1.csv"]


def test_question_mark_zero_or_one(mod, tmp_path):
    src = _qm_tree(tmp_path)
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="file?.csv", sink_path=str(sink), wildcard_question_mark="zero_or_one",
    ))
    assert sorted(p.name for p in sink.iterdir()) == ["file.csv", "file1.csv"]


@pytest.mark.parametrize("pattern, rel, mode, ok", [
    ("**/*.csv", "x.csv", "exactly_one", True),
    ("**/*.csv", "a/b/x.csv", "exactly_one", True),
    ("*.csv", "a/x.csv", "exactly_one", False),
    ("f?.csv", "f.csv", "zero_or_one", True),
    ("f?.csv", "f12.csv", "zero_or_one", False),
    ("d?/[!x]*.txt", "d/a.txt", "zero_or_one", True),
    ("d?/[!x]*.txt", "d1/x.txt", "zero_or_one", False),
])
def test_glob_regex(mod, pattern, rel, mode, ok):
    assert bool(mod._glob_regex(pattern, mode).match(rel)) is ok


def test_dataframe_wildcard_sink_file_naming_extension(mod, tmp_path):
    """sink_file_naming: '.json' names JSON Lines output orders.json (as ADF does), not orders.jsonl."""
    src = _src_tree(tmp_path)
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, copy_behavior="flatten",
        copy_mode="dataframe", sink_path=str(sink), sink_format="jsonl", sink_file_naming=".json",
    ))
    assert sorted(p.name for p in sink.iterdir()) == ["x.json", "y.json"]
    assert (sink / "y.json").read_text(encoding="utf-8") == '{"id":2,"v":"q"}\n{"id":3,"v":"r"}\n'


@pytest.mark.parametrize("bad", ["json", ".", "sink_format", "./x"])
def test_sink_file_naming_rejects_bad_values(mod, tmp_path, bad):
    with pytest.raises(ValueError, match="sink_file_naming"):
        mod.CloudStorageCopyAssetComponent(
            asset_key="c", source_path=str(tmp_path), wildcard="*.csv", copy_mode="dataframe",
            sink_path=str(tmp_path / "s"), sink_format="jsonl", sink_file_naming=bad,
        )
