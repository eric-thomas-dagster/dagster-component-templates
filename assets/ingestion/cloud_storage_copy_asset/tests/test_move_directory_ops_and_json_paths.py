"""copy_mode: move, file_operation create / delete directory (local Windows-style paths as given by
tmp_path), and json_path_mappings + collection_reference on a dataframe copy. Real local files."""
import json

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(component):
    asset_def = component.build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    return result.asset_materializations_for_node(asset_def.op.name)[0].metadata


def test_copy_mode_move_single_file_and_wildcard(mod, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    (src / "a.csv").write_bytes(b"id\n1\n")
    (src / "b.csv").write_bytes(b"id\n2\n")
    (src / "keep.txt").write_text("x", encoding="utf-8")
    comp = mod.CloudStorageCopyAssetComponent(
        asset_key="mv", source_path=str(src), wildcard="*.csv", sink_path=str(tmp_path / "archive"), copy_mode="move",
    )
    assert comp.copy_mode == "binary" and comp.delete_source_after_copy is True
    md = _materialize(comp)
    assert md["files_deleted"].value == 2
    assert (tmp_path / "archive" / "a.csv").read_bytes() == b"id\n1\n"
    assert not (src / "a.csv").exists() and (src / "keep.txt").exists()

    one = tmp_path / "one.bin"
    one.write_bytes(b"abc")
    target = tmp_path / "moved" / "one.bin"
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="mv1", source_path=str(one), sink_path=str(target), copy_mode="move"))
    assert md["source_deleted"].value is True
    assert not one.exists() and target.read_bytes() == b"abc"


def test_create_and_delete_directory(mod, tmp_path):
    d = tmp_path / "work" / "2026" / "12"
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="mk", source_path=str(d), file_operation="create_directory"))
    assert d.is_dir() and md["created"].value is True
    # an existing directory is used
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="mk", source_path=str(d), file_operation="create_directory"))
    assert md["created"].value is False
    with pytest.raises(Exception, match="already exists"):
        comp = mod.CloudStorageCopyAssetComponent(asset_key="mk", source_path=str(d), file_operation="create_directory", fail_if_directory_exists=True)
        dg.materialize([comp.build_defs(None).assets[0]])

    (d / "f.txt").write_text("1", encoding="utf-8")
    (d / "sub").mkdir()
    (d / "sub" / "g.txt").write_text("2", encoding="utf-8")
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="rmc", source_path=str(d), file_operation="delete_directory_contents"))
    assert md["entries_deleted"].value == 2 and d.is_dir() and list(d.iterdir()) == []

    (d / "f.txt").write_text("1", encoding="utf-8")
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="rm", source_path=str(tmp_path / "work"), file_operation="delete_directory"))
    assert not (tmp_path / "work").exists()

    with pytest.raises(Exception, match="does not exist"):
        comp = mod.CloudStorageCopyAssetComponent(asset_key="rm", source_path=str(tmp_path / "work"), file_operation="delete_directory")
        dg.materialize([comp.build_defs(None).assets[0]])


def test_directory_operation_dry_run_and_validation(mod, tmp_path):
    d = tmp_path / "never"
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="mk", source_path=str(d), file_operation="create_directory", dry_run=True))
    assert md["dry_run"].value is True and not d.exists()
    with pytest.raises(ValueError, match="source_path alone"):
        mod.CloudStorageCopyAssetComponent(asset_key="mk", source_path=str(d), sink_path=str(tmp_path / "x"), file_operation="delete_directory")
    with pytest.raises(ValueError, match="sink_path or sink_table"):
        mod.CloudStorageCopyAssetComponent(asset_key="mk", source_path=str(d))


def test_windows_backslash_paths(mod, tmp_path):
    src = tmp_path / "w in" / "a.csv"
    src.parent.mkdir()
    src.write_bytes(b"x")
    sink = str(tmp_path / "w out") + "\\a.csv" if "\\" in str(tmp_path) else str(tmp_path / "w out" / "a.csv")
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="w", source_path=str(src), sink_path=sink, copy_mode="move"))
    assert (tmp_path / "w out" / "a.csv").read_bytes() == b"x" and not src.exists()


DOC = {
    "customer": {"id": "C-001", "Contact": {"Email": "a@x.com"}},
    "orders": [{"sku": "A1", "qty": 2}, {"sku": "B2", "qty": None}],
}


def test_json_path_mappings_with_collection_reference(mod, tmp_path):
    src = tmp_path / "doc.json"
    src.write_text(json.dumps([DOC, {**DOC, "customer": {"id": "C-002"}, "orders": [{"sku": "C3", "qty": 1}]}]), encoding="utf-8")
    out = tmp_path / "out.parquet"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="j", source_path=str(src), sink_path=str(out), copy_mode="dataframe", sink_format="parquet",
        json_path_mappings=[
            {"path": "$['customer']['id']", "column": "customer_id"},
            {"path": "$.customer.Contact.Email", "column": "email"},
            {"path": "['sku']", "column": "sku"},
            {"path": "qty", "column": "qty"},
        ],
        collection_reference="$['orders']",
    ))
    df = pd.read_parquet(out)
    assert list(df.columns) == ["customer_id", "email", "sku", "qty"]
    assert df["customer_id"].tolist() == ["C-001", "C-001", "C-002"]
    assert df["email"].tolist()[:2] == ["a@x.com", "a@x.com"] and pd.isna(df["email"].iloc[2])
    assert df["sku"].tolist() == ["A1", "B2", "C3"]
    assert df["qty"].iloc[0] == 2 and pd.isna(df["qty"].iloc[1])


def test_json_path_mappings_on_json_lines_without_collection(mod, tmp_path):
    src = tmp_path / "doc.jsonl"
    src.write_text('{"id": 1, "c": {"e": "x"}}\n{"id": 2, "c": {"e": "y"}}\n', encoding="utf-8")
    out = tmp_path / "out.csv"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="j", source_path=str(src), sink_path=str(out), copy_mode="dataframe", sink_format="csv",
        json_path_mappings=[{"path": "$.id", "column": "id"}, {"path": "c.e", "column": "email"}],
    ))
    assert out.read_text(encoding="utf-8").splitlines() == ["id,email", "1,x", "2,y"]


def test_json_path_mappings_need_dataframe_mode(mod, tmp_path):
    with pytest.raises(ValueError, match="copy_mode='dataframe'"):
        mod.CloudStorageCopyAssetComponent(asset_key="j", source_path="a.json", sink_path="b.json",
                                           json_path_mappings=[{"path": "$.a", "column": "a"}])


def test_json_paths_written_as_in_the_docs_survive_dagster_yaml_resolution(mod, tmp_path):
    """Loaded the way `dg` loads defs.yaml: Dagster renders every string attribute as a Jinja NativeTemplate,
    which literal_evals it, so "['sku']" used to arrive as the list ['sku'] and fail validation."""
    import yaml

    src = tmp_path / "doc.json"
    src.write_text(json.dumps({"wrap": {"orders": DOC["orders"]}, "customer": DOC["customer"], "2024": "y"}), encoding="utf-8")
    out = tmp_path / "out.parquet"
    attrs = yaml.safe_load(f"""
asset_key: j
source_path: '{src}'
sink_path: '{out}'
copy_mode: dataframe
sink_format: parquet
json_path_mappings:
  - {{path: "$['customer']['id']", column: customer_id}}
  - {{path: "['sku']", column: sku}}
  - {{path: "[\\"qty\\"]", column: "2024"}}
  - {{path: "$['2024']", column: year}}
collection_reference: "['wrap']['orders']"
""")
    component = mod.CloudStorageCopyAssetComponent.from_attributes_dict(attributes=attrs)
    assert [m["path"] for m in component.json_path_mappings] == ["$['customer']['id']", "['sku']", "['qty']",
                                                                 "$['2024']"]
    assert component.json_path_mappings[2]["column"] == "2024"
    _materialize(component)
    df = pd.read_parquet(out)
    assert df["sku"].tolist() == ["A1", "B2"] and df["customer_id"].tolist() == ["C-001", "C-001"]
    assert df["2024"].iloc[0] == 2 and df["year"].tolist() == ["y", "y"]
    # a bare bracket collection_reference and an index path
    assert mod._restore_json_path(["orders"]) == "['orders']"
    assert mod._restore_json_path([0]) == "[0]" and mod._restore_json_path(["it's"]) == "[\"it's\"]"
    assert mod._restore_json_path(7) == "7"
