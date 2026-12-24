"""cloud_storage_copy_asset is deprecated: copies and create_directory move to object_store_copy_asset, the two
delete operations to fsspec_delete_asset. Every use warns, and the README's equivalent definitions are valid there."""
import importlib.util
import pathlib
import re

import pytest
import yaml

from .conftest import load_component_module

HERE = pathlib.Path(__file__).resolve().parent.parent
OBJECT_STORE = HERE.parent.parent / "infrastructure" / "object_store_copy_asset" / "component.py"


def test_copy_warns_deprecated(tmp_path):
    mod = load_component_module()
    c = mod.CloudStorageCopyAssetComponent(asset_key="a", source_path=str(tmp_path / "in.csv"), sink_path=str(tmp_path / "out.csv"))
    with pytest.warns(DeprecationWarning, match="use object_store_copy_asset"):
        c.build_defs(context=None)


@pytest.mark.parametrize("operation, replacement", [
    ("create_directory", "object_store_copy_asset with operation: create_directory"),
    ("delete_directory", "use fsspec_delete_asset for file_operation='delete_directory'"),
    ("delete_directory_contents", "use fsspec_delete_asset for file_operation='delete_directory_contents'"),
])
def test_directory_operations_warn_with_their_replacement(tmp_path, operation, replacement):
    mod = load_component_module()
    c = mod.CloudStorageCopyAssetComponent(asset_key="a", source_path=str(tmp_path / "d"), file_operation=operation)
    with pytest.warns(DeprecationWarning, match=re.escape(replacement)):
        c.build_defs(context=None)


def test_readme_create_directory_equivalent_is_valid(tmp_path):
    if not OBJECT_STORE.exists():
        return
    spec = importlib.util.spec_from_file_location("osc_for_csca_dir_test", OBJECT_STORE)
    osc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(osc)
    readme = (HERE / "README.md").read_text(encoding="utf-8")
    block = next(b for b in re.findall(r"```yaml\n(.*?)```", readme, re.S) if "operation: create_directory" in b)
    c = osc.ObjectStoreCopyAssetComponent(**yaml.safe_load(block)["attributes"])
    assert c.operation == "create_directory" and c.source_url is None
    c.build_defs(context=None)


def test_readme_equivalent_is_a_valid_object_store_copy_definition():
    if not OBJECT_STORE.exists():  # the components can be installed one at a time
        return
    spec = importlib.util.spec_from_file_location("osc_for_deprecation_test", OBJECT_STORE)
    osc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(osc)
    readme = (HERE / "README.md").read_text(encoding="utf-8")
    block = next(b for b in re.findall(r"```yaml\n(.*?)```", readme, re.S) if "ObjectStoreCopyAssetComponent" in b and "dest_table:" in b)
    attrs = yaml.safe_load(block)["attributes"]
    c = osc.ObjectStoreCopyAssetComponent(**attrs)
    assert c.dest_table == "orders" and c.after_transfer == "delete" and c.table_if_exists == "upsert"
    assert c.build_defs(context=None).assets[0].partitions_def is not None
