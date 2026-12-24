"""sftp_to_database_asset is deprecated in favour of object_store_copy_asset: building it warns, and the README's
before / after definitions are valid for the two components."""
import importlib.util
import pathlib
import re

import pytest
import yaml

from .conftest import load_component_module

HERE = pathlib.Path(__file__).resolve().parent.parent
OBJECT_STORE = HERE.parent.parent / "infrastructure" / "object_store_copy_asset" / "component.py"


def _blocks():
    readme = (HERE / "README.md").read_text(encoding="utf-8")
    return [yaml.safe_load(b) for b in re.findall(r"```yaml\n(.*?)```", readme, re.S) if "type: dagster_community_components." in b]


def test_build_defs_warns_deprecated():
    mod = load_component_module()
    c = mod.SFTPToDatabaseAssetComponent(**dict(asset_name="a", table_name="t", host_env_var="H", username_env_var="U"))
    with pytest.warns(DeprecationWarning, match="sftp_to_database_asset is deprecated: use object_store_copy_asset"):
        c.build_defs(context=None)


def test_readme_before_definition_is_valid_here():
    mod = load_component_module()
    before = next(b for b in _blocks() if b["type"].endswith(".SFTPToDatabaseAssetComponent"))
    mod.SFTPToDatabaseAssetComponent(**before["attributes"])


def test_readme_equivalent_is_a_valid_object_store_copy_definition():
    if not OBJECT_STORE.exists():  # the components can be installed one at a time
        return
    spec = importlib.util.spec_from_file_location("osc_for_sftp_deprecation_test", OBJECT_STORE)
    osc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(osc)
    after = next(b for b in _blocks() if b["type"].endswith(".ObjectStoreCopyAssetComponent"))
    c = osc.ObjectStoreCopyAssetComponent(**after["attributes"])
    assert c.dest_table and c.source_url and c.sftp_known_hosts == "system"
    c.build_defs(context=None)
