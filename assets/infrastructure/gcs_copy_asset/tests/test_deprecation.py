"""The component is deprecated in favour of object_store_copy_asset: building its definitions warns, and still works."""
import pytest


def test_build_defs_warns_deprecated(mod):
    component = mod.GcsCopyAssetComponent(asset_name="t", source_gs_url="gs://a/k", dest_gs_url="gs://b/k")
    with pytest.warns(DeprecationWarning, match="object_store_copy_asset"):
        defs = component.build_defs(context=None)
    assert len(list(defs.assets)) == 1
