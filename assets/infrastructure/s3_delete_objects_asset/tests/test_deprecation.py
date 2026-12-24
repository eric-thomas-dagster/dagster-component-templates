"""The component is deprecated in favour of fsspec_delete_asset: building its definitions warns, and still works."""
import pytest


def test_build_defs_warns_deprecated(mod):
    component = mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="b", keys=["a"])
    with pytest.warns(DeprecationWarning, match="fsspec_delete_asset"):
        defs = component.build_defs(context=None)
    assert len(list(defs.assets)) == 1
