"""The component is deprecated in favour of object_store_copy_asset: building its definitions warns, and still works."""
import pytest


def test_build_defs_warns_deprecated(mod):
    component = mod.S3CopyObjectAssetComponent(asset_name="t", source_s3_url="s3://a/k", dest_s3_url="s3://b/k")
    with pytest.warns(DeprecationWarning, match="object_store_copy_asset"):
        defs = component.build_defs(context=None)
    assert len(list(defs.assets)) == 1
