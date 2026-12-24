"""The component is deprecated in favour of file_lister: building its definitions warns, and still works."""
import pytest


def test_build_defs_warns_deprecated(mod):
    component = mod.S3ListKeysAssetComponent(asset_name="t", bucket="b")
    with pytest.warns(DeprecationWarning, match="file_lister"):
        defs = component.build_defs(context=None)
    assert len(list(defs.assets)) == 1
