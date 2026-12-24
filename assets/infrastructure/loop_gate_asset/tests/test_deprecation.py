"""loop_gate_asset is a deprecated wrapper that builds a python_asset."""
import pytest

from .conftest import load_component_module


def test_warns_and_maps_fields():
    mod = load_component_module()
    comp = mod.LoopGateAssetComponent(asset_key="d/loop", callable_path="m:f", max_iterations=3,
                                      feedback_mode=True, inputs={"a": "x"}, feedback_on_max_iterations="fail")
    attrs = comp.to_python_asset_attributes()
    assert attrs["asset_name"] == "d/loop" and attrs["loop_max_iterations"] == 3
    assert attrs["loop_mode"] == "feedback" and attrs["loop_on_max_iterations"] == "fail"
    with pytest.warns(DeprecationWarning, match="python_asset"):
        comp.build_defs(None)
