"""Inputs are stacked in upstream_asset_keys order even with 11+ inputs (input_10 after input_9)."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module


def test_eleven_inputs_keep_their_order():
    mod = load_component_module()
    ups = []
    for i in range(12):
        def _make(i=i):
            @dg.asset(name=f"u{i}")
            def _u():
                return pd.DataFrame({"i": [i]})
            return _u
        ups.append(_make())
    defs = mod.DataframeUnion(asset_name="out", upstream_asset_keys=[f"u{i}" for i in range(12)]).build_defs(load_context=None)
    result = dg.materialize([*ups, *defs.assets])
    assert result.success
    assert result.asset_value("out")["i"].tolist() == list(range(12))
