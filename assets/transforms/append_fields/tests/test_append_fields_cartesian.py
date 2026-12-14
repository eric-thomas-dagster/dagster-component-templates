"""mode: cartesian and clash_prefix (Alteryx Append Fields)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, target, source, **kw):
    @dg.asset(name="target")
    def _t():
        return target

    @dg.asset(name="src")
    def _s():
        return source

    defs = mod.AppendFields(asset_name="out", upstream_asset_key="target", source_asset_key="src", **kw).build_defs(load_context=None)
    result = dg.materialize([_t, _s, *defs.assets])
    assert result.success
    return result.asset_value("out")


T = pd.DataFrame({"id": [1, 2], "v": ["a", "b"]})
S = pd.DataFrame({"v": ["x", "y", "z"], "w": [7, 8, 9]})


def test_default_first_row_drops_clashes(mod):
    out = _run(mod, T, S)
    assert out.to_dict("list") == {"id": [1, 2], "v": ["a", "b"], "w": [7, 7]}


def test_cartesian_with_clash_prefix(mod):
    out = _run(mod, T, S, mode="cartesian", clash_prefix="Source_")
    assert len(out) == 6
    assert list(out.columns) == ["id", "v", "Source_v", "w"]
    assert out[out["id"] == 1]["Source_v"].tolist() == ["x", "y", "z"]
