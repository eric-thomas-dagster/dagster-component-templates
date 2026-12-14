"""join_output (Alteryx Join's J / L / R outputs) and keep_right_keys (Right_ naming)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


L = pd.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]})
R = pd.DataFrame({"id": [2, 3, 4], "name": ["B", "C", "D"], "score": [20, 30, 40]})


def _run(mod, ok=True, left=L, right=R, **kw):
    @dg.asset(name="left_src")
    def left_src():
        return left

    @dg.asset(name="right_src")
    def right_src():
        return right

    comp = mod.DataframeJoin(asset_name="out", left_asset_key="left_src", right_asset_key="right_src", **kw)
    result = dg.materialize([left_src, right_src, *comp.build_defs(None).assets],
                            resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert result.success is ok
    return result.output_for_node("out") if ok else result


def test_j_output_right_prefix_on_clashing_fields(mod):
    out = _run(mod, on=["id"], join_output="inner")
    assert list(out.columns) == ["id", "name", "Right_name", "score"]
    assert out["id"].tolist() == [2, 3]


def test_j_output_keep_right_keys(mod):
    out = _run(mod, on=["id"], join_output="inner", keep_right_keys=True)
    assert list(out.columns) == ["id", "name", "Right_id", "Right_name", "score"]
    assert out["Right_id"].tolist() == [2, 3]


def test_l_and_r_outputs(mod):
    lo = _run(mod, on=["id"], join_output="left_only")
    assert lo.to_dict("list") == {"id": [1], "name": ["a"]}
    ro = _run(mod, on=["id"], join_output="right_only")
    assert ro.to_dict("list") == {"id": [4], "name": ["D"], "score": [40]}


def test_left_on_right_on_and_custom_prefix(mod):
    right = R.rename(columns={"id": "rid"})
    out = _run(mod, right=right, left_on=["id"], right_on=["rid"], join_output="inner", right_prefix="R_")
    assert list(out.columns) == ["id", "name", "rid", "R_name", "score"]


def test_missing_key_fails_instead_of_positional_concat(mod):
    _run(mod, ok=False, on=["nope"], join_output="inner")


def test_join_output_requires_keys(mod):
    with pytest.raises(ValueError):
        mod.DataframeJoin(asset_name="o", left_asset_key="a", right_asset_key="b", join_output="inner").build_defs(None)
