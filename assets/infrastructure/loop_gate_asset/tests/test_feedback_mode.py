"""loop_gate_asset feedback_mode: Alteryx iterative macro (AX32)."""
import importlib

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

FX = "assets.infrastructure.loop_gate_asset.tests.fixture_callables"


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fx():
    m = importlib.import_module(FX)
    m.reset()
    return m


def _run(mod, fn, frame, expect_success=True, **kw):
    @dg.asset(key=dg.AssetKey("start"))
    def _start():
        return frame

    comp = mod.LoopGateAssetComponent(
        asset_key="out", callable_path=f"{FX}:{fn}", feedback_mode=True,
        inputs={"frame": "start"}, **kw,
    )
    result = dg.materialize(
        [_start, comp.build_defs(None).assets[0]],
        resources={"io_manager": dg.InMemoryIOManager()},
        raise_on_error=False,
    )
    assert result.success is expect_success
    if not expect_success:
        return None, None
    return result.output_for_node("out"), result.asset_materializations_for_node("out")[0].metadata


def test_tuple_form_feeds_back_until_empty_and_unions(mod, fx):
    out, md = _run(mod, "halve_until_small", pd.DataFrame({"n": [1, 4, 8]}), max_iterations=10)
    assert fx.CALLS["iterations"] == [0, 1, 2, 3]
    assert sorted(zip(out["n"], out["iter"])) == [(1, 0), (1, 2), (1, 3)]
    assert md["iterations_run"].value == 4
    assert md["converged"].value is True


def test_dict_form_returns_all_named_outputs(mod, fx):
    out, _ = _run(mod, "named_outputs", pd.DataFrame({"n": [1, 3, 5]}), max_iterations=10)
    assert set(out) == {"small", "big"}
    assert sorted(out["small"]["n"]) == [1, 1, 1]
    assert sorted(out["big"]["n"]) == [4, 5]


def test_dict_form_feedback_output_selects_one(mod, fx):
    out, _ = _run(mod, "named_outputs", pd.DataFrame({"n": [2]}), max_iterations=10,
                  feedback_output="small")
    assert list(out["n"]) == [1]


def test_max_iterations_warn_append_and_fail(mod, fx):
    frame = pd.DataFrame({"n": [5]})
    out, md = _run(mod, "never_empties", frame, max_iterations=3)
    assert len(out) == 0 and md["rows_left_over"].value == 1 and md["converged"].value is False
    out, _ = _run(mod, "never_empties", frame, max_iterations=3,
                  feedback_on_max_iterations="append_remaining")
    assert list(out["n"]) == [5]
    _run(mod, "never_empties", frame, expect_success=False, max_iterations=3,
         feedback_on_max_iterations="fail")


def test_feedback_mode_rejects_until_and_ambiguous_inputs(mod):
    with pytest.raises(ValueError, match="until_callable_path"):
        mod.LoopGateAssetComponent(asset_key="o", callable_path="m:f", max_iterations=2,
                                   feedback_mode=True, inputs={"a": "x"},
                                   until_callable_path="m:g")
    with pytest.raises(ValueError, match="feedback_input"):
        mod.LoopGateAssetComponent(asset_key="o", callable_path="m:f", max_iterations=2,
                                   feedback_mode=True, inputs={"a": "x", "b": "y"})
