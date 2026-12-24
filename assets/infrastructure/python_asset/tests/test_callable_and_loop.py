"""python_asset's callable_path, args/kwargs, loop_* and retry/pool options."""
import importlib

import dagster as dg
import pandas as pd
import pytest

from .conftest import materialize

FX = "assets.infrastructure.python_asset.tests.fixture_callables"


@pytest.fixture()
def fx():
    m = importlib.import_module(FX)
    m.reset()
    return m


def _upstream(key, value):
    @dg.asset(key=dg.AssetKey.from_user_string(key))
    def _a():
        return value
    return _a


def _run(assets, **kwargs):
    return dg.materialize(assets, resources={"io_manager": dg.InMemoryIOManager()}, **kwargs)


def test_callable_with_args_kwargs_and_inputs(mod, fx):
    comp = mod.PythonAssetComponent(
        asset_name="total", callable_path=f"{FX}:add", args=[2, 3], kwargs={"scale": 10},
        inputs={"orders": "raw/orders"},
    )
    result = _run([_upstream("raw/orders", [1, 2]), *comp.build_defs(None).assets])
    assert result.success
    assert result.output_for_node("total") == 52


def test_context_and_params_passed_when_declared(mod, fx):
    comp = mod.PythonAssetComponent(
        asset_name="x", callable_path=f"{FX}:with_context_and_params", params={"rate": 0.5},
        inputs={"orders": "raw/orders"},
    )
    result = _run([_upstream("raw/orders", [1, 2, 3]), *comp.build_defs(None).assets])
    assert result.output_for_node("x") == {"rate": 0.5, "rows": 3}
    assert fx.CALLS["seen"] == ["AssetExecutionContext"]


def test_var_kwargs_get_inputs_but_not_context_or_params(mod, fx):
    comp = mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:takes_var_kwargs",
                                    inputs={"orders": "raw/orders"}, kwargs={"k": 1}, params={"p": 1})
    result = _run([_upstream("raw/orders", [1]), *comp.build_defs(None).assets])
    assert result.output_for_node("x") == ["k", "orders"]


def test_returned_output_passes_through(mod, fx):
    result = materialize(mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:returns_output"))
    assert result.output_for_node("x") == 7
    assert result.asset_materializations_for_node("x")[0].metadata["note"].value == "hi"


def test_exactly_one_of_code_or_callable(mod):
    with pytest.raises(ValueError, match="exactly one"):
        mod.PythonAssetComponent(asset_name="x")
    with pytest.raises(ValueError, match="exactly one"):
        mod.PythonAssetComponent(asset_name="x", code="result = 1", callable_path="m:f")
    with pytest.raises(ValueError, match="module.path:function_name"):
        mod.PythonAssetComponent(asset_name="x", callable_path="m.f")


def test_callable_only_fields_rejected_with_code(mod):
    with pytest.raises(ValueError, match="only apply with callable_path"):
        mod.PythonAssetComponent(asset_name="x", code="result = 1", args=[1])
    with pytest.raises(ValueError, match="only apply with callable_path"):
        mod.PythonAssetComponent(asset_name="x", code="result = 1", loop_max_iterations=3)


def test_code_timeout_still_defaults_to_60(mod):
    comp = mod.PythonAssetComponent(asset_name="x", code="result = 1")
    assert comp.timeout_seconds is None and mod._DEFAULT_CODE_TIMEOUT_SECONDS == 60.0


def test_callable_timeout(mod, fx):
    result = materialize(mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:slow", timeout_seconds=0.2),
                         raise_on_error=False)
    assert not result.success


def test_fixed_count_loop(mod, fx):
    result = materialize(mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:increment", loop_max_iterations=4))
    assert result.output_for_node("x") == 4 and fx.CALLS["n"] == 4
    md = result.asset_materializations_for_node("x")[0].metadata
    assert md["iterations_run"].value == 4 and "converged" not in md


def test_loop_until_stops_early(mod, fx):
    comp = mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:increment", loop_max_iterations=10,
                                    loop_until_callable_path=f"{FX}:stop_at_three")
    result = materialize(comp)
    assert result.output_for_node("x") == 3 and fx.CALLS["n"] == 3
    assert result.asset_materializations_for_node("x")[0].metadata["converged"].value is True


def test_loop_state_index_and_previous(mod, fx):
    comp = mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:increment", loop_max_iterations=10,
                                    loop_until_callable_path=f"{FX}:stop_with_reason")
    assert materialize(comp).success
    assert fx.CALLS["seen"] == [(1, None), (2, 1)]


def test_loop_until_never_stops_or_bad_return_fails(mod, fx):
    for until in ("never_stops", "bad_until"):
        comp = mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:increment", loop_max_iterations=3,
                                        loop_until_callable_path=f"{FX}:{until}")
        assert not materialize(comp, raise_on_error=False).success


def test_feedback_loop(mod, fx):
    comp = mod.PythonAssetComponent(asset_name="x", callable_path=f"{FX}:halve_until_small", loop_max_iterations=10,
                                    loop_mode="feedback", inputs={"frame": "raw/frame"})
    result = _run([_upstream("raw/frame", pd.DataFrame({"n": [1, 4]})), *comp.build_defs(None).assets])
    out = result.output_for_node("x")
    assert sorted(out["n"].tolist()) == [1, 1]
    assert fx.CALLS["seen"] == [0, 1, 2]
    md = result.asset_materializations_for_node("x")[0].metadata
    assert md["converged"].value is True and md["iterations_run"].value == 3


def test_loop_validation(mod):
    with pytest.raises(ValueError, match="need loop_max_iterations"):
        mod.PythonAssetComponent(asset_name="x", callable_path="m:f", loop_until_callable_path="m:g")
    with pytest.raises(ValueError, match=">= 1"):
        mod.PythonAssetComponent(asset_name="x", callable_path="m:f", loop_max_iterations=0)
    with pytest.raises(ValueError, match="drop loop_until_callable_path"):
        mod.PythonAssetComponent(asset_name="x", callable_path="m:f", loop_max_iterations=2, loop_mode="feedback",
                                 inputs={"a": "x"}, loop_until_callable_path="m:g")
    with pytest.raises(ValueError, match="loop_feedback_input"):
        mod.PythonAssetComponent(asset_name="x", callable_path="m:f", loop_max_iterations=2, loop_mode="feedback",
                                 inputs={"a": "x", "b": "y"})


def test_retry_policy_and_pool(mod):
    comp = mod.PythonAssetComponent(asset_name="x", code="result = 1", pool="p", retry_policy_max_retries=2,
                                    retry_policy_backoff="exponential")
    (a,) = comp.build_defs(None).assets
    assert a.op.pool == "p"
    assert a.op.retry_policy.max_retries == 2
    assert a.op.retry_policy.backoff == dg.Backoff.EXPONENTIAL
