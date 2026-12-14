"""join_multiple: N-input full outer / inner join with Input_#n_ naming, through real materializations."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


A = pd.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]})
B = pd.DataFrame({"cust": [2, 3, 4], "name": ["B", "C", "D"], "bal": [20, 30, 40]})
C = pd.DataFrame({"id": [4, 5], "name": ["dd", "ee"]})


def _run(mod, frames, ok=True, **kw):
    ups = []
    for i, f in enumerate(frames):
        def _make(i=i, f=f):
            @dg.asset(name=f"in{i}")
            def _a():
                return f
            return _a
        ups.append(_make())
    comp = mod.JoinMultipleComponent(asset_name="out", upstream_asset_keys=[f"in{i}" for i in range(len(frames))], **kw)
    result = dg.materialize([*ups, *comp.build_defs(None).assets], raise_on_error=False)
    assert result.success is ok
    return result.asset_value("out") if ok else result


def test_full_outer_three_inputs_coalesces_keys(mod):
    out = _run(mod, [A, B, C], join_keys=[["id"], ["cust"], ["id"]])
    assert list(out.columns) == ["id", "name", "cust", "Input_#2_name", "bal", "Input_#3_id", "Input_#3_name"]
    assert len(out) == 5
    # id 4 exists only in inputs 2 and 3: they still match each other
    row4 = out[out["cust"] == 4].iloc[0]
    assert row4["Input_#3_name"] == "dd" and pd.isna(row4["id"])
    assert out[out["Input_#3_id"] == 5]["Input_#3_name"].tolist() == ["ee"]


def test_inner_only_records_in_all_inputs(mod):
    out = _run(mod, [A, B], join_keys=[["id"], ["cust"]], how="inner")
    assert out["id"].tolist() == [2, 3] and out["Input_#2_name"].tolist() == ["B", "C"]


def test_shared_on_and_custom_prefix(mod):
    b = B.rename(columns={"cust": "id"})
    out = _run(mod, [A, b], on=["id"], clash_prefix="R{n}_", how="inner")
    assert list(out.columns) == ["id", "name", "R2_id", "R2_name", "bal"]


def test_many_to_many_error(mod):
    a = pd.DataFrame({"id": [1, 1]})
    b = pd.DataFrame({"id": [1, 1], "x": [1, 2]})
    _run(mod, [a, b], ok=False, on=["id"], on_many_to_many="error")
    assert len(_run(mod, [a, b], on=["id"])) == 4  # warn (default) still joins


def test_config_validation(mod):
    with pytest.raises(ValueError):
        mod.JoinMultipleComponent(asset_name="o", upstream_asset_keys=["a"], on=["id"])
    with pytest.raises(ValueError):
        mod.JoinMultipleComponent(asset_name="o", upstream_asset_keys=["a", "b"], join_keys=[["id"]])
    with pytest.raises(ValueError):
        mod.JoinMultipleComponent(asset_name="o", upstream_asset_keys=["a", "b"])
