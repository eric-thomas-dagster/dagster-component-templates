"""optimization: real milp with integrality, constraints from a second upstream frame
(matrix / long, <= >= =), objective value returned (AX34)."""
import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("scipy")

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


ITEMS = pd.DataFrame({
    "item": ["a", "b", "c"],
    "value": [5.0, 4.0, 3.0],
    "kind": ["I", "integer", "B"],
    "lo": [0.0, 0.0, 0.0],
    "hi": [10.0, 10.0, 10.0],
})


def _run(mod, problem, constraints=None, **kw):
    @dg.asset(name="problem")
    def _p():
        return problem

    assets = [_p]
    if constraints is not None:
        @dg.asset(name="cons")
        def _c():
            return constraints

        assets.append(_c)
        kw["constraints_asset_key"] = "cons"
    comp = mod.OptimizationComponent(
        asset_name="opt", upstream_asset_key="problem", objective_column="value", **kw
    )
    result = dg.materialize(assets + list(comp.build_defs(None).assets))
    assert result.success
    md = result.asset_materializations_for_node("opt")[0].metadata
    return result.output_for_node("opt"), md


def test_milp_integer_budget_constraint_matrix(mod):
    # one budget constraint over three variables: 2a + 3b + 1c <= 7.5, maximize value
    cons = pd.DataFrame({"constraint": ["budget"], "a": [2.0], "b": [3.0], "c": [1.0],
                         "dir": ["<="], "rhs": [7.5]})
    out, md = _run(mod, ITEMS, cons, method="milp", maximize=True, variable_name_column="item",
                   variable_type_column="kind", objective_value_column="objective")
    x = dict(zip(out["item"], out["optimal_value"]))
    assert all(float(v).is_integer() for v in x.values())
    assert x["c"] in (0.0, 1.0)  # binary bounded to 0..1
    assert 2 * x["a"] + 3 * x["b"] + x["c"] <= 7.5
    # best integer plan: a=3, c=1 -> 18 (continuous with c<=1 would give 19.25, a=3.25)
    assert out["objective"].iloc[0] == pytest.approx(18.0)
    assert md["objective_value"].value == pytest.approx(18.0)
    assert md["solver_success"].value is True


def test_linprog_without_types_is_continuous(mod):
    cons = pd.DataFrame({"a": [2.0], "b": [3.0], "c": [1.0], "dir": ["<="], "rhs": [7.5]})
    problem = ITEMS.assign(hi=[10.0, 10.0, 0.0])
    out, md = _run(mod, problem, cons, maximize=True, variable_name_column="item",
                   bounds_lower_column="lo", bounds_upper_column="hi")
    assert md["objective_value"].value == pytest.approx(18.75)


def test_long_form_with_ge_and_eq(mod):
    # minimize 5a + 4b + 3c st a + b >= 4, c = 2, a - b <= 0
    cons = pd.DataFrame({
        "constraint": ["need", "need", "fix", "bal", "bal"],
        "variable":   ["a", "b", "c", "a", "b"],
        "coefficient": [1, 1, 1, 1, -1],
        "dir": [">=", ">=", "=", "<=", "<="],
        "rhs": [4, 4, 2, 0, 0],
    })
    problem = ITEMS.drop(columns=["kind"])
    out, md = _run(mod, problem, cons, method="milp", variable_name_column="item",
                   constraints_format="long")
    x = dict(zip(out["item"], out["optimal_value"]))
    assert x["c"] == pytest.approx(2.0)
    assert x["a"] + x["b"] == pytest.approx(4.0)
    assert x["a"] <= x["b"] + 1e-9
    assert md["objective_value"].value == pytest.approx(4 * 4 + 6)  # b=4, c=2 -> 16+6=22


def test_legacy_per_variable_constraint_columns_still_work(mod):
    problem = pd.DataFrame({"value": [1.0, 1.0], "c1": [1.0, 0.0], "c2": [0.0, 1.0], "rhs": [2.0, 3.0]})
    out, md = _run(mod, problem, maximize=True, constraint_columns=["c1", "c2"],
                   constraint_rhs_column="rhs")
    assert list(out["optimal_value"]) == pytest.approx([2.0, 3.0])
    assert "objective" not in out.columns


def test_constraints_require_variable_name_column(mod):
    comp = mod.OptimizationComponent(asset_name="o", upstream_asset_key="p",
                                     objective_column="v", constraints_asset_key="cons")
    with pytest.raises(ValueError, match="variable_name_column"):
        comp.build_defs(None)
