"""Ops are checked when the project loads: well-known wrong field names are fixed, missing required fields fail early."""
import pytest

from .conftest import load_component_module

pytest.importorskip("polars")

import dagster as dg

ROWS = [{"region": "east", "amount": 10}, {"region": "west", "amount": 20}]


def _comp(mod, ops):
    return mod.PolarsPipelineComponent(
        asset_name="out", steps=[{"id": "s", "source": {"kind": "inline", "rows": ROWS}, "operations": ops}]
    )


def test_with_columns_columns_mapping_is_read_as_expressions():
    mod = load_component_module()
    comp = _comp(mod, [{"op": "with_columns", "columns": {"double": "amount * 2"}}])
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.output_for_node("out")["double"].to_list() == [20, 40]


def test_group_by_short_names_are_fixed():
    mod = load_component_module()
    comp = _comp(mod, [{"op": "group_by", "by": ["region"], "aggs": {"total": {"col": "amount", "agg": "sum"}}}])
    defs = comp.build_defs(None)  # loads without error
    assert defs.assets


def test_missing_required_field_fails_at_load():
    mod = load_component_module()
    comp = _comp(mod, [{"op": "with_columns", "columns": ["a", "b"]}])
    with pytest.raises(ValueError, match=r"op #1 \(with_columns\) needs `expressions:`"):
        comp.build_defs(None)


def test_correct_config_is_untouched():
    mod = load_component_module()
    op = {"op": "filter", "predicate": "amount > 15"}
    comp = _comp(mod, [op])
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.output_for_node("out")["region"].to_list() == ["west"]
    assert op == {"op": "filter", "predicate": "amount > 15"}
