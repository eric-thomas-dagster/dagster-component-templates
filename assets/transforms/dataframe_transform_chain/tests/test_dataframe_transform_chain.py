"""DataframeTransformChainComponent: every step type, named outputs as extra assets, branches,
callables -- run for real with dg.materialize on pandas frames."""
import pathlib
import sys

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

sys.path.insert(0, str(pathlib.Path(__file__).parent))


@pytest.fixture()
def mod():
    return load_component_module()


PRODUCTS = pd.DataFrame({
    "product_id": [1, 2, 3, 4, 5],
    "name": [" bike ", None, "helmet", "lock", "pump"],
    "category_id": [10, 20, 10, 99, 20],
    "price": ["250", "15", "60", "30", "120"],
})
CATEGORIES = pd.DataFrame({"category_id": [10, 20], "category_name": ["Bikes", "Parts"]})


def _assets():
    @dg.asset(name="raw_products")
    def _p():
        return PRODUCTS

    @dg.asset(name="dim_category")
    def _c():
        return CATEGORIES

    return [_p, _c]


def _run(mod, steps, **kw):
    comp = mod.DataframeTransformChainComponent(asset_name="products_clean", upstream_asset_key="raw_products",
                                                steps=steps, **kw)
    defs = comp.build_defs(None)
    res = dg.materialize([*_assets(), *defs.assets])
    assert res.success
    return res, defs.assets[0]


def _out(res, node, output="result"):
    return res.output_for_node(node.op.name, output)


def _md(res, key):
    return {m.materialization.asset_key.to_user_string(): m.materialization.metadata
            for m in res.get_asset_materialization_events()}[key]


def test_ssis_like_data_flow_in_one_asset(mod):
    steps = [
        {"type": "convert", "dtypes": {"price": "float64"}},
        {"type": "derived_column", "column": "name_clean", "callable": "chain_helpers:ssis_trim_upper"},
        {"type": "derived_column", "columns": {"price_with_tax": "price * 1.2"}},
        {"type": "row_count", "variable": "rows_in"},
        {"type": "lookup", "reference": "categories", "on": ["category_id"], "columns": ["category_name"],
         "no_match": "output", "no_match_output": "unknown_category"},
        {"type": "conditional_split", "name": "price band",
         "cases": [{"output": "expensive", "condition": "price >= 100"}],
         "default_output": "regular", "continue_with": "regular"},
        {"type": "sort", "by": "price", "ascending": False},
        {"type": "row_count", "variable": "regular_rows"},
    ]
    res, node = _run(mod, steps, reference_asset_keys={"categories": "dim_category"},
                     outputs={"expensive": "products_expensive", "unknown_category": "products_unknown_category"})
    main = _out(res, node)
    assert main["product_id"].tolist() == [3, 2]
    assert main["name_clean"].tolist() == ["HELMET", "N/A"]
    assert main["category_name"].tolist() == ["Bikes", "Parts"]
    assert main["price_with_tax"].round(2).tolist() == [72.0, 18.0]
    assert _out(res, node, "out_0")["product_id"].tolist() == [1, 5]
    assert _out(res, node, "out_1")["product_id"].tolist() == [4]
    md = _md(res, "products_clean")
    assert md["row_count/rows_in"].value == 5 and md["row_count/regular_rows"].value == 2
    assert md["output_rows/expensive"].value == 2
    assert "| step 6 (price band) | conditional_split | 4 | 2 |" in md["steps"].value
    assert _md(res, "products_expensive")["dagster/row_count"].value == 2


def test_single_asset_when_no_outputs(mod):
    comp = mod.DataframeTransformChainComponent(asset_name="x", upstream_asset_key="raw_products",
                                                steps=[{"type": "filter", "condition": "category_id == 10"}])
    asset = comp.build_defs(None).assets[0]
    assert [k.to_user_string() for k in asset.keys] == ["x"]


def test_filter_rejected_output_and_variable_in_expression(mod):
    steps = [
        {"type": "row_count", "variable": "total"},
        {"type": "convert", "dtypes": {"price": "float64"}},
        {"type": "derived_column", "column": "share", "expression": "price / @total"},
        {"type": "filter", "callable": "chain_helpers:is_big", "kwargs": {"threshold": 50}, "rejected_output": "cheap"},
    ]
    res, node = _run(mod, steps, outputs={"cheap": "cheap_products"})
    assert _out(res, node)["product_id"].tolist() == [1, 3, 5]
    assert _out(res, node)["share"].tolist() == [50.0, 12.0, 24.0]
    assert _out(res, node, "out_0")["product_id"].tolist() == [2, 4]


def test_multicast_branches_and_union(mod):
    steps = [
        {"type": "convert", "dtypes": {"price": "float64"}},
        {"type": "multicast", "outputs": ["by_category"]},
        {"type": "conditional_split", "cases": [{"output": "c10", "condition": "category_id == 10"},
                                                {"output": "c20", "condition": "category_id == 20"}],
         "default_output": "other", "continue_with": "c10"},
        {"type": "union", "inputs": ["c20"]},
        {"type": "select", "columns": ["product_id", "price"], "rename": {"price": "amount"}},
    ]
    branches = {"by_category": [
        {"type": "aggregate", "group_by": ["category_id"],
         "aggregations": {"total": {"column": "price", "function": "sum"}, "n": ["product_id", "count"],
                          "kinds": {"column": "name", "function": "count_distinct"}}},
    ]}
    res, node = _run(mod, steps, branches=branches, outputs={"by_category": "category_totals"})
    main = _out(res, node)
    assert list(main.columns) == ["product_id", "amount"]
    assert sorted(main["product_id"].tolist()) == [1, 2, 3, 5]
    agg = _out(res, node, "out_0")
    assert agg.to_dict("list") == {"category_id": [10, 20, 99], "total": [310.0, 135.0, 30.0], "n": [2, 2, 1], "kinds": [2, 1, 1]}


def test_aggregate_without_group_by_and_sort_dedup(mod):
    steps = [
        {"type": "convert", "dtypes": {"price": "int64"}},
        {"type": "sort", "by": ["category_id"], "drop_duplicates": True},
        {"type": "aggregate", "aggregations": {"total": {"column": "price", "function": "sum"}, "rows": {"function": "count_all"}}},
    ]
    res, node = _run(mod, steps)
    assert _out(res, node).to_dict("list") == {"total": [250 + 15 + 30], "rows": [3]}


def test_lookup_fail_and_ignore(mod):
    base = [{"type": "lookup", "reference": "categories", "on": "category_id"}]
    res, node = _run(mod, base, reference_asset_keys={"categories": "dim_category"})
    assert _out(res, node)["category_name"].isna().tolist() == [False, False, False, True, False]
    comp = mod.DataframeTransformChainComponent(
        asset_name="products_clean", upstream_asset_key="raw_products",
        steps=[{**base[0], "no_match": "fail"}], reference_asset_keys={"categories": "dim_category"})
    with pytest.raises(Exception, match="no match in 'categories'"):
        dg.materialize([*_assets(), *comp.build_defs(None).assets])


def test_convert_coerce_and_dates(mod):
    df = pd.DataFrame({"n": ["1", "x"], "d": ["2024-01-02", "bad"]})
    out, _ = mod.run_chain(df, [{"type": "convert", "dtypes": {"n": "Int64", "d": "datetime64[ns]"}, "errors": "coerce"}])
    assert out["n"].isna().tolist() == [False, True] and out["d"].isna().tolist() == [False, True]


def test_callable_returning_frame(mod):
    df = pd.DataFrame({"price": [1, 2]})
    out, _ = mod.run_chain(df, [{"type": "derived_column", "callable": "chain_helpers:add_two_columns"}])
    assert list(out.columns) == ["price", "price_x2", "price_x3"]


def test_validation_errors(mod):
    with pytest.raises(ValueError, match="unknown type"):
        mod.DataframeTransformChainComponent(asset_name="a", upstream_asset_key="u", steps=[{"type": "pivot"}]).build_defs(None)
    with pytest.raises(ValueError, match="not produced by any step"):
        mod.DataframeTransformChainComponent(asset_name="a", upstream_asset_key="u", steps=[{"type": "sort", "by": "x"}],
                                             outputs={"nope": "k"}).build_defs(None)
    with pytest.raises(ValueError, match="branch 'b'"):
        mod.DataframeTransformChainComponent(asset_name="a", upstream_asset_key="u", steps=[], branches={"b": []}).build_defs(None)
    with pytest.raises(ValueError, match="continue_with"):
        mod.run_chain(pd.DataFrame({"a": [1]}), [{"type": "conditional_split", "cases": [{"output": "x", "condition": "a > 0"}]}])
    with pytest.raises(ValueError, match="module:function"):
        mod.resolve_callable("nocolon")
