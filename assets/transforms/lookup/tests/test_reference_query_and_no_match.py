"""reference_query + database_url_env_var (lookup side from SQL, real SQLite) and
no_match: fail | ignore | output (output = unmatched rows as a second asset)."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


PRODUCTS = pd.DataFrame({"product_id": [1, 2, 3, 4], "category_id": [10, 20, 10, 99]})
CATEGORIES = pd.DataFrame({"category_id": [10, 20], "category_name": ["Bikes", "Parts"]})


@pytest.fixture
def ref_db(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path / 'ref.db'}"
    e = create_engine(url)
    CATEGORIES.to_sql("categories", e, index=False)
    e.dispose()
    monkeypatch.setenv("REF_DB_URL", url)
    return url


def _products():
    @dg.asset(name="products")
    def _a():
        return PRODUCTS
    return _a


def _categories():
    @dg.asset(name="categories")
    def _a():
        return CATEGORIES
    return _a


def _run(mod, extra_assets, **kw):
    comp = mod.LookupComponent(asset_name="products_with_category", upstream_asset_key="products", on=["category_id"], **kw)
    defs = comp.build_defs(None)
    res = dg.materialize([*extra_assets, *defs.assets])
    assert res.success
    return res


def test_reference_query_reads_lookup_side_from_sql(mod, ref_db):
    res = _run(mod, [_products()], reference_query="SELECT category_id, category_name FROM categories",
               database_url_env_var="REF_DB_URL")
    out = res.output_for_node("products_with_category")
    assert out["category_name"].tolist()[:3] == ["Bikes", "Parts", "Bikes"]
    assert out["category_name"].isna().tolist() == [False, False, False, True]


def test_no_match_output_emits_second_asset(mod, ref_db):
    comp = mod.LookupComponent(asset_name="products_with_category", upstream_asset_key="products", on=["category_id"],
                               reference_query="SELECT * FROM categories", database_url_env_var="REF_DB_URL",
                               no_match="output", no_match_asset_name="products_no_category")
    defs = comp.build_defs(None)
    keys = {k.to_user_string() for a in defs.assets for k in a.keys}
    assert keys == {"products_with_category", "products_no_category"}
    res = dg.materialize([_products(), *defs.assets])
    assert res.success
    main = res.output_for_node(defs.assets[0].op.name, "result")
    unmatched = res.output_for_node(defs.assets[0].op.name, "no_match")
    assert main["product_id"].tolist() == [1, 2, 3]
    assert main["category_name"].tolist() == ["Bikes", "Parts", "Bikes"]
    assert unmatched["product_id"].tolist() == [4]
    assert "category_name" not in unmatched.columns
    mats = {m.asset_key.to_user_string(): m for m in res.get_asset_materialization_events() for m in [m.materialization]}
    assert mats["products_no_category"].metadata["dagster/row_count"].value == 1
    assert mats["products_with_category"].metadata["dagster/row_count"].value == 3


def test_no_match_output_default_asset_name_with_asset_lookup(mod):
    comp = mod.LookupComponent(asset_name="enriched", upstream_asset_key="products", lookup_asset_key="categories",
                               on=["category_id"], no_match="output")
    keys = {k.to_user_string() for a in comp.build_defs(None).assets for k in a.keys}
    assert keys == {"enriched", "enriched_no_match"}


def test_no_match_fail_raises(mod):
    comp = mod.LookupComponent(asset_name="enriched", upstream_asset_key="products", lookup_asset_key="categories",
                               on=["category_id"], no_match="fail")
    with pytest.raises(Exception, match="no match"):
        dg.materialize([_products(), _categories(), *comp.build_defs(None).assets])


def test_no_match_ignore_passes_rows(mod):
    res = _run(mod, [_products(), _categories()], lookup_asset_key="categories", no_match="ignore")
    out = res.output_for_node("products_with_category")
    assert len(out) == 4 and out["category_name"].isna().sum() == 1


def test_exactly_one_lookup_side(mod):
    with pytest.raises(ValueError, match="exactly one of `lookup_asset_key` or `reference_query`"):
        mod.LookupComponent(asset_name="x", upstream_asset_key="products", on=["category_id"]).build_defs(None)
    with pytest.raises(ValueError, match="needs `database_url_env_var`"):
        mod.LookupComponent(asset_name="x", upstream_asset_key="products", on=["category_id"],
                            reference_query="select 1").build_defs(None)
