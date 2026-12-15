"""dry_run: reference_query / source are logged, not run; no engine, no env var."""
import dagster as dg
import pandas as pd
import pytest
import sqlalchemy

from .conftest import load_component_module

PRODUCTS = pd.DataFrame({"product_id": [1, 2], "category_id": [10, 99]})


@pytest.fixture
def no_db(monkeypatch):
    def _boom(*a, **k):
        raise AssertionError("dry_run must not open a connection")
    monkeypatch.setattr(sqlalchemy, "create_engine", _boom)
    monkeypatch.setattr(pd, "read_sql", _boom)
    monkeypatch.delenv("FAKE_CONVERTER_URL", raising=False)


def _products():
    @dg.asset(name="products")
    def _a():
        return PRODUCTS
    return _a


def _run(mod, **kw):
    comp = mod.LookupComponent(
        asset_name="enriched", upstream_asset_key="products", on=["category_id"],
        reference_query="SELECT category_id, category_name FROM categories",
        database_url_env_var="FAKE_CONVERTER_URL", dry_run=True, **kw,
    )
    res = dg.materialize([_products(), *comp.build_defs(None).assets])
    assert res.success
    return res


def test_dry_run_adds_known_lookup_columns_as_nulls(no_db):
    mod = load_component_module()
    res = _run(mod, columns_to_add=["category_name"], rename={"category_name": "cat"}, match_flag_column="found")
    out = res.output_for_node("enriched")
    assert list(out.columns) == ["product_id", "category_id", "cat", "found"]
    assert out["cat"].isna().all() and out["found"].isna().all()
    assert len(out) == 2
    assert res.asset_materializations_for_node("enriched")[0].metadata["dry_run"].value is True


def test_dry_run_without_columns_to_add_passes_input_unchanged(no_db):
    mod = load_component_module()
    out = _run(mod).output_for_node("enriched")
    pd.testing.assert_frame_equal(out.reset_index(drop=True), PRODUCTS)


def test_dry_run_no_match_output_yields_empty_unmatched(no_db):
    mod = load_component_module()
    res = _run(mod, no_match="output")
    assert len(res.output_for_node("enriched", "result")) == 2
    assert len(res.output_for_node("enriched", "no_match")) == 0


def test_dry_run_source_primary_is_empty(no_db):
    mod = load_component_module()

    @dg.asset(name="categories")
    def _cats():
        return pd.DataFrame({"category_id": [10], "category_name": ["Bikes"]})

    comp = mod.LookupComponent(
        asset_name="enriched", lookup_asset_key="categories", on=["category_id"],
        source={"kind": "warehouse_query", "resource_key": "wh", "sql": "SELECT * FROM products"}, dry_run=True,
    )
    res = dg.materialize([_cats, *comp.build_defs(None).assets])
    assert res.success
    out = res.output_for_node("enriched")
    assert out.empty and "category_name" in out.columns
