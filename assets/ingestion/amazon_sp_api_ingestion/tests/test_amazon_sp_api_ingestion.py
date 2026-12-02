"""AmazonSpApiIngestionComponent: build_defs, resource/auth validation, destination
resolution, and the environment-vs-data error-class split. Real HTTP call never made
here -- rest_api_source is only built, then materialized against a faked
dlt.pipeline().run() that never iterates the resource generators (plus a faked LWA
token-exchange POST); same convention as eclinicalworks_ingestion's tests.
"""
import dagster as dg
import pytest
import requests

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        lwa_client_id="client-123",
        lwa_client_secret="secret-456",
        lwa_refresh_token="refresh-789",
        marketplace_ids="ATVPDKIKX0DER",
        resources="orders",
        orders_created_after="2024-01-01T00:00:00Z",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    fake_pipeline = install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.AmazonSpApiIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource():
    component = mod.AmazonSpApiIngestionComponent(
        **_base_kwargs(resources="orders,fba_inventory", asset_shape="multi_asset"),
    )
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_orders" in keys and "test_asset_fba_inventory" in keys


def test_unknown_resource_raises_clear_error():
    with pytest.raises(ValueError, match="unrecognized resource"):
        mod.AmazonSpApiIngestionComponent(**_base_kwargs(resources="orders,not_a_real_resource"))


def test_orders_without_created_after_raises_clear_error():
    with pytest.raises(ValueError, match="orders_created_after"):
        mod.AmazonSpApiIngestionComponent(**_base_kwargs(resources="orders", orders_created_after=None))


def test_catalog_items_without_keywords_raises_clear_error():
    with pytest.raises(ValueError, match="catalog_keywords"):
        mod.AmazonSpApiIngestionComponent(**_base_kwargs(resources="catalog_items", orders_created_after=None, catalog_keywords=None))


def test_catalog_items_with_keywords_validates():
    component = mod.AmazonSpApiIngestionComponent(
        **_base_kwargs(resources="catalog_items", orders_created_after=None, catalog_keywords="wireless mouse"),
    )
    assert component.catalog_keywords == "wireless mouse"


def test_region_selects_correct_base_url():
    component = mod.AmazonSpApiIngestionComponent(**_base_kwargs(region="eu"))
    config = component._build_rest_api_config(["orders"], "fake-token")
    assert config["client"]["base_url"] == "https://sellingpartnerapi-eu.amazon.com"


def test_auth_is_api_key_header_not_bearer():
    component = mod.AmazonSpApiIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["orders"], "fake-token")
    assert config["client"]["auth"] == {
        "type": "api_key", "name": "x-amz-access-token", "api_key": "fake-token", "location": "header",
    }


def test_orders_endpoint_includes_marketplace_and_created_after():
    component = mod.AmazonSpApiIngestionComponent(**_base_kwargs(marketplace_ids="ATVPDKIKX0DER,A1PA6795UKMFR9"))
    config = component._build_rest_api_config(["orders"], "fake-token")
    params = config["resources"][0]["endpoint"]["params"]
    assert params["MarketplaceIds"] == "ATVPDKIKX0DER,A1PA6795UKMFR9"
    assert params["CreatedAfter"] == "2024-01-01T00:00:00Z"


def test_fba_inventory_granularity_id_uses_first_marketplace():
    component = mod.AmazonSpApiIngestionComponent(
        **_base_kwargs(resources="fba_inventory", orders_created_after=None, marketplace_ids="ATVPDKIKX0DER,A1PA6795UKMFR9"),
    )
    config = component._build_rest_api_config(["fba_inventory"], "fake-token")
    params = config["resources"][0]["endpoint"]["params"]
    assert params["granularityId"] == "ATVPDKIKX0DER"
    assert params["marketplaceIds"] == "ATVPDKIKX0DER,A1PA6795UKMFR9"


def test_token_acquisition_http_error_raises_as_environment_error(monkeypatch):
    install_fake_dlt_and_http(monkeypatch, mod, status_ok=False)
    component = mod.AmazonSpApiIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    with pytest.raises(Exception, match="environment/auth error"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_exchange_lwa_refresh_token_posts_correct_grant(monkeypatch):
    captured = {}

    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"access_token": "real-shape-token"}

    def fake_post(url, data=None, headers=None):
        captured["url"] = url
        captured["data"] = data
        return _Resp()

    monkeypatch.setattr(requests, "post", fake_post)
    token = mod.exchange_lwa_refresh_token("cid", "csecret", "rtoken")
    assert token == "real-shape-token"
    assert captured["url"] == "https://api.amazon.com/auth/o2/token"
    assert captured["data"] == {
        "grant_type": "refresh_token", "refresh_token": "rtoken", "client_id": "cid", "client_secret": "csecret",
    }
