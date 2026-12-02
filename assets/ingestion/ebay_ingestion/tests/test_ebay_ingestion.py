"""EbayIngestionComponent: build_defs, resource validation, the HTTP-Basic-auth
token exchange (not body-based client_id/client_secret), and the
marketplace-id header. Real HTTP call never made here -- rest_api_source is
only built, then materialized against a faked dlt.pipeline().run() plus a
faked token-refresh POST; same convention as etsy_ingestion's tests.
"""
import dagster as dg
import pytest
import requests

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _base_kwargs():
    return dict(
        asset_name="test_asset",
        client_id_env_var="EBAY_CLIENT_ID",
        client_secret_env_var="EBAY_CLIENT_SECRET",
        refresh_token_env_var="EBAY_REFRESH_TOKEN",
    )


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("EBAY_CLIENT_ID", "fake-client-id")
    monkeypatch.setenv("EBAY_CLIENT_SECRET", "fake-client-secret")
    monkeypatch.setenv("EBAY_REFRESH_TOKEN", "fake-refresh-token")


def _materialize(monkeypatch, **overrides):
    fake_pipeline, captured_post = install_fake_dlt_and_http(monkeypatch, mod)
    kwargs = _base_kwargs()
    kwargs.update(overrides)
    component = mod.EbayIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline, captured_post


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch, resources=["orders", "inventory_items"])
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource():
    component = mod.EbayIngestionComponent(**_base_kwargs(), resources=["orders", "inventory_items"], asset_shape="multi_asset")
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_orders" in keys and "test_asset_inventory_items" in keys


def test_unknown_resource_raises_clear_error():
    with pytest.raises(ValueError, match="unrecognized resource"):
        mod.EbayIngestionComponent(**_base_kwargs(), resources=["orders", "not_a_real_resource"])


def test_known_resources_all_validate():
    component = mod.EbayIngestionComponent(**_base_kwargs(), resources=sorted(mod._EBAY_RESOURCES))
    assert set(component.resources) == mod._EBAY_RESOURCES


def test_comma_separated_resources_string_coerces_to_list():
    component = mod.EbayIngestionComponent(**_base_kwargs(), resources="orders, inventory_items")
    assert component.resources == ["orders", "inventory_items"]


def test_token_refresh_uses_http_basic_auth_not_body_credentials(monkeypatch):
    _, captured_post = _materialize(monkeypatch, resources=["orders"])
    assert captured_post["url"] == "https://api.ebay.com/identity/v1/oauth2/token"
    assert captured_post["kwargs"]["auth"] == ("fake-client-id", "fake-client-secret")
    data = captured_post["kwargs"]["data"]
    assert data["grant_type"] == "refresh_token"
    assert data["refresh_token"] == "fake-refresh-token"
    assert "client_id" not in data
    assert "client_secret" not in data


def test_token_refresh_failure_raises_environment_error_not_quarantine(monkeypatch):
    install_fake_dlt_and_http(monkeypatch, mod, status_ok=False)
    component = mod.EbayIngestionComponent(**_base_kwargs(), resources=["orders"])
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="environment/auth error"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_rest_api_config_sends_marketplace_header_and_bearer_token():
    component = mod.EbayIngestionComponent(**_base_kwargs(), resources=["orders"], marketplace_id="EBAY_GB")
    config = component._build_rest_api_config(["orders"], access_token="tok-123")
    assert config["client"]["headers"]["X-EBAY-C-MARKETPLACE-ID"] == "EBAY_GB"
    assert config["client"]["auth"] == {"type": "bearer", "token": "tok-123"}
    assert config["client"]["base_url"] == "https://api.ebay.com"


def test_rest_api_config_uses_real_sell_api_paths_and_data_selectors():
    component = mod.EbayIngestionComponent(**_base_kwargs(), resources=["orders", "inventory_items", "fulfillment_policies"])
    config = component._build_rest_api_config(["orders", "inventory_items", "fulfillment_policies"], access_token="t")
    by_name = {r["name"]: r["endpoint"] for r in config["resources"]}
    assert by_name["orders"]["path"] == "/sell/fulfillment/v1/order"
    assert by_name["orders"]["data_selector"] == "orders"
    assert by_name["inventory_items"]["path"] == "/sell/inventory/v1/inventory_item"
    assert by_name["inventory_items"]["data_selector"] == "inventoryItems"
    assert by_name["fulfillment_policies"]["path"] == "/sell/account/v1/fulfillment_policy"
    assert by_name["fulfillment_policies"]["data_selector"] == "fulfillmentPolicies"


def test_destination_defaults_to_duckdb():
    component = mod.EbayIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch, resources=["orders"], retry_policy_max_retries=2, retry_policy_backoff="fixed")
    assert len(fake_pipeline.run_calls) == 1
