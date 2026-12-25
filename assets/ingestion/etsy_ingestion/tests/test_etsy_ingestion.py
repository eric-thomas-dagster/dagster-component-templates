"""EtsyIngestionComponent: build_defs, resource validation, the x-api-key +
bearer dual-auth shape, and the refresh_token (not client_credentials) grant.
Real HTTP call never made here -- rest_api_source is only built, then
materialized against a faked dlt.pipeline().run() plus a faked token-refresh
POST; same convention as eclinicalworks_ingestion's tests.
"""
import os

import dagster as dg
import pytest
import requests

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _base_kwargs():
    return dict(
        asset_name="test_asset",
        api_key_env_var="ETSY_KEYSTRING",
        client_id_env_var="ETSY_CLIENT_ID",
        refresh_token_env_var="ETSY_REFRESH_TOKEN",
        shop_id="12345678",
    )


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("ETSY_KEYSTRING", "fake-keystring")
    monkeypatch.setenv("ETSY_CLIENT_ID", "fake-client-id")
    monkeypatch.setenv("ETSY_REFRESH_TOKEN", "fake-refresh-token")


def _materialize(monkeypatch, **overrides):
    fake_pipeline, captured_post = install_fake_dlt_and_http(monkeypatch, mod)
    kwargs = _base_kwargs()
    kwargs.update(overrides)
    component = mod.EtsyIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline, captured_post


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch, resources=["shop", "listings"])
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource():
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources=["shop", "listings"], asset_shape="multi_asset")
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_shop" in keys and "test_asset_listings" in keys


def test_unknown_resource_raises_clear_error():
    with pytest.raises(ValueError, match="unrecognized resource"):
        mod.EtsyIngestionComponent(**_base_kwargs(), resources=["shop", "not_a_real_resource"])


def test_known_resources_all_validate():
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources=sorted(mod._ETSY_RESOURCES))
    assert set(component.resources) == mod._ETSY_RESOURCES


def test_comma_separated_resources_string_coerces_to_list():
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources="shop, listings")
    assert component.resources == ["shop", "listings"]


def test_token_refresh_posts_refresh_token_grant_no_client_secret(monkeypatch):
    mod._SIGN_INS.clear()  # an earlier test in this process has renewed the same sign-in
    _, captured_post = _materialize(monkeypatch, resources=["shop"])
    assert captured_post["url"] == "https://api.etsy.com/v3/public/oauth/token"
    data = captured_post["kwargs"]["data"]
    assert data["grant_type"] == "refresh_token"
    assert data["client_id"] == "fake-client-id"
    assert data["refresh_token"] == "fake-refresh-token"
    assert "client_secret" not in data


def test_token_refresh_failure_raises_environment_error_not_quarantine(monkeypatch):
    install_fake_dlt_and_http(monkeypatch, mod, status_ok=False)
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources=["shop"])
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="environment/auth error"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_rest_api_config_sends_x_api_key_and_bearer_token():
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources=["shop", "listings"])
    config = component._build_rest_api_config(["shop", "listings"], access_token="tok-123", api_key="key-456")
    assert config["client"]["headers"]["x-api-key"] == "key-456"
    assert config["client"]["auth"] == {"type": "bearer", "token": "tok-123"}
    assert config["client"]["base_url"] == "https://api.etsy.com"


def test_rest_api_config_uses_shop_id_in_paths():
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources=["listings", "receipts"])
    config = component._build_rest_api_config(["listings", "receipts"], access_token="t", api_key="k")
    paths = {r["name"]: r["endpoint"]["path"] for r in config["resources"]}
    assert paths["listings"] == "/v3/application/shops/12345678/listings"
    assert paths["receipts"] == "/v3/application/shops/12345678/receipts"


def test_listings_state_filter_passed_as_query_param():
    component = mod.EtsyIngestionComponent(**_base_kwargs(), resources=["listings"], listings_state="draft")
    config = component._build_rest_api_config(["listings"], access_token="t", api_key="k")
    listings_endpoint = config["resources"][0]["endpoint"]
    assert listings_endpoint["params"]["state"] == "draft"


def test_destination_defaults_to_duckdb():
    component = mod.EtsyIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch, resources=["shop"], retry_policy_max_retries=2, retry_policy_backoff="fixed")
    assert len(fake_pipeline.run_calls) == 1
