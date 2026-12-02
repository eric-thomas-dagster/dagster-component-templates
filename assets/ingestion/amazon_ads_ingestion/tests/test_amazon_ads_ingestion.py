import os

import dagster as dg
import pytest

from .conftest import install_fake_dlt_and_http


def _component(mod, **overrides):
    kwargs = dict(
        asset_name="amazon_ads_ingestion",
        client_id="amzn1.application-oa2-client.fake",
        client_secret_env_var="AMAZON_ADS_CLIENT_SECRET",
        refresh_token_env_var="AMAZON_ADS_REFRESH_TOKEN",
        profile_id="123456789",
    )
    kwargs.update(overrides)
    return mod.AmazonAdsIngestionComponent(**kwargs)


def _materialize(component):
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("AMAZON_ADS_CLIENT_SECRET", "fake-secret")
    monkeypatch.setenv("AMAZON_ADS_REFRESH_TOKEN", "fake-refresh-token")


def test_default_region_is_na(mod):
    assert mod._REGION_BASE_URLS["NA"] == "https://advertising-api.amazon.com"


def test_profile_id_required_for_campaign_resources(mod):
    with pytest.raises(ValueError, match="require profile_id"):
        _component(mod, profile_id=None, resources="sp_campaigns")


def test_profiles_only_does_not_require_profile_id(mod):
    comp = _component(mod, profile_id=None, resources="profiles")
    assert comp.profile_id is None


def test_unknown_resource_rejected(mod):
    with pytest.raises(ValueError, match="unrecognized resource"):
        _component(mod, resources="profiles,not_a_real_resource")


def test_rest_api_config_sets_region_base_url_and_headers(mod):
    comp = _component(mod, region="EU")
    config = comp._build_rest_api_config(["profiles", "sp_campaigns"], access_token="tok")
    assert config["client"]["base_url"] == "https://advertising-api-eu.amazon.com"
    assert config["client"]["auth"] == {"type": "bearer", "token": "tok"}
    assert config["client"]["headers"]["Amazon-Advertising-API-ClientId"] == comp.client_id
    assert config["client"]["headers"]["Amazon-Advertising-API-Scope"] == comp.profile_id
    paths = {r["name"]: r["endpoint"]["path"] for r in config["resources"]}
    assert paths["profiles"] == "/v2/profiles"
    assert paths["sp_campaigns"] == "/v2/sp/campaigns"


def test_materialize_runs_pipeline_and_returns_dataframe(mod, monkeypatch):
    comp = _component(mod)
    install_fake_dlt_and_http(monkeypatch, mod)
    result = _materialize(comp)
    assert result.success


def test_token_refresh_http_error_raises_clear_runtime_error(mod, monkeypatch):
    comp = _component(mod)
    install_fake_dlt_and_http(monkeypatch, mod, status_ok=False)
    with pytest.raises(Exception, match="token refresh failed"):
        _materialize(comp)


def test_multi_asset_shape_emits_one_asset_per_resource(mod, monkeypatch):
    comp = _component(mod, asset_shape="multi_asset", resources="profiles,sp_campaigns")
    defs = comp.build_defs(context=None)
    asset_keys = {k.to_user_string() for k in defs.get_all_asset_specs().keys()} if hasattr(defs, "get_all_asset_specs") else None
    assets_def = defs.assets[0]
    out_names = set(assets_def.keys_by_output_name.keys()) if hasattr(assets_def, "keys_by_output_name") else set()
    assert "amazon_ads_ingestion_profiles" in out_names
    assert "amazon_ads_ingestion_sp_campaigns" in out_names


def test_get_form_config_label(mod):
    cfg = mod.AmazonAdsIngestionComponent.get_form_config()
    assert cfg.label == "Amazon Ads Ingestion"
