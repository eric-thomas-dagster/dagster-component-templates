"""MicrosoftAdvertisingIngestionComponent: build_defs, resource validation, destination
resolution, and the OAuth refresh-token exchange. Real HTTP call never made here --
rest_api_source is only built, then materialized against a faked dlt.pipeline().run()
that never iterates the resource generators (plus a faked token-exchange HTTP POST);
same convention as eclinicalworks_ingestion's tests.
"""
import dagster as dg
import pytest
import requests

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _set_env(monkeypatch):
    monkeypatch.setenv("MS_ADS_CLIENT_SECRET", "secret-123")
    monkeypatch.setenv("MS_ADS_REFRESH_TOKEN", "refresh-123")
    monkeypatch.setenv("MS_ADS_DEVELOPER_TOKEN", "devtoken-123")


def _base_kwargs():
    return dict(
        asset_name="test_asset",
        client_id="client-123",
        client_secret_env_var="MS_ADS_CLIENT_SECRET",
        refresh_token_env_var="MS_ADS_REFRESH_TOKEN",
        developer_token_env_var="MS_ADS_DEVELOPER_TOKEN",
        customer_id="111",
        account_id="222",
    )


def _materialize(monkeypatch, **overrides):
    _set_env(monkeypatch)
    fake_pipeline = install_fake_dlt_and_http(monkeypatch, mod)
    kwargs = _base_kwargs()
    kwargs.update(overrides)
    component = mod.MicrosoftAdvertisingIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="campaigns,ad_groups")
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    _set_env(monkeypatch)
    component = mod.MicrosoftAdvertisingIngestionComponent(
        **_base_kwargs(), resources="campaigns,ad_groups", asset_shape="multi_asset",
    )
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_campaigns" in keys and "test_asset_ad_groups" in keys


def test_unknown_resource_raises_clear_error():
    with pytest.raises(ValueError, match="unrecognized resource"):
        mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs(), resources="campaigns,not_a_real_resource")


def test_ads_without_ad_groups_raises_clear_error():
    with pytest.raises(ValueError, match="requires 'ad_groups'"):
        mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs(), resources="campaigns,ads")


def test_known_resources_all_validate():
    component = mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs(), resources="campaigns,ad_groups,ads")
    assert component.resources == "campaigns,ad_groups,ads"


def test_default_destination_is_duckdb():
    component = mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_token_exchange_posts_to_identity_platform_with_refresh_grant(monkeypatch):
    _set_env(monkeypatch)
    captured = {}

    class _Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"access_token": "real-exchange-token"}

    def fake_post(url, data=None, headers=None):
        captured["url"] = url
        captured["data"] = data
        return _Resp()

    monkeypatch.setattr(requests, "post", fake_post)
    component = mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs())
    token = component._get_access_token()
    assert token == "real-exchange-token"
    assert captured["url"] == "https://login.microsoftonline.com/common/oauth2/v2.0/token"
    assert captured["data"]["grant_type"] == "refresh_token"
    assert captured["data"]["refresh_token"] == "refresh-123"
    assert captured["data"]["client_secret"] == "secret-123"


def test_token_exchange_raises_http_error_on_failure(monkeypatch):
    _set_env(monkeypatch)

    def fake_post(url, data=None, headers=None):
        class _Resp:
            def raise_for_status(self):
                raise requests.HTTPError("bad refresh token")

        return _Resp()

    monkeypatch.setattr(requests, "post", fake_post)
    component = mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs())
    with pytest.raises(requests.HTTPError):
        component._get_access_token()


def test_rest_api_config_uses_post_method_and_headers(monkeypatch):
    _set_env(monkeypatch)
    component = mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs(), resources="campaigns,ad_groups,ads")
    config = component._build_rest_api_config(["campaigns", "ad_groups", "ads"], "token-xyz", "dev-token-xyz")
    by_name = {r["name"]: r for r in config["resources"]}
    assert by_name["campaigns"]["endpoint"]["method"] == "POST"
    assert by_name["campaigns"]["endpoint"]["path"] == "CampaignManagement/v13/GetCampaignsByAccountId"
    assert by_name["campaigns"]["endpoint"]["headers"]["DeveloperToken"] == "dev-token-xyz"
    assert by_name["campaigns"]["endpoint"]["headers"]["CustomerId"] == "111"
    assert by_name["campaigns"]["endpoint"]["headers"]["CustomerAccountId"] == "222"
    assert by_name["campaigns"]["endpoint"]["headers"]["Authorization"] == "Bearer token-xyz"
    assert by_name["ad_groups"]["endpoint"]["json"]["CampaignId"] == {"type": "resolve", "resource": "campaigns", "field": "Id"}
    assert by_name["ads"]["endpoint"]["json"]["AdGroupId"] == {"type": "resolve", "resource": "ad_groups", "field": "Id"}


def test_custom_campaign_type_passed_through(monkeypatch):
    _set_env(monkeypatch)
    component = mod.MicrosoftAdvertisingIngestionComponent(**_base_kwargs(), campaign_type="Shopping")
    config = component._build_rest_api_config(["campaigns"], "token-xyz", "dev-token-xyz")
    assert config["resources"][0]["endpoint"]["json"]["CampaignType"] == ["Shopping"]
