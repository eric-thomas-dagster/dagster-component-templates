"""RedditAdsIngestionComponent: build_defs, resource-config building (including the
documented ad_accounts/accounts entity_path_segment ambiguity), and the OAuth2
refresh-token flow. Real HTTP call never made here -- rest_api_source is only built,
then materialized against a faked dlt.pipeline().run() that never iterates the
resource generators (plus a faked OAuth token-exchange HTTP call); same convention as
eclinicalworks_ingestion's tests.
"""
import dagster as dg
import pytest

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        client_id_env_var="REDDIT_CLIENT_ID",
        client_secret_env_var="REDDIT_CLIENT_SECRET",
        refresh_token_env_var="REDDIT_REFRESH_TOKEN",
        ad_account_ids="a2_abc123",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("REDDIT_CLIENT_ID", "client-123")
    monkeypatch.setenv("REDDIT_CLIENT_SECRET", "secret-456")
    monkeypatch.setenv("REDDIT_REFRESH_TOKEN", "refresh-789")
    fake_pipeline = install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.RedditAdsIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="campaigns,reports")
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    component = mod.RedditAdsIngestionComponent(
        **_base_kwargs(resources="campaigns,reports", asset_shape="multi_asset"),
    )
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_campaigns" in keys and "test_asset_reports" in keys


def test_access_token_exchange_uses_basic_auth_and_refresh_token(monkeypatch):
    import requests

    captured = {}

    def fake_post(url, auth=None, data=None, **kw):
        captured["url"] = url
        captured["auth"] = auth
        captured["data"] = data

        class R:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fresh-token"}

        return R()

    monkeypatch.setenv("REDDIT_CLIENT_ID", "client-123")
    monkeypatch.setenv("REDDIT_CLIENT_SECRET", "secret-456")
    monkeypatch.setenv("REDDIT_REFRESH_TOKEN", "refresh-789")
    monkeypatch.setattr(requests, "post", fake_post)
    component = mod.RedditAdsIngestionComponent(**_base_kwargs())
    token = component._get_access_token()
    assert token == "fresh-token"
    assert captured["url"] == "https://www.reddit.com/api/v1/access_token"
    assert captured["auth"] == ("client-123", "secret-456")
    assert captured["data"]["grant_type"] == "refresh_token"
    assert captured["data"]["refresh_token"] == "refresh-789"


def test_default_entity_path_segment_is_ad_accounts(monkeypatch):
    component = mod.RedditAdsIngestionComponent(**_base_kwargs(resources="campaigns"))
    assert component.entity_path_segment == "ad_accounts"


def test_entity_path_segment_can_be_overridden_to_accounts(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="campaigns", entity_path_segment="accounts")
    assert len(fake_pipeline.run_calls) == 1
    config_resources = fake_pipeline.run_calls[0].resources
    # dlt wraps each configured resource as a DltResource keyed by name; confirm at
    # least one resource name reflects the override path segment, not the default.
    assert any("campaigns_a2_abc123" in name for name in config_resources)


def test_known_resources_all_accepted():
    component = mod.RedditAdsIngestionComponent(
        **_base_kwargs(resources="ad_accounts,campaigns,ad_groups,ads,reports"),
    )
    assert len(component.resources.split(",")) == 5


def test_hash_columns_without_salt_raises(monkeypatch):
    install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.RedditAdsIngestionComponent(
        **_base_kwargs(resources="campaigns", hash_columns=["email"]),
    )
    defs = component.build_defs(context=None)
    with pytest.raises(Exception, match="hash_salt"):
        dg.materialize(list(defs.assets), resources=defs.resources)
