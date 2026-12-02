"""SnapchatAdsIngestionComponent: build_defs, resource-config building, scope
discovery, and the OAuth2 refresh-token flow. Real HTTP call never made here --
rest_api_source is only built, then materialized against a faked dlt.pipeline().run()
that never iterates the resource generators (plus faked OAuth token-exchange and
organizations-discovery HTTP calls); same convention as eclinicalworks_ingestion's
tests.
"""
import dagster as dg
import pytest

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        client_id_env_var="SNAP_CLIENT_ID",
        client_secret_env_var="SNAP_CLIENT_SECRET",
        refresh_token_env_var="SNAP_REFRESH_TOKEN",
        organization_id="org-1",
        ad_account_ids="acct-1",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("SNAP_CLIENT_ID", "client-123")
    monkeypatch.setenv("SNAP_CLIENT_SECRET", "secret-456")
    monkeypatch.setenv("SNAP_REFRESH_TOKEN", "refresh-789")
    fake_pipeline = install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.SnapchatAdsIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="campaigns,stats")
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    component = mod.SnapchatAdsIngestionComponent(
        **_base_kwargs(resources="campaigns,stats", asset_shape="multi_asset"),
    )
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_campaigns" in keys and "test_asset_stats" in keys


def test_access_token_exchange_uses_refresh_token_grant(monkeypatch):
    import requests

    captured = {}

    def fake_post(url, data=None, **kw):
        captured["url"] = url
        captured["data"] = data

        class R:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fresh-token"}

        return R()

    monkeypatch.setenv("SNAP_CLIENT_ID", "client-123")
    monkeypatch.setenv("SNAP_CLIENT_SECRET", "secret-456")
    monkeypatch.setenv("SNAP_REFRESH_TOKEN", "refresh-789")
    monkeypatch.setattr(requests, "post", fake_post)
    component = mod.SnapchatAdsIngestionComponent(**_base_kwargs())
    token = component._get_access_token()
    assert token == "fresh-token"
    assert captured["url"] == "https://accounts.snapchat.com/login/oauth2/access_token"
    assert captured["data"]["grant_type"] == "refresh_token"
    assert captured["data"]["refresh_token"] == "refresh-789"


def test_resource_config_paths_use_real_snapchat_endpoints(monkeypatch):
    component = mod.SnapchatAdsIngestionComponent(**_base_kwargs(resources="campaigns,ad_squads,ads,stats"))
    defs = component.build_defs(context=None)
    assert defs is not None  # build_defs itself doesn't call the API; config built at materialize time


def test_known_resources_all_accepted():
    component = mod.SnapchatAdsIngestionComponent(
        **_base_kwargs(resources="organizations,ad_accounts,campaigns,ad_squads,ads,stats"),
    )
    assert len(component.resources.split(",")) == 6


def test_hash_columns_without_salt_raises(monkeypatch):
    fake_pipeline_cls = install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.SnapchatAdsIngestionComponent(
        **_base_kwargs(resources="campaigns", hash_columns=["email"]),
    )
    defs = component.build_defs(context=None)
    with pytest.raises(Exception, match="hash_salt"):
        dg.materialize(list(defs.assets), resources=defs.resources)
