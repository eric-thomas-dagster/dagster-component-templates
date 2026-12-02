"""Dv360IngestionComponent: build_defs, resource validation (partner-scoped vs
advertiser-scoped), REST config shape, and destination resolution. Real HTTP call
never made here -- rest_api_source is only built, then materialized against a faked
dlt.pipeline().run() that never iterates the resource generators (plus a faked
OAuth2 token POST).
"""
import dagster as dg
import pytest

from .conftest import install_fake_dlt_and_http, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        client_id="client-123",
        client_secret="secret-456",
        refresh_token="refresh-789",
        partner_id="111",
        advertiser_id="222",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    fake_pipeline = install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.Dv360IngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="advertisers,campaigns")
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    component = mod.Dv360IngestionComponent(**_base_kwargs(resources="advertisers,campaigns", asset_shape="multi_asset"))
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_advertisers" in keys and "test_asset_campaigns" in keys


def test_unknown_resource_raises_clear_error():
    with pytest.raises(ValueError, match="unrecognized resource"):
        mod.Dv360IngestionComponent(**_base_kwargs(resources="advertisers,NotARealResource"))


def test_advertisers_without_partner_id_raises():
    with pytest.raises(ValueError, match="partner_id is required"):
        mod.Dv360IngestionComponent(**_base_kwargs(resources="advertisers", partner_id=None))


def test_campaigns_without_advertiser_id_raises():
    with pytest.raises(ValueError, match="advertiser_id is required"):
        mod.Dv360IngestionComponent(**_base_kwargs(resources="campaigns", advertiser_id=None))


def test_advertisers_only_needs_no_advertiser_id():
    # Should not raise even with advertiser_id unset, since only the partner-scoped
    # resource is requested.
    component = mod.Dv360IngestionComponent(**_base_kwargs(resources="advertisers", advertiser_id=None))
    assert component.resources == "advertisers"


def test_rest_api_config_uses_partner_scoped_path_for_advertisers():
    component = mod.Dv360IngestionComponent(**_base_kwargs(resources="advertisers,campaigns"))
    config = component._build_rest_api_config(["advertisers", "campaigns"], access_token="tok")
    by_name = {r["name"]: r for r in config["resources"]}
    assert by_name["advertisers"]["endpoint"]["path"] == "/v3/advertisers"
    assert by_name["advertisers"]["endpoint"]["params"]["partnerId"] == "111"
    assert by_name["campaigns"]["endpoint"]["path"] == "/v3/advertisers/222/campaigns"
    assert config["client"]["base_url"] == "https://displayvideo.googleapis.com"
    assert config["client"]["auth"] == {"type": "bearer", "token": "tok"}


def test_rest_api_config_uses_cursor_paginator_with_page_token():
    from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

    component = mod.Dv360IngestionComponent(**_base_kwargs(resources="campaigns"))
    config = component._build_rest_api_config(["campaigns"], access_token="tok")
    paginator = config["resources"][0]["endpoint"]["paginator"]
    assert isinstance(paginator, JSONResponseCursorPaginator)


def test_destination_defaults_to_duckdb():
    component = mod.Dv360IngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_token_exchange_failure_is_environment_error(monkeypatch):
    import requests

    def fail_post(*a, **kw):
        raise requests.HTTPError("token exchange failed")

    monkeypatch.setattr(requests, "post", fail_post)
    component = mod.Dv360IngestionComponent(**_base_kwargs(resources="advertisers"))
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="token acquisition failed"):
        dg.materialize(list(defs.assets), resources=defs.resources)
