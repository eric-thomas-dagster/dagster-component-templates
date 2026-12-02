import os

import pytest

from .conftest import load_component_module, install_fake_dlt_and_http


@pytest.fixture()
def mod():
    return load_component_module()


def _component(mod, **overrides):
    kwargs = dict(
        asset_name="trade_desk_ingestion",
        partner_id="partner123",
        login_env_var="TTD_LOGIN",
        password_env_var="TTD_PASSWORD",
    )
    kwargs.update(overrides)
    return mod.TradeDeskIngestionComponent(**kwargs)


def test_requires_token_or_login(mod):
    with pytest.raises(Exception):
        mod.TradeDeskIngestionComponent(asset_name="x", partner_id="p")


def test_rejects_unknown_resource(mod):
    with pytest.raises(Exception):
        _component(mod, resources="advertisers,bogus")


def test_get_auth_token_via_login(monkeypatch, mod):
    monkeypatch.setenv("TTD_LOGIN", "me")
    monkeypatch.setenv("TTD_PASSWORD", "secret")
    install_fake_dlt_and_http(monkeypatch, mod, token="abc-token")
    comp = _component(mod)
    assert comp._get_auth_token() == "abc-token"


def test_get_auth_token_via_api_token_env_var(monkeypatch, mod):
    monkeypatch.setenv("TTD_API_TOKEN", "preissued-token")
    comp = mod.TradeDeskIngestionComponent(
        asset_name="x", partner_id="p", api_token_env_var="TTD_API_TOKEN",
    )
    assert comp._get_auth_token() == "preissued-token"


def test_rest_api_config_shape(monkeypatch, mod):
    monkeypatch.setenv("TTD_LOGIN", "me")
    monkeypatch.setenv("TTD_PASSWORD", "secret")
    comp = _component(mod)
    config = comp._build_rest_api_config(["advertisers", "campaigns"], "tok")
    assert config["client"]["auth"] == {"type": "api_key", "name": "TTD-Auth", "api_key": "tok", "location": "header"}
    names = [r["name"] for r in config["resources"]]
    assert names == ["advertisers", "campaigns"]
    assert config["resources"][0]["endpoint"]["method"] == "POST"
    assert config["resources"][0]["endpoint"]["json"]["PartnerIds"] == ["partner123"]


def test_build_defs_single_asset(monkeypatch, mod):
    monkeypatch.setenv("TTD_LOGIN", "me")
    monkeypatch.setenv("TTD_PASSWORD", "secret")
    install_fake_dlt_and_http(monkeypatch, mod)
    comp = _component(mod)
    defs = comp.build_defs(context=None)
    assert len(defs.assets) == 1


def test_build_defs_multi_asset(monkeypatch, mod):
    monkeypatch.setenv("TTD_LOGIN", "me")
    monkeypatch.setenv("TTD_PASSWORD", "secret")
    install_fake_dlt_and_http(monkeypatch, mod)
    comp = _component(mod, asset_shape="multi_asset")
    defs = comp.build_defs(context=None)
    assert len(defs.assets) == 1  # one multi_asset definition
