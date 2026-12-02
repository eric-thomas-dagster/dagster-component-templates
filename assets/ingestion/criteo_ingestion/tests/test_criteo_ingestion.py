import pytest

from .conftest import load_component_module, install_fake_dlt_and_http


@pytest.fixture()
def mod():
    return load_component_module()


def _component(mod, **overrides):
    kwargs = dict(
        asset_name="criteo_ingestion",
        client_id_env_var="CRITEO_CLIENT_ID",
        client_secret_env_var="CRITEO_CLIENT_SECRET",
        advertiser_ids="123,456",
        start_date="2026-01-01",
        end_date="2026-01-31",
    )
    kwargs.update(overrides)
    return mod.CriteoIngestionComponent(**kwargs)


def test_rejects_unknown_resource(mod):
    with pytest.raises(Exception):
        _component(mod, resources="advertisers,bogus")


def test_statistics_requires_date_range(mod):
    with pytest.raises(Exception):
        _component(mod, resources="statistics", start_date=None, end_date=None)


def test_get_auth_token(monkeypatch, mod):
    monkeypatch.setenv("CRITEO_CLIENT_ID", "id123")
    monkeypatch.setenv("CRITEO_CLIENT_SECRET", "secret456")
    install_fake_dlt_and_http(monkeypatch, mod, access_token="real-looking-token")
    comp = _component(mod)
    assert comp._get_auth_token() == "real-looking-token"


def test_rest_api_config_advertisers(monkeypatch, mod):
    monkeypatch.setenv("CRITEO_CLIENT_ID", "id123")
    monkeypatch.setenv("CRITEO_CLIENT_SECRET", "secret456")
    comp = _component(mod, resources="advertisers")
    config = comp._build_rest_api_config(["advertisers"], "tok")
    assert config["client"]["auth"] == {"type": "bearer", "token": "tok"}
    assert config["resources"][0]["name"] == "advertisers"
    assert config["resources"][0]["endpoint"]["path"] == "/2026-07/advertisers/me"


def test_rest_api_config_statistics(monkeypatch, mod):
    monkeypatch.setenv("CRITEO_CLIENT_ID", "id123")
    monkeypatch.setenv("CRITEO_CLIENT_SECRET", "secret456")
    comp = _component(mod, resources="statistics")
    config = comp._build_rest_api_config(["statistics"], "tok")
    endpoint = config["resources"][0]["endpoint"]
    assert endpoint["method"] == "POST"
    assert endpoint["path"] == "/2026-07/statistics/report"
    body = endpoint["json"]
    assert body["advertiserIds"] == "123,456"
    assert body["startDate"] == "2026-01-01"
    assert body["endDate"] == "2026-01-31"
    assert "Day" in body["dimensions"]
    assert "Clicks" in body["metrics"]


def test_api_version_override(monkeypatch, mod):
    monkeypatch.setenv("CRITEO_CLIENT_ID", "id123")
    monkeypatch.setenv("CRITEO_CLIENT_SECRET", "secret456")
    comp = _component(mod, resources="advertisers", api_version="2025-10")
    config = comp._build_rest_api_config(["advertisers"], "tok")
    assert config["resources"][0]["endpoint"]["path"] == "/2025-10/advertisers/me"


def test_build_defs_single_asset(monkeypatch, mod):
    monkeypatch.setenv("CRITEO_CLIENT_ID", "id123")
    monkeypatch.setenv("CRITEO_CLIENT_SECRET", "secret456")
    install_fake_dlt_and_http(monkeypatch, mod)
    comp = _component(mod)
    defs = comp.build_defs(context=None)
    assert len(defs.assets) == 1


def test_build_defs_multi_asset(monkeypatch, mod):
    monkeypatch.setenv("CRITEO_CLIENT_ID", "id123")
    monkeypatch.setenv("CRITEO_CLIENT_SECRET", "secret456")
    install_fake_dlt_and_http(monkeypatch, mod)
    comp = _component(mod, asset_shape="multi_asset")
    defs = comp.build_defs(context=None)
    assert len(defs.assets) == 1
