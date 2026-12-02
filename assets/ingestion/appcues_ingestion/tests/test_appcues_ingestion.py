"""AppcuesIngestionComponent: build_defs, auth config, resource selection, and region
base-URL switching. Real HTTP call never made -- rest_api_source is only built, then
materialized against a faked dlt.pipeline().run() that never iterates the resource
generators, same convention as eclinicalworks_ingestion's tests."""
import dagster as dg

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs():
    return dict(
        asset_name="test_asset",
        account_id="acct-123",
        api_key_env_var="APPCUES_TEST_KEY",
        api_secret_env_var="APPCUES_TEST_SECRET",
    )


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("APPCUES_TEST_KEY", "key-abc")
    monkeypatch.setenv("APPCUES_TEST_SECRET", "secret-xyz")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    kwargs = _base_kwargs()
    kwargs.update(overrides)
    component = mod.AppcuesIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline, component


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    monkeypatch.setenv("APPCUES_TEST_KEY", "key-abc")
    monkeypatch.setenv("APPCUES_TEST_SECRET", "secret-xyz")
    component = mod.AppcuesIngestionComponent(**_base_kwargs(), asset_shape="multi_asset")
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_flows" in keys


def test_default_region_is_us():
    component = mod.AppcuesIngestionComponent(**_base_kwargs())
    assert component._appcues_base_url() == "https://api.appcues.com/v2"


def test_eu_region_uses_eu_base_url():
    component = mod.AppcuesIngestionComponent(**_base_kwargs(), region="eu")
    assert component._appcues_base_url() == "https://api.eu.appcues.com/v2"


def test_flows_resource_is_built(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch)
    source = fake_pipeline.run_calls[0]
    assert "flows" in source.resources


def test_unknown_resource_is_silently_dropped_not_an_error(monkeypatch):
    """_build_resource_configs maps only known names -- an unrecognized resource name
    in the comma-separated list is dropped rather than raising, matching this
    component's deliberately small, single-resource map (see module docstring for
    what's scoped out and why)."""
    fake_pipeline, _ = _materialize(monkeypatch, resources="flows,not_a_real_resource")
    source = fake_pipeline.run_calls[0]
    assert list(source.resources) == ["flows"]
