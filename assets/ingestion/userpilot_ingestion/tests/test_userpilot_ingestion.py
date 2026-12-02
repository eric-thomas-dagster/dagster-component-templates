"""UserpilotIngestionComponent: build_defs, resource selection, and region
base-URL switching. Real HTTP call never made -- rest_api_source is only built, then
materialized against a faked dlt.pipeline().run() that never iterates the resource
generators, same convention as eclinicalworks_ingestion's tests."""
import dagster as dg

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs():
    return dict(
        asset_name="test_asset",
        api_key_env_var="USERPILOT_TEST_KEY",
    )


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("USERPILOT_TEST_KEY", "key-abc")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    kwargs = _base_kwargs()
    kwargs.update(overrides)
    component = mod.UserpilotIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline, component


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_default_resources_cover_all_three_lookups(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch)
    source = fake_pipeline.run_calls[0]
    assert set(source.resources) == {"flows", "user_properties", "company_properties"}


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    monkeypatch.setenv("USERPILOT_TEST_KEY", "key-abc")
    component = mod.UserpilotIngestionComponent(**_base_kwargs(), asset_shape="multi_asset")
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert keys == {"test_asset_flows", "test_asset_user_properties", "test_asset_company_properties"}


def test_default_region_is_us():
    component = mod.UserpilotIngestionComponent(**_base_kwargs())
    assert component._userpilot_base_url() == "https://appex.userpilot.io/api/v1/analytics/exports/lookups"


def test_eu_region_uses_eu_base_url():
    component = mod.UserpilotIngestionComponent(**_base_kwargs(), region="eu")
    assert component._userpilot_base_url() == "https://appex-eu.userpilot.io/api/v1/analytics/exports/lookups"


def test_resource_subset_selection(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch, resources="flows")
    source = fake_pipeline.run_calls[0]
    assert list(source.resources) == ["flows"]
