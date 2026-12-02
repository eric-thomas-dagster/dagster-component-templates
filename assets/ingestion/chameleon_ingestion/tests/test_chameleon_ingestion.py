"""ChameleonIngestionComponent: build_defs and resource selection. Real HTTP call
never made -- rest_api_source is only built, then materialized against a faked
dlt.pipeline().run() that never iterates the resource generators, same convention
as eclinicalworks_ingestion's tests."""
import dagster as dg

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs():
    return dict(
        asset_name="test_asset",
        api_secret_env_var="CHAMELEON_TEST_SECRET",
    )


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("CHAMELEON_TEST_SECRET", "secret-xyz")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    kwargs = _base_kwargs()
    kwargs.update(overrides)
    component = mod.ChameleonIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline, component


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_default_resources_cover_all_three(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch)
    source = fake_pipeline.run_calls[0]
    assert set(source.resources) == {"profiles", "companies", "tours"}


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    monkeypatch.setenv("CHAMELEON_TEST_SECRET", "secret-xyz")
    component = mod.ChameleonIngestionComponent(**_base_kwargs(), asset_shape="multi_asset")
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert keys == {"test_asset_profiles", "test_asset_companies", "test_asset_tours"}


def test_resource_subset_selection(monkeypatch):
    fake_pipeline, _ = _materialize(monkeypatch, resources="tours")
    source = fake_pipeline.run_calls[0]
    assert list(source.resources) == ["tours"]
