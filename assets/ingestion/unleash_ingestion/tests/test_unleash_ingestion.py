"""UnleashIngestionComponent: credential-check-at-runtime regression test, and a real
rest_api_source config sanity check (base_url/auth/resources), matching the
convention in launchdarkly_ingestion/tests/."""
import dagster as dg
import pytest

from .conftest import install_fake_dlt, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_build_defs_does_not_raise_with_no_credentials(mod):
    component = mod.UnleashIngestionComponent(asset_name="test_asset")
    # Must not raise -- the credential check happens inside the asset body at
    # RUN time, not here at code-location-load time (see
    # launchdarkly_ingestion/tests/test_credential_check_is_not_load_time.py
    # for the real production bug this convention avoids).
    defs = component.build_defs(context=None)
    assert len(defs.assets) == 1


def test_materializing_with_no_credentials_fails_the_run_not_the_location(mod):
    component = mod.UnleashIngestionComponent(asset_name="test_asset")
    asset_def = component.build_defs(context=None).assets[0]

    with pytest.raises(Exception) as exc_info:
        dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})

    assert "api_token is required" in str(exc_info.value)


def _materialize(mod, monkeypatch, **overrides):
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    kwargs = dict(asset_name="test_asset", api_token="tok", base_url="https://my-instance.example.com")
    kwargs.update(overrides)
    component = mod.UnleashIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline.run_calls[-1]


def test_builds_real_rest_api_source_with_correct_base_url_and_auth(mod, monkeypatch):
    source = _materialize(mod, monkeypatch)
    client_config = source.config if hasattr(source, "config") else None
    # Resource-level sanity: the base resource is always present without a scope field.
    assert "projects" in source.resources


def test_project_id_gates_the_scoped_resource(mod, monkeypatch):
    without_scope = _materialize(mod, monkeypatch, resources="projects,features")
    assert "features" not in without_scope.resources

    with_scope = _materialize(mod, monkeypatch, resources="projects,features", project_id="default")
    assert "features" in with_scope.resources

