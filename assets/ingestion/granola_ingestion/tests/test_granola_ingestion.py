"""GranolaIngestionComponent: build_defs, rest_api_source config (cursor pagination,
the `resolve` fan-out from notes -> transcripts, folder_id filter), resource
validation, and destination resolution. Real HTTP call never made here --
rest_api_source is only built, then materialized against a faked
dlt.pipeline().run() that never iterates the resource generators -- same
convention as eclinicalworks_ingestion's tests.
"""
import os

import dagster as dg
import pytest

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(asset_name="test_asset", api_key_env_var="GRANOLA_API_KEY")
    kwargs.update(overrides)
    return kwargs


@pytest.fixture(autouse=True)
def _api_key_env(monkeypatch):
    monkeypatch.setenv("GRANOLA_API_KEY", "grn_fake_key")


def _materialize(monkeypatch, **overrides):
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = mod.GranolaIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="notes,transcripts")
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="notes,transcripts", asset_shape="multi_asset"))
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_notes" in keys and "test_asset_transcripts" in keys


def test_unknown_resource_raises_clear_error():
    with pytest.raises(ValueError, match="unrecognized resource"):
        mod.GranolaIngestionComponent(**_base_kwargs(resources="notes,not_a_real_resource"))


def test_empty_resources_raises_clear_error():
    with pytest.raises(ValueError, match="at least one resource"):
        mod.GranolaIngestionComponent(**_base_kwargs(resources=""))


def test_rest_api_config_uses_bearer_auth_and_base_url():
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="notes"))
    config = component._build_rest_api_config(["notes"], "fake-token")
    assert config["client"]["base_url"] == "https://public-api.granola.ai"
    assert config["client"]["auth"] == {"type": "bearer", "token": "fake-token"}


def test_notes_resource_uses_cursor_pagination_and_data_selector():
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="notes"))
    config = component._build_rest_api_config(["notes"], "fake-token")
    notes_ep = config["resources"][0]["endpoint"]
    assert notes_ep["path"] == "/v1/notes"
    assert notes_ep["data_selector"] == "notes"
    paginator = notes_ep["paginator"]
    assert str(paginator.cursor_path) == "cursor"
    assert paginator.cursor_param == "cursor"


def test_folder_id_filters_notes_resource():
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="notes", folder_id="fold_abc"))
    config = component._build_rest_api_config(["notes"], "fake-token")
    assert config["resources"][0]["endpoint"]["params"] == {"folder_id": "fold_abc"}


def test_no_folder_id_omits_params():
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="notes"))
    config = component._build_rest_api_config(["notes"], "fake-token")
    assert "params" not in config["resources"][0]["endpoint"]


def test_transcripts_resource_resolves_note_id_from_notes():
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="transcripts"))
    config = component._build_rest_api_config(["transcripts"], "fake-token")
    transcripts_resource = next(r for r in config["resources"] if r["name"] == "transcripts")
    assert transcripts_resource["endpoint"]["path"] == "/v1/notes/{note_id}/transcript"
    assert transcripts_resource["endpoint"]["params"]["note_id"] == {
        "type": "resolve", "resource": "notes", "field": "id",
    }


def test_selecting_transcripts_implicitly_includes_notes():
    """transcripts fans out over notes' own `id` field -- dlt needs notes' output to
    resolve the path param, so selecting only transcripts must still build notes too."""
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="transcripts"))
    config = component._build_rest_api_config(["transcripts"], "fake-token")
    names = [r["name"] for r in config["resources"]]
    assert names == ["notes", "transcripts"]


def test_notes_only_does_not_build_transcripts():
    component = mod.GranolaIngestionComponent(**_base_kwargs(resources="notes"))
    config = component._build_rest_api_config(["notes"], "fake-token")
    names = [r["name"] for r in config["resources"]]
    assert names == ["notes"]


def test_destination_defaults_to_duckdb():
    component = mod.GranolaIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_missing_api_key_env_var_raises_environment_error(monkeypatch):
    monkeypatch.delenv("GRANOLA_API_KEY", raising=False)
    fake_pipeline_box = install_fake_dlt(monkeypatch, mod)
    component = mod.GranolaIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="is not set"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    """The exact regression class fixed repo-wide this session -- 'fixed' must not
    raise KeyError('FIXED')."""
    fake_pipeline = _materialize(monkeypatch, retry_policy_max_retries=2, retry_policy_backoff="fixed")
    assert len(fake_pipeline.run_calls) == 1
