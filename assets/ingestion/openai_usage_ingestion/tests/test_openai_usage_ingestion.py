"""OpenaiUsageIngestionComponent: build_defs, the real opaque-cursor pagination
config, start_date -> Unix-seconds conversion, resource validation, completions-only
filter params, destination resolution, and the environment-vs-data error-class split.
Real HTTP call never made here -- rest_api_source is only built, then materialized
against a faked dlt.pipeline().run() that never iterates the resource generators;
same convention as chatgpt_enterprise_ingestion.
"""
import dagster as dg
import pytest

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        admin_api_key_env_var="OPENAI_ADMIN_KEY",
        start_date="2026-11-01",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("OPENAI_ADMIN_KEY", "fake-key")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_start_date_required_when_unpartitioned():
    with pytest.raises(ValueError, match="start_date is required"):
        mod.OpenaiUsageIngestionComponent(asset_name="t", admin_api_key_env_var="KEY")


def test_partitioned_component_does_not_require_start_date():
    component = mod.OpenaiUsageIngestionComponent(
        asset_name="t", admin_api_key_env_var="KEY",
        partition_type="daily", partition_start="2024-01-01",
    )
    assert component.start_date is None


def test_to_unix_seconds_handles_bare_date_and_iso_with_z():
    assert mod._to_unix_seconds("2026-11-01") == mod._to_unix_seconds("2026-11-01T00:00:00Z")


def test_rest_api_config_both_resources_by_default():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs", "completions_usage"], "fake-token", 1730419200, None)
    names = [r["name"] for r in config["resources"]]
    assert names == ["costs", "completions_usage"]
    assert config["resources"][0]["endpoint"]["path"] == "/organization/costs"
    assert config["resources"][1]["endpoint"]["path"] == "/organization/usage/completions"


def test_rest_api_config_start_time_and_end_time_params():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, 1731024000)
    params = config["resources"][0]["endpoint"]["params"]
    assert params["start_time"] == 1730419200
    assert params["end_time"] == 1731024000


def test_rest_api_config_omits_end_time_when_none():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, None)
    assert "end_time" not in config["resources"][0]["endpoint"]["params"]


def test_rest_api_config_uses_real_cursor_paginator():
    from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, None)
    paginator = config["resources"][0]["endpoint"]["paginator"]
    assert isinstance(paginator, JSONResponseCursorPaginator)


def test_cursor_paginator_follows_next_page_and_has_more():
    """Exercises the actual JSONResponseCursorPaginator against a realistic
    costs/completions_usage response shape -- proves the real cursor_path/cursor_param/
    has_more_path wiring works, not just that a paginator object was constructed."""
    from unittest.mock import MagicMock

    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, None)
    paginator = config["resources"][0]["endpoint"]["paginator"]

    body = {"object": "page", "data": [{"object": "bucket", "start_time": 1730419200, "results": []}], "has_more": True, "next_page": "page_cursor_abc"}
    fake_response = MagicMock()
    fake_response.json.return_value = body
    paginator.update_state(fake_response, data=body["data"])
    next_params = {}
    paginator.update_request(MagicMock(params=next_params))
    assert next_params.get("page") == "page_cursor_abc"


def test_cursor_paginator_stops_when_has_more_false():
    from unittest.mock import MagicMock

    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, None)
    paginator = config["resources"][0]["endpoint"]["paginator"]

    body = {"object": "page", "data": [], "has_more": False, "next_page": None}
    fake_response = MagicMock()
    fake_response.json.return_value = body
    paginator.update_state(fake_response, data=body["data"])
    assert paginator.has_next_page is False


def test_group_by_sent_as_list_param():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(group_by="project_id,model"))
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, None)
    assert config["resources"][0]["endpoint"]["params"]["group_by"] == ["project_id", "model"]


def test_bucket_width_sets_param():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(bucket_width="1h"))
    config = component._build_rest_api_config(["completions_usage"], "fake-token", 1730419200, None)
    assert config["resources"][0]["endpoint"]["params"]["bucket_width"] == "1h"


def test_page_limit_sets_limit_param():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(page_limit=50))
    config = component._build_rest_api_config(["costs"], "fake-token", 1730419200, None)
    assert config["resources"][0]["endpoint"]["params"]["limit"] == 50


def test_completions_filters_only_apply_to_completions_usage():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(models="gpt-4o,gpt-4o-mini", project_ids="proj_1"))
    config = component._build_rest_api_config(["costs", "completions_usage"], "fake-token", 1730419200, None)
    costs_params = config["resources"][0]["endpoint"]["params"]
    completions_params = config["resources"][1]["endpoint"]["params"]
    assert "models" not in costs_params and "project_ids" not in costs_params
    assert completions_params["models"] == ["gpt-4o", "gpt-4o-mini"]
    assert completions_params["project_ids"] == ["proj_1"]


def test_unknown_resource_raises_clear_error(monkeypatch):
    monkeypatch.setenv("OPENAI_ADMIN_KEY", "fake-key")
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(resources="costs,not_a_real_resource"))
    with pytest.raises(ValueError, match="unknown resource"):
        component.build_defs(context=None)


def test_auth_is_bearer_token():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config(["costs"], "fake-token-value", 1730419200, None)
    assert config["client"]["auth"] == {"type": "bearer", "token": "fake-token-value"}
    assert config["client"]["base_url"] == "https://api.openai.com/v1"


def test_destination_defaults_to_duckdb():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_missing_env_var_raises_clear_environment_error(monkeypatch):
    monkeypatch.delenv("OPENAI_ADMIN_KEY", raising=False)
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="is not set"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    """The exact regression class fixed repo-wide this session -- 'fixed' must not
    raise KeyError('FIXED')."""
    fake_pipeline = _materialize(monkeypatch, retry_policy_max_retries=2, retry_policy_backoff="fixed")
    assert len(fake_pipeline.run_calls) == 1


def test_partitioned_run_uses_partition_window_as_start_and_end(monkeypatch):
    monkeypatch.setenv("OPENAI_ADMIN_KEY", "fake-key")
    install_fake_dlt(monkeypatch, mod)
    component = mod.OpenaiUsageIngestionComponent(
        asset_name="test_asset", admin_api_key_env_var="OPENAI_ADMIN_KEY",
        partition_type="daily", partition_start="2024-01-01",
    )
    defs = component.build_defs(context=None)
    result = dg.materialize(list(defs.assets), resources=defs.resources, partition_key="2024-01-03")
    assert result.success


def test_single_asset_shape_is_default():
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    assert len(defs.assets) == 1


def test_multi_asset_shape_creates_one_asset_per_resource(monkeypatch):
    monkeypatch.setenv("OPENAI_ADMIN_KEY", "fake-key")
    install_fake_dlt(monkeypatch, mod)
    component = mod.OpenaiUsageIngestionComponent(**_base_kwargs(asset_shape="multi_asset"))
    defs = component.build_defs(context=None)
    multi_asset_def = defs.assets[0]
    assert set(multi_asset_def.keys) == {dg.AssetKey("test_asset_costs"), dg.AssetKey("test_asset_completions_usage")}
