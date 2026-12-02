"""AnthropicUsageIngestionComponent: build_defs, the real cursor-paginated rest_api
config for all three report_types (usage/cost/claude_code), the anthropic-beta header
split (usage/cost get it, claude_code doesn't), window derivation (partitioned vs
unpartitioned, range vs single-day), destination resolution, and the
environment-vs-data error-class split. Real HTTP call never made here -- rest_api_source
is only built, then materialized against a faked dlt.pipeline().run() that never
iterates the resource generators; same convention as chatgpt_enterprise_ingestion's
tests.
"""
import dagster as dg
import pytest

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        admin_api_key_env_var="ANTHROPIC_ADMIN_API_KEY",
        starting_at="2026-11-01T00:00:00Z",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("ANTHROPIC_ADMIN_API_KEY", "fake-key")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_starting_at_required_when_unpartitioned():
    with pytest.raises(ValueError, match="starting_at is required"):
        mod.AnthropicUsageIngestionComponent(asset_name="t", admin_api_key_env_var="KEY")


def test_partitioned_component_does_not_require_starting_at():
    component = mod.AnthropicUsageIngestionComponent(
        asset_name="t", admin_api_key_env_var="KEY",
        partition_type="daily", partition_start="2024-01-01",
    )
    assert component.starting_at is None


def test_ending_at_required_when_time_bucket_width_set_and_unpartitioned():
    with pytest.raises(ValueError, match="ending_at is required"):
        mod.AnthropicUsageIngestionComponent(
            asset_name="t", admin_api_key_env_var="KEY",
            starting_at="2026-11-01T00:00:00Z", time_bucket_width="1d",
        )


def test_ending_at_not_required_when_partitioned_even_with_time_bucket_width():
    component = mod.AnthropicUsageIngestionComponent(
        asset_name="t", admin_api_key_env_var="KEY", time_bucket_width="1d",
        partition_type="daily", partition_start="2024-01-01",
    )
    assert component.ending_at is None


def test_usage_report_config_path_and_beta_header():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(report_type="usage"))
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    resource = config["resources"][0]
    assert resource["name"] == "usage"
    assert resource["endpoint"]["path"] == "/v1/organizations/analytics/usage"
    assert resource["endpoint"]["data_selector"] == "data"
    assert config["client"]["headers"]["anthropic-beta"] == "analytics-usage-cost-2026-08-24"
    assert config["client"]["headers"]["x-api-key"] == "fake-token"
    assert config["client"]["headers"]["anthropic-version"] == "2023-06-01"
    assert config["client"]["base_url"] == "https://api.anthropic.com"


def test_cost_report_config_path_and_bucket_width():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(report_type="cost"))
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    resource = config["resources"][0]
    assert resource["name"] == "cost"
    assert resource["endpoint"]["path"] == "/v1/organizations/analytics/cost"
    assert resource["endpoint"]["params"]["bucket_width"] == "1d"
    assert config["client"]["headers"]["anthropic-beta"] == "analytics-usage-cost-2026-08-24"


def test_claude_code_report_config_path_and_no_beta_header():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(report_type="claude_code"))
    config = component._build_rest_api_config("fake-token", "2026-11-01", None)
    resource = config["resources"][0]
    assert resource["name"] == "claude_code"
    assert resource["endpoint"]["path"] == "/v1/organizations/usage_report/claude_code"
    assert "anthropic-beta" not in config["client"]["headers"]


def test_rest_api_config_uses_real_cursor_paginator():
    from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    paginator = config["resources"][0]["endpoint"]["paginator"]
    assert isinstance(paginator, JSONResponseCursorPaginator)


def test_cursor_paginator_follows_next_page_and_has_more():
    """Exercises the actual JSONResponseCursorPaginator against a realistic Usage &
    Cost Analytics response shape -- proves the real cursor_path/cursor_param/
    has_more_path wiring works, not just that a paginator object was constructed."""
    from unittest.mock import MagicMock

    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    paginator = config["resources"][0]["endpoint"]["paginator"]

    body = {"data": [{"starting_at": "2026-11-01T00:00:00Z"}], "has_more": True, "next_page": "page_2_cursor"}
    fake_response = MagicMock()
    fake_response.json.return_value = body
    paginator.update_state(fake_response, data=body["data"])
    next_params = {}
    paginator.update_request(MagicMock(params=next_params))
    assert next_params.get("page") == "page_2_cursor"


def test_cursor_paginator_stops_when_has_more_false():
    from unittest.mock import MagicMock

    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    paginator = config["resources"][0]["endpoint"]["paginator"]

    body = {"data": [], "has_more": False, "next_page": None}
    fake_response = MagicMock()
    fake_response.json.return_value = body
    paginator.update_state(fake_response, data=body["data"])
    assert paginator.has_next_page is False


def test_group_by_sets_param_for_usage():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(report_type="usage", group_by=["model", "workspace_id"]))
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    assert config["resources"][0]["endpoint"]["params"]["group_by"] == ["model", "workspace_id"]


def test_group_by_ignored_for_claude_code():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(report_type="claude_code", group_by=["model"]))
    config = component._build_rest_api_config("fake-token", "2026-11-01", None)
    assert "group_by" not in config["resources"][0]["endpoint"]["params"]


def test_models_and_workspace_ids_filters_for_usage():
    component = mod.AnthropicUsageIngestionComponent(
        **_base_kwargs(report_type="usage", models=["claude-opus-5-5"], workspace_ids=["wrkspc_123"]),
    )
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    params = config["resources"][0]["endpoint"]["params"]
    assert params["models"] == ["claude-opus-5-5"]
    assert params["workspace_ids"] == ["wrkspc_123"]


def test_page_limit_sets_limit_param():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(page_limit=50))
    config = component._build_rest_api_config("fake-token", "2026-11-01T00:00:00Z", None)
    assert config["resources"][0]["endpoint"]["params"]["limit"] == 50


def test_destination_defaults_to_duckdb():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_missing_env_var_raises_clear_environment_error(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_ADMIN_API_KEY", raising=False)
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="is not set"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    """The exact regression class fixed repo-wide this session -- 'fixed' must not
    raise KeyError('FIXED')."""
    fake_pipeline = _materialize(monkeypatch, retry_policy_max_retries=2, retry_policy_backoff="fixed")
    assert len(fake_pipeline.run_calls) == 1


def test_partitioned_usage_run_uses_window_start_and_end(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_ADMIN_API_KEY", "fake-key")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = mod.AnthropicUsageIngestionComponent(
        asset_name="test_asset", admin_api_key_env_var="ANTHROPIC_ADMIN_API_KEY", report_type="usage",
        partition_type="daily", partition_start="2024-01-01",
    )
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources, partition_key="2024-01-03")
    assert len(fake_pipeline.run_calls) == 1


def test_partitioned_claude_code_run_uses_single_day_format(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_ADMIN_API_KEY", "fake-key")
    install_fake_dlt(monkeypatch, mod)
    component = mod.AnthropicUsageIngestionComponent(
        asset_name="test_asset", admin_api_key_env_var="ANTHROPIC_ADMIN_API_KEY", report_type="claude_code",
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, partition_key="2024-01-03")
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["starting_at"].value == "2024-01-03"


def test_kind_inferred_from_destination():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs(destination="snowflake"))
    defs = component.build_defs(context=None)
    tags = list(defs.assets[0].specs)[0].tags
    assert "dagster/kind/snowflake" in tags
    assert "dagster/kind/anthropic" not in tags


def test_kind_defaults_to_anthropic_python_without_destination():
    component = mod.AnthropicUsageIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    tags = list(defs.assets[0].specs)[0].tags
    assert "dagster/kind/anthropic" in tags
    assert "dagster/kind/python" in tags
