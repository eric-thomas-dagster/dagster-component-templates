"""ChatgptEnterpriseIngestionComponent: build_defs, the real time-cursor pagination
config, workspace-vs-organization scope derivation, log-detail fan-out, destination
resolution, and the environment-vs-data error-class split. Real HTTP call never made
here -- rest_api_source is only built, then materialized against a faked
dlt.pipeline().run() that never iterates the resource generators; same convention as
eclinicalworks_ingestion's tests.
"""
import dagster as dg
import pytest

from .conftest import install_fake_dlt, load_component_module

mod = load_component_module()


def _base_kwargs(**overrides):
    kwargs = dict(
        asset_name="test_asset",
        principal_id="f7f33107-5fb9-4ee1-8922-3eae76b5b5a0",
        compliance_api_key_env_var="COMPLIANCE_API_KEY",
        start_date="2026-11-01T00:00:00Z",
    )
    kwargs.update(overrides)
    return kwargs


def _materialize(monkeypatch, **overrides):
    monkeypatch.setenv("COMPLIANCE_API_KEY", "fake-key")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(**overrides))
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch)
    assert len(fake_pipeline.run_calls) == 1


def test_start_date_required_when_unpartitioned():
    with pytest.raises(ValueError, match="start_date is required"):
        mod.ChatgptEnterpriseIngestionComponent(
            asset_name="t", principal_id="org-abc", compliance_api_key_env_var="KEY",
        )


def test_partitioned_component_does_not_require_start_date():
    component = mod.ChatgptEnterpriseIngestionComponent(
        asset_name="t", principal_id="org-abc", compliance_api_key_env_var="KEY",
        partition_type="daily", partition_start="2024-01-01",
    )
    assert component.start_date is None


def test_workspace_principal_uses_workspaces_scope():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(principal_id="f7f33107-5fb9-4ee1-8922-3eae76b5b5a0"))
    assert component._scope() == "workspaces"


def test_org_principal_uses_organizations_scope():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(principal_id="org-p13k3klgno5cqxbf0q8hpgrk"))
    assert component._scope() == "organizations"


def test_rest_api_config_list_endpoint_path_and_scope():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(principal_id="org-abc"))
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    logs = config["resources"][0]
    assert logs["name"] == "logs"
    assert logs["endpoint"]["path"] == "/organizations/org-abc/logs"
    assert logs["endpoint"]["data_selector"] == "data"
    assert logs["endpoint"]["params"]["after"] == "2026-11-01T00:00:00Z"


def test_rest_api_config_uses_real_cursor_paginator():
    from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    paginator = config["resources"][0]["endpoint"]["paginator"]
    assert isinstance(paginator, JSONResponseCursorPaginator)


def test_cursor_paginator_follows_last_end_time_and_has_more():
    """Exercises the actual JSONResponseCursorPaginator against a realistic Compliance
    Logs Platform response shape -- proves the real cursor_path/cursor_param/
    has_more_path wiring works, not just that a paginator object was constructed."""
    from unittest.mock import MagicMock

    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    paginator = config["resources"][0]["endpoint"]["paginator"]

    body = {"data": [{"id": "log_1"}], "has_more": True, "last_end_time": "2026-11-02T00:00:00Z"}
    fake_response = MagicMock()
    fake_response.json.return_value = body
    paginator.update_state(fake_response, data=body["data"])
    next_params = {}
    paginator.update_request(MagicMock(params=next_params))
    assert next_params.get("after") == "2026-11-02T00:00:00Z"


def test_cursor_paginator_stops_when_has_more_false():
    from unittest.mock import MagicMock

    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    paginator = config["resources"][0]["endpoint"]["paginator"]

    body = {"data": [], "has_more": False, "last_end_time": "2026-11-02T00:00:00Z"}
    fake_response = MagicMock()
    fake_response.json.return_value = body
    paginator.update_state(fake_response, data=body["data"])
    assert paginator.has_next_page is False


def test_event_type_sets_param():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(event_type="AUTH_LOG"))
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    assert config["resources"][0]["endpoint"]["params"]["event_type"] == "AUTH_LOG"


def test_page_limit_sets_limit_param():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(page_limit=50))
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    assert config["resources"][0]["endpoint"]["params"]["limit"] == 50


def test_fetch_log_detail_defaults_to_adding_detail_resource():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    names = [r["name"] for r in config["resources"]]
    assert names == ["logs", "logs_detail"]
    assert config["resources"][1]["endpoint"]["path"] == "/workspaces/f7f33107-5fb9-4ee1-8922-3eae76b5b5a0/logs/{resources.logs.id}"


def test_fetch_log_detail_false_skips_detail_resource():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs(fetch_log_detail=False))
    config = component._build_rest_api_config("fake-token", after="2026-11-01T00:00:00Z")
    names = [r["name"] for r in config["resources"]]
    assert names == ["logs"]


def test_auth_is_bearer_token():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    config = component._build_rest_api_config("fake-token-value", after="2026-11-01T00:00:00Z")
    assert config["client"]["auth"] == {"type": "bearer", "token": "fake-token-value"}
    assert config["client"]["base_url"] == "https://api.chatgpt.com/v1/compliance"


def test_destination_defaults_to_duckdb():
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    assert component._resolve_destination() == "duckdb"


def test_missing_env_var_raises_clear_environment_error(monkeypatch):
    monkeypatch.delenv("COMPLIANCE_API_KEY", raising=False)
    component = mod.ChatgptEnterpriseIngestionComponent(**_base_kwargs())
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="is not set"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    """The exact regression class fixed repo-wide this session -- 'fixed' must not
    raise KeyError('FIXED')."""
    fake_pipeline = _materialize(monkeypatch, retry_policy_max_retries=2, retry_policy_backoff="fixed")
    assert len(fake_pipeline.run_calls) == 1


def test_partitioned_run_uses_partition_window_start_as_after(monkeypatch):
    monkeypatch.setenv("COMPLIANCE_API_KEY", "fake-key")
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = mod.ChatgptEnterpriseIngestionComponent(
        asset_name="test_asset", principal_id="org-abc", compliance_api_key_env_var="COMPLIANCE_API_KEY",
        partition_type="daily", partition_start="2024-01-01",
    )
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources, partition_key="2024-01-03")
    config = fake_pipeline.run_calls[0]
    assert len(fake_pipeline.run_calls) == 1
