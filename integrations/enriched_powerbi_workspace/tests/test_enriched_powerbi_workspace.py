"""Real tests for EnrichedPowerBIWorkspaceComponent -- wraps the native
`dagster_powerbi.PowerBIWorkspaceComponent` (confirmed via direct source read
to have NO observation sensor) plus a real refresh-history polling sensor.

Mocks only the unavoidable HTTP calls to Power BI's REST API (via
`requests.get`/`requests.post`) and the native package's own `build_defs`
(its internal state-management plumbing is out of scope here -- we're
testing OUR wrapping/merging logic and the sensor, both real). Everything
else runs for real.
"""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
EnrichedPowerBIWorkspaceComponent = mod.EnrichedPowerBIWorkspaceComponent


class _FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 300:
            raise RuntimeError(f"status={self.status_code}")

    def json(self):
        return self._payload


def _component(**overrides):
    attrs = dict(workspace_id="ws-1", token_env_var="POWERBI_TOKEN")
    attrs.update(overrides)
    return EnrichedPowerBIWorkspaceComponent(**attrs)


# --------------------------------------------------------------------------
# Credential resolution
# --------------------------------------------------------------------------


def test_build_powerbi_credentials_requires_token_or_service_principal():
    with pytest.raises(ValueError, match="token_env_var"):
        mod._build_powerbi_credentials(
            token_env_var=None, client_id_env_var=None,
            client_secret_env_var=None, tenant_id_env_var=None,
        )


def test_build_powerbi_credentials_direct_token(monkeypatch):
    monkeypatch.setenv("POWERBI_TOKEN", "abc123")
    from dagster_powerbi import PowerBIToken
    creds = mod._build_powerbi_credentials(
        token_env_var="POWERBI_TOKEN", client_id_env_var=None,
        client_secret_env_var=None, tenant_id_env_var=None,
    )
    assert isinstance(creds, PowerBIToken)
    assert creds.api_token == "abc123"


def test_get_powerbi_api_token_service_principal_calls_login_endpoint(monkeypatch):
    monkeypatch.setenv("POWERBI_CLIENT_ID", "cid")
    monkeypatch.setenv("POWERBI_CLIENT_SECRET", "secret")
    monkeypatch.setenv("POWERBI_TENANT_ID", "tenant")

    calls = []

    def _fake_post(url, headers, data, allow_redirects, timeout):
        calls.append(url)
        return _FakeResponse({"access_token": "sp-token"})

    import requests
    monkeypatch.setattr(requests, "post", _fake_post)

    token = mod._get_powerbi_api_token(
        token_env_var=None, client_id_env_var="POWERBI_CLIENT_ID",
        client_secret_env_var="POWERBI_CLIENT_SECRET", tenant_id_env_var="POWERBI_TENANT_ID",
    )
    assert token == "sp-token"
    assert calls == ["https://login.microsoftonline.com/tenant/oauth2/token"]


# --------------------------------------------------------------------------
# Refresh-history fetch
# --------------------------------------------------------------------------


def test_fetch_refresh_history_calls_the_real_endpoint(monkeypatch):
    seen = {}

    def _fake_get(url, headers, params, timeout):
        seen["url"] = url
        seen["headers"] = headers
        seen["params"] = params
        return _FakeResponse({"value": [{"status": "Completed"}]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    out = mod._fetch_refresh_history(workspace_id="ws-1", dataset_id="ds-1", api_token="tok", top=10)

    assert seen["url"] == "https://api.powerbi.com/v1.0/myorg/groups/ws-1/datasets/ds-1/refreshes"
    assert seen["headers"]["Authorization"] == "Bearer tok"
    assert seen["params"] == {"$top": 10}
    assert out == [{"status": "Completed"}]


# --------------------------------------------------------------------------
# Collecting refreshable semantic models from the wrapped component's output
# --------------------------------------------------------------------------


def _refreshable_semantic_model_asset(key_path, dataset_id):
    spec = dg.AssetSpec(
        key=dg.AssetKey(key_path),
        tags={"dagster-powerbi/asset_type": "semantic_model"},
        metadata={"dagster-powerbi/id": dataset_id},
    )

    @dg.multi_asset(specs=[spec], name="_".join(key_path))
    def _asset_fn(context):
        pass

    return _asset_fn


def test_collect_refreshable_semantic_models_picks_up_tagged_assets():
    refreshable = _refreshable_semantic_model_asset(["semantic_model_sales"], "ds-123")
    not_semantic = dg.AssetSpec(key=dg.AssetKey(["report_sales"]), tags={"dagster-powerbi/asset_type": "report"})

    inner_defs = dg.Definitions(assets=[refreshable, not_semantic])
    out = mod._collect_refreshable_semantic_models(inner_defs)

    assert out == {"semantic_model_sales": "ds-123"}


def test_collect_refreshable_semantic_models_empty_when_none_tagged():
    not_semantic = dg.AssetSpec(key=dg.AssetKey(["report_sales"]), tags={"dagster-powerbi/asset_type": "report"})
    inner_defs = dg.Definitions(assets=[not_semantic])
    assert mod._collect_refreshable_semantic_models(inner_defs) == {}


# --------------------------------------------------------------------------
# build_defs wiring -- merges the native component's own Definitions with
# our sensor. The native component's own build_defs (internal state-refresh
# plumbing) is monkeypatched to a canned Definitions -- that machinery
# belongs to dagster_powerbi, not to what we're testing here.
# --------------------------------------------------------------------------


def test_build_defs_passes_through_native_assets_unchanged(monkeypatch):
    from dagster_powerbi import PowerBIWorkspaceComponent

    canned = dg.Definitions(assets=[_refreshable_semantic_model_asset(["semantic_model_sales"], "ds-1")])
    monkeypatch.setattr(PowerBIWorkspaceComponent, "build_defs", lambda self, context: canned)
    monkeypatch.setenv("POWERBI_TOKEN", "tok")

    comp = _component()
    defs = comp.build_defs(None)

    assert len(list(defs.assets or [])) == 1
    assert not list(defs.sensors or [])


def test_build_defs_adds_sensor_when_polling_sensor_true(monkeypatch):
    from dagster_powerbi import PowerBIWorkspaceComponent

    canned = dg.Definitions(assets=[_refreshable_semantic_model_asset(["semantic_model_sales"], "ds-1")])
    monkeypatch.setattr(PowerBIWorkspaceComponent, "build_defs", lambda self, context: canned)
    monkeypatch.setenv("POWERBI_TOKEN", "tok")

    comp = _component(polling_sensor=True)
    defs = comp.build_defs(None)

    sensors = list(defs.sensors or [])
    assert len(sensors) == 1
    assert sensors[0].name == "powerbi_refresh_observer"


def test_build_defs_raises_clearly_without_credentials():
    comp = _component(token_env_var=None)
    with pytest.raises(ValueError, match="token_env_var"):
        comp.build_defs(None)


def test_build_defs_does_not_crash_when_env_var_unset_at_build_time(monkeypatch):
    """L1 manifest validation only exercises build_defs -- it must not require
    a real credential value to be present, matching fabric_workspace's
    FabricResource (never raises for a missing credential either)."""
    from dagster_powerbi import PowerBIWorkspaceComponent

    monkeypatch.delenv("POWERBI_TOKEN", raising=False)
    canned = dg.Definitions(assets=[_refreshable_semantic_model_asset(["semantic_model_sales"], "ds-1")])
    monkeypatch.setattr(PowerBIWorkspaceComponent, "build_defs", lambda self, context: canned)

    comp = _component()
    defs = comp.build_defs(None)
    assert len(list(defs.assets or [])) == 1


# --------------------------------------------------------------------------
# The observation sensor itself
# --------------------------------------------------------------------------


def _sensor_for(dataset_ids_by_asset_key, monkeypatch, **overrides):
    monkeypatch.setenv("POWERBI_TOKEN", "tok")
    comp = _component(**overrides)
    return comp._build_observation_sensor(dataset_ids_by_asset_key)


def test_sensor_skips_entirely_when_no_refreshable_models(monkeypatch):
    sensor_def = _sensor_for({}, monkeypatch)
    result = sensor_def(dg.build_sensor_context())
    assert result.asset_events == []
    assert "No refreshable" in str(result.skip_reason)


def test_sensor_first_tick_sets_watermark_without_emitting_by_default(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Completed", "refreshType": "Scheduled", "requestId": "r1",
             "startTime": "2026-11-01T00:00:00Z", "endTime": "2026-11-01T00:01:00Z"},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for({"semantic_model_sales": "ds-1"}, monkeypatch)
    result = sensor_def(dg.build_sensor_context(cursor=None))

    assert result.asset_events == []
    assert json.loads(result.cursor) == {"ds-1": "2026-11-01T00:00:00Z"}


def test_sensor_emits_for_new_completed_refresh_after_first_tick(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Completed", "refreshType": "Scheduled", "requestId": "r2",
             "startTime": "2026-11-02T00:00:00Z", "endTime": "2026-11-02T00:01:00Z"},
            {"status": "Completed", "refreshType": "Scheduled", "requestId": "r1",
             "startTime": "2026-11-01T00:00:00Z", "endTime": "2026-11-01T00:01:00Z"},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for({"semantic_model_sales": "ds-1"}, monkeypatch)
    cursor = json.dumps({"ds-1": "2026-11-01T00:00:00Z"})
    result = sensor_def(dg.build_sensor_context(cursor=cursor))

    assert len(result.asset_events) == 1
    event = result.asset_events[0]
    assert event.asset_key == dg.AssetKey(["semantic_model_sales"])
    assert event.metadata["request_id"].value == "r2"
    assert event.metadata["refresh_type"].value == "Scheduled"
    assert json.loads(result.cursor) == {"ds-1": "2026-11-02T00:00:00Z"}


def test_sensor_does_not_exclude_via_api_by_default(monkeypatch):
    """Documented, verified behavior: Power BI's docs don't support treating
    refreshType=ViaApi as proof Dagster triggered it, so nothing is excluded
    by default."""
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Completed", "refreshType": "ViaApi", "requestId": "r2",
             "startTime": "2026-11-02T00:00:00Z", "endTime": "2026-11-02T00:01:00Z"},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for({"semantic_model_sales": "ds-1"}, monkeypatch)
    cursor = json.dumps({"ds-1": "2026-11-01T00:00:00Z"})
    result = sensor_def(dg.build_sensor_context(cursor=cursor))

    assert len(result.asset_events) == 1
    assert result.asset_events[0].metadata["refresh_type"].value == "ViaApi"


def test_sensor_honors_explicit_exclude_refresh_types(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Completed", "refreshType": "ViaApi", "requestId": "r2",
             "startTime": "2026-11-02T00:00:00Z", "endTime": "2026-11-02T00:01:00Z"},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for(
        {"semantic_model_sales": "ds-1"}, monkeypatch, exclude_refresh_types=["ViaApi"],
    )
    cursor = json.dumps({"ds-1": "2026-11-01T00:00:00Z"})
    result = sensor_def(dg.build_sensor_context(cursor=cursor))

    assert result.asset_events == []
    # Watermark still advances even though the refresh was excluded from emission.
    assert json.loads(result.cursor) == {"ds-1": "2026-11-02T00:00:00Z"}


def test_sensor_does_not_reemit_already_seen_refresh(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Completed", "refreshType": "Scheduled", "requestId": "r1",
             "startTime": "2026-11-01T00:00:00Z", "endTime": "2026-11-01T00:01:00Z"},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for({"semantic_model_sales": "ds-1"}, monkeypatch)
    cursor = json.dumps({"ds-1": "2026-11-01T00:00:00Z"})
    result = sensor_def(dg.build_sensor_context(cursor=cursor))

    assert result.asset_events == []
    assert json.loads(result.cursor) == {"ds-1": "2026-11-01T00:00:00Z"}


def test_sensor_ignores_in_progress_refreshes(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Unknown", "refreshType": "Scheduled", "requestId": "r2",
             "startTime": "2026-11-02T00:00:00Z", "endTime": ""},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for({"semantic_model_sales": "ds-1"}, monkeypatch)
    cursor = json.dumps({"ds-1": "2026-11-01T00:00:00Z"})
    result = sensor_def(dg.build_sensor_context(cursor=cursor))

    assert result.asset_events == []
    assert json.loads(result.cursor) == {"ds-1": "2026-11-01T00:00:00Z"}


def test_sensor_process_backlog_on_first_run_true_emits_history(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        return _FakeResponse({"value": [
            {"status": "Completed", "refreshType": "Scheduled", "requestId": "r1",
             "startTime": "2026-11-01T00:00:00Z", "endTime": "2026-11-01T00:01:00Z"},
        ]})

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for(
        {"semantic_model_sales": "ds-1"}, monkeypatch, process_backlog_on_first_run=True,
    )
    result = sensor_def(dg.build_sensor_context(cursor=None))

    assert len(result.asset_events) == 1
    assert json.loads(result.cursor) == {"ds-1": "2026-11-01T00:00:00Z"}


def test_sensor_continues_past_a_failed_fetch_for_one_dataset(monkeypatch):
    def _fake_get(url, headers, params, timeout):
        raise RuntimeError("network error")

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    sensor_def = _sensor_for({"semantic_model_sales": "ds-1"}, monkeypatch)
    result = sensor_def(dg.build_sensor_context(cursor=None))

    assert result.asset_events == []
    assert json.loads(result.cursor) == {}
