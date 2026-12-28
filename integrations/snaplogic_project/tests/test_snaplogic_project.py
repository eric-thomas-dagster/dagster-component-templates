"""Real, committed tests for SnapLogicProjectComponent.

Mocks only the unavoidable `requests` HTTP call (for the non-demo_mode
paths); demo_mode's own simulation is exercised directly since it's real
business logic, not a mock.
"""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
SnapLogicProjectComponent = mod.SnapLogicProjectComponent


def _comp(**kwargs):
    kwargs.setdefault("org", "acme")
    kwargs.setdefault(
        "tasks",
        [{"name": "Workday_To_Fabric_Load", "invoke_url": "https://elastic.snaplogic.com/x"}],
    )
    return SnapLogicProjectComponent(**kwargs)


def _asset_by_name(defs: dg.Definitions, name: str) -> dg.AssetsDefinition:
    for a in defs.assets:
        if isinstance(a, dg.AssetsDefinition) and name in {k.path[-1] for k in a.keys}:
            return a
    raise AssertionError(f"no asset named {name!r} in {list(defs.assets)}")


def test_sanitize_identifier():
    assert mod._sanitize_identifier("Workday_To_Fabric_Load") == "Workday_To_Fabric_Load"
    assert mod._sanitize_identifier("Workday-To Fabric.Load") == "Workday_To_Fabric_Load"
    assert mod._sanitize_identifier("123abc") == "t_123abc"


def test_auth_headers_basic():
    headers = mod._auth_headers("basic", "a@b.com", "secret", "")
    assert headers["Authorization"].startswith("Basic ")
    import base64
    decoded = base64.b64decode(headers["Authorization"].split(" ", 1)[1]).decode()
    assert decoded == "a@b.com:secret"


def test_auth_headers_basic_missing_creds_raises():
    with pytest.raises(ValueError, match="auth_mode=basic"):
        mod._auth_headers("basic", "", "", "")


def test_auth_headers_jwt():
    headers = mod._auth_headers("jwt", "", "", "my-token")
    assert headers["Authorization"] == "Bearer Token my-token"


def test_auth_headers_jwt_missing_token_raises():
    with pytest.raises(ValueError, match="auth_mode=jwt"):
        mod._auth_headers("jwt", "", "", "")


def test_sync_mode_demo_materializes_and_records_response():
    comp = _comp(default_execution_mode="sync")
    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset])
    assert result.success
    mats = result.asset_materializations_for_node("snaplogic__Workday_To_Fabric_Load")
    md = mats[0].metadata
    assert md["snaplogic/execution_mode"].value == "sync"
    response = json.loads(md["snaplogic/invoke_response"].value) if isinstance(md["snaplogic/invoke_response"].value, str) else md["snaplogic/invoke_response"].value
    assert response["http_status_code"] == 200


def test_poll_mode_demo_reaches_completed_state():
    comp = _comp(default_execution_mode="poll")
    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset])
    assert result.success
    mats = result.asset_materializations_for_node("snaplogic__Workday_To_Fabric_Load")
    md = mats[0].metadata
    assert md["snaplogic/final_state"].value == "Completed"
    assert md["snaplogic/run_id"].value.startswith("demo-run-")


def test_poll_mode_non_success_raises_failure(monkeypatch):
    comp = _comp(default_execution_mode="poll")

    def _fake_query_runtime(*args, **kwargs):
        return [{
            "id": "run-1", "label": "Workday_To_Fabric_Load", "state": "Failed",
            "create_time": 99999999999999, "invoker": "triggered",
        }]

    monkeypatch.setattr(mod, "_query_runtime", _fake_query_runtime)
    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset], raise_on_error=False)
    assert not result.success


def test_invoke_non_2xx_raises_failure(monkeypatch):
    comp = _comp(demo_mode=False, email_env_var="SL_EMAIL", password_env_var="SL_PASS")
    monkeypatch.setenv("SL_EMAIL", "a@b.com")
    monkeypatch.setenv("SL_PASS", "secret")

    class _FakeResp:
        status_code = 500
        text = "boom"

    def _fake_request(method, url, **kwargs):
        return _FakeResp()

    import requests
    monkeypatch.setattr(requests, "request", _fake_request)

    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset], raise_on_error=False)
    assert not result.success


def test_invoke_real_success_path(monkeypatch):
    comp = _comp(demo_mode=False, email_env_var="SL_EMAIL", password_env_var="SL_PASS", default_execution_mode="sync")
    monkeypatch.setenv("SL_EMAIL", "a@b.com")
    monkeypatch.setenv("SL_PASS", "secret")

    class _FakeResp:
        status_code = 200
        text = '{"msg": "Started Ok", "http_status_code": 200}'

        def json(self):
            return {"msg": "Started Ok", "http_status_code": 200}

    captured = {}

    def _fake_request(method, url, **kwargs):
        captured["method"] = method
        captured["url"] = url
        captured["kwargs"] = kwargs
        return _FakeResp()

    import requests
    monkeypatch.setattr(requests, "request", _fake_request)

    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset])
    assert result.success
    assert captured["method"] == "GET"
    assert captured["url"] == "https://elastic.snaplogic.com/x"


def test_task_asset_name_override_and_deps():
    comp = _comp(
        tasks=[{
            "name": "Concur Load",
            "invoke_url": "https://x/y",
            "asset_name": "concur_load",
            "deps": ["raw/concur_staging"],
        }],
    )
    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "concur_load")
    assert asset.asset_deps[dg.AssetKey(["snaplogic", "concur_load"])] == {dg.AssetKey(["raw", "concur_staging"])}


def test_sensor_emits_observation_and_advances_cursor():
    comp = _comp(polling_sensor=True)
    defs = comp.build_defs(None)
    assert defs.sensors
    sensor_def = next(iter(defs.sensors))

    ctx = dg.build_sensor_context()
    result = sensor_def(ctx)
    assert len(result.asset_events) == 1
    obs = result.asset_events[0]
    assert obs.asset_key == dg.AssetKey(["snaplogic", "Workday_To_Fabric_Load"])
    assert obs.metadata["snaplogic/state"].value == "Completed"
    cursor = json.loads(result.cursor)
    assert cursor["Workday_To_Fabric_Load"] > 0


def test_freshness_check_passes_in_demo_mode():
    comp = _comp(freshness_lag_threshold_seconds=600)
    defs = comp.build_defs(None)
    assert defs.asset_checks
    check_def = next(iter(defs.asset_checks))
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset, check_def])
    assert result.success
    check_results = result.get_asset_check_evaluations()
    assert any(r.passed for r in check_results)


def test_invalid_execution_mode_raises():
    comp = _comp(default_execution_mode="bogus")
    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    result = dg.materialize([asset], raise_on_error=False)
    assert not result.success


# --------------------------------------------------------------------------
# validate_against_catalog -- GET /api/1/rest/public/catalog/{org}/tasks
# --------------------------------------------------------------------------


def test_catalog_demo_mode_happy_path_surfaces_metadata():
    comp = _comp(validate_against_catalog=True)
    defs = comp.build_defs(None)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    key = dg.AssetKey(["snaplogic", "Workday_To_Fabric_Load"])
    md = asset.get_asset_spec(key).metadata
    assert md["snaplogic/catalog_validated"] is True
    assert md["snaplogic/catalog_last_run_status"] == "Completed (demo)"


def test_catalog_task_not_found_warns_not_crashes(monkeypatch, caplog):
    comp = _comp(validate_against_catalog=True)

    def _fake_query_catalog(*args, **kwargs):
        return []  # catalog is empty -- declared task isn't in it

    monkeypatch.setattr(mod, "_query_catalog", _fake_query_catalog)
    with caplog.at_level("WARNING"):
        defs = comp.build_defs(None)  # must not raise
    assert any("not found in SnapLogic's catalog" in r.getMessage() for r in caplog.records)
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    key = dg.AssetKey(["snaplogic", "Workday_To_Fabric_Load"])
    assert "snaplogic/catalog_validated" not in asset.get_asset_spec(key).metadata


def test_catalog_disabled_and_wrong_type_warn(monkeypatch, caplog):
    comp = _comp(validate_against_catalog=True)

    def _fake_query_catalog(*args, **kwargs):
        return [{
            "name": "Workday_To_Fabric_Load", "path": "", "type": "scheduled",
            "enabled": False, "schedule": None, "last_run_status": "Failed",
            "last_run_date": "2026-01-01T00:00:00Z",
        }]

    monkeypatch.setattr(mod, "_query_catalog", _fake_query_catalog)
    with caplog.at_level("WARNING"):
        defs = comp.build_defs(None)
    messages = " ".join(r.getMessage() for r in caplog.records)
    assert "not 'triggered'" in messages
    assert "marked disabled" in messages
    asset = _asset_by_name(defs, "Workday_To_Fabric_Load")
    key = dg.AssetKey(["snaplogic", "Workday_To_Fabric_Load"])
    assert asset.get_asset_spec(key).metadata["snaplogic/catalog_last_run_status"] == "Failed"


def test_catalog_403_raises_clear_failure(monkeypatch):
    comp = _comp(
        demo_mode=False, email_env_var="SL_EMAIL", password_env_var="SL_PASS",
        validate_against_catalog=True,
    )
    monkeypatch.setenv("SL_EMAIL", "a@b.com")
    monkeypatch.setenv("SL_PASS", "secret")

    class _FakeResp:
        status_code = 403
        text = "org not subscribed to integration_catalog_metadata_collection"

    def _fake_get(url, **kwargs):
        return _FakeResp()

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)

    with pytest.raises(dg.Failure, match="Environment/Org admin permissions"):
        comp.build_defs(None)


def test_match_catalog_entry_disambiguates_by_project_path():
    task = mod.SnapLogicTriggeredTask(
        name="Load", invoke_url="https://x/y", project_path="/acme/projects/finance",
    )
    entries_by_name = {
        "Load": [
            {"name": "Load", "path": "/acme/projects/hr"},
            {"name": "Load", "path": "/acme/projects/finance"},
        ],
    }
    matched = mod._match_catalog_entry(task, entries_by_name)
    assert matched["path"] == "/acme/projects/finance"


def test_run_config_params_reach_invoke_query_string(monkeypatch):
    comp = _comp(demo_mode=False, email_env_var="SL_EMAIL", password_env_var="SL_PASS", default_execution_mode="sync",
                 tasks=[{"name": "Workday_To_Fabric_Load", "invoke_url": "https://elastic.snaplogic.com/x",
                         "invoke_params": {"static": "1", "p": "default"}}])
    monkeypatch.setenv("SL_EMAIL", "a@b.com")
    monkeypatch.setenv("SL_PASS", "secret")
    captured = {}

    class _FakeResp:
        status_code = 200
        text = "{}"

        def json(self):
            return {}

    def _fake_request(method, url, **kwargs):
        captured.update(kwargs)
        return _FakeResp()

    import requests
    monkeypatch.setattr(requests, "request", _fake_request)
    asset = _asset_by_name(comp.build_defs(None), "Workday_To_Fabric_Load")
    op_name = asset.op.name
    assert op_name == "snaplogic__Workday_To_Fabric_Load"
    result = dg.materialize([asset], run_config={"ops": {op_name: {"config": {"params": {"p": "x", "n": 5}}}}})
    assert result.success
    assert captured["params"] == {"static": "1", "p": "x", "n": "5"}
    # No run config: the static invoke_params, as before.
    assert dg.materialize([asset]).success
    assert captured["params"] == {"static": "1", "p": "default"}
