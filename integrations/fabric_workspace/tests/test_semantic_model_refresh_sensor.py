"""Real, committed tests for `semantic_model_refresh_sensor`: a FabricWorkspaceComponent
option that watches every imported SemanticModel item's REAL Power BI refresh history
(GET groups/{workspace}/datasets/{dataset_id}/refreshes -- a Fabric SemanticModel
item's id IS the Power BI dataset id, same underlying object) and emits
AssetObservation for newly-Completed refreshes.

Confirmed gap: this component's existing `polling_sensor` only watches
`runnable_items` (Notebook/DataPipeline/Dataflow job-run history) -- SemanticModel
items are plain observable_source_assets with a static, never-changing DataVersion,
so a semantic model refreshed by Power BI's own schedule (or a human in the Power BI
portal) was completely invisible to this component. Same class of gap as
`EnrichedPowerBIWorkspaceComponent`'s refresh-history sensor, reused here directly
(same watermark/cursor design, same terminal-status handling) rather than re-derived.
Unlike that sibling component, this one has no refresh-TRIGGER asset for semantic
models at all, so there's no "exclude Dagster's own trigger" ambiguity to worry about.
"""
import importlib.util
import json
import pathlib

import dagster as dg

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("fabric_workspace_semantic_model_refresh", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

FabricWorkspaceComponent = _mod.FabricWorkspaceComponent


def _component(**overrides):
    attrs = dict(
        workspace=_mod.FabricResource(workspace_id="ws-1", tenant_id="t", client_id="c", client_secret="s"),
        import_lakehouses=False,
        import_warehouses=False,
        import_pipelines=False,
        import_semantic_models=True,
    )
    attrs.update(overrides)
    return FabricWorkspaceComponent(**attrs)


def _write_state(tmp_path, state):
    p = tmp_path / "state.json"
    p.write_text(json.dumps(state), encoding="utf-8")
    return p


def _one_semantic_model_state():
    return {"semantic_models": [{"id": "dataset-1", "displayName": "sales_model", "workspaceId": "ws-1"}]}


def test_sensor_false_by_default_builds_no_sensor(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    assert not list(defs.sensors or [])


def test_sensor_true_builds_a_real_sensor(tmp_path):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensors = list(defs.sensors or [])
    assert len(sensors) == 1
    assert sensors[0].name == "fabric_powerbi_semantic_model_refresh_sensor"


def test_sensor_is_a_no_op_when_import_semantic_models_is_false(tmp_path, caplog):
    import logging
    caplog.set_level(logging.WARNING, logger="integrations.fabric_workspace.component")
    comp = _component(import_semantic_models=False, import_pipelines=True, semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "pipelines": [{"id": "p-1", "displayName": "nightly", "workspaceId": "ws-1"}],
    }))
    assert not list(defs.sensors or [])


def test_sensor_asset_selection_covers_the_resolved_asset_key(tmp_path):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))
    selected = set(sensor_def.asset_selection.selected_keys)
    assert selected == {dg.AssetKey(["fabric_semanticmodel_sales_model"])}


class _FakeResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


def test_sensor_emits_observation_for_a_new_completed_refresh(tmp_path, monkeypatch):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", lambda self: "fake-powerbi-token")

    import requests

    captured = {}

    def _fake_get(url, headers, params, timeout):
        captured["url"] = url
        captured["headers"] = headers
        captured["params"] = params
        return _FakeResponse({
            "value": [{
                "requestId": "req-1", "refreshType": "Scheduled", "status": "Completed",
                "startTime": "2026-10-23T00:00:00Z", "endTime": "2026-10-23T00:01:00Z",
            }]
        })

    monkeypatch.setattr(requests, "get", _fake_get)

    # Seed an OLDER watermark so this isn't a first tick (first ticks only
    # record a watermark by default -- see test_first_tick_only_records_watermark_without_process_backlog).
    context = dg.build_sensor_context(cursor=json.dumps({"dataset-1": "2026-10-22T00:00:00Z"}))
    result = sensor_def(context)

    assert captured["url"] == "https://api.powerbi.com/v1.0/myorg/groups/ws-1/datasets/dataset-1/refreshes"
    assert captured["headers"]["Authorization"] == "Bearer fake-powerbi-token"
    assert captured["params"] == {"$top": 10}

    assert len(result.asset_events) == 1
    event = result.asset_events[0]
    assert isinstance(event, dg.AssetObservation)
    assert event.asset_key == dg.AssetKey(["fabric_semanticmodel_sales_model"])
    assert event.metadata["powerbi_refresh_type"].value == "Scheduled"
    assert event.metadata["powerbi_request_id"].value == "req-1"
    assert json.loads(result.cursor) == {"dataset-1": "2026-10-23T00:00:00Z"}


def test_sensor_does_not_reemit_an_already_seen_refresh(tmp_path, monkeypatch):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", lambda self: "fake-powerbi-token")

    import requests
    monkeypatch.setattr(requests, "get", lambda url, headers, params, timeout: _FakeResponse({
        "value": [{
            "requestId": "req-1", "refreshType": "Scheduled", "status": "Completed",
            "startTime": "2026-10-23T00:00:00Z", "endTime": "2026-10-23T00:01:00Z",
        }]
    }))

    context = dg.build_sensor_context(cursor=json.dumps({"dataset-1": "2026-10-23T00:00:00Z"}))
    result = sensor_def(context)

    assert not result.asset_events
    assert result.skip_reason is not None


def test_first_tick_only_records_watermark_without_process_backlog(tmp_path, monkeypatch):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", lambda self: "fake-powerbi-token")

    import requests
    monkeypatch.setattr(requests, "get", lambda url, headers, params, timeout: _FakeResponse({
        "value": [{
            "requestId": "req-1", "refreshType": "Scheduled", "status": "Completed",
            "startTime": "2026-10-23T00:00:00Z", "endTime": "2026-10-23T00:01:00Z",
        }]
    }))

    context = dg.build_sensor_context()
    result = sensor_def(context)

    assert not result.asset_events
    assert json.loads(result.cursor) == {"dataset-1": "2026-10-23T00:00:00Z"}


def test_process_backlog_on_first_run_emits_on_first_tick(tmp_path, monkeypatch):
    comp = _component(semantic_model_refresh_sensor=True, semantic_model_refresh_process_backlog_on_first_run=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", lambda self: "fake-powerbi-token")

    import requests
    monkeypatch.setattr(requests, "get", lambda url, headers, params, timeout: _FakeResponse({
        "value": [{
            "requestId": "req-1", "refreshType": "Scheduled", "status": "Completed",
            "startTime": "2026-10-23T00:00:00Z", "endTime": "2026-10-23T00:01:00Z",
        }]
    }))

    context = dg.build_sensor_context()
    result = sensor_def(context)

    assert len(result.asset_events) == 1


def test_excluded_refresh_types_are_skipped(tmp_path, monkeypatch):
    comp = _component(
        semantic_model_refresh_sensor=True,
        semantic_model_refresh_process_backlog_on_first_run=True,
        semantic_model_refresh_exclude_types=["ViaApi"],
    )
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", lambda self: "fake-powerbi-token")

    import requests
    monkeypatch.setattr(requests, "get", lambda url, headers, params, timeout: _FakeResponse({
        "value": [{
            "requestId": "req-1", "refreshType": "ViaApi", "status": "Completed",
            "startTime": "2026-10-23T00:00:00Z", "endTime": "2026-10-23T00:01:00Z",
        }]
    }))

    context = dg.build_sensor_context()
    result = sensor_def(context)

    assert not result.asset_events
    # Watermark still advances even though the event itself was excluded.
    assert json.loads(result.cursor) == {"dataset-1": "2026-10-23T00:00:00Z"}


def test_sensor_respects_translation_override_for_the_resolved_key(tmp_path):
    def _translate(base_asset_spec, props):
        return base_asset_spec._replace(key=dg.AssetKey(["custom", props.object_name]))

    comp = _component(semantic_model_refresh_sensor=True, translation=_translate)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))
    selected = set(sensor_def.asset_selection.selected_keys)
    assert selected == {dg.AssetKey(["custom", "sales_model"])}


def test_auth_failure_skips_cleanly(tmp_path, monkeypatch):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _one_semantic_model_state()))
    sensor_def = next(iter(defs.sensors))

    def _raise(self):
        raise RuntimeError("auth failed")

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", _raise)

    context = dg.build_sensor_context()
    result = sensor_def(context)

    assert not result.asset_events
    assert result.skip_reason is not None and "Power BI auth failed" in result.skip_reason.skip_message


def test_per_dataset_fetch_failure_is_isolated(tmp_path, monkeypatch):
    comp = _component(semantic_model_refresh_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {
        "semantic_models": [
            {"id": "dataset-1", "displayName": "sales_model", "workspaceId": "ws-1"},
            {"id": "dataset-2", "displayName": "finance_model", "workspaceId": "ws-1"},
        ],
    }))
    sensor_def = next(iter(defs.sensors))

    monkeypatch.setattr(_mod.FabricResource, "get_powerbi_token", lambda self: "fake-powerbi-token")

    import requests

    def _fake_get(url, headers, params, timeout):
        if "dataset-1" in url:
            raise RuntimeError("transient network error")
        return _FakeResponse({
            "value": [{
                "requestId": "req-2", "refreshType": "Scheduled", "status": "Completed",
                "startTime": "2026-10-23T00:00:00Z", "endTime": "2026-10-23T00:01:00Z",
            }]
        })

    monkeypatch.setattr(requests, "get", _fake_get)

    context = dg.build_sensor_context(cursor=json.dumps({"dataset-2": "2026-10-22T00:00:00Z"}))
    result = sensor_def(context)

    # dataset-1's failure is logged and skipped; dataset-2 still succeeds.
    assert len(result.asset_events) == 1
    assert result.asset_events[0].asset_key == dg.AssetKey(["fabric_semanticmodel_finance_model"])
    assert json.loads(result.cursor) == {"dataset-2": "2026-10-23T00:00:00Z"}
