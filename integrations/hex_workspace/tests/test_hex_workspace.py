"""Real, committed tests for HexWorkspaceComponent -- a new component closing
a real registry gap: the upstream `dagster_hex.assets.build_hex_asset`
(dagster-hex 0.1.10) calls real HTTP endpoints INSIDE itself at definitions-
build time (confirmed by reading the installed package source), and only
covers one project per component instance with no observation surface.

Mirrors this registry's workspace-component testing conventions
(`domo_workspace`, `sql_server_stored_procedure_workspace`): demo_mode
end-to-end via the real write_state_to_path/build_defs_from_state path, and
for the real (non-demo) code paths exercised here, mock only the paid call
-- `dagster_hex.resources.HexResource` -- never the component's own logic.
"""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
HexWorkspaceComponent = mod.HexWorkspaceComponent


def _component(**overrides):
    attrs = dict(
        api_key_env_var="HEX_API_KEY",
        demo_mode=True,
        projects_by_name={
            "Revenue Dashboard": {
                "inputs": {"business_date": "{partition_key}"},
            },
        },
    )
    attrs.update(overrides)
    return HexWorkspaceComponent(**attrs)


def _write_state(tmp_path, state: dict):
    p = tmp_path / "state.json"
    p.write_text(json.dumps(state), encoding="utf-8")
    return p


# ── demo mode / state caching ─────────────────────────────────────────────

def test_demo_mode_write_state_to_path_caches_synthetic_ids(tmp_path):
    comp = _component()
    state_path = tmp_path / "state.json"
    comp.write_state_to_path(state_path)
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["Revenue Dashboard"]["project_id"] == "demo-project-revenue-dashboard"


def test_build_defs_from_state_with_missing_state_still_builds_specs(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, tmp_path / "does-not-exist.json")
    specs = list(defs.resolve_all_asset_specs())
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["hex", "revenue_dashboard"])


# ── execution ─────────────────────────────────────────────────────────────

def test_demo_mode_materializes_and_reports_run_id(tmp_path):
    comp = _component()
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"Revenue Dashboard": {"project_id": "p1"}}))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    events = result.get_asset_materialization_events()
    assert len(events) == 1
    md = events[0].materialization.metadata
    assert "hex/run_id" in md
    assert md["hex/project_id"].value == "p1"


def test_observe_only_project_skips_run_and_poll(tmp_path):
    comp = _component(demo_mode=False, projects_by_name={
        "Leadership KPIs": {"observe_only": True},
    })
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    events = result.get_asset_materialization_events()
    assert len(events) == 1
    assert events[0].materialization.metadata["hex/action"].value == "observe_only"


def test_missing_project_id_raises_clear_error(tmp_path):
    comp = _component(demo_mode=False)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))  # no cached project_id
    with pytest.raises(Exception, match="could not resolve a Hex project id"):
        dg.materialize(list(defs.assets), raise_on_error=True)


# ── asset spec overrides ──────────────────────────────────────────────────

def test_dataset_entry_overrides_key_group_tags_owners_kinds(tmp_path):
    comp = _component(projects_by_name={
        "Revenue Dashboard": {
            "key": "bi/revenue", "group_name": "bi_exports", "tags": {"tier": "gold"},
            "owners": ["data-platform@acme.com"], "kinds": ["hex"],
        },
    })
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))
    spec = next(iter(defs.resolve_all_asset_specs()))
    assert spec.key == dg.AssetKey(["bi", "revenue"])
    assert spec.group_name == "bi_exports"
    assert spec.tags.get("tier") == "gold"
    assert spec.owners == ["data-platform@acme.com"]
    assert spec.kinds == {"hex"}


# ── credential guard: fails only at use, with a clear error ───────────────

def test_construction_never_requires_env_var_to_be_set(monkeypatch):
    monkeypatch.delenv("HEX_API_KEY", raising=False)
    comp = _component(demo_mode=False)  # must not raise
    assert comp.api_key_env_var == "HEX_API_KEY"


def test_get_hex_resource_raises_clear_error_when_env_var_unset(monkeypatch):
    monkeypatch.delenv("HEX_API_KEY", raising=False)
    comp = _component(demo_mode=False)
    with pytest.raises(ValueError, match="HEX_API_KEY is not set"):
        comp._get_hex_resource()


# ── inputs templating + real run_and_poll call (mock only HexResource) ────

def test_inputs_template_partition_key_and_run_and_poll_is_called(tmp_path, monkeypatch):
    from dagster_hex.resources import HexResource
    from dagster_hex.types import HexOutput

    monkeypatch.setenv("HEX_API_KEY", "fake-token")
    comp = _component(demo_mode=False, partition_type="daily", partition_start="2024-01-01")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"Revenue Dashboard": {"project_id": "proj-1"}}))

    captured = {}

    def fake_run_and_poll(self, project_id, inputs=None, use_cached_sql=True, **kw):
        captured["project_id"] = project_id
        captured["inputs"] = inputs
        return HexOutput(
            run_response={"runId": "run-1", "runUrl": "https://app.hex.tech/x/runs/run-1", "runStatusUrl": "", "traceId": "t", "projectId": project_id},
            status_response={"elapsedTime": 12, "status": "COMPLETED", "projectId": project_id, "runId": "run-1", "runUrl": "", "startTime": "", "endTime": "", "traceId": "t", "notifications": []},
        )

    monkeypatch.setattr(HexResource, "run_and_poll", fake_run_and_poll)
    result = dg.materialize(list(defs.assets), partition_key="2024-01-03", raise_on_error=True)
    assert result.success
    assert captured["project_id"] == "proj-1"
    assert captured["inputs"] == {"business_date": "2024-01-03"}


# ── partitions ────────────────────────────────────────────────────────────

def test_partition_type_daily_applies_end_offset_and_timezone(tmp_path):
    comp = _component(partition_type="daily", partition_start="2024-01-01", partition_end_offset=1, partition_timezone="America/New_York")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {}))
    spec = next(iter(defs.resolve_all_asset_specs()))
    assert isinstance(spec.partitions_def, dg.DailyPartitionsDefinition)
    assert spec.partitions_def.end_offset == 1
    assert spec.partitions_def.timezone == "America/New_York"


# ── polling sensor (demo mode) ────────────────────────────────────────────

def test_polling_sensor_demo_mode_emits_observations_and_dedupes_across_ticks(tmp_path):
    comp = _component(polling_sensor=True)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"Revenue Dashboard": {"project_id": "proj-1"}}))
    sensor_def = next(iter(defs.sensors))

    result1 = sensor_def(dg.build_sensor_context())
    assert len(result1.asset_events) == 1
    assert isinstance(result1.asset_events[0], dg.AssetObservation)

    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    for e in result2.asset_events:
        assert e.asset_key == dg.AssetKey(["hex", "revenue_dashboard"])


def test_polling_sensor_observe_only_project_gets_materialization(tmp_path):
    comp = _component(polling_sensor=True, projects_by_name={"Leadership KPIs": {"observe_only": True}})
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"Leadership KPIs": {"project_id": "proj-2"}}))
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    assert len(result.asset_events) == 1
    assert isinstance(result.asset_events[0], dg.AssetMaterialization)


# ── polling sensor (real path, mock only HexResource.make_request) ────────

def test_polling_sensor_real_path_dedupes_by_run_id(tmp_path, monkeypatch):
    from dagster_hex.resources import HexResource

    monkeypatch.setenv("HEX_API_KEY", "fake-token")
    comp = _component(demo_mode=False, polling_sensor=True, projects_by_name={
        "Revenue Dashboard": {"observe_only": True},
    })
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, {"Revenue Dashboard": {"project_id": "proj-1"}}))
    sensor_def = next(iter(defs.sensors))

    def fake_make_request(self, method, endpoint, data=None):
        assert endpoint == "api/v1/projects/proj-1/runs"
        return {
            "runs": [
                {"runId": "run-1", "status": "COMPLETED", "runTrigger": "SCHEDULED", "startTime": "2024-01-01T07:00:00Z"},
                {"runId": "run-2", "status": "RUNNING", "runTrigger": "SCHEDULED", "startTime": "2024-01-02T07:00:00Z"},
            ],
            "nextPage": None, "previousPage": None, "traceId": "t",
        }

    monkeypatch.setattr(HexResource, "make_request", fake_make_request)
    result1 = sensor_def(dg.build_sensor_context())
    # Only the terminal-status run (run-1) is reported; run-2 is still RUNNING.
    assert len(result1.asset_events) == 1
    assert result1.asset_events[0].metadata["hex/run_id"].value == "run-1"

    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    assert result2.asset_events == []


def test_list_all_projects_paginates_via_after_cursor(monkeypatch):
    from dagster_hex.resources import HexResource

    monkeypatch.setenv("HEX_API_KEY", "fake-token")
    comp = _component(demo_mode=False)
    pages = [
        {"values": [{"id": "p1", "title": "Revenue Dashboard"}], "pagination": {"after": "cursor-2"}},
        {"values": [{"id": "p2", "title": "Leadership KPIs"}], "pagination": {"after": None}},
    ]

    def fake_make_request(self, method, endpoint, data=None):
        return pages.pop(0)

    monkeypatch.setattr(HexResource, "make_request", fake_make_request)
    hex_resource = comp._get_hex_resource()
    projects = comp._list_all_projects(hex_resource)
    assert {p["title"] for p in projects} == {"Revenue Dashboard", "Leadership KPIs"}
