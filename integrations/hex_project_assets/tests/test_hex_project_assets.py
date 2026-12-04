"""Real, committed tests for a genuine crash bug confirmed in a customer demo
report: `HexProjectAssetsComponent.build_defs` imported `build_hex_asset`
from `dagster_hex.asset_defs`, a module that does not exist in the installed
dagster-hex (0.1.10) -- the real location is `dagster_hex.assets` -- and
called it with `name=`/`group_name=` kwargs the real function doesn't accept
(`project_id, resource, inputs=None, update_cache=False, notifications=None,
deps=None, tags=None`). It also passed a raw `dg.EnvVar(...)` object straight
into `HexResource(api_key=...)`, never resolved to a string. Every one of
these would crash immediately against the real package; there was no test
coverage before this, which is how it went unnoticed.

Mocks only the real `dagster_hex.resources.HexResource` client (the paid/
external call), never the component's own logic.
"""
import pytest

from .conftest import load_component_module

mod = load_component_module()
HexProjectAssetsComponent = mod.HexProjectAssetsComponent


def _component(**overrides):
    attrs = dict(api_key_env_var="HEX_API_KEY", project_id="proj-123", asset_name="revenue_dashboard")
    attrs.update(overrides)
    return HexProjectAssetsComponent(**attrs)


def test_build_defs_does_not_crash_against_the_real_dagster_hex_package():
    """The actual bug: build_defs used to raise ModuleNotFoundError immediately."""
    comp = _component()
    defs = comp.build_defs(context=None)
    assert len(defs.assets) == 1


def test_materialize_raises_a_clear_error_when_api_key_env_var_unset(monkeypatch):
    import dagster as dg

    monkeypatch.delenv("HEX_API_KEY", raising=False)
    comp = _component()
    asset_def = comp.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], raise_on_error=False)
    assert not result.success
    assert "HEX_API_KEY is not set" in str(result.failure_data_for_node(asset_def.op.name).error)


def test_materialize_calls_run_and_poll_with_the_right_project_id(monkeypatch):
    import dagster as dg
    from dagster_hex.resources import HexResource
    from dagster_hex.types import HexOutput

    monkeypatch.setenv("HEX_API_KEY", "fake-token")
    comp = _component()
    asset_def = comp.build_defs(context=None).assets[0]

    captured = {}

    def fake_run_and_poll(self, project_id, inputs=None, **kw):
        captured["project_id"] = project_id
        captured["api_key"] = self._api_key
        return HexOutput(
            run_response={"runId": "run-1", "runUrl": "https://app.hex.tech/x/runs/run-1", "runStatusUrl": "", "traceId": "t", "projectId": project_id},
            status_response={"elapsedTime": 7, "status": "COMPLETED", "projectId": project_id, "runId": "run-1", "runUrl": "", "startTime": "", "endTime": "", "traceId": "t", "notifications": []},
        )

    monkeypatch.setattr(HexResource, "run_and_poll", fake_run_and_poll)
    result = dg.materialize([asset_def], raise_on_error=True)
    assert result.success
    assert captured["project_id"] == "proj-123"
    assert captured["api_key"] == "fake-token"  # resolved to a real string, not a raw EnvVar object
    md = result.get_asset_materialization_events()[0].materialization.metadata
    assert md["hex/run_id"].value == "run-1"


def test_deps_are_wired_as_real_asset_dependencies():
    comp = _component(deps=["marts/revenue"])
    asset_def = comp.build_defs(context=None).assets[0]
    import dagster as dg

    asset_key = next(iter(asset_def.keys))
    assert dg.AssetKey(["marts", "revenue"]) in asset_def.asset_deps[asset_key]
