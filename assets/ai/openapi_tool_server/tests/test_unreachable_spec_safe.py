"""An unreachable spec_url (or missing/unparseable spec_path) must not crash the whole code
location. Caching moved the fetch into write_state_to_path/StateBackedComponent's refresh
lifecycle (see test_state_backed_caching.py) -- write_state_to_path now falls back to a `null`
cached state on a fetch failure (same pattern terraform_cloud_asset/coalesce_workspace use),
and build_defs_from_state logs a clear warning and returns an empty Definitions() for that case,
instead of raising and taking down every other component sharing the code location.
"""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _FakeLog:
    def __init__(self):
        self.warnings = []

    def warning(self, msg):
        self.warnings.append(msg)


class _FakeContext:
    def __init__(self):
        self.log = _FakeLog()


def test_unreachable_spec_url_caches_null_and_returns_empty_defs_not_a_crash(mod, monkeypatch, tmp_path):
    def _raise(*a, **k):
        raise ConnectionError("no route to host")

    monkeypatch.setattr(mod, "_fetch_spec", _raise)
    component = mod.OpenApiToolServerComponent(spec_url="https://unreachable.example.com/openapi.json")
    state_path = tmp_path / "state.json"

    component.write_state_to_path(state_path)  # must not raise
    context = _FakeContext()
    defs = component.build_defs_from_state(context, state_path)

    assert isinstance(defs, dg.Definitions)
    assert not defs.assets
    assert context.log.warnings


def test_unreachable_spec_url_safe_with_no_context_log(mod, monkeypatch, tmp_path):
    """context=None (this repo's own test convention) must not itself crash --
    `hasattr(context, "log")` guards the warning call."""
    def _raise(*a, **k):
        raise ConnectionError("no route to host")

    monkeypatch.setattr(mod, "_fetch_spec", _raise)
    component = mod.OpenApiToolServerComponent(spec_url="https://unreachable.example.com/openapi.json")
    state_path = tmp_path / "state.json"

    component.write_state_to_path(state_path)
    defs = component.build_defs_from_state(None, state_path)

    assert isinstance(defs, dg.Definitions)
    assert not defs.assets


def test_missing_state_path_returns_empty_defs(mod, tmp_path):
    """No cached state at all yet (never refreshed) -- same empty-but-safe outcome."""
    component = mod.OpenApiToolServerComponent(spec_url="https://example.com/openapi.json")
    defs = component.build_defs_from_state(None, tmp_path / "never-written.json")
    assert isinstance(defs, dg.Definitions)
    assert not defs.assets


def test_the_resource_agents_name_is_there_without_the_spec(mod, monkeypatch, tmp_path):
    """An agent that names mcp_server_resource_key can't load without that resource, and its server fetches the spec
    itself: a service that is down while the project loads must not take the whole code location with it."""
    def _raise(*a, **k):
        raise ConnectionError("no route to host")

    monkeypatch.setattr(mod, "_fetch_spec", _raise)
    component = mod.OpenApiToolServerComponent(mode="mcp_server", spec_url="https://unreachable.example.com/openapi.json", mcp_server_resource_key="parcels")
    state_path = tmp_path / "state.json"
    component.write_state_to_path(state_path)
    for path in (state_path, tmp_path / "never-written.json", None):
        defs = component.build_defs_from_state(_FakeContext(), path)
        assert set(defs.resources) == {"parcels"}
        assert defs.resources["parcels"].model_dump()["env"]["OPENAPI_TOOL_SERVER_SPEC_URL"] == "https://unreachable.example.com/openapi.json"
