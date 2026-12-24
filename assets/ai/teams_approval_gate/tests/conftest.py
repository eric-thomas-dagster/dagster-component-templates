"""Shared test helpers for TeamsApprovalGateComponent.

Loads component.py directly via importlib so tests don't require the
parent package to be pip-installed.
"""
import importlib.util
import pathlib
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location(
        "teams_approval_gate_component", component_py
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fake_teams(monkeypatch, mod, **functions):
    """Stands in for signing in: the module gets a TeamsFunctions with these instead of its own."""
    teams = mod.TeamsFunctions()
    for name, function in functions.items():
        monkeypatch.setattr(teams, name, function, raising=True)
    monkeypatch.setattr(mod, "_teams", lambda *_a, **_k: teams)
