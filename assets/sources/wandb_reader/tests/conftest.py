"""Test helpers for WandbReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the `wandb` module is faked.
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("wandb_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeRun:
    def __init__(self, id_, name, state, created_at, config, summary):
        self.id, self.name, self.state, self.created_at = id_, name, state, created_at
        self.config, self.summary = config, summary

    def history(self):
        return None


class FakeApi:
    instances = []
    runs_by_project: dict = {}  # project_path -> [FakeRun, ...]

    def __init__(self, api_key=None):
        self.api_key = api_key
        self.run_calls = []
        FakeApi.instances.append(self)

    def runs(self, project_path, filters=None, per_page=None):
        self.run_calls.append({"filters": filters})
        candidates = FakeApi.runs_by_project.get(project_path, [])
        if not filters:
            return candidates[:per_page]
        return [
            r for r in candidates
            if all(r.config.get(k) == v for k, v in filters.items())
        ][:per_page]


def install_fake_wandb(monkeypatch, runs_by_project):
    FakeApi.instances = []
    FakeApi.runs_by_project = runs_by_project
    mod = types.ModuleType("wandb")
    mod.Api = FakeApi
    monkeypatch.setitem(sys.modules, "wandb", mod)
    return FakeApi
