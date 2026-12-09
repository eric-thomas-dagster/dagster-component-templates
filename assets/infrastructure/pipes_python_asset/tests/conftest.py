"""Loads component.py directly so tests don't need the parent package installed."""
import importlib.util
import pathlib
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("pipes_python_asset_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


FIXTURE_SCRIPT = str(pathlib.Path(__file__).resolve().parent / "fixture_script.py")
FIXTURE_SLOW_SCRIPT = str(pathlib.Path(__file__).resolve().parent / "fixture_slow_script.py")
FIXTURE_CHECK_SCRIPT = str(pathlib.Path(__file__).resolve().parent / "fixture_check_script.py")

# Dotted-import path convention matches wait_until_asset's callable_path tests exactly:
# "module.path:function_name", resolved via importlib with the repo root on sys.path.
FIXTURES_CALLABLE_PATH = "assets.infrastructure.pipes_python_asset.tests.fixture_callables"


def _repo_root() -> pathlib.Path:
    """Walk up from this file to the directory containing manifest.json -- same
    repo-root-discovery pattern used by wait_until_asset's/conditional_asset's own conftest.py,
    so the launched subprocess can import FIXTURES_CALLABLE_PATH via PYTHONPATH regardless of
    the caller's cwd."""
    d = pathlib.Path(__file__).resolve()
    for parent in d.parents:
        if (parent / "manifest.json").exists():
            return parent
    raise RuntimeError("could not find repo root (no manifest.json in any parent dir)")


REPO_ROOT = str(_repo_root())
