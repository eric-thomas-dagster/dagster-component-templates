"""Shared test helpers for ContextSqlToolServerComponent.

Loads component.py directly via importlib so tests don't require the parent
package to be pip-installed (same convention as every other dual-mode tool
component's own conftest.py, e.g. assets/ai/github_pr_tools/tests/conftest.py).
"""
import importlib.util
import pathlib
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("context_sql_tool_server_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
