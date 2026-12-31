"""Loads the real component.py by path (no installed package)."""
import importlib.util
import pathlib
from types import ModuleType

import pytest

HERE = pathlib.Path(__file__).resolve().parent


def load_component_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("answer_ratings_under_test", HERE.parent / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture(scope="session")
def receipts() -> ModuleType:
    """The real receipt store."""
    import sys
    path = HERE.parents[3] / "resources" / "context_receipt_store" / "component.py"
    spec = importlib.util.spec_from_file_location("receipt_store_for_answer_ratings", path)
    store = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = store
    spec.loader.exec_module(store)
    return store
