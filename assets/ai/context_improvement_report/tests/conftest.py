"""Loads the REAL component.py plus the REAL context_receipt_store and receipt_outcome_ingestion components by path, and builds
receipt stores with a controllable clock (the store stamps created_at / occurred_at itself)."""
import importlib.util
import pathlib
import sys
from datetime import datetime, timezone
from types import ModuleType

import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent
ROOT = HERE.parents[2]


def _load(path: pathlib.Path, name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod  # dataclasses in the store module resolve their own module
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def mod():
    return _load(HERE / "component.py", "context_improvement_report_under_test")


@pytest.fixture(scope="session")
def smod():
    return _load(ROOT / "resources" / "context_receipt_store" / "component.py", "context_receipt_store_for_report_tests")


@pytest.fixture(scope="session")
def imod():
    return _load(ROOT / "assets" / "ai" / "receipt_outcome_ingestion" / "component.py", "receipt_outcome_ingestion_for_report_tests")


class Clock:
    def __init__(self):
        self.now = datetime(2026, 12, 1, tzinfo=timezone.utc)

    def set(self, dt: datetime) -> None:
        self.now = dt

    def stamp(self) -> str:
        return self.now.isoformat()


@pytest.fixture
def clock(smod, monkeypatch):
    c = Clock()
    monkeypatch.setattr(smod.ContextReceiptStore, "_timestamp", staticmethod(c.stamp))
    return c
