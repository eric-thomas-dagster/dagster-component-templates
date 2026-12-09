"""Test helpers for DataframeToTimescaleDBComponent: loads component.py via importlib; the
TimescaleDBResourceComponent dependency is faked (only its get_engine()/create_hypertable()
surface is needed), and pandas.DataFrame.to_sql is patched to record calls instead of hitting a
real database."""
import importlib.util
import pathlib
from types import ModuleType
from typing import Any, Dict, List

import pandas as pd


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("dataframe_to_timescaledb_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeTimescaleDBResource:
    """Same surface as TimescaleDBResource: get_engine() + create_hypertable()."""

    def __init__(self, engine="fake-engine"):
        self._engine = engine
        self.hypertable_calls: List[Dict[str, Any]] = []

    def get_engine(self):
        return self._engine

    def create_hypertable(self, table: str, time_column: str) -> None:
        self.hypertable_calls.append({"table": table, "time_column": time_column})


def install_fake_to_sql(monkeypatch):
    """Patches pandas.DataFrame.to_sql to record calls instead of writing to a real database."""
    calls: List[Dict[str, Any]] = []

    def fake_to_sql(self, name, con, if_exists="fail", index=True, **kwargs):
        calls.append({"name": name, "con": con, "if_exists": if_exists, "index": index, "df": self.copy()})

    monkeypatch.setattr(pd.DataFrame, "to_sql", fake_to_sql)
    return calls
