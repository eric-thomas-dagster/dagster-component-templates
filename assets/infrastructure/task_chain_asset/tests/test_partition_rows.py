"""partition_rows: row-valued static partitions; {partition.<column>} in command, SQL and SAP steps
(RunMyJobs' loop over a table of abap + variant rows into SAP_AbapRun)."""
import contextlib
import sqlite3
import sys

import dagster as dg
import pytest

from .conftest import load_component_module

ROWS = [
    {"key": "1", "abap": "ZREP_A", "variant": "V1", "table": "t_a"},
    {"key": "2", "abap": "ZREP_B", "variant": "V2", "table": "t_b"},
    {"key": "3", "abap": "ZREP_C", "variant": "V3", "table": "t_c"},
]


@pytest.fixture()
def mod():
    return load_component_module()


class _FakeRFC:
    def __init__(self):
        self.calls = []

    def call(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if name == "BAPI_XBP_JOB_OPEN":
            return {"JOBCOUNT": "11111111"}
        if name == "BAPI_XBP_JOB_STATUS_GET":
            return {"STATUS": "F"}
        return {"RETURN": {"TYPE": "S"}}


_FAKE = {}


class _FakeSapResource(dg.ConfigurableResource):
    def connection(self):
        @contextlib.contextmanager
        def _cm():
            yield _FAKE["conn"]
        return _cm()


def test_partition_three_runs_the_third_rows_program_with_its_variant(mod, tmp_path, monkeypatch):
    _FAKE["conn"] = _FakeRFC()
    db = tmp_path / "w.db"
    monkeypatch.setenv("TC_DB", f"sqlite:///{db.as_posix()}")
    out = tmp_path / "out.txt"
    component = mod.TaskChainAssetComponent(asset_key="infra/loop", partition_rows=ROWS, steps=[
        {"id": "sql", "type": "sql", "connection_env_var": "TC_DB",
         "sql": "CREATE TABLE {partition.table} (abap TEXT)"},
        {"id": "cmd", "type": "command", "interpreter": "python",
         "command": f"import os, pathlib; pathlib.Path(r'{out}').write_text('{{partition.key}} ' + os.environ['V'])",
         "env_vars": {"V": "{partition.variant}"}},
        {"id": "sap", "type": "sap_job", "resource_key": "sap", "job_name": "LOOP_{partition.key}",
         "program_name": "{partition.abap}", "variant_name": "{partition.variant}", "poll_interval_seconds": 0.01},
    ])
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.partitions_def.get_partition_keys() == ["1", "2", "3"]
    result = dg.materialize([asset_def], partition_key="3", resources={"sap": _FakeSapResource()})
    assert result.success
    add = [kw for name, kw in _FAKE["conn"].calls if name == "BAPI_XBP_JOB_ADD_ABAP_STEP"][0]
    assert add["ABAP_PROGRAM_NAME"] == "ZREP_C" and add["ABAP_VARIANT_NAME"] == "V3" and add["JOBNAME"] == "LOOP_3"
    assert out.read_text(encoding="utf-8") == "3 V3"
    tables = {r[0] for r in sqlite3.connect(db).execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert tables == {"t_c"}


def test_unknown_column_fails_the_run(mod):
    component = mod.TaskChainAssetComponent(asset_key="infra/loop", partition_rows=ROWS, steps=[
        {"id": "cmd", "type": "command", "interpreter": "python", "command": "print('{partition.nope}')"},
    ])
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], partition_key="1", raise_on_error=False)
    assert not result.success
    assert "no column 'nope'" in str(result.all_events)


def test_validation_rejects_other_partition_shapes(mod):
    step = [{"id": "c", "type": "command", "command": "echo"}]
    with pytest.raises(Exception, match="leave partition_type unset"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=step, partition_rows=ROWS, partition_values="a")
    with pytest.raises(Exception, match="non-empty `key`"):
        mod.TaskChainAssetComponent(asset_key="infra/t", steps=step, partition_rows=[{"abap": "x"}])
