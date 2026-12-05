"""Real, committed tests for `workspace.connection_string_by_partition` -- ported
from `DltYamlSourceComponent`'s field of the same name
(assets/ingestion/dlt_load_collection/component.py), adapted for
SsisWorkspaceComponent's single-axis partitioning (no 'dimension' key -- see the
field's own description and the README section on this).

Covers:
1. Per-partition routing resolves the env var named for the active partition's
   value and uses it (not the static connection_string_env_var) when building
   the engine for `action: execute`.
2. A partition value with no entry in `values` falls back to the static
   connection_string_env_var.
3. Validation errors: `values` missing, `partition_type` unset, and an
   unrecognized key (e.g. a 'dimension' key, which doesn't apply here).
4. An entry whose named env var isn't actually set in the environment raises
   a clear error instead of silently connecting with an empty/garbage URL.
"""
import importlib.util
import pathlib

import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("ssis_connection_string_by_partition", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

SsisWorkspaceComponent = mod.SsisWorkspaceComponent
SsisWorkspaceConfig = mod.SsisWorkspaceConfig


def _component(**overrides):
    attrs = dict(
        workspace=SsisWorkspaceConfig(server="sql-01", database="SSISDB", user="u", password="p"),
        action="noop",
    )
    attrs.update(overrides)
    return SsisWorkspaceComponent(**attrs)


# ── per-partition routing resolves the right env var ─────────────────────────

class _FakeRunContext:
    def __init__(self, partition_key=None):
        self._partition_key = partition_key
        self.has_partition_key = partition_key is not None
        self.warnings = []

        class _Log:
            def warning(_self2, msg):
                self.warnings.append(msg)
        self.log = _Log()

    @property
    def partition_key(self):
        return self._partition_key


def test_per_partition_routing_resolves_matched_env_var(monkeypatch):
    monkeypatch.setenv("SSISDB_DC01_URL", "mssql+pyodbc://dc01-host/SSISDB?driver=x")
    monkeypatch.setenv("SSISDB_FALLBACK_URL", "mssql+pyodbc://fallback-host/SSISDB?driver=x")
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={"values": {"dc_01": "SSISDB_DC01_URL"}},
        ),
        partition_type="static",
        partition_values="dc_01,dc_02",
    )
    run_context = _FakeRunContext(partition_key="dc_01")
    url = comp._resolve_connection_url_by_partition(run_context)
    assert url == "mssql+pyodbc://dc01-host/SSISDB?driver=x"
    assert run_context.warnings == []


def test_per_partition_routing_builds_engine_with_matched_url(monkeypatch):
    monkeypatch.setenv("SSISDB_DC01_URL", "sqlite://")
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={"values": {"dc_01": "SSISDB_DC01_URL"}},
        ),
        partition_type="static",
        partition_values="dc_01,dc_02",
    )
    run_context = _FakeRunContext(partition_key="dc_01")
    engine = comp._build_engine(run_context)
    assert str(engine.url) == "sqlite://"


# ── fallback to the static connection for an unmapped partition value ────────

def test_unmapped_partition_value_falls_back_to_static_connection(monkeypatch):
    monkeypatch.setenv("SSISDB_FALLBACK_URL", "sqlite://")
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={"values": {"dc_01": "SSISDB_DC01_URL"}},
        ),
        partition_type="static",
        partition_values="dc_01,dc_02",
    )
    run_context = _FakeRunContext(partition_key="dc_02")  # not in `values`
    url = comp._resolve_connection_url_by_partition(run_context)
    assert url is None  # caller (_build_engine) falls back to connection_string_env_var
    assert len(run_context.warnings) == 1
    assert "dc_02" in run_context.warnings[0]

    engine = comp._build_engine(run_context)
    assert str(engine.url) == "sqlite://"


def test_unpartitioned_run_never_consults_connection_string_by_partition(monkeypatch):
    monkeypatch.setenv("SSISDB_FALLBACK_URL", "sqlite://")
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={"values": {"dc_01": "SSISDB_DC01_URL"}},
        ),
        partition_type="static",
        partition_values="dc_01,dc_02",
    )
    run_context = _FakeRunContext(partition_key=None)  # has_partition_key=False
    url = comp._resolve_connection_url_by_partition(run_context)
    assert url is None
    assert run_context.warnings == []  # no spurious "no entry" warning for an unpartitioned run


# ── env var named in `values` but not actually set ───────────────────────────

def test_matched_env_var_unset_raises_clear_error(monkeypatch):
    monkeypatch.delenv("SSISDB_DC01_URL", raising=False)
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_by_partition={"values": {"dc_01": "SSISDB_DC01_URL"}},
        ),
        partition_type="static",
        partition_values="dc_01",
    )
    run_context = _FakeRunContext(partition_key="dc_01")
    with pytest.raises(ValueError, match="SSISDB_DC01_URL.*not set"):
        comp._resolve_connection_url_by_partition(run_context)


# ── validation errors (config-time, inside build_defs) ───────────────────────

def test_validation_error_missing_values():
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={},
        ),
        partition_type="static",
        partition_values="dc_01",
    )
    with pytest.raises(ValueError, match="requires a 'values' mapping"):
        comp.build_defs(context=None)


def test_validation_error_missing_partition_type():
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={"values": {"dc_01": "SSISDB_DC01_URL"}},
        ),
    )
    with pytest.raises(ValueError, match="requires partition_type to be set"):
        comp.build_defs(context=None)


def test_validation_error_unknown_key_eg_dimension():
    comp = _component(
        workspace=SsisWorkspaceConfig(
            connection_string_env_var="SSISDB_FALLBACK_URL",
            connection_string_by_partition={
                "dimension": "site",
                "values": {"dc_01": "SSISDB_DC01_URL"},
            },
        ),
        partition_type="static",
        partition_values="dc_01",
    )
    with pytest.raises(ValueError, match="unrecognized key.*dimension"):
        comp.build_defs(context=None)
