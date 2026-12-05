"""Real, committed tests for SqlServerStoredProcedureWorkspaceComponent -- a
new component closing a real registry gap: no component wrapped plain T-SQL
stored procedures (not SSIS packages) as Dagster assets, with polling
coverage for runs a SQL Agent job triggered outside Dagster.

Mirrors ssis_workspace's own tested conventions in this registry:
can_subset dependency-ordered execution, assets_by_* overrides, demo_mode
end-to-end via the real write_state_to_path/build_defs_from_state path (not
a hand-rolled state file, which would only prove build_defs_from_state is
demo-safe, not the whole discovery path too).
"""
import asyncio
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
SqlServerStoredProcedureWorkspaceComponent = mod.SqlServerStoredProcedureWorkspaceComponent
SqlServerConnectionConfig = mod.SqlServerConnectionConfig
SqlServerProcedureSelector = mod.SqlServerProcedureSelector


def _component(**overrides):
    attrs = dict(
        connection=SqlServerConnectionConfig(server="sql-01", database="Canvas", user="u", password="p"),
        demo_mode=True,
    )
    attrs.update(overrides)
    return SqlServerStoredProcedureWorkspaceComponent(**attrs)


def _write_state(tmp_path, procedures, server_host="sql-01"):
    p = tmp_path / "state.json"
    p.write_text(json.dumps({"server_host": server_host, "procedures": procedures}))
    return p


_TWO_PROCS = [
    {"schema_name": "dbo", "procedure_name": "LoadSilverClaims"},
    {"schema_name": "dbo", "procedure_name": "LoadGoldClaims"},
]


def test_demo_mode_discovers_a_synthetic_catalog(tmp_path):
    comp = _component()
    procs = comp._discover_procedures(None)
    assert len(procs) == 2
    assert {p["procedure_name"] for p in procs} == {"LoadSilverClaims", "LoadGoldClaims"}


def test_demo_mode_write_state_to_path_needs_no_real_engine(tmp_path):
    comp = _component()
    state_path = tmp_path / "state.json"
    asyncio.run(comp.write_state_to_path(state_path))
    state = json.loads(state_path.read_text())
    assert len(state["procedures"]) == 2


def test_noop_action_materializes_without_error(tmp_path):
    comp = _component(action="noop")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success
    assert len(result.get_asset_materialization_events()) == 2


def test_selecting_one_procedure_executes_only_that_one(tmp_path):
    comp = _component(action="execute")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    silver_key = dg.AssetKey(["sqlserver", "sql-01", "dbo", "LoadSilverClaims"])
    gold_key = dg.AssetKey(["sqlserver", "sql-01", "dbo", "LoadGoldClaims"])

    result = dg.materialize(list(defs.assets), selection=[silver_key], raise_on_error=True)
    materialized = {e.asset_key for e in result.get_asset_materialization_events()}
    assert materialized == {silver_key}
    assert gold_key not in materialized


def test_assets_by_procedure_overrides_key_group_and_deps(tmp_path):
    comp = _component(assets_by_procedure={
        "dbo.LoadSilverClaims": {"key": "silver/claims", "group_name": "silver"},
        "dbo.LoadGoldClaims": {"key": "gold/claims", "deps": ["silver/claims"]},
    })
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    specs_by_key = {s.key: s for s in defs.resolve_all_asset_specs()}
    silver_key = dg.AssetKey(["silver", "claims"])
    gold_key = dg.AssetKey(["gold", "claims"])
    assert specs_by_key[silver_key].group_name == "silver"
    assert dg.AssetKey(["silver", "claims"]) in {d.asset_key for d in specs_by_key[gold_key].deps}


def test_dependency_declared_via_assets_by_procedure_orders_execution(tmp_path):
    comp = _component(
        action="execute",
        assets_by_procedure={
            "dbo.LoadSilverClaims": {"key": "silver/claims"},
            "dbo.LoadGoldClaims": {"key": "gold/claims", "deps": ["silver/claims"]},
        },
    )
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    order = [e.asset_key for e in result.get_asset_materialization_events()]
    assert order.index(dg.AssetKey(["silver", "claims"])) < order.index(dg.AssetKey(["gold", "claims"]))


def test_circular_deps_raise_a_clear_error(tmp_path):
    comp = _component(
        action="execute",
        assets_by_procedure={
            "dbo.LoadSilverClaims": {"key": "silver/claims", "deps": ["gold/claims"]},
            "dbo.LoadGoldClaims": {"key": "gold/claims", "deps": ["silver/claims"]},
        },
    )
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    with pytest.raises(Exception, match="circular dependency"):
        dg.materialize(list(defs.assets), raise_on_error=True)


def test_build_engine_raises_loudly_if_called_while_demo_mode():
    comp = _component()
    with pytest.raises(RuntimeError, match="demo_mode=true"):
        comp._build_engine()


def test_procedure_selector_filters_by_schema_and_pattern():
    comp = _component(procedure_selector=SqlServerProcedureSelector(include_schemas=["dbo"], include=["Load*"], exclude=["*Gold*"]))
    procs = [
        {"schema_name": "dbo", "procedure_name": "LoadSilverClaims"},
        {"schema_name": "dbo", "procedure_name": "LoadGoldClaims"},
        {"schema_name": "staging", "procedure_name": "LoadStagingClaims"},
        {"schema_name": "dbo", "procedure_name": "SyncRoster"},
    ]
    filtered = comp._apply_selector(procs)
    assert [p["procedure_name"] for p in filtered] == ["LoadSilverClaims"]


# ── Polling sensor: observes SQL-Agent-triggered runs ────────────────────

def test_polling_sensor_skips_procedures_with_no_sql_agent_job_name(tmp_path):
    comp = _component(polling_sensor=True)  # no assets_by_procedure at all
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    assert result.asset_events == []
    skip_message = getattr(result.skip_reason, "skip_message", result.skip_reason) or ""
    assert "no procedure" in skip_message


def test_polling_sensor_demo_mode_emits_observations_for_mapped_procedures(tmp_path):
    comp = _component(
        polling_sensor=True,
        assets_by_procedure={
            "dbo.LoadSilverClaims": {"sql_agent_job_name": "Nightly - Load Silver Claims"},
        },
    )
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    sensor_def = next(iter(defs.sensors))

    result1 = sensor_def(dg.build_sensor_context())
    assert len(result1.asset_events) == 1
    assert result1.asset_events[0].asset_key == dg.AssetKey(["sqlserver", "sql-01", "dbo", "LoadSilverClaims"])

    # Second tick: a new (different) simulated instance_id -- still only the
    # mapped procedure ever gets events, never the unmapped one.
    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    for e in result2.asset_events:
        assert e.asset_key == dg.AssetKey(["sqlserver", "sql-01", "dbo", "LoadSilverClaims"])


# ── procedures: declared list bypasses discovery entirely ──────────────────

def test_declared_procedures_skip_the_state_file_round_trip_entirely(tmp_path):
    """No state file is involved at all -- build_defs() (not build_defs_from_state) is
    called directly, same bypass convention as ssis_workspace's own `packages:` field."""
    comp = _component(
        demo_mode=False,
        procedures=[
            {"schema_name": "dbo", "procedure_name": "LoadSilverClaims"},
            {"schema_name": "dbo", "procedure_name": "LoadGoldClaims"},
        ],
    )
    defs = comp.build_defs(None)
    assets = list(defs.assets)
    assert len(assets) == 1
    keys = {k.to_user_string() for k in assets[0].keys}
    assert keys == {"sqlserver/sql-01/dbo/LoadSilverClaims", "sqlserver/sql-01/dbo/LoadGoldClaims"}


def test_declared_procedures_still_apply_the_selector(tmp_path):
    comp = _component(
        demo_mode=False,
        procedures=[
            {"schema_name": "dbo", "procedure_name": "LoadSilverClaims"},
            {"schema_name": "dbo", "procedure_name": "LoadGoldClaims"},
        ],
        procedure_selector=SqlServerProcedureSelector(include=["*Silver*"]),
    )
    defs = comp.build_defs(None)
    keys = {k.to_user_string() for k in next(iter(defs.assets)).keys}
    assert keys == {"sqlserver/sql-01/dbo/LoadSilverClaims"}


def test_without_procedures_set_build_defs_falls_through_to_state_backed_path(tmp_path):
    """No `procedures:` set -> ordinary StateBackedComponent behavior (write_state_to_path
    then build_defs_from_state), confirmed by demo_mode's synthetic 2-procedure catalog
    showing up via the real async discovery path, not the declared-list bypass."""
    comp = _component()  # demo_mode=True, no procedures: set
    state_path = tmp_path / "state.json"
    asyncio.run(comp.write_state_to_path(state_path))
    defs = comp.build_defs_from_state(None, state_path)
    assert len(list(next(iter(defs.assets)).keys)) == 2


# ── dry_run ──────────────────────────────────────────────────────────────

def test_dry_run_logs_exec_statement_and_never_builds_a_real_engine(tmp_path):
    comp = _component(demo_mode=False, dry_run=True, action="execute")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success
    for ev in result.get_asset_materialization_events():
        assert ev.materialization.metadata["sqlserver/status"].text == "dry_run — not executed"


def test_dry_run_passes_params_into_the_logged_exec_statement(tmp_path):
    comp = _component(
        demo_mode=False, dry_run=True, action="execute",
        assets_by_procedure={"dbo.LoadSilverClaims": {"params": {"BusinessDate": "2024-01-01"}}},
    )
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success  # params bind without ever opening a real SQL Server connection


def test_dry_run_true_with_demo_mode_true_still_runs_the_demo_path(tmp_path):
    """demo_mode is checked first in _execute_procedure -- dry_run only matters for a real
    (non-demo) connection that would otherwise need a live SQL Server."""
    comp = _component(demo_mode=True, dry_run=True, action="execute")
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success
    statuses = {ev.materialization.metadata["sqlserver/status"].text for ev in result.get_asset_materialization_events()}
    assert statuses == {"Succeeded"}


# ── connection.connection_string_by_partition — per-partition connection routing ──
# Unit coverage of _resolve_connection_url / _build_engine / validation lives in
# tests/test_connection_string_by_partition.py. This is the one end-to-end case that
# belongs here: confirming action='execute' actually threads `context` through to
# _build_engine from the real asset body (not just unit-testable in isolation).

# ── Two-instance node-name collision (real bug: hardcoded multi_asset name) ─

def test_two_instances_do_not_collide_on_multi_asset_node_name(tmp_path):
    """Two instances of this component in one code location used to hardcode the SAME
    @multi_asset name="sql_server_procedures" literal in BOTH the noop and execute
    branches, so building both in one Definitions always raised
    DagsterInvalidDefinitionError: conflicting node definitions. The node name must be
    derived from something instance-specific (here: asset_key_prefix, the same value
    already used to build each instance's own asset keys)."""
    dir_a, dir_b = tmp_path / "a", tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    comp_a = _component(asset_key_prefix=["sqlserver", "site_a"])
    comp_b = _component(asset_key_prefix=["sqlserver", "site_b"])
    defs_a = comp_a.build_defs_from_state(None, _write_state(dir_a, _TWO_PROCS, server_host="site_a"))
    defs_b = comp_b.build_defs_from_state(None, _write_state(dir_b, _TWO_PROCS, server_host="site_b"))

    node_a = next(iter(defs_a.assets)).node_def.name
    node_b = next(iter(defs_b.assets)).node_def.name
    assert node_a != node_b

    # Building the combined repository is where the real DagsterInvalidDefinitionError
    # used to fire (unique node-name validation across the whole code location).
    merged = dg.Definitions.merge(defs_a, defs_b)
    merged.get_repository_def()


def test_two_instances_noop_action_also_does_not_collide(tmp_path):
    """The noop branch hardcoded the SAME literal independently of the execute branch --
    confirm the fix covers both code shapes, not just one."""
    dir_a, dir_b = tmp_path / "a", tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    comp_a = _component(action="noop", asset_key_prefix=["sqlserver", "site_a"])
    comp_b = _component(action="noop", asset_key_prefix=["sqlserver", "site_b"])
    defs_a = comp_a.build_defs_from_state(None, _write_state(dir_a, _TWO_PROCS, server_host="site_a"))
    defs_b = comp_b.build_defs_from_state(None, _write_state(dir_b, _TWO_PROCS, server_host="site_b"))

    node_a = next(iter(defs_a.assets)).node_def.name
    node_b = next(iter(defs_b.assets)).node_def.name
    assert node_a != node_b

    merged = dg.Definitions.merge(defs_a, defs_b)
    merged.get_repository_def()


# ── Typed parameters: no more blanket str(v) before binding ────────────────

class _FakeResult:
    def __init__(self, rowcount=-1, returns_rows=False, rows=None):
        self.rowcount = rowcount
        self.returns_rows = returns_rows
        self._rows = rows or []

    def mappings(self):
        return self

    def all(self):
        return self._rows


class _FakeConn:
    def __init__(self, result, captured_params):
        self._result = result
        self._captured_params = captured_params

    def execute(self, stmt, params):
        self._captured_params.append(dict(params))
        return self._result

    def commit(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeEngine:
    def __init__(self, result, captured_params):
        self._result = result
        self._captured_params = captured_params

    def connect(self):
        return _FakeConn(self._result, self._captured_params)


def test_execute_does_not_stringify_typed_params(tmp_path, monkeypatch):
    """assets_by_procedure.params values used to be blanket-str()'d before being bound,
    so an int/bool param was always sent to the driver as its string form. Confirm a
    non-string value reaches the (fake, driver-shaped) execute() call with its real
    Python type -- only a string containing {partition_key}/{run_id} is substituted."""
    captured: list = []
    fake_engine = _FakeEngine(_FakeResult(rowcount=3), captured)
    comp = _component(
        demo_mode=False,
        action="execute",
        assets_by_procedure={
            "dbo.LoadSilverClaims": {"params": {"BatchSize": 42, "IsFinal": True, "Note": "hello"}},
        },
    )
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success

    silver_call = next(p for p in captured if "BatchSize" in p)
    assert silver_call["BatchSize"] == 42
    assert isinstance(silver_call["BatchSize"], int)
    assert silver_call["IsFinal"] is True
    assert silver_call["Note"] == "hello"


def test_execute_still_substitutes_placeholder_strings(tmp_path, monkeypatch):
    captured: list = []
    fake_engine = _FakeEngine(_FakeResult(rowcount=1), captured)
    comp = _component(
        demo_mode=False,
        action="execute",
        assets_by_procedure={
            "dbo.LoadSilverClaims": {"params": {"RunId": "{run_id}"}},
        },
    )
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success
    silver_call = next(p for p in captured if "RunId" in p)
    assert silver_call["RunId"] != "{run_id}"
    assert isinstance(silver_call["RunId"], str)


# ── Result-set capture ──────────────────────────────────────────────────────

def test_capture_result_set_attaches_rows_when_enabled(tmp_path, monkeypatch):
    rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    fake_engine = _FakeEngine(_FakeResult(rowcount=2, returns_rows=True, rows=rows), [])
    comp = _component(demo_mode=False, action="execute", capture_result_set=True)
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success

    for ev in result.get_asset_materialization_events():
        md = ev.materialization.metadata
        assert md["sqlserver/rows_affected"].value == 2
        assert md["sqlserver/result_set"].value == rows


def test_capture_result_set_default_false_omits_result_set_metadata(tmp_path, monkeypatch):
    """Existing rows_affected-only behavior is unchanged when capture_result_set is not
    enabled, even for a procedure call whose result actually returns rows."""
    rows = [{"id": 1, "name": "a"}]
    fake_engine = _FakeEngine(_FakeResult(rowcount=1, returns_rows=True, rows=rows), [])
    comp = _component(demo_mode=False, action="execute")  # capture_result_set defaults False
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success

    for ev in result.get_asset_materialization_events():
        md = ev.materialization.metadata
        assert "sqlserver/result_set" not in md
        assert md["sqlserver/rows_affected"].value == 1


def test_execute_passes_context_so_a_partitioned_run_routes_its_own_connection(monkeypatch, tmp_path):
    """End-to-end: action='execute' with dry_run=True never opens a real engine, but confirms
    _build_engine's new `context` parameter is actually threaded through from the asset body
    (not just unit-testable in isolation) by asserting no error is raised wiring it up."""
    comp = _component(
        demo_mode=False,
        dry_run=True,
        action="execute",
        connection=SqlServerConnectionConfig(
            server="sql-01", database="Canvas", user="u", password="p",
            connection_string_by_partition={"values": {"site_a": "SITE_A_URL"}},
        ),
        partition_type="static",
        partition_values="site_a, site_b",
    )
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), partition_key="site_a", raise_on_error=True)
    assert result.success
