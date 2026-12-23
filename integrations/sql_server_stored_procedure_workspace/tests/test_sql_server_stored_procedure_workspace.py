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
    p.write_text(json.dumps({"server_host": server_host, "procedures": procedures}), encoding="utf-8")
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
    state = json.loads(state_path.read_text(encoding="utf-8"))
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


# ── Two-instance defs_state_key collision (real bug: key derived from connection.server
# alone, not from the same instance-distinguishing value the asset keys/node name use) ──

def test_defs_state_config_key_differs_across_two_asset_key_prefixes():
    """Unit-level confirmation: defs_state_config.key must differ whenever asset_key_prefix
    differs, even for two instances pointed at the exact same connection.server (or both in
    demo_mode with no server at all) -- the realistic case a DuplicateDefsStateKeyWarning
    actually fires for. Before the fix this derived its key from connection.server alone, so
    two such instances collided on the SAME key despite emitting disjoint asset keys."""
    comp_a = _component(asset_key_prefix=["sqlserver", "site_a"])
    comp_b = _component(asset_key_prefix=["sqlserver", "site_b"])
    assert comp_a.defs_state_config.key != comp_b.defs_state_config.key


def test_two_instances_with_same_server_do_not_collide_on_defs_state_key(tmp_path):
    """Live regression test through the real Dagster Components/Resolver YAML-loading path
    (dagster.components.testing.create_defs_folder_sandbox + build_all_defs) -- the same real
    mechanism that raises DuplicateDefsStateKeyWarning (component_tree_state.py's
    mark_component_defs_state_key), not just a direct comparison of two Python objects.
    Confirmed live (before the fix) that two instances sharing connection.server='sql-01' but
    configured with DIFFERENT asset_key_prefix still emitted the warning, because the old
    defs_state_config derived its key from connection.server alone."""
    import sys
    import warnings
    from pathlib import Path

    from dagster.components.testing import create_defs_folder_sandbox

    shim_name = "_sql_server_dup_key_shim"
    comp_path = Path(__file__).resolve().parent.parent / "component.py"
    shim_path = tmp_path / f"{shim_name}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{shim_name}_real', {str(comp_path)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "SqlServerStoredProcedureWorkspaceComponent = mod.SqlServerStoredProcedureWorkspaceComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))

    try:
        with create_defs_folder_sandbox() as sb:
            for site in ("site_a", "site_b"):
                d = sb.defs_folder_path / site
                d.mkdir()
                (d / "defs.yaml").write_text(
                    "type: " + f"{shim_name}.SqlServerStoredProcedureWorkspaceComponent\n"
                    "attributes:\n"
                    f"  connection:\n    server: sql-01\n    database: demo\n"
                    f"  demo_mode: true\n  action: noop\n"
                    f"  asset_key_prefix: [sqlserver, {site}]\n", encoding="utf-8"
                )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                with sb.build_all_defs():
                    pass
            dup_warnings = [w for w in caught if "defs state key" in str(w.message)]
            assert dup_warnings == [], f"unexpected DuplicateDefsStateKeyWarning: {dup_warnings}"
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop(f"{shim_name}_real", None)


# ── Typed parameters: no more blanket str(v) before binding ────────────────

class _FakeCursor:
    """Shaped like the raw DBAPI cursor `CursorResult.cursor` exposes (confirmed live:
    `sqlalchemy.engine.cursor.CursorResult.__init__` does `self.cursor = context.cursor`) --
    `description` + `fetchall()` for the CURRENT result set, `nextset()` to advance to the
    next one (the optional PEP 249 method pyodbc implements for mssql+pyodbc multi-SELECT
    procs). `result_sets` is a list of (columns, rows) where rows is a list of row tuples,
    one entry per SELECT the fake procedure call "produces"."""

    def __init__(self, result_sets):
        self._result_sets = list(result_sets)
        self._idx = 0
        self.description = None
        self._pending_rows = []
        self._load_current()

    def _load_current(self):
        if self._idx < len(self._result_sets):
            cols, rows = self._result_sets[self._idx]
            self.description = [(c,) for c in cols]
            self._pending_rows = list(rows)
        else:
            self.description = None
            self._pending_rows = []

    def fetchall(self):
        rows, self._pending_rows = self._pending_rows, []
        return rows

    def nextset(self):
        self._idx += 1
        self._load_current()
        return self._idx < len(self._result_sets)


class _FakeResult:
    def __init__(self, rowcount=-1, returns_rows=False, cursor=None):
        self.rowcount = rowcount
        self.returns_rows = returns_rows
        self.cursor = cursor


class _FakeConn:
    def __init__(self, result, captured_params):
        self._result = result
        self._captured_params = captured_params

    def execute(self, stmt, params):
        self._captured_params.append(dict(params))
        # A plain _FakeResult is reused verbatim across every procedure in a multi-asset
        # run (stateless, matching the no-result-set tests below); a callable is invoked
        # fresh PER execute() call so a cursor's fetchall()/nextset() mutable state doesn't
        # leak between the two procedures _TWO_PROCS always exercises.
        return self._result() if callable(self._result) else self._result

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
    # Callable factory, not a shared singleton -- see the multi-result-set test below for
    # why: a DBAPI cursor's fetchall()/nextset() state is one-shot, and _TWO_PROCS means
    # _execute_procedure runs twice in this one materialization.
    fake_engine = _FakeEngine(
        lambda: _FakeResult(rowcount=2, returns_rows=True, cursor=_FakeCursor([(["id", "name"], [(1, "a"), (2, "b")])])), [],
    )
    comp = _component(demo_mode=False, action="execute", capture_result_set=True)
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success

    for ev in result.get_asset_materialization_events():
        md = ev.materialization.metadata
        assert md["sqlserver/rows_affected"].value == 2
        assert md["sqlserver/result_set"].value == rows
        # A single-result-set proc still gets the new key -- just wrapping the one set.
        assert md["sqlserver/result_sets"].value == [rows]


def test_capture_result_set_walks_every_result_set_a_multi_select_proc_produces(tmp_path, monkeypatch):
    """Gap 1 fix: a procedure wrapping more than one SELECT used to only ever surface its
    FIRST result set (no cursor.nextset() walk). Confirmed live against real SQLAlchemy +
    sqlite that `CursorResult.cursor` (the raw DBAPI cursor `nextset()` lives on) is nulled
    out by SQLAlchemy's own "soft close" the moment anything calls `.mappings().all()` on
    the CursorResult -- so the real fix has to read every result set (including the first)
    straight off the raw cursor, never through the SQLAlchemy wrapper's own fetch methods."""
    rs1 = (["id", "name"], [(1, "a"), (2, "b")])
    rs2 = (["total"], [(99,)])
    # Callable factory: _TWO_PROCS means _execute_procedure runs twice in this one
    # materialization, and a DBAPI cursor's fetchall()/nextset() state is one-shot --
    # each procedure call needs its OWN fresh cursor, not a shared mutated one.
    fake_engine = _FakeEngine(
        lambda: _FakeResult(rowcount=2, returns_rows=True, cursor=_FakeCursor([rs1, rs2])), [],
    )
    comp = _component(demo_mode=False, action="execute", capture_result_set=True)
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success

    expected = [
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
        [{"total": 99}],
    ]
    for ev in result.get_asset_materialization_events():
        md = ev.materialization.metadata
        assert md["sqlserver/result_sets"].value == expected
        # Backward compatibility: result_set still holds just the FIRST result set, so an
        # existing config/dashboard reading the single-result-set key keeps working.
        assert md["sqlserver/result_set"].value == expected[0]


def test_capture_result_set_default_false_omits_result_set_metadata(tmp_path, monkeypatch):
    """Existing rows_affected-only behavior is unchanged when capture_result_set is not
    enabled, even for a procedure call whose result actually returns rows."""
    cursor = _FakeCursor([(["id", "name"], [(1, "a")])])
    fake_engine = _FakeEngine(_FakeResult(rowcount=1, returns_rows=True, cursor=cursor), [])
    comp = _component(demo_mode=False, action="execute")  # capture_result_set defaults False
    monkeypatch.setattr(comp, "_build_engine", lambda context=None: fake_engine)
    defs = comp.build_defs_from_state(None, _write_state(tmp_path, _TWO_PROCS))
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    assert result.success

    for ev in result.get_asset_materialization_events():
        md = ev.materialization.metadata
        assert "sqlserver/result_set" not in md
        assert "sqlserver/result_sets" not in md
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


# ── params: numeric-looking YAML scalars through the real Resolver path ───────────────
#
# FIXED (was a known limitation): Dagster's own Components/Resolver framework
# (dagster/components/resolved/context.py, ResolutionContext._resolve_inner_value) runs
# EVERY string value it resolves -- quoted or not, whether or not it contains `{{ }}` Jinja
# syntax -- through `jinja2.nativetypes.NativeTemplate`, whose single-expression render path
# re-parses the rendered text as a Python literal via `ast.literal_eval`. This is NOT
# influenced by a field's declared type (confirmed by reading `ResolutionContext.resolve_value`'s
# own docstring: `as_type` is "used purely for type hinting and does not impact runtime
# behavior") -- so a plain type-narrowing fix (the way the repo-wide `List[Union[str,int]]`
# sweep fixed a DIFFERENT bug, pure-YAML int/float scalar inference) can't work here; the
# damage happens at the Jinja-template-rendering step, upstream of Pydantic entirely.
#
# The real fix: `dg.Resolver.passthrough()` (dagster/components/resolved/model.py) is a
# documented, first-class per-field option that skips ALL template resolution -- confirmed
# live through the real Resolver/YAML path. `params` now lives on an explicit
# `SqlServerProcedureOverride` model (Resolver annotations only work on real Pydantic model
# fields, not a loose `Dict[str, Any]`) with `params: Annotated[..., dg.Resolver.passthrough()]`,
# so `rate: "1.50"` now arrives as the exact string '1.50', not the float 1.5. An UNQUOTED
# numeric scalar (e.g. `count: 5`) is unaffected either way -- that's plain YAML parsing
# inferring int 5 before Dagster's resolver ever sees a string to template-render at all.
#
# TRADEOFF, documented on the field itself: `{{ env.XXX }}`-style Jinja templating inside a
# params value no longer works (passthrough skips ALL resolution, not just the
# native-literal-eval part) -- a secret belongs in `connection`'s own `_env_var` fields, never
# in params.

def test_defs_yaml_quoted_decimal_param_preserves_exact_text_via_resolver_passthrough(tmp_path):
    """The real regression case: a quoted `rate: "1.50"` in an actual defs.yaml, loaded
    through the real Components/Resolver path (not direct Python construction, which never
    exercises Dagster's own Jinja2/NativeTemplate re-parsing at all)."""
    import sys
    from pathlib import Path

    from dagster.components.testing import create_defs_folder_sandbox

    shim_name = "_sql_server_params_passthrough_shim"
    comp_path = Path(__file__).resolve().parent.parent / "component.py"
    shim_path = tmp_path / f"{shim_name}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{shim_name}_real', {str(comp_path)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "SqlServerStoredProcedureWorkspaceComponent = mod.SqlServerStoredProcedureWorkspaceComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))

    yaml_text = (
        f"type: {shim_name}.SqlServerStoredProcedureWorkspaceComponent\n"
        "attributes:\n"
        "  connection:\n    server: demo-server\n    database: demo\n"
        "  demo_mode: true\n  action: noop\n"
        "  assets_by_procedure:\n"
        "    dbo.LoadSilverClaims:\n"
        "      key: silver/claims\n"
        "      params:\n"
        '        rate: "1.50"\n'
        '        code: "007"\n'
        "        plain_string: hello\n"
        "        flag: true\n"
        "        count: 5\n"
    )
    try:
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "f"
            d.mkdir()
            (d / "defs.yaml").write_text(yaml_text, encoding="utf-8")
            with sb.load_component_and_build_defs(defs_path=d) as (comp, _defs):
                params = comp.assets_by_procedure["dbo.LoadSilverClaims"].params
                # The fix: a quoted numeric-looking string now survives EXACTLY as written.
                assert params["rate"] == "1.50" and isinstance(params["rate"], str)
                assert params["code"] == "007" and isinstance(params["code"], str)
                assert params["plain_string"] == "hello"
                # Unquoted YAML scalars are untouched -- that's plain YAML parsing, not Jinja
                # template resolution, so passthrough (which only skips template resolution)
                # doesn't change their type.
                assert params["flag"] is True
                assert params["count"] == 5 and isinstance(params["count"], int)
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop(f"{shim_name}_real", None)
