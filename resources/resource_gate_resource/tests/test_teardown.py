"""teardown_after_execution disposes the gate's pooled engine (and is a no-op when unused)."""
from unittest import mock

import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


def _gate(tmp_path):
    return mod.ResourceGateResource(database_url=f"sqlite:///{(tmp_path / 'gate.db').as_posix()}")


def test_teardown_disposes_the_engine_after_a_run(tmp_path):
    gate = _gate(tmp_path)
    seen = {}

    @dg.asset
    def uses_gate(resource_gate: mod.ResourceGateResource):
        hold, _ = resource_gate.try_acquire("h", locks={"ledger": "exclusive"})
        resource_gate.release(hold)
        engine = mod._ENGINES[(resource_gate._url(), resource_gate.table_prefix)][0]
        seen["dispose"] = mock.patch.object(engine, "dispose", wraps=engine.dispose).start()

    try:
        assert dg.materialize([uses_gate], resources={"resource_gate": gate}).success
        seen["dispose"].assert_called_once()
    finally:
        mock.patch.stopall()


def test_teardown_runs_when_the_step_fails(tmp_path):
    gate = _gate(tmp_path)
    gate.try_acquire("warm", counters={})  # creates + caches the engine
    engine = mod._ENGINES[(gate._url(), gate.table_prefix)][0]

    @dg.asset
    def boom(resource_gate: mod.ResourceGateResource):
        raise RuntimeError("step failed")

    with mock.patch.object(engine, "dispose") as dispose:
        result = dg.materialize([boom], resources={"resource_gate": gate}, raise_on_error=False)
    assert not result.success
    dispose.assert_called_once()


def test_teardown_without_an_engine_is_a_noop(tmp_path):
    gate = _gate(tmp_path / "never")
    with mock.patch.object(mod, "_ENGINES", {}) as engines:
        with gate.yield_for_execution(dg.build_init_resource_context()):
            pass
        assert engines == {}


def test_teardown_with_unset_env_var_is_a_noop(monkeypatch):
    monkeypatch.delenv("GATE_URL_UNSET_FOR_TEST", raising=False)
    gate = mod.ResourceGateResource(database_url_env_var="GATE_URL_UNSET_FOR_TEST")
    gate.teardown_after_execution(dg.build_init_resource_context())


def test_dispose_error_is_logged_not_raised(tmp_path):
    gate = _gate(tmp_path)
    gate.try_acquire("warm", counters={})
    engine = mod._ENGINES[(gate._url(), gate.table_prefix)][0]
    with mock.patch.object(engine, "dispose", side_effect=RuntimeError("nope")):
        gate.teardown_after_execution(dg.build_init_resource_context())
    # the engine is still usable afterwards
    assert gate.try_acquire("again", counters={})[0]
