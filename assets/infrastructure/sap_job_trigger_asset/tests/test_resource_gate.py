"""resource_gate on the SAP trigger: the gate is taken before any RFC call and released after the job
ends; a dry run takes nothing; unset means no gate and no extra resource; a malformed spec fails at load."""
import contextlib

import dagster as dg
import pytest

from .test_sap_job_trigger_asset import FakeRFCResource, _make_component, mod  # noqa: F401
from .test_controlm_sap_asks import _conn, _documented, _names  # noqa: F401


class GateBlocks(Exception):
    pass


class RefusingGate:
    """Records the acquire, then refuses: the step must never reach SAP."""

    def __init__(self):
        self.events = []

    @contextlib.contextmanager
    def acquire(self, holder, counters=None, locks=None, timeout_seconds=None, log=None):
        self.events.append(("acquire", counters, locks, timeout_seconds))
        raise GateBlocks("held elsewhere")
        yield  # pragma: no cover


class HoldingGate:
    """Grants the hold and records what SAP calls ran while it was held."""

    def __init__(self, conn):
        self.conn = conn
        self.events = []

    @contextlib.contextmanager
    def acquire(self, holder, counters=None, locks=None, timeout_seconds=None, log=None):
        self.events.append(("acquire", len(self.conn.calls)))
        try:
            yield
        finally:
            self.events.append(("release", len(self.conn.calls)))


def _asset(mod, **extra):
    return _make_component(mod, **extra).build_defs(context=None).assets[0]


def test_gate_is_taken_before_any_rfc_call(mod):
    conn = _conn()
    gate = RefusingGate()
    spec = {"counters": {"sap_batch": 2}, "locks": {"gl_close": "exclusive"}, "timeout_seconds": 5}
    asset_def = _asset(mod, resource_gate=spec)
    assert {"sap_ecc", "resource_gate"} <= set(asset_def.required_resource_keys)
    result = dg.materialize([asset_def], resources={"sap_ecc": FakeRFCResource(conn), "resource_gate": gate}, raise_on_error=False)
    assert not result.success
    assert gate.events == [("acquire", {"sap_batch": 2}, {"gl_close": "exclusive"}, 5)]
    assert conn.calls == []


def test_gate_is_held_for_the_whole_job(mod):
    conn = _conn()
    gate = HoldingGate(conn)
    asset_def = _asset(mod, resource_gate={"counters": {"sap_batch": 1}})
    result = dg.materialize([asset_def], resources={"sap_ecc": FakeRFCResource(conn), "resource_gate": gate})
    assert result.success
    assert gate.events[0] == ("acquire", 0)
    assert gate.events[1] == ("release", len(conn.calls))
    assert "BAPI_XBP_JOB_STATUS_GET" in _names(conn)


def test_custom_resource_key(mod):
    asset_def = _asset(mod, resource_gate={"resource_key": "shared_gate", "counters": {"c": 1}})
    assert "shared_gate" in asset_def.required_resource_keys


def test_dry_run_takes_nothing(mod):
    asset_def = _asset(mod, dry_run=True, resource_gate={"counters": {"c": 1}})
    assert "resource_gate" not in asset_def.required_resource_keys


def test_no_gate_by_default(mod):
    keys = set(_asset(mod).required_resource_keys)
    assert "resource_gate" not in keys and "sap_ecc" in keys


@pytest.mark.parametrize("bad", [{"counters": {}}, {"counters": {"c": 0}}, {"locks": {"l": "both"}}, {"nope": 1}])
def test_malformed_spec_fails_at_load(mod, bad):
    with pytest.raises(Exception):
        _make_component(mod, resource_gate=bad)
