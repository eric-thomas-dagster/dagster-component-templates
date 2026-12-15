"""resource_gate on this component: the gate is taken before the step's work and released after;
a dry run takes nothing; unset means no gate and no extra resource; a malformed spec fails at load."""
import contextlib

import dagster as dg
import pytest

from .conftest import load_component_module

KW = {"asset_name": "copy_job", "source_url": "file:///tmp/a.txt", "dest_url": "file:///tmp/b.txt"}


@pytest.fixture()
def mod():
    return load_component_module()


class GateBlocks(Exception):
    pass


class RecordingGate:
    """Records the acquire, then refuses: the step must never reach its own work."""

    def __init__(self):
        self.events = []

    @contextlib.contextmanager
    def acquire(self, holder, counters=None, locks=None, timeout_seconds=None, log=None):
        self.events.append(("acquire", holder, counters, locks, timeout_seconds))
        raise GateBlocks("held elsewhere")
        yield  # pragma: no cover


def _asset(mod, **extra):
    (asset_def,) = mod.ObjectStoreCopyAssetComponent(**{**KW, **extra}).build_defs(None).assets
    return asset_def


def test_gate_is_taken_before_the_work(mod):
    gate = RecordingGate()
    spec = {"counters": {"tape": 2}, "locks": {"ledger": "exclusive"}, "timeout_seconds": 5}
    asset_def = _asset(mod, resource_gate=spec)
    assert "resource_gate" in asset_def.required_resource_keys
    result = dg.materialize([asset_def], resources={"resource_gate": gate}, raise_on_error=False)
    assert not result.success
    ((kind, holder, counters, locks, timeout),) = gate.events
    assert (counters, locks, timeout) == ({"tape": 2}, {"ledger": "exclusive"}, 5)
    assert "GateBlocks" in str(result.get_step_failure_events()[0].event_specific_data.error)


def test_custom_resource_key(mod):
    asset_def = _asset(mod, resource_gate={"resource_key": "shared_gate", "counters": {"c": 1}})
    assert "shared_gate" in asset_def.required_resource_keys


def test_dry_run_takes_nothing(mod):
    asset_def = _asset(mod, dry_run=True, resource_gate={"counters": {"c": 1}})
    assert "resource_gate" not in asset_def.required_resource_keys


def test_no_gate_by_default(mod):
    assert "resource_gate" not in _asset(mod).required_resource_keys


@pytest.mark.parametrize("bad", [{"counters": {}}, {"counters": {"c": 0}}, {"locks": {"l": "both"}}, {"nope": 1}])
def test_malformed_spec_fails_at_load(mod, bad):
    with pytest.raises(Exception):
        mod.ObjectStoreCopyAssetComponent(**KW, resource_gate=bad)
