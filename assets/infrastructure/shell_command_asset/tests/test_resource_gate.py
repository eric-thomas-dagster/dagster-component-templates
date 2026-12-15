"""resource_gate on shell_command_asset: the command runs inside the hold; dry runs and a closed
run window take nothing."""
import contextlib
import sys

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class RecordingGate:
    def __init__(self, marker=None):
        self.events = []
        self.marker = marker

    @contextlib.contextmanager
    def acquire(self, holder, counters=None, locks=None, timeout_seconds=None, log=None):
        self.events.append(("acquire", holder, counters, locks))
        try:
            yield "h1"
        finally:
            # the command already ran when the hold is released
            self.events.append(("release", self.marker.exists() if self.marker else None))


def _python_cmd(code):
    return f'"{sys.executable}" -c "{code}"'


def test_command_runs_inside_the_hold(mod, tmp_path):
    marker = tmp_path / "ran.txt"
    gate = RecordingGate(marker)
    comp = mod.ShellCommandAssetComponent(
        asset_name="job_a", command=_python_cmd(f"open(r'{marker}', 'w').write('x')"),
        resource_gate={"counters": {"tape": 1}, "locks": {"ledger": "shared"}},
    )
    (asset_def,) = comp.build_defs(None).assets
    assert "resource_gate" in asset_def.required_resource_keys
    assert dg.materialize([asset_def], resources={"resource_gate": gate}).success
    (kind, holder, counters, locks), release = gate.events
    assert counters == {"tape": 1} and locks == {"ledger": "shared"} and holder.endswith(":job_a")
    assert release == ("release", True)


def test_failed_command_still_releases(mod):
    gate = RecordingGate()
    comp = mod.ShellCommandAssetComponent(asset_name="job_b", command=_python_cmd("raise SystemExit(3)"), resource_gate={"counters": {"tape": 1}})
    (asset_def,) = comp.build_defs(None).assets
    assert not dg.materialize([asset_def], resources={"resource_gate": gate}, raise_on_error=False).success
    assert [e[0] for e in gate.events] == ["acquire", "release"]


def test_dry_run_and_closed_window_take_nothing(mod):
    (dry,) = mod.ShellCommandAssetComponent(asset_name="d", command="echo hi", dry_run=True, resource_gate={"counters": {"c": 1}}).build_defs(None).assets
    assert "resource_gate" not in dry.required_resource_keys
    assert dg.materialize([dry]).success
    gate = RecordingGate()
    (closed,) = mod.ShellCommandAssetComponent(
        asset_name="w", command="echo hi", run_window_only_on=["1999-01-01"], on_window_closed="continue",
        resource_gate={"counters": {"c": 1}},
    ).build_defs(None).assets
    assert dg.materialize([closed], resources={"resource_gate": gate}).success
    assert gate.events == []


def test_no_gate_by_default(mod):
    (asset_def,) = mod.ShellCommandAssetComponent(asset_name="p", command="echo hi").build_defs(None).assets
    assert "resource_gate" not in asset_def.required_resource_keys
