"""on_window_closed (skip_downstream | continue) and failure_check (none | warn) on the chain, run
through real materializations with a downstream asset."""
import sys

import dagster as dg
import pytest

from .conftest import load_component_module

CLOSED = {"run_window": "00:00-24:00 UTC", "run_window_only_on": ["2000-01-01"]}  # never today
PY = sys.executable


@pytest.fixture()
def mod():
    return load_component_module()


@dg.asset(deps=["chain"])
def down():
    return 1


def _step(step_id, code, **kw):
    return {"id": step_id, "type": "command", "interpreter": PY, "command": code, **kw}


def _run(defs, *extra):
    return dg.materialize(
        [*defs.assets, *extra, *(defs.asset_checks or [])],
        resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False,
    )


def _keys(result):
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


def test_default_skip_downstream_skips_the_chain_and_its_downstream(mod):
    c = mod.TaskChainAssetComponent(asset_key="chain", steps=[_step("a", "print(1)")], **CLOSED)
    result = _run(c.build_defs(None), down)
    assert result.success and _keys(result) == set()


def test_continue_materializes_with_skipped_metadata_runs_no_step_and_downstream_runs(mod, tmp_path):
    marker = tmp_path / "ran.txt"
    c = mod.TaskChainAssetComponent(
        asset_key="chain", steps=[_step("a", f"open(r'{marker}', 'w').write('x')")],
        on_window_closed="continue", **CLOSED,
    )
    result = _run(c.build_defs(None), down)
    assert result.success and _keys(result) == {"chain", "down"}
    md = result.asset_materializations_for_node("chain")[0].metadata
    assert md["skipped"].value is True and md["skip_reason"].value == "window_closed"
    assert not marker.exists()


def _check_evals(result):
    return [e.event_specific_data for e in result.all_events if e.event_type_value == "ASSET_CHECK_EVALUATION"]


def test_failure_check_none_declares_no_check(mod):
    assert not mod.TaskChainAssetComponent(asset_key="chain", steps=[_step("a", "print(1)")]).build_defs(None).asset_checks


def test_failure_check_warn_fails_with_warn_when_a_step_failure_was_tolerated(mod):
    c = mod.TaskChainAssetComponent(
        asset_key="chain", failure_check="warn",
        steps=[_step("a", "import sys; sys.exit(1)", continue_on_failure=True), _step("b", "print(2)")],
    )
    result = _run(c.build_defs(None), down)
    assert result.success and _keys(result) == {"chain", "down"}
    assert result.asset_materializations_for_node("chain")[0].metadata["failed_steps"].value == ["a"]
    [ev] = _check_evals(result)
    assert ev.check_name == "tolerated_failure" and ev.passed is False
    assert ev.severity == dg.AssetCheckSeverity.WARN and ev.metadata["failed_steps"].value == ["a"]


def test_failure_check_warn_passes_when_every_step_succeeds(mod):
    c = mod.TaskChainAssetComponent(asset_key="chain", failure_check="warn", steps=[_step("a", "print(1)")])
    [ev] = _check_evals(_run(c.build_defs(None)))
    assert ev.passed is True
