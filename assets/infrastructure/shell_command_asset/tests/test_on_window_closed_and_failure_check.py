"""on_window_closed (skip_downstream | continue) and failure_check (none | warn), run through real
materializations with a downstream asset."""
import dagster as dg
import pytest

from .conftest import load_component_module

CLOSED = {"run_window": "00:00-24:00 UTC", "run_window_only_on": ["2000-01-01"]}  # never today


@pytest.fixture()
def mod():
    return load_component_module()


@dg.asset(deps=["w"])
def down():
    return 1


def _run(defs, *extra):
    return dg.materialize(
        [*defs.assets, *extra, *(defs.asset_checks or [])],
        resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False,
    )


def _keys(result):
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


def test_default_skip_downstream_skips_the_asset_and_its_downstream(mod):
    c = mod.ShellCommandAssetComponent(asset_name="w", interpreter="python", command="print(1)", **CLOSED)
    assert c.on_window_closed == "skip_downstream"
    result = _run(c.build_defs(None), down)
    assert result.success and _keys(result) == set()


@pytest.mark.parametrize("return_last_stdout_line", [False, True])
def test_continue_materializes_with_skipped_metadata_and_downstream_runs(mod, tmp_path, return_last_stdout_line):
    marker = tmp_path / "ran.txt"
    c = mod.ShellCommandAssetComponent(
        asset_name="w", interpreter="python", command=f"open(r'{marker}', 'w').write('x')",
        on_window_closed="continue", return_last_stdout_line=return_last_stdout_line, **CLOSED,
    )
    result = _run(c.build_defs(None), down)
    assert result.success and _keys(result) == {"w", "down"}
    md = result.asset_materializations_for_node("w")[0].metadata
    assert md["skipped"].value is True and md["skip_reason"].value == "window_closed"
    assert md["run_window_only_on"].value == ["2000-01-01"]
    assert not marker.exists()  # no work done


def test_continue_with_an_open_window_runs_the_command(mod):
    c = mod.ShellCommandAssetComponent(asset_name="w", interpreter="python", command="print(1)", on_window_closed="continue")
    result = _run(c.build_defs(None))
    md = result.asset_materializations_for_node("w")[0].metadata
    assert "skipped" not in md and md["exit_code"].value == 0


def test_on_window_closed_rejects_other_values(mod):
    with pytest.raises(Exception):
        mod.ShellCommandAssetComponent(asset_name="w", command="x", on_window_closed="skip")


def _check_evals(result):
    return [e.event_specific_data for e in result.all_events if e.event_type_value == "ASSET_CHECK_EVALUATION"]


def test_failure_check_none_declares_no_check(mod):
    defs = mod.ShellCommandAssetComponent(asset_name="w", command="x").build_defs(None)
    assert not defs.asset_checks


def test_failure_check_warn_fails_with_warn_on_a_tolerated_failure(mod):
    c = mod.ShellCommandAssetComponent(
        asset_name="w", interpreter="python", command="import sys; sys.exit(3)",
        continue_on_failure=True, failure_check="warn",
    )
    result = _run(c.build_defs(None), down)
    assert result.success and _keys(result) == {"w", "down"}
    [ev] = _check_evals(result)
    assert ev.check_name == "tolerated_failure" and ev.passed is False
    assert ev.severity == dg.AssetCheckSeverity.WARN
    assert ev.metadata["failed"].value is True and "exited 3" in ev.metadata["failure_reason"].value


def test_failure_check_warn_passes_on_success(mod):
    c = mod.ShellCommandAssetComponent(
        asset_name="w", interpreter="python", command="print(1)", continue_on_failure=True, failure_check="warn",
    )
    [ev] = _check_evals(_run(c.build_defs(None)))
    assert ev.passed is True


def test_failure_check_runs_in_the_components_own_scheduled_job(mod):
    c = mod.ShellCommandAssetComponent(
        asset_name="w", interpreter="python", command="import sys; sys.exit(3)",
        continue_on_failure=True, failure_check="warn", cron_schedule="0 1 * * *",
    )
    defs = dg.Definitions.merge(c.build_defs(None), dg.Definitions(resources={"io_manager": dg.InMemoryIOManager()}))
    job = defs.resolve_job_def("w_job")
    result = job.execute_in_process(instance=dg.DagsterInstance.ephemeral())
    [ev] = _check_evals(result)
    assert ev.passed is False and ev.severity == dg.AssetCheckSeverity.WARN
