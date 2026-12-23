"""on_skip_exit_code (continue | skip_downstream), run through real materializations with a
downstream asset -- Airflow's skip_on_exit_code marks the task and its downstream skipped."""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@dg.asset(deps=["s"])
def after_s():
    return 1


def _run(component, *extra):
    defs = component.build_defs(None)
    return dg.materialize(
        [*defs.assets, *extra], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False,
    )


def _materialized(result):
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


EXIT_99 = "import sys; print('nothing to do'); sys.exit(99)"


def test_default_is_continue_and_downstream_runs(mod):
    c = mod.ShellCommandAssetComponent(asset_name="s", interpreter="python", command=EXIT_99, skip_on_exit_code=99)
    assert c.on_skip_exit_code == "continue"
    result = _run(c, after_s)
    assert result.success
    assert _materialized(result) == {"s", "after_s"}
    assert result.asset_materializations_for_node("s")[0].metadata["skipped"].value is True


@pytest.mark.parametrize("return_last_stdout_line", [False, True])
def test_skip_downstream_skips_the_asset_and_everything_after_it(mod, return_last_stdout_line):
    c = mod.ShellCommandAssetComponent(
        asset_name="s", interpreter="python", command=EXIT_99, skip_on_exit_code=99,
        on_skip_exit_code="skip_downstream", return_last_stdout_line=return_last_stdout_line,
    )
    result = _run(c, after_s)
    assert result.success  # a skip, not a failure
    assert _materialized(result) == set()
    skipped_steps = {e.step_key for e in result.all_events if e.event_type_value == "STEP_SKIPPED"}
    assert "after_s" in skipped_steps
    (obs,) = [e.event_specific_data.asset_observation for e in result.all_events if e.event_type_value == "ASSET_OBSERVATION"]
    assert obs.asset_key == dg.AssetKey("s")
    assert obs.metadata["skipped"].value is True
    assert obs.metadata["exit_code"].value == 99
    assert obs.metadata["skip_reason"].value == "skip_on_exit_code"


def test_skip_downstream_still_runs_downstream_on_a_normal_exit(mod):
    c = mod.ShellCommandAssetComponent(
        asset_name="s", interpreter="python", command="print('ok')", skip_on_exit_code=99,
        on_skip_exit_code="skip_downstream",
    )
    result = _run(c, after_s)
    assert result.success and _materialized(result) == {"s", "after_s"}


def test_skip_downstream_other_nonzero_exit_still_fails(mod):
    c = mod.ShellCommandAssetComponent(
        asset_name="s", interpreter="python", command="import sys; sys.exit(3)", skip_on_exit_code=99,
        on_skip_exit_code="skip_downstream",
    )
    assert not _run(c, after_s).success
