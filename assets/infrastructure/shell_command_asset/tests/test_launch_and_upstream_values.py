"""env_from_config, env_from_upstream and on_success_asset_keys, through real materializations; and a command
that writes a lot to stderr."""
import dagster as dg
import pytest

from .conftest import load_component_module

SHOW = "import os; print('|'.join(os.environ[k] for k in os.environ['SHOW'].split(',')))"


@pytest.fixture()
def mod():
    return load_component_module()


def _component(mod, **attrs):
    attrs = {"asset_name": "s", "interpreter": "python", "command": SHOW, "return_last_stdout_line": True, **attrs}
    return mod.ShellCommandAssetComponent(**attrs)


def _run(component, *extra, run_config=None, instance=None, selection=None):
    defs = component.build_defs(None)
    return dg.materialize(
        [*extra, *defs.assets], resources={"io_manager": dg.InMemoryIOManager()}, run_config=run_config,
        raise_on_error=False, instance=instance, selection=selection,
    )


def _keys(result):
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


def test_launch_values_defaults_and_overrides(mod):
    c = _component(mod, env_vars={"SHOW": "A,B", "B": "static"}, env_from_config={"A": "x", "B": None})
    result = _run(c, run_config={"ops": {"s": {"config": {"B": "it's $HOME; \"q\""}}}})
    assert result.success and result.output_for_node("s", "result") == "x|it's $HOME; \"q\""


def test_a_required_launch_value_must_be_given_and_not_empty(mod):
    c = _component(mod, env_vars={"SHOW": "B"}, env_from_config={"B": None})
    with pytest.raises(dg.DagsterInvalidConfigError):
        _run(c)
    result = _run(c, run_config={"ops": {"s": {"config": {"B": ""}}}})
    assert not result.success and not _keys(result)


def test_upstream_values(mod):
    @dg.asset
    def rows():
        return 42

    @dg.asset
    def listing():
        return {"a": [1, None]}

    @dg.asset
    def nothing():
        return None

    c = _component(mod, env_vars={"SHOW": "R,R2,L,N"},
                   env_from_upstream={"R": "rows", "R2": "rows", "L": "listing", "N": "nothing"}, deps=["rows"])
    result = _run(c, rows, listing, nothing)
    assert result.success and result.output_for_node("s", "result") == '42|42|{"a": [1, null]}|'


def test_upstream_metadata_reads_the_latest_materialization(mod):
    c = _component(mod, env_vars={"SHOW": "F"}, env_from_upstream={"F": {"asset": "in/file", "metadata_key": "file_path"}})
    (asset,) = c.build_defs(None).assets
    assert dg.AssetKey(["in", "file"]) in asset.asset_deps[dg.AssetKey("s")]
    instance = dg.DagsterInstance.ephemeral()
    assert not _run(c, instance=instance).success                       # never materialized
    for path in ("/a.csv", "/b.csv"):
        instance.report_runless_asset_event(dg.AssetMaterialization(["in", "file"], metadata={"file_path": path}))
    result = _run(c, instance=instance)
    assert result.success and result.output_for_node("s", "result") == "/b.csv"
    instance.report_runless_asset_event(dg.AssetMaterialization(["in", "file"], metadata={"other": 1}))
    assert not _run(c, instance=instance).success                       # no such metadata


@pytest.mark.parametrize("attrs,emitted,success", [
    ({"command": "pass"}, True, True),
    ({"command": "pass", "return_last_stdout_line": True}, True, True),
    ({"command": "raise SystemExit(3)", "success_exit_codes": [3]}, True, True),
    ({"command": "raise SystemExit(1)"}, False, False),
    ({"command": "raise SystemExit(1)", "continue_on_failure": True}, False, True),
    ({"command": "raise SystemExit(99)", "skip_on_exit_code": 99}, False, True),
    ({"command": "print('ORA-1')", "fail_on_output_pattern": "ORA-", "continue_on_failure": True}, False, True),
    ({"command": "pass", "dry_run": True}, False, True),
])
def test_success_assets_only_on_a_real_success(mod, attrs, emitted, success):
    @dg.asset(deps=[dg.AssetKey(["events", "done"])])
    def reacts():
        return 1

    @dg.asset(deps=["s"])
    def next_step():
        return 1

    c = _component(mod, **{"return_last_stdout_line": False, "on_success_asset_keys": ["events/done"], **attrs})
    result = _run(c, reacts, next_step)
    assert result.success is success
    assert _keys(result) == ({"s", "next_step"} if success else set()) | ({"events/done", "reacts"} if emitted else set())


def test_success_assets_are_in_the_components_own_job(mod):
    c = _component(mod, on_success_asset_keys=["events/done"], cron_schedule="0 1 * * *", command="pass", failure_check="warn")
    defs = c.build_defs(None)
    dg.Definitions.validate_loadable(defs)
    result = defs.resolve_job_def("s_job").execute_in_process(raise_on_error=False)
    assert result.success and _keys(result) == {"s", "events/done"}


@pytest.mark.parametrize("attrs", [
    {"env_from_config": {"1A": None}},
    {"env_from_upstream": {"A B": "x"}},
    {"env_from_upstream": {"A": {"asset": "x"}}},
    {"on_success_asset_keys": ["s"]},
    {"on_success_asset_keys": ["a", "a"]},
])
def test_bad_settings_are_refused(mod, attrs):
    with pytest.raises(ValueError):
        _component(mod, **attrs)


def test_a_lot_of_stderr_does_not_block(mod):
    command = "import sys; sys.stderr.write('e' * 400_000 + chr(10)); sys.stderr.flush(); print('done')"
    result = _run(_component(mod, command=command, timeout_seconds=20))
    assert result.success and result.output_for_node("s", "result") == "done"
