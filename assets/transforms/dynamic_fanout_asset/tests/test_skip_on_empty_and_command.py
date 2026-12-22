"""skip_on_empty (Airflow skipping mapped tasks + downstream on an empty list) and
process_command (BashOperator.partial(...).expand(env=...) -- one bash command per item).
Real dg.materialize() throughout; the command tests run real bash."""
import importlib

import dagster as dg
import pytest

from .conftest import materialize

FIXTURES_PATH = "assets.transforms.dynamic_fanout_asset.tests.fixture_callables"


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _step_events(result, event_type):
    return [e.step_key for e in result.all_events if e.event_type_value == event_type]


def _downstream():
    @dg.asset(ins={"fanout": dg.AssetIn("fanout")})
    def downstream(fanout):
        return fanout
    return downstream


def _bash_available(mod):
    try:
        mod._find_bash()
        return True
    except RuntimeError:
        return False


# --- skip_on_empty ----------------------------------------------------------------------

def test_skip_on_empty_skips_collect_asset_and_downstream(mod, fx):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[], skip_on_empty=True,
        process_callable_path=f"{FIXTURES_PATH}:double", collect_callable_path=f"{FIXTURES_PATH}:count",
    )
    result = materialize(component, assets_extra=[_downstream()])
    assert result.success
    assert "processed" not in fx.CALLS
    assert "collect_calls" not in fx.CALLS  # collect never ran
    assert _step_events(result, "ASSET_MATERIALIZATION") == []
    assert "downstream" in _step_events(result, "STEP_SKIPPED")


def test_skip_on_empty_with_items_behaves_normally(mod, fx):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[1, 2, 3], skip_on_empty=True,
        process_callable_path=f"{FIXTURES_PATH}:double", collect_callable_path=f"{FIXTURES_PATH}:total",
    )
    result = materialize(component, assets_extra=[_downstream()])
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == 12
    assert result.output_for_node("downstream") == 12


def test_skip_on_empty_with_upstream_discover_and_deps(mod, fx, tmp_path):
    # the exec()-built graph path (graph params) wires the nonempty gate too
    @dg.asset(key=dg.AssetKey.from_user_string("source"))
    def source():
        return []

    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", upstream_asset_key="source", skip_on_empty=True,
        discover_callable_path=f"{FIXTURES_PATH}:discover_from_upstream",
        process_callable_path=f"{FIXTURES_PATH}:double",
    )
    result = dg.materialize(
        [source, component.build_defs(context=None).assets[0], _downstream()],
        resources={"io_manager": dg.FilesystemIOManager(base_dir=str(tmp_path))},
    )
    assert result.success
    materialized = [e.asset_key for e in result.get_asset_materialization_events()]
    assert materialized == [dg.AssetKey("source")]
    assert "downstream" in _step_events(result, "STEP_SKIPPED")


def test_default_empty_still_materializes_empty_list(mod, fx):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[], process_callable_path=f"{FIXTURES_PATH}:double",
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == []


def test_skip_on_empty_and_fail_on_empty_are_exclusive(mod):
    with pytest.raises(Exception, match="fail_on_empty and skip_on_empty"):
        mod.DynamicFanoutAssetComponent(
            asset_name="fanout", items_from=[], process_callable_path=f"{FIXTURES_PATH}:double",
            skip_on_empty=True, fail_on_empty=True,
        )


# --- process_command validation ------------------------------------------------------------

@pytest.mark.parametrize(
    "kwargs",
    [
        {},  # neither
        {"process_callable_path": f"{FIXTURES_PATH}:double", "process_command": "echo hi"},  # both
        {"process_callable_path": f"{FIXTURES_PATH}:double", "process_env": {"A": "1"}},
        {"process_callable_path": f"{FIXTURES_PATH}:double", "skip_on_exit_code": 99},
        {"process_callable_path": f"{FIXTURES_PATH}:double", "process_cwd": "."},
        {"process_command": "echo hi", "item_arg": "guest"},
        {"process_command": "echo hi", "process_kwargs": {"a": 1}},
    ],
)
def test_process_source_validation(mod, kwargs):
    with pytest.raises(Exception):
        mod.DynamicFanoutAssetComponent(asset_name="fanout", items_from=[1], **kwargs)


def test_item_env():
    from .conftest import load_component_module
    m = load_component_module()
    assert m._item_env("a") == {"ITEM": "a"}
    assert m._item_env(3) == {"ITEM": "3"}
    env = m._item_env({"NAME": "x", "N": 2, "FLAG": True, "L": [1], "NONE": None})
    assert env["NAME"] == "x" and env["N"] == "2" and env["FLAG"] == "true" and env["L"] == "[1]" and env["NONE"] == ""
    assert "ITEM" in env


# --- process_command execution ---------------------------------------------------------------

@pytest.fixture()
def needs_bash(mod):
    if not _bash_available(mod):
        pytest.skip("bash not available")


def test_process_command_dict_items_as_env_returns_last_stdout_line(mod, needs_bash):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout",
        items_from=[{"NAME": "ann", "N": 1}, {"NAME": "bob", "N": 2}],
        process_command='echo "working on $NAME"; echo "$GREETING $NAME $N"',
        process_env={"GREETING": "hello"},
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == ["hello ann 1", "hello bob 2"]


def test_process_command_scalar_items_and_eval_commands(mod, needs_bash):
    # .expand(bash_command=[...]): the commands themselves are the items
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=["echo one", "echo two"], process_command='eval "$ITEM"',
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == ["one", "two"]


def test_process_command_no_output_returns_none(mod, needs_bash):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[1], process_command="true",
    )
    result = materialize(component)
    assert result.output_for_node("fanout", output_name="result") == [None]


def test_process_command_cwd(mod, needs_bash, tmp_path):
    (tmp_path / "marker.txt").write_text("here", encoding="utf-8")
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[1], process_command="cat marker.txt", process_cwd=str(tmp_path),
    )
    result = materialize(component)
    assert result.output_for_node("fanout", output_name="result") == ["here"]


def test_process_command_nonzero_exit_fails_item(mod, needs_bash):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[1, 2], process_command='echo x; [ "$ITEM" = 1 ] || exit 3',
    )
    result = materialize(component, raise_on_error=False)
    assert not result.success
    failed = _step_events(result, "STEP_FAILURE")
    assert failed == ["fanout.fanout__process[1]"]


def test_process_command_skip_on_exit_code_drops_item(mod, needs_bash):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[1, 2, 3], skip_on_exit_code=99,
        process_command='[ "$ITEM" = 2 ] && exit 99; echo "r$ITEM"',
    )
    result = materialize(component)
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == ["r1", "r3"]


def test_process_command_every_item_skipped_skips_asset(mod, needs_bash):
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from=[1, 2], skip_on_exit_code=99, process_command="exit 99",
    )
    result = materialize(component, assets_extra=[_downstream()])
    assert result.success
    assert _step_events(result, "ASSET_MATERIALIZATION") == []
    assert "downstream" in _step_events(result, "STEP_SKIPPED")
