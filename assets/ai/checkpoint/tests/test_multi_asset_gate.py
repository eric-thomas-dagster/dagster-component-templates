"""gated_asset_keys + gate_mode_overrides (new-feedback item 6): one shared ledger/metric registry
gates MULTIPLE assets at once -- e.g. two front ends (an analyst UI asset emitting real
litellm_agent-shaped tool_calls metadata, and a pipeline-step asset with NO such metadata at all).
Also proves the legacy singular `gated_asset_key` spelling still works, including through the real
Resolver/YAML load path (the known gotcha: an undeclared field name is rejected by the Resolver's
own schema before any model_validator ever runs)."""
import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


def _materialize_with_tool_calls(instance, asset_key, tool_calls):
    @dg.asset(key=asset_key)
    def _a(context):
        context.add_output_metadata({"tool_calls": dg.MetadataValue.json(tool_calls)})
        return 1

    result = dg.materialize([_a], instance=instance)
    assert result.success
    return result.run_id


def _materialize_plain(instance, asset_key):
    """A pipeline-step-shaped asset with NO tool_calls metadata at all."""
    @dg.asset(key=asset_key)
    def _a(context):
        return 1

    result = dg.materialize([_a], instance=instance)
    assert result.success
    return result.run_id


def _build(tmp_path, **overrides):
    component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", ledger=str(tmp_path), **overrides,
    )
    return component.build_defs(None)


def _run_gate_for(defs, instance, asset_key_str):
    matching = [c for c in defs.asset_checks if list(c.check_key.asset_key.path) == asset_key_str.split("/")]
    (check,) = matching
    job = dg.Definitions(assets=[], asset_checks=[check]).resolve_implicit_global_asset_job_def()
    return job.execute_in_process(instance=instance, raise_on_error=False)


def _evaluation(exec_result):
    (evaluation,) = exec_result.get_asset_check_evaluations()
    return evaluation


def test_plural_field_builds_one_check_per_gated_asset(tmp_path):
    defs = _build(tmp_path, gated_asset_keys=["analyst_agent", "pipeline_step"])
    assert len(defs.asset_checks) == 2
    names = {tuple(c.check_key.asset_key.path) for c in defs.asset_checks}
    assert names == {("analyst_agent",), ("pipeline_step",)}


def test_legacy_singular_field_still_builds_exactly_one_check(tmp_path):
    defs = _build(tmp_path, gated_asset_key="analyst_agent")
    assert len(defs.asset_checks) == 1
    assert list(defs.asset_checks[0].check_key.asset_key.path) == ["analyst_agent"]


def test_both_spellings_merge_into_one_deduplicated_list(tmp_path):
    defs = _build(tmp_path, gated_asset_key="analyst_agent", gated_asset_keys=["analyst_agent", "pipeline_step"])
    assert len(defs.asset_checks) == 2


def test_missing_gated_asset_keys_raises_a_clear_error(tmp_path):
    import pytest
    with pytest.raises(ValueError, match="gated_asset_keys"):
        mod.CheckpointComponent(asset_name="answer", upstream_asset_key="corpus", ledger=str(tmp_path)).build_defs(None)


def test_gate_mode_overrides_naming_an_unknown_asset_raises(tmp_path):
    import pytest
    with pytest.raises(ValueError, match="gate_mode_overrides"):
        _build(tmp_path, gated_asset_keys=["analyst_agent"], gate_mode_overrides={"some_other_asset": "always_require_artifact"})


def test_tool_calls_mode_default_behaves_exactly_as_the_single_asset_case_did(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    _materialize_with_tool_calls(
        instance, "analyst_agent",
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    defs = _build(tmp_path, gated_asset_keys=["analyst_agent"], gated_tool_patterns=["run_query"])
    exec_result = _run_gate_for(defs, instance, "analyst_agent")
    assert exec_result.success is False  # gated tool called, no artifact yet -> fails


def test_always_require_artifact_mode_fails_with_no_artifact_even_with_no_tool_calls_metadata(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    _materialize_plain(instance, "pipeline_step")
    defs = _build(
        tmp_path, gated_asset_keys=["pipeline_step"],
        gate_mode_overrides={"pipeline_step": "always_require_artifact"},
    )
    exec_result = _run_gate_for(defs, instance, "pipeline_step")
    assert exec_result.success is False
    evaluation = _evaluation(exec_result)
    assert evaluation.passed is False


def test_always_require_artifact_mode_passes_once_an_accepted_artifact_exists_for_that_run(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_plain(instance, "pipeline_step")
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    submitted = tools.submit_artifact(
        question="What was WAU?", answer="WAU was 1000.", no_definition_reason="demo",
        numbers_cited=[1000.0], run_id=run_id,
    )
    assert submitted["accepted"] is True

    defs = _build(
        tmp_path, gated_asset_keys=["pipeline_step"],
        gate_mode_overrides={"pipeline_step": "always_require_artifact"},
    )
    exec_result = _run_gate_for(defs, instance, "pipeline_step")
    assert exec_result.success
    evaluation = _evaluation(exec_result)
    assert evaluation.passed is True
    assert submitted["artifact_id"] in evaluation.metadata["accepted_artifact_ids"].value


def test_two_gated_assets_with_different_modes_share_one_ledger_independently(tmp_path):
    """The real Hooli-shaped scenario: one analyst-UI asset (tool_calls mode) and one Slack-router
    pipeline asset (always_require_artifact mode), ONE shared ledger -- an artifact accepted for one
    run_id never satisfies the OTHER asset's own, different run_id."""
    instance = dg.DagsterInstance.ephemeral()
    analyst_run_id = _materialize_with_tool_calls(
        instance, "analyst_agent",
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    router_run_id = _materialize_plain(instance, "slack_router")

    tools = mod.CheckpointTools(ledger=str(tmp_path))
    accepted_for_analyst = tools.submit_artifact(
        question="q1", answer="a1", no_definition_reason="demo", numbers_cited=[], run_id=analyst_run_id,
    )
    assert accepted_for_analyst["accepted"] is True

    defs = _build(
        tmp_path, gated_asset_keys=["analyst_agent", "slack_router"],
        gated_tool_patterns=["run_query"],
        gate_mode_overrides={"slack_router": "always_require_artifact"},
    )

    analyst_result = _run_gate_for(defs, instance, "analyst_agent")
    assert analyst_result.success  # accepted artifact exists for analyst_run_id

    router_result = _run_gate_for(defs, instance, "slack_router")
    assert router_result.success is False  # no artifact submitted for router_run_id at all


def test_legacy_singular_spelling_loads_through_the_real_resolver_yaml_path(tmp_path):
    """The known gotcha: an undeclared field name is rejected by the Resolver's own type-derived
    shadow schema BEFORE any model_validator(mode='before') ever runs -- confirmed earlier in this
    same task (removing gated_asset_key as a declared field entirely broke every existing YAML
    config using the legacy singular spelling with 'Extra inputs are not permitted'). Proves the
    fix (keeping gated_asset_key declared as a real Optional[str] field) actually works through
    the real create_defs_folder_sandbox path, not just direct Python construction."""
    import sys
    from pathlib import Path

    from dagster.components.testing import create_defs_folder_sandbox

    comp_path = Path(__file__).resolve().parent.parent / "component.py"
    shim_name = "_checkpoint_gated_asset_key_shim"
    shim_path = tmp_path / f"{shim_name}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{shim_name}_real', {str(comp_path)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "CheckpointComponent = mod.CheckpointComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        ledger_dir = tmp_path / "ledger"
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "checkpoint"
            d.mkdir()
            (d / "defs.yaml").write_text(
                "type: " + f"{shim_name}.CheckpointComponent\n"
                "attributes:\n"
                "  asset_name: answer\n"
                "  upstream_asset_key: corpus\n"
                "  gated_asset_key: agent_asset\n"
                "  gated_tool_patterns: [run_query]\n"
                f"  ledger: {ledger_dir.as_posix()}\n", encoding="utf-8"
            )
            with sb.build_all_defs() as defs:
                assert any(list(c.check_key.asset_key.path) == ["agent_asset"] for c in defs.asset_checks)
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop(f"{shim_name}_real", None)
        sys.modules.pop(shim_name, None)
