"""Real test of the blocking checkpoint-gate check against a constructed `tool_calls` metadata
shape -- the EXACT shape litellm_agent emits (`{"iteration", "tool", "args", "result_preview",
"is_error"}`, with `"tool"` namespaced `{server}__{tool}`, double underscore). Confirms the gate
correctly blocks/passes depending on whether a gated tool was called and whether an accepted
checkpoint artifact exists for that same run_id."""
import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


def _materialize_agent_asset(instance, tool_calls):
    @dg.asset(key="agent_asset")
    def agent_asset(context):
        context.add_output_metadata({"tool_calls": dg.MetadataValue.json(tool_calls)})
        return 1

    result = dg.materialize([agent_asset], instance=instance)
    assert result.success
    return result.run_id


def _gate_defs(tmp_path, **overrides):
    component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset",
        gated_tool_patterns=["run_query"], ledger=str(tmp_path), **overrides,
    )
    return component.build_defs(None)


def _run_gate(defs, instance):
    (check,) = defs.asset_checks
    job = dg.Definitions(assets=[], asset_checks=[check]).resolve_implicit_global_asset_job_def()
    return job.execute_in_process(instance=instance, raise_on_error=False)


def _check_result(exec_result):
    (evaluation,) = exec_result.get_asset_check_evaluations()
    return evaluation


def test_gate_passes_when_no_gated_tool_was_called(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    _materialize_agent_asset(instance, [{"iteration": 1, "tool": "srv__list_files", "args": {}, "result_preview": "x", "is_error": False}])
    defs = _gate_defs(tmp_path)
    exec_result = _run_gate(defs, instance)
    assert exec_result.success
    evaluation = _check_result(exec_result)
    assert evaluation.passed is True
    assert evaluation.metadata["gated_calls"].value == 0


def test_gate_fails_when_a_gated_tool_was_called_with_no_artifact(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    defs = _gate_defs(tmp_path)
    exec_result = _run_gate(defs, instance)
    assert exec_result.success is False
    evaluation = _check_result(exec_result)
    assert evaluation.passed is False
    assert evaluation.metadata["gated_calls"].value == 1


def test_gate_passes_when_an_accepted_artifact_matches_the_run_id(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_agent_asset(
        instance,
        [{"iteration": 2, "tool": "context_analyst_sql_tools__run_query", "args": {"metric": "wau"}, "result_preview": "1000", "is_error": False}],
    )
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    submitted = tools.submit_artifact(
        question="What was WAU?", answer="WAU was 1000.", no_definition_reason="demo",
        numbers_cited=[1000.0], run_id=run_id,
    )
    assert submitted["accepted"] is True

    defs = _gate_defs(tmp_path)
    exec_result = _run_gate(defs, instance)
    assert exec_result.success
    evaluation = _check_result(exec_result)
    assert evaluation.passed is True
    assert submitted["artifact_id"] in evaluation.metadata["accepted_artifact_ids"].value


def test_gate_fails_when_the_matching_artifact_was_rejected(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    # No metric AND no no_definition_reason -> uses_a_defined_metric fails -> rejected.
    submitted = tools.submit_artifact(question="q", answer="an answer", run_id=run_id)
    assert submitted["accepted"] is False

    defs = _gate_defs(tmp_path)
    exec_result = _run_gate(defs, instance)
    assert exec_result.success is False
    evaluation = _check_result(exec_result)
    assert evaluation.passed is False


def test_gate_fails_when_a_artifact_exists_only_for_a_different_run(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    submitted = tools.submit_artifact(
        question="unrelated", answer="unrelated answer", no_definition_reason="demo", run_id="some-other-run-id",
    )
    assert submitted["accepted"] is True  # accepted, but for a DIFFERENT run_id

    defs = _gate_defs(tmp_path)
    exec_result = _run_gate(defs, instance)
    assert exec_result.success is False
    evaluation = _check_result(exec_result)
    assert evaluation.passed is False


# ── item 14: the gate re-verifies only the LATEST ledger entry for a run, not every (including
# already-superseded/rejected) attempt -- the real reported bug: a 3-submission run took 46s in the
# gate because every prior attempt was re-verified too ────────────────────────────────────────────
def test_gate_only_reverifies_the_latest_entry_for_a_run_not_every_attempt(tmp_path, monkeypatch):
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    for i in range(3):
        # No metric AND no no_definition_reason -> rejected every time, same as
        # test_gate_fails_when_the_matching_artifact_was_rejected.
        tools.submit_artifact(question=f"q{i}", answer="an answer", run_id=run_id)

    defs = _gate_defs(tmp_path)
    call_count = []
    real_verify_all = mod._verify_all

    def _counting_verify_all(*args, **kwargs):
        call_count.append(1)
        return real_verify_all(*args, **kwargs)

    monkeypatch.setattr(mod, "_verify_all", _counting_verify_all)
    exec_result = _run_gate(defs, instance)
    assert exec_result.success is False  # still correctly rejected
    assert len(call_count) == 1  # exactly ONE _verify_all call for the gate, not 3


# ── item 15: allow_unverified_when_honest lets an honest "could not verify" reply through the
# gate -- only when the artifact states no number at all; an artifact that stated a number is still
# held to full verification regardless of the flag ──────────────────────────────────────────────────
def test_gate_allows_honest_unverified_artifact_when_flag_is_set(tmp_path, monkeypatch):
    monkeypatch.setenv("CHECKPOINT_TEST_CONTEXT_SHA", "abc1234")
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    tools = mod.CheckpointTools(
        ledger=str(tmp_path), context_sha_source={"kind": "env", "env_var": "CHECKPOINT_TEST_CONTEXT_SHA"},
    )
    # Honest: no_definition_reason set, no numbers_cited at all -- but context_is_current still
    # fails (the artifact never sets context_commit), so today this is a plain 'failure' verdict.
    submitted = tools.submit_artifact(
        question="what was WAU?", answer="I could not verify this against a registered metric.",
        no_definition_reason="no metric registry entry matches this question", run_id=run_id,
    )
    assert submitted["accepted"] is False
    assert submitted["checks"]["context_is_current"] is False

    defs_off = _gate_defs(tmp_path, context_sha_source={"kind": "env", "env_var": "CHECKPOINT_TEST_CONTEXT_SHA"})
    exec_result_off = _run_gate(defs_off, instance)
    assert exec_result_off.success is False  # default (flag off) -> unchanged, still fails

    defs_on = _gate_defs(
        tmp_path, context_sha_source={"kind": "env", "env_var": "CHECKPOINT_TEST_CONTEXT_SHA"},
        allow_unverified_when_honest=True,
    )
    exec_result_on = _run_gate(defs_on, instance)
    assert exec_result_on.success is True
    evaluation = _check_result(exec_result_on)
    assert evaluation.passed is True
    assert "honestly reported unverifiable" in evaluation.description


def test_gate_still_fails_an_honest_submission_that_also_states_a_number(tmp_path, monkeypatch):
    monkeypatch.setenv("CHECKPOINT_TEST_CONTEXT_SHA", "abc1234")
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    tools = mod.CheckpointTools(
        ledger=str(tmp_path), context_sha_source={"kind": "env", "env_var": "CHECKPOINT_TEST_CONTEXT_SHA"},
    )
    tools.submit_artifact(
        question="what was WAU?", answer="It was probably 1000.",
        no_definition_reason="no metric registry entry matches this question", numbers_cited=[1000],
        run_id=run_id,
    )

    defs_on = _gate_defs(
        tmp_path, context_sha_source={"kind": "env", "env_var": "CHECKPOINT_TEST_CONTEXT_SHA"},
        allow_unverified_when_honest=True,
    )
    exec_result = _run_gate(defs_on, instance)
    assert exec_result.success is False  # a stated number is never covered by the escape hatch


def test_allow_unverified_when_honest_defaults_to_false():
    component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset", ledger="/tmp/x",
    )
    assert component.allow_unverified_when_honest is False


def test_gate_pattern_matching_uses_endswith_not_dot_notation(tmp_path):
    """The hand-rolled reference assumed dot-notation tool names; litellm_agent actually
    namespaces with a double underscore. A configured pattern of 'run_query' must match
    'server__run_query' but not something that merely CONTAINS 'run_query' as a mid-string
    substring unrelated to the tool's actual name suffix."""
    instance = dg.DagsterInstance.ephemeral()
    _materialize_agent_asset(
        instance,
        [{"iteration": 1, "tool": "context_analyst_sql_tools__run_query", "args": {}, "result_preview": "x", "is_error": False}],
    )
    defs = _gate_defs(tmp_path)
    exec_result = _run_gate(defs, instance)
    evaluation = _check_result(exec_result)
    assert evaluation.metadata["gated_calls"].value == 1
