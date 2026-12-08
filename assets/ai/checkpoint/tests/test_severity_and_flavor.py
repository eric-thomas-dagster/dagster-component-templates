"""Real tests of the 3-way outcome `flavor` (success/warning/failure), built on the SAME
blocking/non-blocking split Dagster's own AssetCheckSpec(blocking=...) already gives asset checks:
`severity` per verifier picks blocking=True/False for that verifier's own check; `flavor` is
computed from which verifiers failed and at what severity. With nothing configured, every verifier
defaults to 'blocking', so flavor collapses to exactly today's binary accept/reject."""
import sys

import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


# ── _resolve_severities / _compute_flavor (pure functions) ──────────────────────────────────
def test_resolve_severities_defaults_every_built_in_to_blocking():
    severities = mod._resolve_severities(None, None)
    assert all(severities[n] == "blocking" for n in mod._BUILT_IN_VERIFIER_NAMES)


def test_resolve_severities_honors_overrides_for_built_ins_and_judges():
    severities = mod._resolve_severities(
        {"numbers_reproduce": "warning"},
        [{"name": "on_topic", "severity": "warning"}, {"name": "other_judge"}],
    )
    assert severities["numbers_reproduce"] == "warning"
    assert severities["uses_a_defined_metric"] == "blocking"  # untouched
    assert severities["on_topic"] == "warning"
    assert severities["other_judge"] == "blocking"  # judge default when severity omitted


def test_resolve_severities_rejects_an_invalid_value():
    import pytest

    with pytest.raises(ValueError):
        mod._resolve_severities({"numbers_reproduce": "ignore"}, None)


def test_compute_flavor_success_when_nothing_failed():
    verdicts = {"a": {"passed": True, "detail": ""}, "b": {"passed": True, "detail": ""}}
    assert mod._compute_flavor(verdicts, {"a": "blocking", "b": "warning"}) == "success"


def test_compute_flavor_failure_when_a_blocking_verifier_failed():
    verdicts = {"a": {"passed": False, "detail": ""}, "b": {"passed": True, "detail": ""}}
    assert mod._compute_flavor(verdicts, {"a": "blocking", "b": "warning"}) == "failure"


def test_compute_flavor_warning_when_only_warning_verifiers_failed():
    verdicts = {"a": {"passed": True, "detail": ""}, "b": {"passed": False, "detail": ""}}
    assert mod._compute_flavor(verdicts, {"a": "blocking", "b": "warning"}) == "warning"


def test_compute_flavor_failure_wins_over_warning_when_both_fail():
    verdicts = {"a": {"passed": False, "detail": ""}, "b": {"passed": False, "detail": ""}}
    assert mod._compute_flavor(verdicts, {"a": "blocking", "b": "warning"}) == "failure"


def test_compute_flavor_with_no_severity_config_is_binary_like_before():
    """Nothing ever configured -> every verifier is 'blocking' by default -> 'warning' can never
    fire; a single failure is always 'failure', matching today's only behavior."""
    verdicts = {"a": {"passed": True, "detail": ""}, "b": {"passed": False, "detail": ""}}
    severities = mod._resolve_severities(None, None)
    # 'b' isn't even a built-in name here, but .get(..., 'blocking') still defaults it to blocking.
    assert mod._compute_flavor(verdicts, severities) == "failure"


# ── submit_artifact surfaces flavor end-to-end ───────────────────────────────────────────────
class _FakeMessage:
    def __init__(self, content):
        self.content = content


class _FakeChoice:
    def __init__(self, content):
        self.message = _FakeMessage(content)


class _FakeResponse:
    def __init__(self, content):
        self.choices = [_FakeChoice(content)]


def test_submit_artifact_clean_submission_is_flavor_success(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    result = tools.submit_artifact(question="q", answer="a", no_definition_reason="demo", run_id="r1")
    assert result["flavor"] == "success"
    assert result["accepted"] is True


def test_submit_artifact_blocking_failure_is_flavor_failure_and_rejected(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    # No metric AND no no_definition_reason -> uses_a_defined_metric (blocking by default) fails.
    result = tools.submit_artifact(question="q", answer="a", run_id="r2")
    assert result["flavor"] == "failure"
    assert result["accepted"] is False


def test_submit_artifact_warning_severity_judge_failure_is_flavor_warning_and_still_accepted(tmp_path, monkeypatch):
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('{"score": 0.1, "reasoning": "way off topic"}')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    tools = mod.CheckpointTools(
        ledger=str(tmp_path),
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini", "severity": "warning"}],
    )
    # Every deterministic (blocking) verifier passes; only the warning-severity judge fails.
    result = tools.submit_artifact(question="q", answer="a", no_definition_reason="demo", run_id="r3")
    assert result["checks"]["on_topic"] is False
    assert result["flavor"] == "warning"
    assert result["accepted"] is True  # not blocked -- a warning-severity failure never rejects alone

    entry = mod._CheckpointLedger(str(tmp_path)).get(result["artifact_id"])
    assert entry["flavor"] == "warning"


def test_submit_artifact_blocking_judge_failure_is_flavor_failure(tmp_path, monkeypatch):
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('{"score": 0.1, "reasoning": "way off topic"}')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    tools = mod.CheckpointTools(
        ledger=str(tmp_path),
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}],  # severity defaults to blocking
    )
    result = tools.submit_artifact(question="q", answer="a", no_definition_reason="demo", run_id="r4")
    assert result["flavor"] == "failure"
    assert result["accepted"] is False


# ── Dagster-side: a warning-severity verifier's check is non-blocking, so the accepted asset
# still materializes even though that one verifier failed ──────────────────────────────────
def test_warning_severity_verifier_check_is_non_blocking_and_accepted_still_materializes(tmp_path, monkeypatch):
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('{"score": 0.1, "reasoning": "way off topic"}')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    tools = mod.CheckpointTools(
        ledger=str(tmp_path),
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini", "severity": "warning"}],
    )
    submitted = tools.submit_artifact(question="q", answer="a", no_definition_reason="demo", run_id="run-warn")
    assert submitted["flavor"] == "warning"
    artifact_id = submitted["artifact_id"]

    component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset",
        gated_tool_patterns=["run_query"], ledger=str(tmp_path),
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini", "severity": "warning"}],
    )
    defs = component.build_defs(None)
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions("answer_artifacts", [artifact_id])

    job = dg.Definitions(assets=defs.assets).resolve_implicit_global_asset_job_def()
    exec_result = job.execute_in_process(instance=instance, partition_key=artifact_id, raise_on_error=False)
    assert exec_result.success  # the warning-severity check failing does NOT fail the run

    materialized_keys = {
        e.event_specific_data.materialization.asset_key
        for e in exec_result.all_events
        if e.event_type_value == "ASSET_MATERIALIZATION"
    }
    assert dg.AssetKey(["answer_artifact"]) in materialized_keys
    assert dg.AssetKey(["answer_accepted"]) in materialized_keys  # NOT blocked

    check_results = {c.check_name: c.passed for c in exec_result.get_asset_check_evaluations()}
    assert check_results["on_topic"] is False  # still reports its own failure
    assert check_results["uses_a_defined_metric"] is True


def test_blocking_severity_verifier_check_still_blocks_as_before(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    submitted = tools.submit_artifact(question="q", answer="an answer with no metric", run_id="run-block")
    assert submitted["flavor"] == "failure"
    artifact_id = submitted["artifact_id"]

    component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset",
        gated_tool_patterns=["run_query"], ledger=str(tmp_path),
    )
    defs = component.build_defs(None)
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions("answer_artifacts", [artifact_id])

    job = dg.Definitions(assets=defs.assets).resolve_implicit_global_asset_job_def()
    exec_result = job.execute_in_process(instance=instance, partition_key=artifact_id, raise_on_error=False)
    assert exec_result.success is False

    materialized_keys = {
        e.event_specific_data.materialization.asset_key
        for e in exec_result.all_events
        if e.event_type_value == "ASSET_MATERIALIZATION"
    }
    assert dg.AssetKey(["answer_artifact"]) in materialized_keys
    assert dg.AssetKey(["answer_accepted"]) not in materialized_keys
