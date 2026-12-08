"""Real tests of the fsspec-backed ledger (_CheckpointLedger) and the submit_artifact tool
(CheckpointTools) -- no mocking, a real local filesystem via fsspec.core.url_to_fs."""
from .conftest import load_component_module

mod = load_component_module()


def test_ledger_submit_writes_one_json_file_per_artifact(tmp_path):
    ledger = mod._CheckpointLedger(str(tmp_path))
    entry = ledger.submit({"question": "q", "answer": "a"}, run_id="run-1", verdict={"x": {"passed": True, "detail": "ok"}})
    assert entry["run_id"] == "run-1"
    assert entry["attempt"] == 1
    assert "artifact_id" in entry and "submitted_at" in entry
    assert entry["artifact"] == {"question": "q", "answer": "a"}
    assert entry["verdict"] == {"x": {"passed": True, "detail": "ok"}}

    loaded = ledger.get(entry["artifact_id"])
    assert loaded == entry
    assert ledger.list_ids() == [entry["artifact_id"]]


def test_ledger_attempt_increments_for_the_same_run_id(tmp_path):
    ledger = mod._CheckpointLedger(str(tmp_path))
    first = ledger.submit({"question": "q1"}, run_id="run-1", verdict={})
    second = ledger.submit({"question": "q2"}, run_id="run-1", verdict={})
    other_run = ledger.submit({"question": "q3"}, run_id="run-2", verdict={})
    assert first["attempt"] == 1
    assert second["attempt"] == 2
    assert other_run["attempt"] == 1
    assert set(ledger.list_ids()) == {first["artifact_id"], second["artifact_id"], other_run["artifact_id"]}


def test_ledger_list_ids_empty_when_root_does_not_exist_yet(tmp_path):
    ledger = mod._CheckpointLedger(str(tmp_path / "does_not_exist_yet"))
    assert ledger.list_ids() == []


def test_submit_artifact_requires_a_run_id(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    result = tools.submit_artifact(question="q", answer="a", run_id=None)
    assert "error" in result
    assert ledger_empty(tmp_path)


def ledger_empty(tmp_path) -> bool:
    return mod._CheckpointLedger(str(tmp_path)).list_ids() == []


def test_submit_artifact_accepted_when_every_configured_verifier_passes(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path), metric_definitions={"wau": "metrics/wau.sql"})
    result = tools.submit_artifact(
        question="What was WAU?", answer="WAU was 1000.", metric="wau", definition_from="metrics/wau.sql",
        numbers_cited=[1000.0], context_commit=None, run_id="run-abc",
    )
    assert result["accepted"] is True
    assert result["feedback"] == "Accepted."
    assert result["attempt"] == 1
    assert all(result["checks"].values())

    entry = mod._CheckpointLedger(str(tmp_path)).get(result["artifact_id"])
    assert entry["run_id"] == "run-abc"
    assert entry["artifact"]["metric"] == "wau"


def test_submit_artifact_rejected_lists_failing_checks_in_feedback(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path), metric_definitions={"wau": "metrics/wau.sql"})
    # metric set but definition_from wrong -> definition_file_matches fails; answer doesn't state the number.
    result = tools.submit_artifact(
        question="What was WAU?", answer="It grew nicely.", metric="wau", definition_from="metrics/made_up.sql",
        numbers_cited=[1000.0], run_id="run-xyz",
    )
    assert result["accepted"] is False
    assert "Rejected" in result["feedback"]
    assert "definition_file_matches" in result["feedback"]
    assert "answer_states_the_numbers" in result["feedback"]
    assert result["checks"]["definition_file_matches"] is False
    assert result["checks"]["answer_states_the_numbers"] is False


def test_submit_artifact_no_definition_reason_accepted_without_a_metric(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    result = tools.submit_artifact(
        question="Is the sky blue?", answer="Yes, generally.", no_definition_reason="qualitative answer, no metric applies",
        run_id="run-qual",
    )
    assert result["checks"]["uses_a_defined_metric"] is True
    assert result["accepted"] is True


def test_checkpoint_tools_call_dispatches_and_rejects_unknown_tools(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    bad = tools.call("delete_everything", {})
    assert "error" in bad

    ok = tools.call("submit_artifact", {"question": "q", "answer": "a", "no_definition_reason": "n/a"}, run_id="r1")
    assert ok["accepted"] is True
