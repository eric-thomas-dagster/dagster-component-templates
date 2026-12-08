"""Locks in the artifact markdown shape: the hand-rolled reference's exact body, plus one
"**Outcome:**" line up top for the 3-way flavor (success/warning/failure)."""
from .conftest import load_component_module

mod = load_component_module()


def test_render_markdown_matches_the_exact_reference_shape_plus_outcome_line():
    artifact = {
        "question": "What was WAU last week?",
        "answer": "WAU was 1000.",
        "metric": "wau",
        "definition_from": "metrics/wau.sql",
        "context_commit": "abc1234",
        "numbers_cited": [1000.0],
    }
    verdicts = {
        "uses_a_defined_metric": {"passed": True, "detail": "uses metric 'wau'"},
        "definition_file_matches": {"passed": False, "detail": "definition_from='metrics/wau.sql', expected='metrics/other.sql'"},
    }
    markdown = mod._render_markdown(artifact, verdicts, "failure")
    lines = markdown.splitlines()
    assert lines[0] == "## Answer artifact: What was WAU last week?"
    assert lines[1] == "**Outcome:** ❌ failure"
    assert lines[2] == "**Answer:** WAU was 1000."
    assert lines[3] == "**Metric:** wau  ·  **Definition:** metrics/wau.sql  ·  **Context commit:** abc1234"
    assert lines[4] == "**Numbers cited:** [1000.0]"
    assert lines[5] == ""
    assert lines[6] == "### Verifiers"
    assert lines[7] == "- ✅ **uses_a_defined_metric**: uses metric 'wau'"
    assert lines[8] == "- ❌ **definition_file_matches**: definition_from='metrics/wau.sql', expected='metrics/other.sql'"


def test_render_markdown_defaults_for_missing_fields():
    artifact = {"question": "q", "answer": "a"}
    markdown = mod._render_markdown(artifact, {}, "success")
    lines = markdown.splitlines()
    assert lines[1] == "**Outcome:** ✅ success"
    assert lines[3] == "**Metric:** none  ·  **Definition:** none  ·  **Context commit:** ?"
    assert lines[4] == "**Numbers cited:** []"


def test_render_markdown_warning_outcome_icon():
    markdown = mod._render_markdown({"question": "q", "answer": "a"}, {}, "warning")
    assert markdown.splitlines()[1] == "**Outcome:** ⚠️ warning"
