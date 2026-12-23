"""Real tests of all 5 deterministic verifiers + the judge verifier, against constructed
artifact/context fixtures: tolerance math (numbers_reproduce), regex-ish number-matching
(answer_states_the_numbers, across .2f/.1f/.0f/plain str() forms), and commit-sha matching
(context_is_current). Only the paid LLM call is mocked for the judge verifier, matching this
repo's convention."""
import sys

from .conftest import load_component_module

mod = load_component_module()


# ── uses_a_defined_metric ───────────────────────────────────────────────────────────────────
def test_uses_a_defined_metric_passes_with_a_metric():
    result = mod._verify_uses_a_defined_metric({"metric": "wau"})
    assert result["passed"] is True


def test_uses_a_defined_metric_passes_with_an_explicit_reason():
    result = mod._verify_uses_a_defined_metric({"no_definition_reason": "qualitative answer, no metric applies"})
    assert result["passed"] is True
    assert "justified" in result["detail"]


def test_uses_a_defined_metric_fails_with_neither():
    result = mod._verify_uses_a_defined_metric({"question": "q", "answer": "a"})
    assert result["passed"] is False


# ── definition_file_matches ─────────────────────────────────────────────────────────────────
def test_definition_file_matches_passes_when_no_metric_used():
    result = mod._verify_definition_file_matches({"no_definition_reason": "n/a"}, {"wau": "metrics/wau.sql"})
    assert result["passed"] is True


def test_definition_file_matches_passes_on_exact_match():
    artifact = {"metric": "wau", "definition_from": "metrics/wau.sql"}
    result = mod._verify_definition_file_matches(artifact, {"wau": "metrics/wau.sql"})
    assert result["passed"] is True


def test_definition_file_matches_fails_on_mismatch():
    artifact = {"metric": "wau", "definition_from": "metrics/made_up.sql"}
    result = mod._verify_definition_file_matches(artifact, {"wau": "metrics/wau.sql"})
    assert result["passed"] is False


def test_definition_file_matches_fails_when_metric_unknown_to_registry():
    artifact = {"metric": "unregistered_metric", "definition_from": "metrics/x.sql"}
    result = mod._verify_definition_file_matches(artifact, {"wau": "metrics/wau.sql"})
    assert result["passed"] is False


def test_definition_file_matches_soft_checks_without_a_registry():
    artifact = {"metric": "wau", "definition_from": "metrics/wau.sql"}
    assert mod._verify_definition_file_matches(artifact, {})["passed"] is True
    artifact_missing = {"metric": "wau", "definition_from": None}
    assert mod._verify_definition_file_matches(artifact_missing, {})["passed"] is False


# ── numbers_reproduce (tolerance math) ──────────────────────────────────────────────────────
def test_numbers_reproduce_skipped_when_unconfigured():
    result, columns = mod._verify_numbers_reproduce({"numbers_cited": [42.0]}, None)
    assert result["passed"] is True
    assert "not configured" in result["detail"]
    assert columns is None


def test_numbers_reproduce_passes_within_tolerance(monkeypatch):
    monkeypatch.setattr(mod, "_run_reproduction_query", lambda source_cfg, artifact: ([1234.555], ["revenue"]))
    artifact = {"numbers_cited": [1234.56]}  # abs(1234.56 - 1234.555) == 0.005 <= 0.01
    result, columns = mod._verify_numbers_reproduce(artifact, {"database_url_env_var": "X", "sql": "select 1"})
    assert result["passed"] is True
    assert columns == ["revenue"]


def test_numbers_reproduce_fails_just_outside_tolerance(monkeypatch):
    monkeypatch.setattr(mod, "_run_reproduction_query", lambda source_cfg, artifact: ([1234.0], ["revenue"]))
    artifact = {"numbers_cited": [1234.02]}  # abs diff == 0.02 > 0.01
    result, columns = mod._verify_numbers_reproduce(artifact, {"database_url_env_var": "X", "sql": "select 1"})
    assert result["passed"] is False
    assert "1234.02" in result["detail"]
    assert columns == ["revenue"]  # columns are still returned even when the check itself fails


def test_numbers_reproduce_matches_each_cited_number_independently(monkeypatch):
    monkeypatch.setattr(mod, "_run_reproduction_query", lambda source_cfg, artifact: ([10.0, 20.0, 30.0], ["a", "b", "c"]))
    artifact = {"numbers_cited": [10.005, 30.0]}
    result, columns = mod._verify_numbers_reproduce(artifact, {"database_url_env_var": "X", "sql": "select 1"})
    assert result["passed"] is True
    assert columns == ["a", "b", "c"]


def test_numbers_reproduce_fails_on_bad_numeric_input():
    result, columns = mod._verify_numbers_reproduce({"numbers_cited": ["not-a-number"]}, None)
    assert result["passed"] is False
    assert columns is None


def test_numbers_reproduce_surfaces_query_failure_as_a_failing_check(monkeypatch):
    def _boom(source_cfg, artifact):
        raise RuntimeError("warehouse unreachable")

    monkeypatch.setattr(mod, "_run_reproduction_query", _boom)
    result, columns = mod._verify_numbers_reproduce({"numbers_cited": [1.0]}, {"database_url_env_var": "X", "sql": "select 1"})
    assert result["passed"] is False
    assert "warehouse unreachable" in result["detail"]
    assert columns is None


# ── answer_states_the_numbers (format-variant matching) ─────────────────────────────────────
def test_answer_states_the_numbers_handles_two_decimal_format():
    artifact = {"answer": "Weekly active users grew to 1,234.56... no wait: 1234.56.", "numbers_cited": [1234.56]}
    assert mod._verify_answer_states_the_numbers(artifact)["passed"] is True


def test_answer_states_the_numbers_handles_one_decimal_format():
    artifact = {"answer": "Margin is 42.5 percent.", "numbers_cited": [42.5]}
    assert mod._verify_answer_states_the_numbers(artifact)["passed"] is True


def test_answer_states_the_numbers_handles_zero_decimal_format():
    artifact = {"answer": "Headcount is 150.", "numbers_cited": [150.0]}
    assert mod._verify_answer_states_the_numbers(artifact)["passed"] is True


def test_answer_states_the_numbers_handles_plain_str_format():
    artifact = {"answer": "The ratio came out to 0.3333333333333333 exactly.", "numbers_cited": [0.3333333333333333]}
    assert mod._verify_answer_states_the_numbers(artifact)["passed"] is True


def test_answer_states_the_numbers_fails_when_missing():
    artifact = {"answer": "Growth was strong this quarter.", "numbers_cited": [1234.56]}
    result = mod._verify_answer_states_the_numbers(artifact)
    assert result["passed"] is False
    assert "1234.56" in result["detail"]


# ── context_is_current (commit-sha matching) ────────────────────────────────────────────────
def test_context_is_current_skipped_when_unconfigured():
    result, sha = mod._verify_context_is_current({"context_commit": "abc1234"}, None)
    assert result["passed"] is True
    assert sha is None


def test_context_is_current_passes_on_matching_short_sha(monkeypatch):
    monkeypatch.setenv("CURRENT_SHA", "abc1234def5678")
    artifact = {"context_commit": "abc1234xyz"}  # only the first 7 chars are compared
    result, sha = mod._verify_context_is_current(artifact, {"kind": "env", "env_var": "CURRENT_SHA"})
    assert result["passed"] is True
    assert sha == "abc1234def5678"


def test_context_is_current_fails_on_drifted_sha(monkeypatch):
    monkeypatch.setenv("CURRENT_SHA", "9999999different")
    artifact = {"context_commit": "abc1234xyz"}
    result, _ = mod._verify_context_is_current(artifact, {"kind": "env", "env_var": "CURRENT_SHA"})
    assert result["passed"] is False


def test_context_is_current_fails_when_artifact_has_no_commit(monkeypatch):
    monkeypatch.setenv("CURRENT_SHA", "abc1234")
    result, _ = mod._verify_context_is_current({}, {"kind": "env", "env_var": "CURRENT_SHA"})
    assert result["passed"] is False


def test_context_is_current_file_kind(tmp_path):
    sha_file = tmp_path / "sha.txt"
    sha_file.write_text("deadbeef1234\n", encoding="utf-8")
    result, sha = mod._verify_context_is_current({"context_commit": "deadbeefXXXX"}, {"kind": "file", "path": str(sha_file)})
    assert result["passed"] is True
    assert sha == "deadbeef1234"


def test_context_is_current_file_kind_with_json_key(tmp_path):
    sha_file = tmp_path / "manifest.json"
    sha_file.write_text('{"sha": "cafebabe0000", "other": 1}', encoding="utf-8")
    result, sha = mod._verify_context_is_current(
        {"context_commit": "cafebabeZZZZ"}, {"kind": "file", "path": str(sha_file), "json_key": "sha"},
    )
    assert result["passed"] is True
    assert sha == "cafebabe0000"


def test_context_is_current_command_kind_runs_a_real_subprocess():
    result, sha = mod._verify_context_is_current(
        {"context_commit": "feedface9999"},
        {"kind": "command", "command": [sys.executable, "-c", "print('feedface0000')"]},
    )
    assert sha == "feedface0000"
    assert result["passed"] is True  # first 7 chars ('feedfac') match


# ── judge verifier (only the LLM call itself is mocked) ─────────────────────────────────────
class _FakeMessage:
    def __init__(self, content):
        self.content = content


class _FakeChoice:
    def __init__(self, content):
        self.message = _FakeMessage(content)


class _FakeResponse:
    def __init__(self, content):
        self.choices = [_FakeChoice(content)]


def test_judge_verifier_passes_above_minimum_score(monkeypatch):
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('{"score": 0.9, "reasoning": "on point"}')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
    result = mod._verify_judge({"question": "q", "answer": "a"}, spec)
    assert result["passed"] is True
    assert "0.90" in result["detail"]


def test_judge_verifier_fails_below_minimum_score(monkeypatch):
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('{"score": 0.4, "reasoning": "drifted off topic"}')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
    result = mod._verify_judge({"question": "q", "answer": "a"}, spec)
    assert result["passed"] is False


def test_judge_verifier_handles_markdown_fenced_json(monkeypatch):
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('```json\n{"score": 0.8, "reasoning": "fine"}\n```')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
    result = mod._verify_judge({"question": "q", "answer": "a"}, spec)
    assert result["passed"] is True


# ── _verify_all composes every verifier (+ judge) in one pass ───────────────────────────────
def test_verify_all_runs_every_built_in_verifier():
    artifact = {
        "question": "What was WAU last week?", "answer": "WAU was 1000.", "metric": "wau",
        "definition_from": "metrics/wau.sql", "numbers_cited": [1000.0], "context_commit": "abc1234",
    }
    results, current_sha = mod._verify_all(artifact, metric_definitions={"wau": "metrics/wau.sql"})
    assert set(results.keys()) == {
        "uses_a_defined_metric", "definition_file_matches", "numbers_reproduce",
        "answer_states_the_numbers", "context_is_current",
    }
    assert current_sha is None  # context_sha_source not configured
    assert all(v["passed"] for v in results.values())
