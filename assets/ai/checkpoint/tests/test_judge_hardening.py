"""Real tests for the 6-item judge-verifier hardening pass:
  1. strict scoring rubric is actually in the prompt the model sees (deterministic, no LLM call)
  2. column awareness: the reproduction_source query's own result columns reach the judge prompt
  3. the judge is only invoked once every blocking-severity deterministic verifier has passed
  4. judge results are cached by a hash of (model, prompt) next to the ledger
  5. a judge API/parse failure FAILS the verifier (fail-closed), never silently passes/skips it
  6. judge_enabled=False (component field) and CHECKPOINT_JUDGE_ENABLED (env var) both disable
     judge_verifiers entirely, without touching the 5 deterministic verifiers

Only the paid litellm.completion call is ever mocked, matching this repo's convention."""
import sys

from .conftest import load_component_module

mod = load_component_module()


class _FakeMessage:
    def __init__(self, content):
        self.content = content


class _FakeChoice:
    def __init__(self, content):
        self.message = _FakeMessage(content)


class _FakeResponse:
    def __init__(self, content):
        self.choices = [_FakeChoice(content)]


def _install_fake_litellm(monkeypatch, content=None, raise_exc=None, call_counter=None):
    fake_litellm = type(sys)("litellm")

    def _completion(**kwargs):
        if call_counter is not None:
            call_counter.append(1)
        if raise_exc is not None:
            raise raise_exc
        return _FakeResponse(content)

    fake_litellm.completion = _completion
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)
    return fake_litellm


# ── item 1: strict scoring rubric is actually in the prompt ────────────────────────────────
def test_judge_prompt_includes_the_strict_scoring_rubric():
    prompt = mod._build_judge_prompt({"question": "q", "answer": "a"}, "stays on topic")
    assert "0.0-0.3" in prompt
    assert "unsupported" in prompt.lower()
    assert "lower" in prompt.lower()  # "score the LOWER one" anchoring instruction
    assert "stays on topic" in prompt


def test_judge_prompt_rubric_is_a_shared_module_constant():
    # Locks in that the rubric text is a real, reusable constant -- not inlined ad hoc per call.
    assert mod._JUDGE_SCORING_RUBRIC in mod._build_judge_prompt({"question": "q", "answer": "a"}, "c")


# ── item 2: column awareness ────────────────────────────────────────────────────────────────
def test_judge_prompt_includes_columns_when_given():
    prompt = mod._build_judge_prompt({"question": "q", "answer": "a"}, "c", columns=["region", "revenue"])
    assert "AVAILABLE COLUMNS" in prompt
    assert "region" in prompt
    assert "revenue" in prompt


def test_judge_prompt_omits_columns_block_when_not_given():
    # The rubric text generically mentions "AVAILABLE COLUMNS (when listed below)" regardless of
    # whether any were actually supplied -- what must NOT appear is the populated block header.
    prompt = mod._build_judge_prompt({"question": "q", "answer": "a"}, "c", columns=None)
    assert "AVAILABLE COLUMNS (the only fields" not in prompt


def test_verify_all_wires_reproduction_columns_into_the_judge_prompt(monkeypatch):
    captured_prompts = []

    def _fake_verify_judge(artifact, spec, *, columns=None, metric=None, definition_content=None, ledger=None, ledger_options=None):
        captured_prompts.append(mod._build_judge_prompt(artifact, spec["criterion"], columns, metric=metric, definition_content=definition_content))
        return {"passed": True, "detail": "stub"}

    monkeypatch.setattr(mod, "_verify_judge", _fake_verify_judge)
    monkeypatch.setattr(mod, "_run_reproduction_query", lambda source_cfg, artifact: ([1000.0], ["region", "revenue"]))

    artifact = {
        "question": "q", "answer": "WAU was 1000.", "no_definition_reason": "demo", "numbers_cited": [1000.0],
    }
    mod._verify_all(
        artifact, reproduction_source={"database_url_env_var": "X", "sql": "select 1"},
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic"}],
    )
    assert len(captured_prompts) == 1
    assert "region" in captured_prompts[0] and "revenue" in captured_prompts[0]


# ── item 3: judge runs ONLY after deterministic checks pass ────────────────────────────────
def test_judge_is_never_invoked_when_a_blocking_deterministic_verifier_already_failed(monkeypatch):
    call_counter = []
    _install_fake_litellm(monkeypatch, content='{"score": 0.9, "reasoning": "fine"}', call_counter=call_counter)

    # No metric AND no no_definition_reason -> uses_a_defined_metric (blocking) fails.
    artifact = {"question": "q", "answer": "a"}
    results, _ = mod._verify_all(
        artifact, judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic"}],
    )
    assert results["uses_a_defined_metric"]["passed"] is False
    assert results["on_topic"]["passed"] is False
    assert "skipped" in results["on_topic"]["detail"]
    assert call_counter == []  # litellm.completion was never called -- not run, not charged for


def test_judge_still_runs_when_only_a_warning_severity_verifier_failed(monkeypatch):
    call_counter = []
    _install_fake_litellm(monkeypatch, content='{"score": 0.9, "reasoning": "fine"}', call_counter=call_counter)
    monkeypatch.setattr(mod, "_run_reproduction_query", lambda source_cfg, artifact: ([999.0], ["x"]))

    artifact = {"question": "q", "answer": "The figure was 1234.56.", "no_definition_reason": "demo", "numbers_cited": [1234.56]}
    results, _ = mod._verify_all(
        artifact, reproduction_source={"database_url_env_var": "X", "sql": "select 1"},
        verifier_severity={"numbers_reproduce": "warning"},
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic"}],
    )
    assert results["numbers_reproduce"]["passed"] is False  # failed, but only 'warning' severity
    assert results["on_topic"]["passed"] is True  # so the judge was still invoked
    assert call_counter == [1]


# ── item 4: caching by hash of (model, prompt) next to the ledger ──────────────────────────
def test_judge_cache_hit_avoids_a_second_litellm_call(tmp_path):
    call_counter = []

    def _completion(**kwargs):
        call_counter.append(1)
        return _FakeResponse('{"score": 0.9, "reasoning": "fine"}')

    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = _completion
    sys.modules["litellm"] = fake_litellm
    try:
        spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
        artifact = {"question": "q", "answer": "a"}

        first = mod._verify_judge(artifact, spec, ledger=str(tmp_path))
        second = mod._verify_judge(artifact, spec, ledger=str(tmp_path))

        assert first["passed"] is True
        assert second["passed"] is True
        assert "cached" in second["detail"]
        assert "cached" not in first["detail"]
        assert call_counter == [1]  # only the FIRST call actually hit litellm.completion

        cache_files = list((tmp_path / ".judge_cache").glob("*.json"))
        assert len(cache_files) == 1
    finally:
        sys.modules.pop("litellm", None)


def test_judge_cache_key_differs_when_the_prompt_differs(tmp_path):
    """A different criterion/question/answer/model/columns changes the prompt -> a different cache
    key -> no accidental cross-contamination between distinct judge calls."""
    key_a = mod._judge_cache_key("gpt-4o-mini", mod._build_judge_prompt({"question": "q", "answer": "a"}, "c1"))
    key_b = mod._judge_cache_key("gpt-4o-mini", mod._build_judge_prompt({"question": "q", "answer": "a"}, "c2"))
    key_c = mod._judge_cache_key("gpt-4o-mini", mod._build_judge_prompt({"question": "q", "answer": "a"}, "c1", columns=["x"]))
    assert key_a != key_b
    assert key_a != key_c


def test_judge_cache_does_not_require_minimum_score_in_the_key(tmp_path):
    """Changing minimum_score alone must still hit the SAME cache entry -- it only changes the
    pass/fail cutoff applied to a cached (or fresh) score, never the model's score itself."""
    call_counter = []

    def _completion(**kwargs):
        call_counter.append(1)
        return _FakeResponse('{"score": 0.5, "reasoning": "middling"}')

    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = _completion
    sys.modules["litellm"] = fake_litellm
    try:
        artifact = {"question": "q", "answer": "a"}
        loose = mod._verify_judge(artifact, {"name": "x", "criterion": "c", "minimum_score": 0.3, "model": "m"}, ledger=str(tmp_path))
        strict = mod._verify_judge(artifact, {"name": "x", "criterion": "c", "minimum_score": 0.9, "model": "m"}, ledger=str(tmp_path))
        assert call_counter == [1]  # the second call was served from cache
        assert loose["passed"] is True  # 0.5 >= 0.3
        assert strict["passed"] is False  # 0.5 >= 0.9 is false
    finally:
        sys.modules.pop("litellm", None)


# ── item 5: fail CLOSED on judge API errors ─────────────────────────────────────────────────
def test_judge_fails_closed_when_litellm_raises(monkeypatch):
    _install_fake_litellm(monkeypatch, raise_exc=RuntimeError("rate limited"))
    spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
    result = mod._verify_judge({"question": "q", "answer": "a"}, spec)
    assert result["passed"] is False
    assert "judge error" in result["detail"]
    assert "rate limited" in result["detail"]


def test_judge_fails_closed_on_unparseable_response(monkeypatch):
    _install_fake_litellm(monkeypatch, content="not json at all")
    spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
    result = mod._verify_judge({"question": "q", "answer": "a"}, spec)
    assert result["passed"] is False


def test_judge_fail_closed_result_is_not_cached(tmp_path, monkeypatch):
    """An error is never cached -- a transient failure shouldn't poison future (possibly
    successful) attempts at the identical input."""
    _install_fake_litellm(monkeypatch, raise_exc=RuntimeError("boom"))
    spec = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini"}
    mod._verify_judge({"question": "q", "answer": "a"}, spec, ledger=str(tmp_path))
    cache_dir = tmp_path / ".judge_cache"
    assert not cache_dir.exists() or list(cache_dir.glob("*.json")) == []


# ── item 6: off-switch (component field + env var) ──────────────────────────────────────────
def test_judge_enabled_false_disables_without_calling_litellm(monkeypatch):
    call_counter = []
    _install_fake_litellm(monkeypatch, content='{"score": 0.9, "reasoning": "fine"}', call_counter=call_counter)

    artifact = {"question": "q", "answer": "a", "no_definition_reason": "demo"}
    results, _ = mod._verify_all(
        artifact, judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic"}], judge_enabled=False,
    )
    assert results["on_topic"]["passed"] is True
    assert "disabled" in results["on_topic"]["detail"]
    assert results["uses_a_defined_metric"]["passed"] is True  # deterministic verifiers still ran
    assert call_counter == []


def test_judge_enabled_env_var_overrides_a_true_component_default(monkeypatch):
    call_counter = []
    _install_fake_litellm(monkeypatch, content='{"score": 0.9, "reasoning": "fine"}', call_counter=call_counter)
    monkeypatch.setenv("CHECKPOINT_JUDGE_ENABLED", "off")

    artifact = {"question": "q", "answer": "a", "no_definition_reason": "demo"}
    results, _ = mod._verify_all(
        artifact, judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic"}], judge_enabled=True,
    )
    assert results["on_topic"]["passed"] is True
    assert "disabled" in results["on_topic"]["detail"]
    assert call_counter == []


def test_effective_judge_enabled_unset_env_var_keeps_configured_value():
    assert mod._effective_judge_enabled(True) is True
    assert mod._effective_judge_enabled(False) is False


def test_effective_judge_enabled_env_var_values(monkeypatch):
    for off_value in ("false", "OFF", "0", "no"):
        monkeypatch.setenv("CHECKPOINT_JUDGE_ENABLED", off_value)
        assert mod._effective_judge_enabled(True) is False
    # The env var is an OFF switch only: it never re-enables judges the YAML field turned off.
    monkeypatch.setenv("CHECKPOINT_JUDGE_ENABLED", "true")
    assert mod._effective_judge_enabled(False) is False
    assert mod._effective_judge_enabled(True) is True


def test_component_judge_enabled_field_defaults_true_and_can_be_configured_off():
    default_component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset", ledger="/tmp/x",
    )
    assert default_component.judge_enabled is True

    disabled_component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset", ledger="/tmp/x",
        judge_enabled=False,
    )
    assert disabled_component.judge_enabled is False


# ── the separate "question" field ask: mixed-chatter heuristic hint (non-blocking, soft nudge) ──
def test_mixed_question_hint_fires_on_a_chatter_prefixed_question():
    hint = mod._mixed_question_hint("thanks, and what was Q3 revenue by region?")
    assert hint is not None
    assert "non-data chatter" in hint


def test_mixed_question_hint_does_not_fire_on_a_clean_data_question():
    assert mod._mixed_question_hint("What was Q3 revenue by region?") is None
    assert mod._mixed_question_hint("How many active users were there last week?") is None


def test_mixed_question_hint_handles_empty_input():
    assert mod._mixed_question_hint(None) is None
    assert mod._mixed_question_hint("") is None


def test_submit_artifact_appends_the_hint_to_feedback_without_affecting_acceptance(tmp_path):
    tools = mod.CheckpointTools(ledger=str(tmp_path))
    result = tools.submit_artifact(
        question="thanks, and what was WAU last week?", answer="WAU was 1000.",
        no_definition_reason="demo", numbers_cited=[1000.0], run_id="run-1",
    )
    assert result["accepted"] is True  # the hint never affects accepted/flavor
    assert "non-data chatter" in result["feedback"]


# ── item 13: judge gets the metric name + its definition file CONTENTS as evidence, not just
# reproduction columns -- the real reported bug (a correct answer naming the metric/file scored
# 0.00, "not present in the available columns") -- plus an honest evidence summary in the rejection
# feedback instead of forwarding only the judge's own raw reasoning ────────────────────────────────
def test_judge_prompt_includes_metric_and_definition_file_contents_when_given():
    prompt = mod._build_judge_prompt(
        {"question": "q", "answer": "WAU is computed from distinct logins."}, "c",
        metric="weekly_active_users", definition_content="name: weekly_active_users\nsql: select ...",
    )
    assert "METRIC: weekly_active_users" in prompt
    assert "METRIC DEFINITION FILE CONTENTS" in prompt
    assert "select ..." in prompt


def test_judge_prompt_omits_metric_and_definition_blocks_when_not_given():
    prompt = mod._build_judge_prompt({"question": "q", "answer": "a"}, "c")
    assert "METRIC:" not in prompt
    assert "METRIC DEFINITION FILE CONTENTS" not in prompt


def test_rubric_tells_the_judge_column_names_are_not_required_phrasing():
    """The real second half of item 13: the rejection text previously taught the agent to say
    'the value column ...' by forwarding the judge's own raw reasoning verbatim. The rubric itself
    must now tell the judge that naming the metric/definition is supported evidence on its own --
    an answer need not literally quote an internal SQL column name like 'value'."""
    assert "value" in mod._JUDGE_SCORING_RUBRIC
    assert "does NOT need to literally reference" in mod._JUDGE_SCORING_RUBRIC


def test_fetch_metric_definition_content_from_local_dir(tmp_path):
    metrics_dir = tmp_path / "metrics"
    metrics_dir.mkdir()
    (metrics_dir / "wau.yaml").write_text("name: weekly_active_users\nsql: \"select 1\"\n", encoding="utf-8")
    content = mod._fetch_metric_definition_content(
        "weekly_active_users", "metrics/wau.yaml", {"context_local_dir": str(tmp_path)},
    )
    assert content == "name: weekly_active_users\nsql: \"select 1\"\n"


def test_fetch_metric_definition_content_returns_none_on_missing_file(tmp_path):
    content = mod._fetch_metric_definition_content(
        "weekly_active_users", "metrics/does_not_exist.yaml", {"context_local_dir": str(tmp_path)},
    )
    assert content is None


def test_fetch_metric_definition_content_returns_none_without_metric_or_path():
    assert mod._fetch_metric_definition_content(None, "metrics/x.yaml", {}) is None
    assert mod._fetch_metric_definition_content("wau", None, {}) is None


def test_verify_all_wires_metric_and_definition_content_into_the_judge_prompt(tmp_path):
    """End-to-end through _verify_all: a real local metric_definitions_source directory, a correct
    artifact naming the metric -- the judge must actually receive the definition file's contents,
    not just reproduction columns."""
    metrics_dir = tmp_path / "metrics"
    metrics_dir.mkdir()
    (metrics_dir / "wau.yaml").write_text("name: weekly_active_users\nsql: \"select count(*) as value\"\n", encoding="utf-8")

    captured_prompts = []

    def _fake_verify_judge(artifact, spec, *, columns=None, metric=None, definition_content=None, ledger=None, ledger_options=None):
        captured_prompts.append(mod._build_judge_prompt(artifact, spec["criterion"], columns, metric=metric, definition_content=definition_content))
        return {"passed": True, "detail": "stub"}

    import unittest.mock
    with unittest.mock.patch.object(mod, "_verify_judge", _fake_verify_judge):
        artifact = {
            "question": "q", "answer": "WAU was 1000.", "metric": "weekly_active_users",
            "definition_from": "metrics/wau.yaml", "no_definition_reason": None, "numbers_cited": [],
        }
        mod._verify_all(
            artifact, metric_definitions_source={"context_local_dir": str(tmp_path)},
            judge_verifiers=[{"name": "on_topic", "criterion": "names the metric correctly"}],
        )
    assert len(captured_prompts) == 1
    assert "METRIC: weekly_active_users" in captured_prompts[0]
    assert "select count(*) as value" in captured_prompts[0]


def test_judge_evidence_summary_appears_in_the_rejection_feedback(monkeypatch):
    """The rejection feedback an agent sees must state what evidence the judge actually had
    (metric/definition_file/columns), not just forward the judge's own free-text reasoning -- this
    is what lets the agent (and a human reading the ledger) tell a real judge miss from the judge
    simply lacking evidence, instead of being taught to parrot internal plumbing."""
    import sys
    fake_litellm = type(sys)("litellm")
    fake_litellm.completion = lambda **kwargs: _FakeResponse('{"score": 0.0, "reasoning": "no evidence"}')
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)

    result = mod._verify_judge(
        {"question": "q", "answer": "a"}, {"name": "x", "criterion": "c", "minimum_score": 0.7},
        metric="weekly_active_users", definition_content="name: weekly_active_users",
    )
    assert result["passed"] is False
    assert "evidence:" in result["detail"]
    assert "metric=weekly_active_users" in result["detail"]
    assert "definition_file=yes" in result["detail"]
