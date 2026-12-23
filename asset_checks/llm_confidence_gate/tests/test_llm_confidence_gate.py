"""LlmConfidenceGateComponent: attach a confidence threshold to any existing asset.
Real dg.materialize() runs throughout (no mocked Dagster internals) -- the only mocked
call anywhere is litellm.completion for the llm_judge scorer kind, never the dispatch/
threshold logic, metadata-reading, or rule-based scoring itself."""
import json
from unittest.mock import patch

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
LlmConfidenceGateComponent = mod.LlmConfidenceGateComponent


def _materialize(comp, upstream_asset):
    defs = comp.build_defs(None)
    return dg.materialize([upstream_asset, *(defs.asset_checks or [])], raise_on_error=False)


def _confidence_asset(value, metadata=None):
    @dg.asset(key=dg.AssetKey.from_user_string("ai/draft"))
    def upstream():
        return dg.Output(value=value, metadata=metadata or {})
    return upstream


def _only_eval(result):
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    return evals[0]


# ── validation ───────────────────────────────────────────────────────────────


def test_unknown_scorer_kind_raises_a_clear_error():
    comp = LlmConfidenceGateComponent(asset_key="ai/draft", scorer={"kind": "nonsense"})
    with pytest.raises(ValueError, match="scorer.kind must be one of"):
        comp.build_defs(None)


def test_metadata_field_scorer_requires_metadata_key():
    comp = LlmConfidenceGateComponent(asset_key="ai/draft", scorer={"kind": "metadata_field"})
    with pytest.raises(ValueError, match="requires scorer.metadata_key"):
        comp.build_defs(None)


def test_python_callable_scorer_requires_dotted_path():
    comp = LlmConfidenceGateComponent(asset_key="ai/draft", scorer={"kind": "python_callable"})
    with pytest.raises(ValueError, match="requires scorer.dotted_path"):
        comp.build_defs(None)


# ── metadata_field scorer ────────────────────────────────────────────────────


def test_metadata_field_above_threshold_passes():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "metadata_field", "metadata_key": "confidence"}, threshold=0.7,
    )
    upstream = _confidence_asset("hello", metadata={"confidence": dg.MetadataValue.float(0.9)})
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is True
    assert ev.metadata["score"].value == 0.9
    assert ev.metadata["threshold"].value == 0.7


def test_metadata_field_below_threshold_fails():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "metadata_field", "metadata_key": "confidence"}, threshold=0.7,
    )
    upstream = _confidence_asset("hello", metadata={"confidence": dg.MetadataValue.float(0.4)})
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is False
    assert ev.metadata["score"].value == 0.4


def test_metadata_field_missing_key_fails_with_a_clear_reason():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "metadata_field", "metadata_key": "confidence"}, threshold=0.5,
    )
    upstream = _confidence_asset("hello", metadata={})
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is False
    assert "no 'confidence' metadata key" in ev.metadata["reason"].value


def test_blocking_false_lets_downstream_run_even_on_a_failing_gate():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "metadata_field", "metadata_key": "confidence"},
        threshold=0.9, blocking=False,
    )
    upstream = _confidence_asset("hello", metadata={"confidence": dg.MetadataValue.float(0.1)})
    defs = comp.build_defs(None)
    check = list(defs.asset_checks)[0]
    assert list(check.check_specs)[0].blocking is False


def test_blocking_true_is_the_default():
    comp = LlmConfidenceGateComponent(asset_key="ai/draft", scorer={"kind": "metadata_field", "metadata_key": "c"})
    defs = comp.build_defs(None)
    check = list(defs.asset_checks)[0]
    assert list(check.check_specs)[0].blocking is True


# ── moderation_scorer (rule-based, no LLM call) ──────────────────────────────


def test_moderation_scorer_passes_on_clean_text():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "moderation_scorer"}, threshold=0.5,
    )
    upstream = _confidence_asset("Thanks for reaching out, here is the information you requested about your order.")
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is True
    assert ev.metadata["score"].value == 1.0


def test_moderation_scorer_fails_on_risky_text():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "moderation_scorer"}, threshold=0.8,
    )
    upstream = _confidence_asset("URGENT: act now, click here to claim your free money guaranteed prize!")
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is False
    assert ev.metadata["score"].value < 0.8


def test_moderation_scorer_reads_a_dataframe_column_via_text_field():
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft", scorer={"kind": "moderation_scorer", "text_field": "reply"}, threshold=0.5,
    )
    upstream = _confidence_asset(pd.DataFrame({"reply": ["a normal reply", "guaranteed free money wire transfer"]}))
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    # text_field reads the LATEST row -- the risky one -- not the first.
    assert ev.passed is False


# ── llm_judge scorer (mocked litellm.completion only) ────────────────────────


def _fake_completion(score, reason="fine"):
    def _inner(**kwargs):
        content = json.dumps({"score": score, "reason": reason})
        msg = type("Msg", (), {"content": content})()
        choice = type("Choice", (), {"message": msg})()
        return type("Resp", (), {"choices": [choice]})()
    return _inner


def test_llm_judge_scorer_invokes_litellm_with_the_configured_model_and_prompt():
    captured = {}

    def _capture(**kwargs):
        captured.update(kwargs)
        return _fake_completion(8.0)(**kwargs)

    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft",
        scorer={"kind": "llm_judge", "model": "gpt-4o-mini", "criteria": ["politeness"], "rubric": "be nice"},
        threshold=0.5,
    )
    upstream = _confidence_asset("Sure, happy to help with that!")
    with patch("litellm.completion", side_effect=_capture):
        result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is True
    assert ev.metadata["score"].value == 0.8  # 8.0 / 10
    assert captured["model"] == "gpt-4o-mini"
    assert "politeness" in captured["messages"][1]["content"]
    assert "be nice" in captured["messages"][1]["content"]
    assert "Sure, happy to help with that!" in captured["messages"][1]["content"]


def test_llm_judge_scorer_below_threshold_fails():
    comp = LlmConfidenceGateComponent(asset_key="ai/draft", scorer={"kind": "llm_judge"}, threshold=0.7)
    upstream = _confidence_asset("not great")
    with patch("litellm.completion", side_effect=_fake_completion(3.0)):
        result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is False
    assert ev.metadata["score"].value == 0.3


def test_llm_judge_strips_reasoning_block_before_parsing_json():
    def _reasoning_completion(**kwargs):
        content = '<think>pondering...</think>' + json.dumps({"score": 9.0, "reason": "ok"})
        msg = type("Msg", (), {"content": content})()
        choice = type("Choice", (), {"message": msg})()
        return type("Resp", (), {"choices": [choice]})()

    comp = LlmConfidenceGateComponent(asset_key="ai/draft", scorer={"kind": "llm_judge"}, threshold=0.5)
    upstream = _confidence_asset("some answer")
    with patch("litellm.completion", side_effect=_reasoning_completion):
        result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is True
    assert ev.metadata["score"].value == 0.9


# ── python_callable scorer ───────────────────────────────────────────────────
# A real on-disk module, imported by dotted path exactly the way a user's own
# scorer module would be -- not a fixture living in this test file itself,
# since `dotted_path` resolves via `importlib.import_module` against sys.path,
# not against whatever pytest's own import-mode happened to name this file.


@pytest.fixture()
def scorer_module(tmp_path, monkeypatch):
    (tmp_path / "my_scorers.py").write_text(
        "def always_point_eight(value):\n"
        "    return 0.8\n\n"
        "def score_text_length(value):\n"
        "    return min(1.0, len(str(value)) / 100.0)\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    import sys
    sys.modules.pop("my_scorers", None)
    yield "my_scorers"
    sys.modules.pop("my_scorers", None)


def test_python_callable_scorer_dispatches_to_the_named_function(scorer_module):
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft",
        scorer={"kind": "python_callable", "dotted_path": f"{scorer_module}:always_point_eight"},
        threshold=0.5,
    )
    upstream = _confidence_asset("anything")
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is True
    assert ev.metadata["score"].value == 0.8


def test_python_callable_scorer_below_threshold_fails(scorer_module):
    comp = LlmConfidenceGateComponent(
        asset_key="ai/draft",
        scorer={"kind": "python_callable", "dotted_path": f"{scorer_module}:score_text_length"},
        threshold=0.9,
    )
    upstream = _confidence_asset("short")
    result = _materialize(comp, upstream)
    ev = _only_eval(result)
    assert ev.passed is False
