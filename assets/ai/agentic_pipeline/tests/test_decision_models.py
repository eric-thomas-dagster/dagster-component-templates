"""TypeSafe's Jev in `verify`, `decide` and `classify`: it answers fixed questions through `litellm.decisions` and can't write text."""
from types import SimpleNamespace as N

import pytest

JEV = "typesafe/jev-latest"


@pytest.fixture
def jev(fake_litellm):
    asked = []

    def script(answer):
        def decisions(**kwargs):
            asked.append(kwargs)
            answers = [N(name=q["name"], **answer(q)) for q in kwargs["questions"]]
            return N(answers=answers, usage=N(input_tokens=50, output_tokens=2), _hidden_params={"response_cost": 0.001})
        fake_litellm.decisions = decisions
        return asked
    return script


def yes(p):
    return {"type": "predicate", "probability": p}


def picks(value, sure=0.9):
    return {"type": "choice", "choice": value, "confidence": sure, "probabilities": []}


def state_with(answer):
    return {"source": {"text": "Ada paid 40 euro. She wants a refund."}, "answer": {"text": answer}}


def test_verify_names_each_sentence_that_is_not_supported(mod, ctx, jev):
    asked = jev(lambda q: yes(0.03 if "Paris" in q["instructions"] else 0.97))
    out = mod._do_verify({"id": "v", "op": "verify", "source": "answer", "evidence_source": "source", "model": JEV},
                         state_with("# Summary\n\n- Ada paid 40 euro.\n- She lives in Paris. She wants a refund."), ctx)
    assert [q["instructions"].split("\n")[1] for q in asked[0]["questions"]] == ["Ada paid 40 euro.", "She lives in Paris.", "She wants a refund."]
    assert "Ada paid 40 euro" in asked[0]["input"]
    assert out["verdict"] == "partially_supported" and out["unsupported_claims"] == ["She lives in Paris."] and out["score"] == 0.667 and out["passed"] is False
    assert out["cost_usd"] == 0.001 and out["tokens_total"] == 52


def test_verify_can_stop_the_run_and_does_not_pass_an_empty_answer(mod, ctx, jev):
    jev(lambda q: yes(0.1))
    step = {"id": "v", "op": "verify", "source": "answer", "evidence_source": "source", "model": JEV, "on_fail": "fail"}
    with pytest.raises(RuntimeError, match="She lives in Paris"):
        mod._do_verify(step, state_with("She lives in Paris."), ctx)
    assert mod._do_verify({**step, "on_fail": "continue"}, state_with("# Only a heading"), ctx)["passed"] is False


def test_verify_counts_a_question_it_declined_as_not_supported(mod, ctx, jev):
    jev(lambda q: {"type": "refusal"})
    out = mod._do_verify({"id": "v", "op": "verify", "source": "answer", "evidence_source": "source", "model": JEV}, state_with("Ada paid 40 euro."), ctx)
    assert out["passed"] is False and out["unsupported_claims"] == ["Ada paid 40 euro."]


def test_a_long_answer_is_asked_in_parts(mod, ctx, jev):
    asked = jev(lambda q: yes(0.9))
    out = mod._do_verify({"id": "v", "op": "verify", "source": "answer", "evidence_source": "source", "model": JEV},
                         state_with(" ".join(f"Sentence number {n} here." for n in range(45))), ctx)
    assert [len(a["questions"]) for a in asked] == [20, 20, 5] and out["passed"] is True and out["n_llm_calls"] == 3


def test_decide_says_how_sure_it_is(mod, ctx, jev):
    asked = jev(lambda q: picks("refund", 0.74))
    step = {"id": "d", "op": "decide", "model": JEV, "outcomes": {"refund": "they want money back", "other": ""}}
    out = mod._do_decide(step, state_with(""), ctx)
    assert (out["outcome"], out["confidence"], out["text"]) == ("refund", 0.74, "refund")
    assert asked[0]["questions"][0]["choices"] == [{"value": "refund", "description": "they want money back"}, {"value": "other"}]
    jev(lambda q: {"type": "refusal"})
    with pytest.raises(RuntimeError, match="no decision"):
        mod._do_decide(step, state_with(""), ctx)
    assert mod._do_decide({**step, "default_outcome": "other"}, state_with(""), ctx)["used_default_outcome"] is True


def test_classify(mod, ctx, jev, monkeypatch):
    monkeypatch.setenv("MY_KEY", "k3y")
    asked = jev(lambda q: picks("billing"))
    out = mod._do_classify({"id": "c", "op": "classify", "model": JEV, "labels": ["billing", "bug"], "api_key_env_var": "MY_KEY"}, state_with(""), ctx)
    assert (out["label"], out["confidence"], asked[0]["api_key"]) == ("billing", 0.9, "k3y")


def test_a_step_that_writes_text_says_it_cannot_use_it(mod, ctx):
    with pytest.raises(ValueError, match="can't write text"):
        mod._do_llm_call({"id": "w", "op": "llm_call", "model": JEV, "prompt_template": "{text}"}, state_with(""), ctx)


def test_an_old_litellm_is_named(mod, ctx):
    with pytest.raises(ImportError, match="newer LiteLLM"):
        mod._do_classify({"id": "c", "op": "classify", "model": JEV, "labels": ["a", "b"]}, state_with(""), ctx)
