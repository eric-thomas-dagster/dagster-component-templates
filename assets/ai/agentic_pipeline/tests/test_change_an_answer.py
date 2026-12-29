"""Run config `change`: have an earlier answer changed instead of made again. Real `dg.materialize`; only the model is faked."""
import dagster as dg
import pytest


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")


def _step(name, tmpl, **more):
    return {"id": name, "op": "llm_call", "model": "gpt-4o-mini", "api_key_env_var": "OPENAI_API_KEY", "prompt_template": tmpl, **more}


def _pipeline(mod, **more):
    steps = [_step("research", "Look up {text}"), _step("brief", "Write a brief from {combined}", inputs={"combined": {"from": "research"}}, system_prompt="Be short."),
             _step("title", "Title: {text}", source="brief")]
    return mod.AgenticPipelineComponent(asset_name_prefix="p", source={"kind": "literal", "text": "Acme"}, steps=steps,
                                        outputs={"assets": ["research", "brief", "title"]}, **more)


def _run(pipeline, change, only=("p_brief", "p_title"), **config):
    return dg.materialize(pipeline.build_defs(None).assets, selection=list(only), raise_on_error=False,
                          run_config={"ops": {"p_pipeline": {"config": {"change": change, **config}}}})


def _problem(result):
    failure = next(e.event_specific_data.error for e in result.all_events if e.is_step_failure)
    return " ".join(str(x.message) for x in (failure, failure.cause) if x)


def _said(call):
    return "\n".join(str(m["content"]) for m in call["messages"])


CHANGE = {"step": "brief", "words": "Name {text} first", "answers": {"brief": "OLD BRIEF {input}", "research": "FOUND BEFORE"}}


def test_only_that_step_and_what_follows_are_asked_again(mod, fake_litellm):
    fake_litellm.reply("NEW BRIEF")
    fake_litellm.reply("NEW TITLE")
    assert _run(_pipeline(mod), CHANGE).success
    assert len(fake_litellm.calls) == 2  # the research isn't done again
    brief, title = map(_said, fake_litellm.calls)
    # its own instructions stay, what it read is there, and nothing in the change is taken for a word to fill in
    for part in ("Be short.", "FOUND BEFORE", "Name {text} first", "OLD BRIEF {input}"):
        assert part in brief
    assert "NEW BRIEF" in title and "OLD BRIEF" not in title and "What to change" not in title


def test_an_earlier_step_without_an_answer_runs_again(mod, fake_litellm):
    for text in ("FOUND NOW", "NEW BRIEF", "NEW TITLE"):
        fake_litellm.reply(text)
    assert _run(_pipeline(mod), {**CHANGE, "answers": {"brief": "OLD BRIEF"}}).success
    assert "What to change" not in _said(fake_litellm.calls[0]) and "FOUND NOW" in _said(fake_litellm.calls[1])


def test_it_goes_together_with_a_runs_own_input(mod, fake_litellm):
    fake_litellm.reply("NEW BRIEF")
    pipeline = _pipeline(mod, run_input_tag="agentic/input")
    assert _run(pipeline, CHANGE, only=("p_brief",), input="something").success


def test_a_run_without_it_is_as_before(mod, fake_litellm):
    for text in ("a", "b", "c"):
        fake_litellm.reply(text)
    assert dg.materialize(_pipeline(mod).build_defs(None).assets).success
    assert not any("What to change" in _said(c) for c in fake_litellm.calls)


@pytest.mark.parametrize("change, words", [
    ({"step": "nope"}, "there is no step 'nope'"), ({"words": "  "}, "say what has to change"), ({"answers": {}}, "needs the earlier answer"),
    ({"step": "one", "answers": {"one": "yes"}}, "no instructions to follow")])
def test_what_cant_be_changed_says_why(mod, fake_litellm, change, words):
    if change.get("step") == "one":
        with pytest.raises(ValueError, match=words):
            mod._changed_steps([{"id": "one", "op": "filter"}], {**CHANGE, **change})
        return
    result = _run(_pipeline(mod), {**CHANGE, **change})
    assert not result.success and words in _problem(result) and not fake_litellm.calls


def test_a_step_that_isnt_in_the_run(mod, fake_litellm):
    result = _run(_pipeline(mod), CHANGE, only=("p_research",))
    assert not result.success and "Run p_brief too" in _problem(result)
