"""`{input}`: a first-class per-run value for a pipeline's prompts, read from a run tag
(`run_input_tag`, default 'agentic/input') -- the alternative to the dynamic-partition-per-
question workaround (sanitized/truncated partition keys, id-suffix collision avoidance).
Real `dg.materialize(..., tags=...)`; only litellm.completion is faked."""
import dagster as dg
import pytest


def _user_prompt(call):
    return next(m["content"] for m in call["messages"] if m["role"] == "user")


def _llm_step(id, tmpl, source=None):
    st = {"id": id, "op": "llm_call", "model": "gpt-4o-mini", "api_key_env_var": "OPENAI_API_KEY", "prompt_template": tmpl}
    if source:
        st["source"] = source
    return st


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")


def test_input_tag_substitutes_into_the_prompt(mod, fake_litellm):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("ask", "Answer this question: {input}")],
        outputs={"assets": ["ask"]},
    )
    fake_litellm.reply("42")
    result = dg.materialize(comp.build_defs(None).assets, tags={"agentic/input": "What is 6*7?"})
    assert result.success
    assert _user_prompt(fake_litellm.calls[0]) == "Answer this question: What is 6*7?"


def test_input_placeholder_left_unsubstituted_when_tag_is_not_set(mod, fake_litellm):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("ask", "Answer this question: {input}")],
        outputs={"assets": ["ask"]},
    )
    fake_litellm.reply("ok")
    result = dg.materialize(comp.build_defs(None).assets)
    assert result.success
    assert _user_prompt(fake_litellm.calls[0]) == "Answer this question: {input}"


def test_custom_run_input_tag_name(mod, fake_litellm):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("ask", "{input}")],
        outputs={"assets": ["ask"]},
        run_input_tag="my/custom_tag",
    )
    fake_litellm.reply("ok")
    result = dg.materialize(comp.build_defs(None).assets, tags={"my/custom_tag": "custom value"})
    assert result.success
    assert _user_prompt(fake_litellm.calls[0]) == "custom value"


def test_run_input_tag_disabled_with_none_leaves_input_placeholder_alone(mod, fake_litellm):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("ask", "{input}")],
        outputs={"assets": ["ask"]},
        run_input_tag=None,
    )
    fake_litellm.reply("ok")
    result = dg.materialize(comp.build_defs(None).assets, tags={"agentic/input": "should not be read"})
    assert result.success
    assert _user_prompt(fake_litellm.calls[0]) == "{input}"


def test_input_and_partition_key_both_substitute_independently(mod, fake_litellm):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("ask", "partition={partition_key} input={input}")],
        outputs={"assets": ["ask"]},
        partition_type="static", partition_values="a,b",
    )
    fake_litellm.reply("ok")
    result = dg.materialize(comp.build_defs(None).assets, tags={"agentic/input": "q1"}, partition_key="a")
    assert result.success
    assert _user_prompt(fake_litellm.calls[0]) == "partition=a input=q1"


def test_input_flows_downstream_through_a_second_step(mod, fake_litellm):
    """Confirms the per-step-dict substitution choke point (_run_step) applies {input}
    consistently to every step, not just the first one reading the raw run tags."""
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("a", "{input}"), _llm_step("b", "follow-up to: {text} re: {input}", source="a")],
        outputs={"assets": ["a", "b"]},
    )
    fake_litellm.reply("first answer")
    fake_litellm.reply("second answer")
    result = dg.materialize(comp.build_defs(None).assets, tags={"agentic/input": "the question"})
    assert result.success
    assert _user_prompt(fake_litellm.calls[1]) == "follow-up to: first answer re: the question"


def test_input_works_with_per_step_ops_too(mod, fake_litellm):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"},
        steps=[_llm_step("ask", "{input}")],
        outputs={"assets": ["ask"]},
        per_step_ops=True,
    )
    fake_litellm.reply("ok")
    result = dg.materialize(comp.build_defs(None).assets, tags={"agentic/input": "per-step-ops question"})
    assert result.success
    assert _user_prompt(fake_litellm.calls[0]) == "per-step-ops question"


# --- typed in the Launchpad: run config `input` ---

def _typed(mod, run_config, *, tags=None, source=None, **kw):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source=source or {"kind": "literal", "text": "{input}"},
        steps=[_llm_step("ask", "{text}"), _llm_step("again", "{input}", source="ask")],
        outputs={"assets": ["ask", "again"]}, **kw)
    return dg.materialize(comp.build_defs(None).assets, tags=tags, run_config=run_config)


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_config_input_wins_over_the_tag(mod, fake_litellm, per_step_ops):
    config = {"ops": {"p_pipeline": {"config": {"input": "typed"}}}}
    assert _typed(mod, config, tags={"agentic/input": "tagged"}, per_step_ops=per_step_ops).success
    assert [_user_prompt(c) for c in fake_litellm.calls] == ["typed", "typed"]


@pytest.mark.parametrize("per_step_ops", [False, True])
@pytest.mark.parametrize("config", [{}, {"input": ""}])
def test_without_a_config_input_the_tag_is_used(mod, fake_litellm, per_step_ops, config):
    run_config = {"ops": {"p_pipeline": {"config": config}}} if config else None
    assert _typed(mod, run_config, tags={"agentic/input": "tagged"}, per_step_ops=per_step_ops).success
    assert [_user_prompt(c) for c in fake_litellm.calls] == ["tagged", "tagged"]


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_no_config_input_when_run_input_tag_is_null(mod, fake_litellm, per_step_ops):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, steps=[_llm_step("ask", "{input}")],
        outputs={"assets": ["ask"]}, run_input_tag=None, per_step_ops=per_step_ops)
    assets = comp.build_defs(None).assets
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.materialize(assets, run_config={"ops": {"p_pipeline": {"config": {"input": "typed"}}}})
    assert dg.materialize(assets).success
    assert _user_prompt(fake_litellm.calls[0]) == "{input}"


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_config_input_with_an_upstream_asset_source(mod, fake_litellm, per_step_ops):
    @dg.asset
    def doc():
        return "the doc"

    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "upstream_asset", "upstream_asset_key": "doc"},
        steps=[_llm_step("ask", "{input}: {text}")], outputs={"assets": ["ask"]}, per_step_ops=per_step_ops)
    assert dg.materialize([doc, *comp.build_defs(None).assets],
                          run_config={"ops": {"p_pipeline": {"config": {"input": "sum up"}}}}).success
    assert _user_prompt(fake_litellm.calls[0]) == "sum up: the doc"
