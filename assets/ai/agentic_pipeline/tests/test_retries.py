"""Dagster tries an agent again by itself, but never after a person said no or a limit was reached."""
import pytest

from .test_finished_calls import _entry, agent  # noqa: F401

RETRY = {"retry_policy_max_retries": 2, "retry_policy_delay_seconds": 0}


def _tries(a):
    return len(a.fake.calls)


def test_a_failed_model_call_is_tried_again_and_goes_on_where_it_was(agent):
    a = agent(**RETRY)
    a.script("look", "down", "send", "end")
    r, _ = a.run()
    assert r.success and a.done == ["look", "send"] and _tries(a) == 4 and _entry(r)["text"] == "done"


def test_without_the_setting_it_fails_at_once(agent):
    a = agent()
    a.script("look", "down", "send", "end")
    r, _ = a.run()
    assert not r.success and a.done == ["look"]


def test_it_gives_up_after_the_last_retry(agent):
    a = agent(**RETRY)
    a.script("down", "down", "down", "end")
    r, _ = a.run()
    assert not r.success and _tries(a) == 3


def test_a_limit_is_final(agent):
    a = agent(policy={"budget": {"max_llm_calls": 1}}, **RETRY)
    a.script("look", "send", "end")
    r, _ = a.run()
    failed = [e for e in r.all_events if e.is_step_failure]
    assert not r.success and _tries(a) == 1 and len(failed) == 1 and "[policy:budget]" in failed[0].step_failure_data.user_failure_data.description
    assert not [e for e in r.all_events if e.is_step_up_for_retry]


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_a_rejection_is_final(mod, tmp_path, fake_litellm, per_step_ops):
    import dagster as dg
    fake_litellm.reply("a draft")
    c = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, per_step_ops=per_step_ops, outputs={"assets": ["ok"]}, **RETRY,
        steps=[{"id": "draft", "op": "llm_call", "model": "gpt-5.4-mini", "source": "source"},
               {"id": "ok", "op": "approve", "source": "draft", "approval_dir": str(tmp_path), "wait_seconds": 0, "on_timeout": "reject"}])
    inst = dg.DagsterInstance.ephemeral()
    r = dg.materialize(list(c.build_defs(None).assets), instance=inst, raise_on_error=False)
    assert not r.success and len(fake_litellm.calls) == 1 and not [e for e in r.all_events if e.is_step_up_for_retry]
    seen = inst.all_logs(r.run_id, of_type=dg.DagsterEventType.ASSET_OBSERVATION)[0].dagster_event.asset_observation_data.asset_observation.metadata
    assert seen["failure_reason"].value == "APPROVAL_REJECTED" and seen["will_retry"].value == "false"


def test_how_the_wait_grows(mod):
    import dagster as dg
    base = dict(asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, steps=[{"id": "a", "op": "llm_call", "model": "m"}], outputs={"assets": ["a"]})
    of = lambda **kw: list(mod.AgenticPipelineComponent(**base, **kw).build_defs(None).assets)[0].op.retry_policy  # noqa: E731
    assert of() is None and of(retry_policy_max_retries=0) is None
    assert of(retry_policy_max_retries=2) == dg.RetryPolicy(max_retries=2, delay=1)
    assert of(retry_policy_max_retries=2, retry_policy_delay_seconds=30, retry_policy_backoff="exponential") == dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)
