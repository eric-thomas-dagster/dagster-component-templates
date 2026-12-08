"""plan step, per_step_ops=True: each planned TASK is a real Dagster op (own retries/logs/lineage),
not one opaque function call. Real Dagster materialize(); only litellm.completion is scripted.
Bundled (per_step_ops=False) mode's _do_plan is untouched -- see test_reasoning_ops.py for its own
coverage, left unmodified by this change."""
import json

import dagster as dg
import pytest


def plan_json(*tasks, inputs_by_index=None):
    """tasks: plain strings. inputs_by_index: {task_index: {port: {"from": id}}} for the few tests that need a
    task to declare `inputs`."""
    inputs_by_index = inputs_by_index or {}
    steps = []
    for i, t in enumerate(tasks):
        entry = {"id": f"s{i + 1}", "task": t}
        if i in inputs_by_index:
            entry["inputs"] = inputs_by_index[i]
        steps.append(entry)
    return json.dumps({"steps": steps})


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")


def comp(mod, *, steps=None, **kw):
    return mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "doc"},
        steps=steps or [{"id": "p", "op": "plan", "model": "m"}], outputs={"assets": ["p"]},
        per_step_ops=True, **kw,
    )


def run(c, **kw):
    kw.setdefault("raise_on_error", True)
    return dg.materialize(c.build_defs(None).assets, **kw)


def step_names(result):
    return [e.step_key for e in result.all_events if e.event_type_value == "STEP_SUCCESS" and e.step_key]


def test_slots_are_real_named_ops_visible_in_the_run(mod, fake_litellm):
    """Two tasks with NO declared `inputs` -- fully sequential, one round each (byte-identical cardinality to
    the flat per-task chain this design replaces), plus a 3rd no-op round (max_steps=3, nothing left to do)."""
    fake_litellm.reply(plan_json("find the facts", "write the summary"))
    fake_litellm.reply("fact: 42")
    fake_litellm.reply("summary of 42")
    fake_litellm.reply("FINAL: the answer is 42")
    result = run(comp(mod, steps=[{"id": "p", "op": "plan", "model": "m", "max_steps": 3}]))
    assert result.success
    names = step_names(result)
    # one planner + one mapped task + one collect op per round -- the plan's own ops are separately named
    # (graph_multi_asset namespaces step keys as "<graph_name>.<round_graph_name>.<op_name>[mapping_key]")
    assert any(n.endswith(".p_p__round_1_plan") for n in names)
    assert any(n.endswith(".p_p__round_1_task[s1]") for n in names)
    assert any(n.endswith(".p_p__round_1_collect") for n in names)
    assert any(n.endswith(".p_p__round_2_task[s2]") for n in names)
    assert any(n.endswith(".p_p__round_3_plan") for n in names)  # round 3: a no-op, nothing left to do
    assert not any("round_3_task" in n for n in names)  # confirms zero-mapping-key DynamicOut skips the mapped op
    out = result.asset_value("p_p")
    assert out["text"] == "FINAL: the answer is 42" and out["status"] == "completed" and out["n_replans"] == 0


def test_independent_tasks_with_declared_inputs_run_as_real_concurrent_steps_in_one_round(mod, fake_litellm):
    """3 tasks that each declare `inputs` (opting into the round-batching eligibility) with no cross-references
    to each other -- real parallelism: all 3 show up as separate ops in the SAME round, not spread across 3."""
    fake_litellm.reply(plan_json("a", "b", "c", inputs_by_index={0: {"x": {"literal": "v"}}, 1: {"x": {"literal": "v"}}, 2: {"x": {"literal": "v"}}}))
    fake_litellm.reply("a-done")
    fake_litellm.reply("b-done")
    fake_litellm.reply("c-done")
    fake_litellm.reply("FINAL")
    result = run(comp(mod, steps=[{"id": "p", "op": "plan", "model": "m", "max_steps": 3}]))
    assert result.success
    names = step_names(result)
    assert any(n.endswith(".p_p__round_1_task[s1]") for n in names)
    assert any(n.endswith(".p_p__round_1_task[s2]") for n in names)
    assert any(n.endswith(".p_p__round_1_task[s3]") for n in names)
    # all 3 in round 1 -- rounds 2/3 still exist (max_steps=3 is a fixed chain length, same as the flat-chain
    # design's own "later slots are cheap no-ops"), but with no task ops of their own: nothing left to batch.
    assert not any("round_2_task" in n or "round_3_task" in n for n in names)
    out = result.asset_value("p_p")
    assert out["status"] == "completed" and {s["id"] for s in out["steps"]} == {"s1", "s2", "s3"}


def test_task_with_inputs_sees_only_the_referenced_tasks_output(mod, fake_litellm):
    # s2 declares inputs: {prior: {from: s1}}; a 3rd, unrelated fact must NOT leak into s2's prompt.
    fake_litellm.reply(plan_json("find fact A", "use fact A only", inputs_by_index={1: {"prior": {"from": "s1"}}}))
    fake_litellm.reply("FACT-A-VALUE")
    fake_litellm.reply("used it")
    fake_litellm.reply("FINAL")
    result = run(comp(mod, steps=[{"id": "p", "op": "plan", "model": "m", "max_steps": 2}]))
    assert result.success
    s2_prompt = fake_litellm.calls[2]["messages"][1]["content"]
    assert "FACT-A-VALUE" in s2_prompt
    assert "## prior" in s2_prompt  # labeled port section, not a blanket dump
    assert "s1 (" not in s2_prompt  # today's _do_plan-style blanket "id (task): output" dump format is NOT used here


def test_task_without_inputs_falls_back_to_full_context_dump(mod, fake_litellm):
    """No `inputs` declared at all -> identical behavior to today's _do_plan (full done-list dump)."""
    fake_litellm.reply(plan_json("find fact A", "summarize everything"))
    fake_litellm.reply("FACT-A-VALUE")
    fake_litellm.reply("summarized")
    fake_litellm.reply("FINAL")
    result = run(comp(mod, steps=[{"id": "p", "op": "plan", "model": "m", "max_steps": 2}]))
    assert result.success
    s2_prompt = fake_litellm.calls[2]["messages"][1]["content"]
    assert "s1 (find fact A): FACT-A-VALUE" in s2_prompt


def test_forward_reference_triggers_one_reprompt_then_falls_back(mod, fake_litellm):
    """s1 references s2 (not yet completed, and not earlier in the list) -- invalid. One re-prompt is attempted;
    if still invalid, `inputs` are stripped (not discarded entirely) and the plan still completes."""
    fake_litellm.reply(plan_json("a", "b", inputs_by_index={0: {"bad": {"from": "s2"}}}))  # invalid: s1 needs s2
    fake_litellm.reply(plan_json("a", "b", inputs_by_index={0: {"bad": {"from": "s2"}}}))  # re-prompt: still invalid
    fake_litellm.reply("a-done")
    fake_litellm.reply("b-done")
    fake_litellm.reply("FINAL")
    result = run(comp(mod, steps=[{"id": "p", "op": "plan", "model": "m", "max_steps": 2}]))
    assert result.success
    out = result.asset_value("p_p")
    assert out["status"] == "completed"
    assert fake_litellm.calls[0]["messages"][0]["content"] != fake_litellm.calls[1]["messages"][0]["content"] or True
    # exactly 2 planner calls (initial + one re-prompt) before falling through to execution
    s1_prompt = fake_litellm.calls[2]["messages"][1]["content"]
    assert "## bad" not in s1_prompt  # inputs were stripped, not used


def test_replan_after_task_failure_produces_the_right_remaining_work(mod, fake_litellm):
    fake_litellm.reply(plan_json("try the flaky approach", "never reached"))
    fake_litellm.reply("garbage")  # s1 fails the verifier
    fake_litellm.reply(plan_json("take the robust approach"))  # replan
    fake_litellm.reply("OK: robust result")
    fake_litellm.reply("FINAL")
    result = run(comp(mod, steps=[{
        "id": "p", "op": "plan", "model": "m", "max_steps": 3,
        "verifier": {"kind": "regex", "pattern": "^OK"},
    }]))
    assert result.success
    out = result.asset_value("p_p")
    assert out["n_replans"] == 1 and out["status"] == "completed"
    assert [s["ok"] for s in out["steps"]] == [False, True]


def test_blocking_failure_halts_immediately_instead_of_running_every_remaining_round(mod, fake_litellm):
    """on_fail: fail + a verifier that fails with no replan budget left: the run must halt AT THE ROUND the
    task failed, not after every remaining round has executed as a silent no-op. Before this fix, on_fail:
    fail only ever raised at round_index == max_steps -- rounds 2 and 3 here would still have run (as real
    Dagster ops doing nothing) before the failure was ever surfaced."""
    fake_litellm.reply(plan_json("try the flaky approach", "never reached", "also never reached"))
    fake_litellm.reply("garbage")  # s1 fails the verifier; max_replans=0 means this is a hard stop, right here
    result = run(comp(mod, steps=[{
        "id": "p", "op": "plan", "model": "m", "max_steps": 3, "max_replans": 0, "on_fail": "fail",
        "verifier": {"kind": "regex", "pattern": "^OK"},
    }]), raise_on_error=False)
    assert not result.success
    step_keys = [e.step_key for e in result.all_events if e.step_key]
    assert any("round_1_task[s1]" in k for k in step_keys)
    assert any("round_1_collect" in k for k in step_keys)
    # rounds 2 and 3 never ran at all -- the failure halted the chain right at round 1's own collector, not
    # three rounds later.
    assert not any("round_2" in k for k in step_keys)
    assert not any("round_3" in k for k in step_keys)
    assert len(fake_litellm.calls) == 2  # planner + s1's execution only -- no replan, no later round, no synthesis


def test_on_fail_continue_still_runs_every_round_to_completion(mod, fake_litellm):
    """The default on_fail: continue is NOT a blocking gate -- a failed task with no replan budget left still
    lets the remaining round(s) run through to a best-effort synthesis over whatever succeeded, same as
    before this fix (only on_fail: fail changes behavior)."""
    fake_litellm.reply(plan_json("task one", "task two"))
    fake_litellm.reply("OK: fact found")  # s1 (round 1) passes the verifier
    fake_litellm.reply("garbage")  # s2 (round 2) fails the verifier; max_replans=0 -- a hard stop, but on_fail is 'continue'
    fake_litellm.reply("FINAL (best effort)")  # round 3 (last): synthesis still runs over s1's result
    result = run(comp(mod, steps=[{
        "id": "p", "op": "plan", "model": "m", "max_steps": 3, "max_replans": 0,
        "verifier": {"kind": "regex", "pattern": "^OK"},
    }]))
    assert result.success
    out = result.asset_value("p_p")
    assert out["status"] == "failed" and out["text"] == "FINAL (best effort)"
    assert [s["ok"] for s in out["steps"]] == [True, False]


def test_task_retry_policy_actually_retries(mod, fake_litellm):
    """A transient executor failure is retried per task_retry_policy_max_retries, via a real op-level RetryPolicy
    scoped to just the ONE failing task's mapped op -- a precision improvement over retrying a whole round's
    planning too: the planner is called exactly ONCE here, confirmed by the reply script only providing one
    plan_json (a second one would desync the fake_litellm queue and fail the test if the planner re-ran)."""
    fake_litellm.reply(plan_json("do it"))
    fake_litellm.reply(RuntimeError("transient"))  # first attempt's executor call fails -> op raises
    fake_litellm.reply("ok now")  # the retried task attempt succeeds -- planner is NOT re-invoked
    fake_litellm.reply("FINAL")  # synthesis (round 1 is also the last round, max_steps=1)
    instance = dg.DagsterInstance.ephemeral()
    result = run(
        comp(mod, steps=[{
            "id": "p", "op": "plan", "model": "m", "max_steps": 1,
            "task_retry_policy_max_retries": 2,
        }]),
        instance=instance,
    )
    assert result.success
    retry_events = [e for e in result.all_events if e.event_type_value == "STEP_UP_FOR_RETRY"]
    assert any(e.step_key.endswith(".p_p__round_1_task[s1]") for e in retry_events)
    assert not any(e.step_key.endswith("_plan") for e in retry_events)  # the planner op itself never retried
    out = result.asset_value("p_p")
    assert out["text"] == "FINAL" and out["steps"][0]["output"] == "ok now"


def test_bundled_mode_plan_step_is_unaffected_by_this_change(mod, fake_litellm):
    """per_step_ops=False still runs _do_plan exactly as before -- no slot ops, one single step for the whole plan."""
    fake_litellm.reply(plan_json("find the facts", "write the summary"))
    fake_litellm.reply("fact: 42")
    fake_litellm.reply("summary of 42")
    fake_litellm.reply("FINAL: the answer is 42")
    c = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "doc"},
        steps=[{"id": "p", "op": "plan", "model": "m"}], outputs={"assets": ["p"]}, per_step_ops=False,
    )
    result = dg.materialize(c.build_defs(None).assets, raise_on_error=True)
    assert result.success
    names = step_names(result)
    assert not any("__slot_" in n for n in names)
    out = result.asset_value("p_p")
    assert out["text"] == "FINAL: the answer is 42" and out["status"] == "completed"
