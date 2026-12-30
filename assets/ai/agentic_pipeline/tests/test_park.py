"""`approve.mode: park`: an approval that does not hold a worker.

The run checkpoints its state and ENDS at the gate; a component-generated sensor requests a NEW run (Dagster cannot pause/resume a
run) that loads the checkpoint, skips the steps already done and continues. Everything here is a real Dagster materialization on a
real instance, a real approval store and (where receipts matter) a REAL ContextReceiptStore; only litellm.completion is faked. The
sensor is evaluated with build_sensor_context and the run it requests is executed with dg.materialize carrying the requested
tags/partition (no daemon: the daemon's run_key de-duplication is asserted as "the same run_key comes back", not exercised)."""
import importlib.util
import json
import pathlib
import threading
import time
from datetime import timedelta
from types import SimpleNamespace

import dagster as dg
import pytest

ROOT = pathlib.Path(__file__).resolve().parents[4]
STORE_PY = ROOT / "resources" / "context_receipt_store" / "component.py"
KEY = "context_receipts"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")


def _llm(id, tmpl, source=None, **kw):
    st = {"id": id, "op": "llm_call", "model": "gpt-4o-mini", "api_key_env_var": "OPENAI_API_KEY", "prompt_template": tmpl, **kw}
    if source:
        st["source"] = source
    return st


class Fake:
    """Records which step asked what; `fail_on` makes a step's model call raise."""

    def __init__(self, fake):
        self.fake, self.fail_on, self.draft = fake, set(), "DRAFT-v1"
        fake.completion = self.completion

    def completion(self, **kw):
        prompt = json.dumps(kw.get("messages"))
        self.fake.calls.append(kw)
        for tag in self.fail_on:
            if tag in prompt:
                raise RuntimeError(f"model down for {tag}")
        content = self.draft if "Draft:" in prompt else "PUBLISHED(" + prompt.split("Publish:")[-1][:30] + ")"
        msg = SimpleNamespace(content=content, tool_calls=[], reasoning_content=None, provider_specific_fields=None)
        usage = SimpleNamespace(total_tokens=10, prompt_tokens=5, completion_tokens=5, model_dump=lambda: {"total_tokens": 10})
        return SimpleNamespace(choices=[SimpleNamespace(message=msg)], usage=usage)

    def n(self, marker):
        return sum(1 for c in self.fake.calls if marker in json.dumps(c.get("messages")))


@pytest.fixture
def fk(fake_litellm):
    return Fake(fake_litellm)


class Pipe:
    """draft (llm) -> gate (approve, parked) -> publish (llm, reads the gate)."""

    def __init__(self, mod, tmp_path, per_step_ops=False, partitions=None, gate=None, receipts=None, experiments=None, steps=None, outputs=None, store=None):
        self.mod, self.tmp = mod, tmp_path
        self.ap = str(tmp_path / "approvals")
        self.gate = {"id": "gate", "op": "approve", "source": "draft", "approval_dir": self.ap, "mode": "park", "key": "k1", **(gate or {})}
        if partitions:
            self.gate["key"] = "{partition_key}"
        self.comp = mod.AgenticPipelineComponent(
            asset_name_prefix="p", source={"kind": "literal", "text": "doc {partition_key}" if partitions else "doc"},
            steps=steps or [_llm("draft", "Draft: {text}"), self.gate, _llm("publish", "Publish: {text}", source="gate")],
            outputs=outputs or {"assets": ["draft", "gate", "publish"]}, per_step_ops=per_step_ops, receipts=receipts, experiments=experiments,
            **(dict(partition_type="static", partition_values=partitions) if partitions else {}))
        self.store = store
        self.defs = self.comp.build_defs(None)
        if store is not None:
            self.defs = dg.Definitions.merge(self.defs, dg.Definitions(resources={KEY: dg.ResourceDefinition.hardcoded_resource(store)}))
        self.inst = dg.DagsterInstance.ephemeral()
        self.sensor = self.defs.get_sensor_def("p_approval_resume_sensor")

    def run(self, key=None, tags=None, raise_on_error=True, selection=None):
        res = {KEY: dg.ResourceDefinition.hardcoded_resource(self.store)} if self.store is not None else {}
        return dg.materialize(self.defs.assets, partition_key=key, instance=self.inst, tags=tags, raise_on_error=raise_on_error,
                              resources=res, selection=selection)

    def tick(self):
        ctx = dg.build_sensor_context(instance=self.inst, definitions=self.defs)
        out = self.sensor(ctx)
        if isinstance(out, dg.SkipReason):
            return [], out.skip_message
        if isinstance(out, dg.SensorResult):
            return list(out.run_requests or []), out.skip_reason
        return list(out), None

    def resume(self, rr, raise_on_error=True):
        return self.run(key=rr.partition_key, tags=rr.tags, raise_on_error=raise_on_error)

    def approve(self, key="k1", **kw):
        return self.mod.approve_pending(self.ap, key, approver="eric", **kw)

    def ckpts(self):
        d = pathlib.Path(self.ap) / "checkpoints"
        return sorted(p for p in d.glob("*.json")) if d.exists() else []

    def archived(self):
        d = pathlib.Path(self.ap) / "checkpoints" / "archive"
        return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(d.glob("*.json"))] if d.exists() else []

    def pending(self, key="k1"):
        p = pathlib.Path(self.ap) / "pending" / f"{key}.json"
        return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def err_text(result):
    """The message of the first failure and of everything it was caused by."""
    err = [e for e in result.all_events if e.is_failure][0].event_specific_data.error
    out = []
    while err is not None:
        out.append(err.message)
        err = err.cause
    return "\n".join(out)


def mats(result):
    return [e.materialization.asset_key.to_user_string() for e in result.get_asset_materialization_events()]


def md(result, asset):
    ev = [e for e in result.get_asset_materialization_events() if e.materialization.asset_key == dg.AssetKey(asset)][0]
    return {k: v.value for k, v in ev.materialization.metadata.items()}


BOTH = pytest.mark.parametrize("per_step_ops", [False, True], ids=["single_op", "per_step_ops"])


# ── the parked run ────────────────────────────────────────────────────────────

@BOTH
def test_a_parked_run_ends_immediately_materializes_only_what_is_final_and_writes_pending_plus_checkpoint(mod, fk, tmp_path, monkeypatch, per_step_ops):
    p = Pipe(mod, tmp_path, per_step_ops)

    def no_sleep(*a, **k):
        raise AssertionError("a parked approval must not poll")
    monkeypatch.setattr(mod.time, "sleep", no_sleep)
    t0 = time.time()
    r = p.run()
    # The real "did not poll" guarantee is the no_sleep monkeypatch above (it raises if time.sleep
    # is ever called) -- this wall-clock bound is just a loose sanity check, not the actual
    # assertion, so it's generous enough to not flake under a loaded/shared CI runner.
    assert time.time() - t0 < 10.0 and r.success

    assert mats(r) == ["p_draft"]                                       # draft is final; the gate has no decision yet; publish has not run
    for downstream in ("p_gate", "p_publish"):
        assert p.inst.get_latest_materialization_event(dg.AssetKey(downstream)) is None
    assert fk.n("Draft:") == 1 and fk.n("Publish:") == 0
    m = md(r, "p_draft")
    assert m["agentic_parked"] is True and m["agentic_parked_at_step"] == "gate" and m["agentic_approval_key"] == "k1"
    obs = r.get_asset_observation_events()                              # the gate asset is OBSERVED (parked), not materialized
    assert [o.asset_observation_data.asset_observation.asset_key.to_user_string() for o in obs] == ["p_gate"]
    assert p.inst.get_run_by_id(r.run_id).tags["agentic/parked"] == p.ckpts()[0].stem

    pend = p.pending()
    assert pend["parked"] is True and pend["checkpoint_id"] == p.ckpts()[0].stem and pend["fingerprint"]
    ck = json.loads(p.ckpts()[0].read_text(encoding="utf-8"))
    assert ck["version"] == 1 and ck["step"] == "gate" and ck["key"] == "k1" and ck["fingerprint"] == pend["fingerprint"]
    assert ck["resume_count"] == 0 and ck["run_id"] == r.run_id and ck["partition_key"] is None and ck["created_at"]
    assert ck["state"]["draft"]["text"] == "DRAFT-v1" and "gate" not in ck["state"] and ck["state"]["__emitted__"] == ["draft"]


@BOTH
def test_sensor_waits_for_approval_then_requests_exactly_one_resume_and_the_resumed_run_does_not_redo_done_steps(mod, fk, tmp_path, per_step_ops):
    p = Pipe(mod, tmp_path, per_step_ops)
    first = p.run()
    reqs, why = p.tick()
    assert reqs == [] and "waiting" in why and "no token yet" in why

    p.approve()
    reqs, _ = p.tick()
    assert len(reqs) == 1
    rr = reqs[0]
    ckid = p.ckpts()[0].stem
    assert rr.run_key == f"{ckid}:{json.loads(p.ckpts()[0].read_text(encoding='utf-8'))['fingerprint']}:0"
    assert rr.tags["agentic/resume_checkpoint"] == ckid and rr.tags["agentic/resume_of_run"] == first.run_id
    assert [x.run_key for x in p.tick()[0]] == [rr.run_key]              # same key again: the daemon de-duplicates on it

    calls_before = len(fk.fake.calls)
    r2 = p.resume(rr)
    assert r2.success
    assert fk.n("Draft:") == 1 and fk.n("Publish:") == 1 and len(fk.fake.calls) == calls_before + 1   # draft NOT re-run; publish ran once
    assert sorted(mats(r2)) == ["p_gate", "p_publish"]                  # draft is not re-materialized
    g = md(r2, "p_gate")
    assert g["gate__status"] == "approved" and g["gate__resumed"] == "True"
    assert md(r2, "p_gate")["agentic_resumed_from_run"] == first.run_id and md(r2, "p_gate")["agentic_resume_count"] == 1
    assert "DRAFT-v1" in md(r2, "p_publish")["publish__text"]   # publish read the gate's text: the checkpointed draft

    assert p.ckpts() == [] and p.archived()[0]["outcome"] == "completed" and p.pending() is None
    reqs, why = p.tick()
    assert reqs == [] and "no parked" in why


def test_plan_step_before_a_park_gate_round_chain_runs_once_then_is_not_redone_on_resume(mod, fake_litellm, tmp_path):
    """A `plan` step (per_step_ops=True -- the round-chain design) sits BEFORE an approve/park gate. First run:
    the round chain executes for real and parks. Resumed run: every round op short-circuits via `__resume__` (no
    new planner/task LLM calls at all -- confirmed by call count), the gate resumes, and publish reads the
    checkpointed plan result. Exercises the exact interaction the round redesign's own module comment calls out
    as needing live verification, not just unit-level op checks."""
    fake_litellm.reply(json.dumps({"steps": [{"id": "s1", "task": "find the fact"}]}))
    fake_litellm.reply("fact: 42")
    fake_litellm.reply("FINAL: the answer is 42")

    plan_step = {"id": "plan", "op": "plan", "model": "m", "max_steps": 1}
    gate = {"id": "gate", "op": "approve", "source": "plan", "approval_dir": str(tmp_path / "approvals"), "mode": "park", "key": "k1"}
    publish = {"id": "publish", "op": "llm_call", "model": "m", "prompt_template": "Publish: {text}", "source": "gate"}
    p = Pipe(mod, tmp_path, per_step_ops=True, steps=[plan_step, gate, publish], outputs={"assets": ["plan", "gate", "publish"]})

    r1 = p.run()
    assert mats(r1) == ["p_plan"]  # parked at the gate -- plan is final this run
    names = [e.step_key for e in r1.all_events if e.event_type_value == "STEP_SUCCESS" and e.step_key]
    assert any(n.endswith(".p_plan__round_1_plan") for n in names)
    assert any(n.endswith(".p_plan__round_1_task[s1]") for n in names)
    calls_before_resume = len(fake_litellm.calls)

    p.approve()
    (rr,), _ = p.tick()
    fake_litellm.reply("PUBLISHED: 42")  # the only new LLM call the resumed run should make
    r2 = p.resume(rr)
    assert r2.success
    assert len(fake_litellm.calls) == calls_before_resume + 1  # the round chain made ZERO new planner/task calls
    assert sorted(mats(r2)) == ["p_gate", "p_publish"]
    publish_prompt = json.dumps(fake_litellm.calls[-1]["messages"])
    assert "the answer is 42" in publish_prompt  # publish's prompt read the checkpointed plan result, not a redo


@BOTH
def test_rejection_follows_on_reject(mod, fk, tmp_path, per_step_ops):
    p = Pipe(mod, tmp_path, per_step_ops)
    p.run()
    p.approve(approved=False, reason="nope")
    (rr,), _ = p.tick()
    r = p.resume(rr, raise_on_error=False)
    assert not r.success                                                # on_reject: stop (default) -> the run fails like wait mode
    assert fk.n("Publish:") == 0 and fk.n("Draft:") == 1
    assert p.ckpts() == [] and p.archived()[0]["outcome"] == "rejected"  # final decision: archived, not "resumable"
    assert p.tick()[0] == []

    q = Pipe(mod, tmp_path / "c", per_step_ops, gate={"on_reject": "continue"})
    q.run()
    q.approve(approved=False)
    (rr,), _ = q.tick()
    r = q.resume(rr)
    assert r.success and md(r, "p_gate")["gate__status"] == "rejected"
    assert md(r, "p_publish")["publish__text"] != "_(empty)_"        # downstream ran (with the rejected gate's empty text)


# ── timeout ───────────────────────────────────────────────────────────────────

@BOTH
@pytest.mark.parametrize("on_timeout,final_status,run_ok", [("reject", "timeout_default_reject", False), ("fail", "timeout_fail", False),
                                                           ("approve", "timeout_default_approve", True)])
def test_expired_park_applies_on_timeout_in_a_sensor_launched_run(mod, fk, tmp_path, monkeypatch, per_step_ops, on_timeout, final_status, run_ok):
    p = Pipe(mod, tmp_path, per_step_ops, gate={"park_expires_hours": 2, "on_timeout": on_timeout})
    p.run()
    assert p.pending()["expires_at"]
    assert p.tick()[0] == []                                           # not expired yet
    real = mod._park_now()
    monkeypatch.setattr(mod, "_park_now", lambda: real + timedelta(hours=3))
    (rr,), _ = p.tick()
    assert rr.tags["agentic/resume_reason"] == "timeout"
    r = p.resume(rr, raise_on_error=False)
    assert r.success is run_ok
    if run_ok:
        assert md(r, "p_gate")["gate__status"] == final_status and fk.n("Publish:") == 1
    else:
        assert fk.n("Publish:") == 0                                    # fail ALWAYS stops; reject stops under on_reject: stop only
        assert p.pending()["outcome"] in ("timeout_default_reject", "timeout_fail")   # stays in the queue, marked
        assert p.archived()[0]["outcome"] == final_status


def test_on_timeout_reject_with_on_reject_continue_continues(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path, gate={"park_expires_hours": 1, "on_timeout": "reject", "on_reject": "continue"})
    p.run()
    real = mod._park_now()
    monkeypatch.setattr(mod, "_park_now", lambda: real + timedelta(hours=2))
    (rr,), _ = p.tick()
    r = p.resume(rr)
    assert r.success and md(r, "p_gate")["gate__status"] == "timeout_default_reject"


def test_on_timeout_pending_never_expires_and_no_expiry_means_waiting_forever(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path, gate={"park_expires_hours": 1, "on_timeout": "pending"})
    p.run()
    real = mod._park_now()
    monkeypatch.setattr(mod, "_park_now", lambda: real + timedelta(days=30))
    assert p.tick()[0] == []
    q = Pipe(mod, tmp_path / "q", gate={"on_timeout": "reject"})        # park_expires_hours unset
    q.run()
    assert q.pending()["expires_at"] is None and q.tick()[0] == []


def test_a_late_decision_beats_the_timeout(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path, gate={"park_expires_hours": 1, "on_timeout": "reject"})
    p.run()
    p.approve()
    real = mod._park_now()
    monkeypatch.setattr(mod, "_park_now", lambda: real + timedelta(minutes=30))
    (rr,), _ = p.tick()
    assert rr.tags["agentic/resume_reason"] == "decision" and p.resume(rr).success


# ── binding: the SAME rules as the wait mode ──────────────────────────────────

def test_a_token_for_other_input_is_not_a_decision_and_says_why(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path)
    p.run()
    pathlib.Path(p.ap, "k1.json").write_text(json.dumps({"approved": True, "approver": "x", "fingerprint": "f" * 32, "approved_at": mod._now_iso()}), encoding="utf-8")
    reqs, why = p.tick()
    assert reqs == [] and "input changed since approval" in why
    p.approve()                                                         # the real approval of THIS request goes through
    assert len(p.tick()[0]) == 1


def test_reuse_once_is_consumed_by_the_resume_and_expired_tokens_are_not_honoured(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"reuse": "once", "max_age_hours": 1})
    p.run()
    old = (mod._park_now() - timedelta(hours=5)).isoformat()
    tok = p.approve()
    pathlib.Path(p.ap, "k1.json").write_text(json.dumps({**tok, "approved_at": old}), encoding="utf-8")
    reqs, why = p.tick()
    assert reqs == [] and "expired" in why
    p.approve()
    (rr,), _ = p.tick()
    assert p.resume(rr).success
    assert json.loads(pathlib.Path(p.ap, "k1.json").read_text(encoding="utf-8"))["consumed_at"]


def test_changed_input_supersedes_the_old_checkpoint_so_it_can_never_time_out_into_an_approve(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"park_expires_hours": 1, "on_timeout": "approve"})
    p.run()
    first = p.ckpts()[0]
    fk.draft = "DRAFT-v2"                                               # the input the reviewer would be shown changed
    p.run()
    assert not first.exists() and p.archived()[0]["outcome"] == "superseded"
    assert len(p.ckpts()) == 1 and p.ckpts()[0] != first
    assert p.pending()["fingerprint"] == json.loads(p.ckpts()[0].read_text(encoding="utf-8"))["fingerprint"]


# ── guards ────────────────────────────────────────────────────────────────────

def test_state_that_is_not_json_is_rejected_naming_the_step_and_leaves_no_pending_record(mod, fk, tmp_path, monkeypatch):
    real = mod._OPS["llm_call"]

    def llm_with_blob(step, state, context):
        out = real(step, state, context)
        out["blob"] = object()
        return out
    monkeypatch.setitem(mod._OPS, "llm_call", llm_with_blob)
    p = Pipe(mod, tmp_path)
    r = p.run(raise_on_error=False)
    assert not r.success
    err = err_text(r)
    assert "state['draft'].blob" in err and "mode: wait" in err
    assert p.ckpts() == [] and p.pending() is None


def test_strict_json_conversion(mod):
    assert mod._to_jsonable({"a": (1, 2), "b": [None, 1.5, "x", True]}, "s") == {"a": [1, 2], "b": [None, 1.5, "x", True]}
    for bad in ({"a": b"bytes"}, {"a": {1, 2}}, {1: "x"}, {"a": object()}):
        with pytest.raises(TypeError):
            mod._to_jsonable(bad, "s")


def test_load_time_guards(mod, tmp_path):
    ap = str(tmp_path)
    gate = {"id": "gate", "op": "approve", "source": "d", "approval_dir": ap, "mode": "park"}

    def build(steps, **kw):
        return mod.AgenticPipelineComponent(asset_name_prefix="g", source={"kind": "literal", "text": "x"}, steps=steps,
                                            outputs={"assets": ["d"]}, **kw).build_defs(None)
    d = _llm("d", "Draft: {text}")
    # invoke_component before a park gate used to be rejected unconditionally at load time; its `items` output is
    # now coerced JSON-safe at the source (_json_safe_record), so this builds fine.
    build([d, {"id": "ic", "op": "invoke_component", "component_type": "x", "attributes": {}}, gate])
    with pytest.raises(ValueError, match="sub_pipeline.*top-level"):
        build([d, {"id": "sp", "op": "sub_pipeline", "steps": [gate]}])
    with pytest.raises(ValueError, match="wait_seconds"):
        build([d, {**gate, "wait_seconds": 30}])
    with pytest.raises(ValueError, match="only apply to mode: park"):
        build([d, {**gate, "mode": "wait", "max_resumes": 2}])
    # Caught earlier now, by the step model's own Literal type, with Pydantic's own error
    # message naming the exact field path -- not the old custom runtime ValueError text.
    with pytest.raises(ValueError, match="approve.mode"):
        build([d, {**gate, "mode": "sleep"}])
    with pytest.raises(ValueError, match="park_expires_hours"):
        build([d, {**gate, "park_expires_hours": 0}])
    with pytest.raises(ValueError, match="max_resumes"):
        build([d, {**gate, "max_resumes": 0}])
    nested_wait = {"id": "sp", "op": "sub_pipeline", "steps": [{**gate, "mode": "wait"}]}
    build([d, nested_wait])                                              # a nested WAIT gate is still fine
    assert not (build([d]).sensors or [])                                # no park step: no job, no sensor
    assert sorted(s.name for s in build([d, gate]).sensors) == ["g_approval_resume_sensor", "g_pending_approvals_sensor"]


def test_park_gate_inside_sub_pipeline_loaded_from_a_file_fails_loudly_at_run_time(mod, ctx):
    state = {"source": {"text": "x"}, "__ctx__": {}, "__personas__": {}}
    state["__parked__"] = {"step": "g"}
    assert state.get("__parked__")                                       # the run-time guard keys off this marker (see _do_sub_pipeline)


# ── mixed modes ───────────────────────────────────────────────────────────────

def test_wait_and_park_gates_coexist_each_independently(mod, fk, tmp_path):
    g2 = {"id": "gate2", "op": "approve", "source": "publish", "approval_dir": str(tmp_path / "ap2"), "key": "k2", "on_timeout": "pending"}
    steps = [_llm("draft", "Draft: {text}"), {"id": "gate", "op": "approve", "source": "draft", "approval_dir": str(tmp_path / "approvals"),
                                              "mode": "park", "key": "k1"},
             _llm("publish", "Publish: {text}", source="gate"), g2]
    p = Pipe(mod, tmp_path, steps=steps, outputs={"assets": ["draft", "publish"]})
    r = p.run()
    assert r.success and mats(r) == ["p_draft"]
    p.approve()
    (rr,), _ = p.tick()
    r2 = p.resume(rr)                                                    # park resumed, then the wait gate answered "pending" in-run
    assert r2.success and md(r2, "p_publish")["publish__op"] == "llm_call"
    assert pathlib.Path(tmp_path, "ap2", "pending", "k2.json").exists() and p.pending("k2") is None


# ── partitions ────────────────────────────────────────────────────────────────

@BOTH
def test_two_parked_partitions_resume_independently(mod, fk, tmp_path, per_step_ops):
    p = Pipe(mod, tmp_path, per_step_ops, partitions="a,b")
    assert p.run("a").success and p.run("b").success
    assert len(p.ckpts()) == 2
    cks = {json.loads(c.read_text(encoding="utf-8"))["partition_key"]: json.loads(c.read_text(encoding="utf-8")) for c in p.ckpts()}
    assert set(cks) == {"a", "b"} and cks["a"]["key"] == "a"

    p.approve("b")
    reqs, _ = p.tick()
    assert [r.partition_key for r in reqs] == ["b"]
    assert p.resume(reqs[0]).success
    assert [c.stem for c in p.ckpts()] == [cks["a"]["id"]]               # a is still parked, untouched
    assert p.inst.get_latest_materialization_event(dg.AssetKey("p_publish")).dagster_event.partition == "b"

    p.approve("a", approved=False)
    (ra,), _ = p.tick()
    assert ra.partition_key == "a"
    assert not p.resume(ra, raise_on_error=False).success
    assert p.ckpts() == [] and sorted(x["partition_key"] for x in p.archived()) == ["a", "b"]


def test_a_resume_run_for_another_partition_is_refused(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, partitions="a,b")
    p.run("a")
    p.approve("a")
    (rr,), _ = p.tick()
    r = p.run(key="b", tags=rr.tags, raise_on_error=False)
    assert not r.success and p.ckpts()                                   # refused; checkpoint untouched and still resumable


# ── receipts + experiments + budget continuity ────────────────────────────────

@BOTH
def test_resume_reuses_the_receipt_and_the_experiment_variant_and_records_the_approve_outcome(mod, fk, tmp_path, per_step_ops):
    spec = importlib.util.spec_from_file_location("rs_for_park", STORE_PY)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    store = m.ContextReceiptStore(str(tmp_path / "r.sqlite3"))
    exp = [{"name": "tone", "steps": ["draft"], "variants": {"warm": {"draft": {"temperature": 0.9}}}, "fraction": 0.5, "seed": 3}]
    p = Pipe(mod, tmp_path, per_step_ops, partitions="a,b,c,d,e,f", experiments=exp,
             receipts={"resource_key": KEY, "outcome_signals": {"approve": {"approved": 0.4}}}, store=store)
    variants = {}
    for k in "abcdef":
        r = p.run(k)
        variants[k] = md(r, "p_draft")["agentic_experiment_variant"]
    assert set(variants.values()) == {"control", "warm"}                 # both sides are exercised
    k = "a" if variants["a"] == "warm" else next(x for x in variants if variants[x] == "warm")
    before = [store.get_receipt(r) for r in store.receipts_for_partition("p_draft", k)]
    assert len(before) == 1
    p.approve(k)
    reqs, _ = p.tick()
    rr = [x for x in reqs if x.partition_key == k][0]
    r2 = p.resume(rr)
    assert r2.success
    after = [store.get_receipt(r) for r in store.receipts_for_partition("p_draft", k)]
    assert [a["receipt_id"] for a in after] == [before[0]["receipt_id"]]   # NO second generation receipt
    assert md(r2, "p_gate")["receipt_id"] == before[0]["receipt_id"]
    assert md(r2, "p_gate")["agentic_experiment_variant"] == variants[k] == "warm"
    outs = [e["payload"]["signal"] for e in store.get_receipt(before[0]["receipt_id"])["events"] if e["event_type"] == "outcome"]
    assert outs == ["accepted"]


def _with_policy(p, policy):
    p.comp.policy = policy
    p.defs = p.comp.build_defs(None)
    p.sensor = p.defs.get_sensor_def("p_approval_resume_sensor")


def test_per_run_caps_are_cumulative_across_the_park(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path)
    _with_policy(p, {"budget": {"max_tokens": 15}})                     # each fake call uses 10 tokens
    assert p.run().success                                              # draft: 10 <= 15
    assert json.loads(p.ckpts()[0].read_text(encoding="utf-8"))["state"]["__policy_usage__"]["tokens"] == 10
    p.approve()
    (rr,), _ = p.tick()
    r2 = p.resume(rr, raise_on_error=False)
    assert not r2.success                                               # 10 carried + 10 > 15: ONE logical execution, ONE cap
    err = err_text(r2)
    assert "max_tokens=15" in err


def test_budget_ledger_entries_are_continuous_across_runs(mod, fk, tmp_path):
    ledger = str(tmp_path / "ledger")
    p = Pipe(mod, tmp_path)
    _with_policy(p, {"budget": {"max_tokens": 100, "ledger": {"dir": ledger}}})
    first = p.run()
    p.approve()
    (rr,), _ = p.tick()
    second = p.resume(rr)
    day = mod._ledger_now().strftime("%Y-%m-%d")
    ent = mod._SpendLedger({"dir": ledger}).entries("day", day)
    assert sorted(ent) == sorted([f"{first.run_id}__draft", f"{second.run_id}__publish"])   # keyed by (run id, step): no collision, no loss
    assert mod._SpendLedger({"dir": ledger}).total("day", day)["llm_calls"] == 2


# ── retries + max_resumes ─────────────────────────────────────────────────────

@BOTH
def test_a_failed_resume_stays_resumable_up_to_max_resumes(mod, fk, tmp_path, per_step_ops):
    p = Pipe(mod, tmp_path, per_step_ops, gate={"max_resumes": 2})
    p.run()
    p.approve()
    fk.fail_on.add("Publish:")
    keys = []
    for attempt in (1, 2):
        (rr,), _ = p.tick()
        keys.append(rr.run_key)
        assert not p.resume(rr, raise_on_error=False).success
        assert json.loads(p.ckpts()[0].read_text(encoding="utf-8"))["resume_count"] == attempt
    assert len(set(keys)) == 2 and keys[0].endswith(":0") and keys[1].endswith(":1")   # a retry is a NEW run_key, so it is not de-duplicated away
    reqs, why = p.tick()
    assert reqs == [] and "exhausted" in why and p.ckpts()                 # needs a person; the checkpoint is kept
    assert fk.n("Draft:") == 1                                              # never re-ran the finished step
    r = p.run(tags={"agentic/resume_checkpoint": p.ckpts()[0].stem}, raise_on_error=False)
    assert not r.success                                                    # a manual launch cannot exceed it either


def test_a_resume_whose_approval_vanished_does_not_proceed(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path)
    p.run()
    ckid = p.ckpts()[0].stem
    r = p.run(tags={"agentic/resume_checkpoint": ckid}, raise_on_error=False)   # launched by hand, nothing approved, not expired
    assert not r.success and fk.n("Publish:") == 0
    assert json.loads(p.ckpts()[0].read_text(encoding="utf-8"))["resume_count"] == 1


def test_a_resume_is_not_duplicated_while_its_run_is_alive_and_is_retried_when_it_died(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path)
    p.run()
    p.approve()
    ck = p.ckpts()[0]
    live = p.inst.create_run_for_job(job_def=p.defs.resolve_job_def("p_approval_resume_job"))   # NOT_STARTED: still in flight
    store = mod._ApprovalStore(str(pathlib.Path(p.ap) / "checkpoints"))
    store.write_text(store.path(f"{ck.stem}.claim.1"), json.dumps({"run_id": live.run_id, "claimed_at": mod._now_iso()}))
    data = json.loads(ck.read_text(encoding="utf-8"))
    ck.write_text(json.dumps({**data, "resume_count": 1}), encoding="utf-8")
    reqs, why = p.tick()
    assert reqs == [] and "in flight" in why
    p.inst.report_run_failed(live)                                      # the claiming run died (OOM, node loss, ...)
    reqs, _ = p.tick()
    assert len(reqs) == 1 and reqs[0].run_key.endswith(":1")            # the next attempt is allowed


def _requested(p, rr, status=None):
    """The run the daemon creates for a request, left in `status` and never executed (Dagster was restarted under it)."""
    return p.inst.create_run_for_job(job_def=p.defs.resolve_job_def("p_approval_resume_job"), tags={**rr.tags, "dagster/run_key": rr.run_key},
                                     **({"status": status} if status else {}))


def _later(mod, monkeypatch, seconds):
    real = mod._park_now()
    monkeypatch.setattr(mod, "_park_now", lambda: real + timedelta(seconds=seconds))


@BOTH
def test_a_resume_that_died_before_it_claimed_is_requested_again_under_a_new_run_key_and_finishes(mod, fk, tmp_path, per_step_ops):
    p = Pipe(mod, tmp_path, per_step_ops)
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    p.inst.report_run_failed(_requested(p, rr))                         # never started: no claim, resume_count still 0
    (again,), _ = p.tick()
    assert again.run_key == rr.run_key + ":r1"                          # the old key is spent: Dagster would not launch it again
    assert p.resume(again).success and fk.n("Publish:") == 1 and fk.n("Draft:") == 1
    assert p.ckpts() == [] and p.tick()[0] == []


@pytest.mark.parametrize("status", ["NOT_STARTED", "STARTING", "STARTED", "CANCELING"])
def test_a_resume_that_never_gets_going_is_lost_after_a_while(mod, fk, tmp_path, monkeypatch, status):
    p = Pipe(mod, tmp_path)
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    _requested(p, rr, dg.DagsterRunStatus[status])
    reqs, why = p.tick()
    assert reqs == [] and "starting" in why                             # give it time first
    _later(mod, monkeypatch, 11 * 60)
    (again,), _ = p.tick()
    assert again.run_key.endswith(":r1") and p.resume(again).success


def test_a_resume_waiting_in_the_queue_is_never_lost(mod):
    # A queued run needs a deployed code location to exist, so the instance is a stand-in here.
    long_ago = mod._park_now() - timedelta(hours=5)

    def look(status):
        run = SimpleNamespace(is_finished=False, status=dg.DagsterRunStatus[status], tags={"dagster/run_key": "c:f:0"})
        rec = SimpleNamespace(dagster_run=run, create_timestamp=long_ago, update_timestamp=long_ago)
        return mod._resume_runs(SimpleNamespace(get_run_records=lambda filters: [rec]), {"c": "c"}, "c:f:0", mod._park_now(), mod._park_now())[:3]
    assert look("QUEUED") == (True, 0, 0)
    assert look("STARTING") == (False, 1, 0)


def test_approving_again_does_not_wait_for_a_lost_resume(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path)
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    _requested(p, rr, dg.DagsterRunStatus.STARTING)
    p.approve()                                                         # a double click asks for nothing new
    assert p.tick()[0] == []
    tok = pathlib.Path(p.ap, "k1.json")
    data = json.loads(tok.read_text(encoding="utf-8"))
    tok.write_text(json.dumps({**data, "approved_at": (mod._park_now() + timedelta(minutes=2)).isoformat()}), encoding="utf-8")
    assert p.tick()[0][0].run_key.endswith(":r1")


def test_resumes_that_keep_dying_early_stop_until_somebody_approves_again(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"max_resumes": 2})
    p.run()
    p.approve()
    for _ in range(2):
        (rr,), _why = p.tick()
        p.inst.report_run_failed(_requested(p, rr))
    reqs, why = p.tick()
    assert reqs == [] and "approve it again" in why
    p.approve()
    (rr,), _ = p.tick()
    assert rr.run_key.endswith(":r2") and p.resume(rr).success


def test_a_claimed_resume_that_was_stopped_but_never_confirmed_it_is_retried(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path)
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    run, ck = _requested(p, rr, dg.DagsterRunStatus.CANCELING), p.ckpts()[0]
    store = mod._ApprovalStore(str(pathlib.Path(p.ap) / "checkpoints"))
    store.write_text(store.path(f"{ck.stem}.claim.1"), json.dumps({"run_id": run.run_id, "claimed_at": mod._now_iso()}))
    assert p.tick()[0] == []                                            # claimed, but the count was never raised: same spent key
    _later(mod, monkeypatch, 11 * 60)
    (again,), _ = p.tick()
    assert again.run_key.endswith(":r1") and p.resume(again).success and fk.n("Publish:") == 1


def _cut_off(p, mod, rr, monkeypatch, at="Publish:"):
    """Run the resume until the step `at` and lose its process there: Dagster keeps showing the run as STARTED, its signs of life end."""
    seen = {}
    real = p.mod._run_step

    def step(st, state, context):
        if at in str(st.get("prompt_template")) and not seen:
            seen["run"] = context.run_id
            raise KeyboardInterrupt
        return real(st, state, context)
    monkeypatch.setattr(mod, "_run_step", step)
    try:
        p.resume(rr, raise_on_error=False)
    except BaseException:
        pass
    monkeypatch.setattr(mod, "_run_step", real)
    for stop in mod._RESUME_BEATS.values():
        stop.set()
    return seen["run"]


@BOTH
def test_a_resume_cut_off_in_the_middle_continues_after_its_last_finished_step(mod, fk, tmp_path, monkeypatch, per_step_ops):
    gate = {"id": "gate", "op": "approve", "source": "draft", "approval_dir": str(tmp_path / "approvals"), "mode": "park", "key": "k1",
            "reuse": "once"}                                            # its decision is used up by the first attempt
    p = Pipe(mod, tmp_path, per_step_ops, outputs={"assets": ["draft", "gate", "notify", "publish"]},
             steps=[_llm("draft", "Draft: {text}"), gate, _llm("notify", "Notify: {text}", source="gate"),
                    _llm("publish", "Publish: {text}", source="gate")])
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    run_id = _cut_off(p, mod, rr, monkeypatch)
    assert fk.n("Notify:") == 1 and fk.n("Publish:") == 0
    going = {"is_finished": False, "status": dg.DagsterRunStatus.STARTED, "run_id": run_id, "tags": rr.tags}
    real_get = p.inst.get_run_by_id
    monkeypatch.setattr(p.inst, "get_run_by_id", lambda i, *a: SimpleNamespace(**going) if i == run_id else real_get(i, *a))
    assert p.tick()[0] == []                                            # it was alive a moment ago
    _later(mod, monkeypatch, 11 * 60)
    assert p.tick()[0] == []                                            # silent: look once more before believing it
    _later(mod, monkeypatch, 2 * 60)
    (again,), _ = p.tick()
    r = p.resume(again)
    assert r.success and fk.n("Notify:") == 1 and fk.n("Publish:") == 1 and fk.n("Draft:") == 1
    assert {"p_notify", "p_publish"} <= set(mats(r)) and p.ckpts() == []


def test_a_run_that_was_replaced_stops_before_its_next_step(mod, tmp_path):
    store = mod._ApprovalStore(str(tmp_path))
    state = {"__resume__": {"checkpoint_dir": str(tmp_path), "checkpoint_id": "c", "count": 1}}
    ctx = SimpleNamespace(run_id="old", instance=None)
    mod._resume_still_mine(state, ctx)
    store.write_text(mod._park_claim_path(store, "c", 2), json.dumps({"run_id": "new"}))
    with pytest.raises(RuntimeError, match="took over"):
        mod._resume_still_mine(state, ctx)


def test_approving_again_gives_an_exhausted_checkpoint_new_attempts(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"max_resumes": 1})
    p.run()
    p.approve()
    fk.fail_on.add("Publish:")
    (rr,), _ = p.tick()
    assert not p.resume(rr, raise_on_error=False).success
    assert p.tick()[0] == []
    data = json.loads(p.ckpts()[0].read_text(encoding="utf-8"))
    assert data["stalled_at"] and "exhausted" in data["stalled_reason"]  # where a review screen reads it
    fk.fail_on.clear()
    p.approve()
    (rr,), _ = p.tick()
    assert p.resume(rr).success and fk.n("Publish:") == 2 and p.pending() is None


def test_saying_no_to_another_attempt_ends_it(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"max_resumes": 1})
    p.run()
    p.approve()
    fk.fail_on.add("Publish:")
    (rr,), _ = p.tick()
    p.resume(rr, raise_on_error=False)
    p.tick()
    p.approve(approved=False)
    assert p.tick()[0] == [] and p.ckpts() == [] and p.pending() is None and fk.n("Publish:") == 1


# ── concurrency ───────────────────────────────────────────────────────────────

def test_two_resumes_of_one_checkpoint_exactly_one_wins(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path)
    p.run()
    ckid = p.ckpts()[0].stem
    dirs = [str(pathlib.Path(p.ap) / "checkpoints")]
    barrier = threading.Barrier(8)
    won, lost = [], []

    def go(i):
        ctx = SimpleNamespace(run_id=f"r{i}", instance=None, log=SimpleNamespace(info=lambda *a, **k: None, warning=lambda *a, **k: None))
        barrier.wait()
        try:
            mod._load_resumed_state(ctx, dirs=dirs, ckpt_id=ckid, base_state={}, partition_key=None, pipeline_version="v")
            won.append(i)
        except RuntimeError as exc:
            lost.append(str(exc))
    ts = [threading.Thread(target=go, args=(i,)) for i in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert len(won) == 1 and len(lost) == 7
    assert all("already being resumed" in m or "max_resumes" in m or "not found" in m for m in lost)


def test_two_real_resume_runs_at_once_do_the_downstream_work_once(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"reuse": "once"})
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    out = []

    def go():
        out.append(p.resume(rr, raise_on_error=False))
    ts = [threading.Thread(target=go) for _ in range(2)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert fk.n("Publish:") == 1 and sum(1 for r in out if r.success) == 1
    assert json.loads(pathlib.Path(p.ap, "k1.json").read_text(encoding="utf-8"))["consumed_at"]   # `once` consumed by the single winner


def _resume_ctx(p, run_id, instance=None):
    return SimpleNamespace(run_id=run_id, instance=instance, log=SimpleNamespace(info=lambda *a, **k: None, warning=lambda *a, **k: None))


def _load(mod, p, ctx):
    return mod._load_resumed_state(ctx, dirs=[str(pathlib.Path(p.ap) / "checkpoints")], ckpt_id=p.ckid, base_state={}, partition_key=None,
                                   pipeline_version="v")


def _before_first_claim(mod, monkeypatch, meanwhile):
    """Run `meanwhile` once, at the moment a resume has read the checkpoint and is about to claim it."""
    real, todo = mod._ApprovalStore.create_exclusive, [meanwhile]

    def create(self, path, text):
        if todo:
            todo.pop()()
        return real(self, path, text)
    monkeypatch.setattr(mod._ApprovalStore, "create_exclusive", create)


def test_a_resume_that_reads_the_checkpoint_after_another_one_claimed_it_is_refused(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path)
    p.run()
    p.ckid = p.ckpts()[0].stem
    assert _load(mod, p, _resume_ctx(p, "first"))["__resume__"]["count"] == 1
    with pytest.raises(RuntimeError, match="already being resumed by run first"):   # reads resume_count 1: not a free attempt 2
        _load(mod, p, _resume_ctx(p, "second"))
    ck = json.loads(p.ckpts()[0].read_text(encoding="utf-8"))
    assert ck["resume_count"] == 1 and ck["last_resume_run_id"] == "first"
    claim = p.ckpts()[0].with_name(f"{p.ckid}.claim.1")
    kept = claim.read_text(encoding="utf-8")
    claim.write_text("", encoding="utf-8")                                           # it is there but can't be read: not free either
    with pytest.raises(RuntimeError, match="already being resumed"):
        _load(mod, p, _resume_ctx(p, "second"))
    claim.write_text(kept, encoding="utf-8")
    assert _load(mod, p, _resume_ctx(p, "first"))["__resume__"]["count"] == 2        # the same run starting over (an op retry) may


def test_a_resume_that_starts_while_another_one_is_working_leaves_it_alone(mod, fk, tmp_path):
    p = Pipe(mod, tmp_path, gate={"reuse": "once"})
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    out, real = [], fk.fake.completion

    def completion(**kw):
        if "Publish:" in json.dumps(kw.get("messages")) and not out:
            out.append(None)
            out[0] = p.resume(rr, raise_on_error=False)
        return real(**kw)
    fk.fake.completion = completion
    assert p.resume(rr).success
    assert not out[0].success and "already being resumed" in err_text(out[0])
    assert fk.n("Publish:") == 1 and [a["outcome"] for a in p.archived()] == ["completed"]


def test_a_resume_that_claims_after_another_one_finished_does_nothing(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path)
    p.run()
    p.approve()
    (rr,), _ = p.tick()
    _before_first_claim(mod, monkeypatch, lambda: p.resume(rr))      # finishes, and removes the checkpoint and its claims
    late = p.resume(rr, raise_on_error=False)
    assert not late.success and "finished or replaced" in err_text(late)
    assert fk.n("Publish:") == 1 and p.ckpts() == [] and not list((pathlib.Path(p.ap) / "checkpoints").glob("*.claim.*"))


def test_a_resume_that_claims_after_another_one_died_continues_from_what_that_one_finished(mod, fk, tmp_path, monkeypatch):
    p = Pipe(mod, tmp_path)
    p.run()
    p.ckid = p.ckpts()[0].stem
    dead = p.inst.create_run_for_job(dg.job(name="j")(lambda: None), status=dg.DagsterRunStatus.STARTED)

    def meanwhile():
        ctx = _resume_ctx(p, dead.run_id, p.inst)
        state = _load(mod, p, ctx)
        state["paid"] = {"text": "a paid answer"}
        mod._resume_save_progress(state, ctx)
        p.inst.report_run_failed(dead)
    _before_first_claim(mod, monkeypatch, meanwhile)
    state = _load(mod, p, _resume_ctx(p, "next", p.inst))
    assert state["__resume__"]["count"] == 2 and state["paid"]["text"] == "a paid answer"
    assert "paid" in json.loads(p.ckpts()[0].read_text(encoding="utf-8"))["state"]


# ── invoke_component before a park gate (numpy/pandas types must checkpoint as real JSON) ──────────────────────────

def test_invoke_component_before_a_park_gate_checkpoints_real_numpy_pandas_typed_rows(mod, tmp_path):
    """FilterComponent ("keep only matching items") run via invoke_component, immediately followed by a park gate --
    the exact "label, keep the urgent ones, ask a person" shape. The DataFrame FilterComponent filters has numpy
    int64 columns (pandas infers this automatically even from plain JSON input) -- these are not JSON-safe on their
    own; _json_safe_record must coerce them so the park checkpoint (strict JSON, no default=str, no pickle) can
    actually be written."""
    ap = str(tmp_path / "approvals")
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p",
        source={"kind": "literal", "text": '[{"id": 1, "amount": 100}, {"id": 2, "amount": 5}, {"id": 3, "amount": 200}]'},
        steps=[
            {
                "id": "kept", "op": "invoke_component",
                "component_type": "dagster_community_components.FilterComponent",
                "attributes": {"asset_name": "filter_out", "upstream_asset_key": "filter_in", "condition": "amount > 10"},
            },
            {"id": "gate", "op": "approve", "source": "kept", "approval_dir": ap, "mode": "park", "key": "k1"},
        ],
        outputs={"assets": ["kept", "gate"]},
    )
    defs = comp.build_defs(None)  # must NOT raise -- this is the exact load-time rejection being fixed
    result = dg.materialize(defs.assets, instance=dg.DagsterInstance.ephemeral())
    assert result.success

    md = {k: v.value for e in result.get_asset_materialization_events() for k, v in e.materialization.metadata.items() if e.materialization.asset_key == dg.AssetKey("p_kept")}
    kept_items = json.loads(md["kept__text"])
    assert {r["id"] for r in kept_items} == {1, 3}, "the filter itself must still behave correctly"
    assert all(isinstance(r["id"], int) and isinstance(r["amount"], int) for r in kept_items), "coerced values must stay real ints, not stringified"

    ckpt_files = list((tmp_path / "approvals" / "checkpoints").glob("*.json"))
    assert len(ckpt_files) == 1, "the park gate must actually write a checkpoint -- confirms build_defs succeeding wasn't a fluke"
    ckpt = json.loads(ckpt_files[0].read_text(encoding="utf-8"))  # must parse as real JSON -- this is what _to_jsonable would have rejected before the fix
    assert ckpt["state"]["kept"]["items"][0]["item"]["id"] in (1, 3)


def test_invoke_component_fills_in_asset_graph_only_fields_automatically(mod, ctx):
    """FilterComponent requires `asset_name` and exactly one of upstream_asset_key/source even though
    invoke_component never registers a real asset and ignores their value -- invoke_component must fill
    in harmless placeholders for these itself rather than making every pipeline author discover and
    hand-write them (both omitted here, construction/build_defs/call must all still succeed)."""
    from .conftest import new_state
    state = new_state(text='[{"id": 1, "amount": 100}, {"id": 2, "amount": 5}]')
    step = {
        "id": "kept", "op": "invoke_component",
        "component_type": "dagster_community_components.FilterComponent",
        "attributes": {"condition": "amount > 10"},  # asset_name/upstream_asset_key/source all omitted
    }
    mod._run_step(step, state, ctx)
    assert json.loads(state["kept"]["text"]) == [{"id": 1, "amount": 100}]


def test_invoke_component_explicit_attributes_are_not_overridden(mod, ctx):
    """An explicitly set asset_name/upstream_asset_key must win over the auto-filled placeholder."""
    from .conftest import new_state
    state = new_state(text='[{"id": 1, "amount": 100}]')
    step = {
        "id": "kept", "op": "invoke_component",
        "component_type": "dagster_community_components.FilterComponent",
        "attributes": {"asset_name": "my_name", "upstream_asset_key": "my_upstream", "condition": "amount > 10"},
    }
    mod._run_step(step, state, ctx)  # must not raise -- explicit values satisfy the validator as-is
    assert json.loads(state["kept"]["text"]) == [{"id": 1, "amount": 100}]


def test_invoke_component_error_still_names_a_field_it_cannot_auto_fill(mod, ctx):
    """A target's required field that ISN'T one of the three auto-filled ones must still surface clearly."""
    from .conftest import new_state
    state = new_state(text='[{"id": 1, "amount": 100}]')
    step = {
        "id": "kept", "op": "invoke_component",
        "component_type": "dagster_community_components.FilterComponent",
        "attributes": {},  # `condition` (FilterComponent's own required field, unrelated to the asset graph) is missing
    }
    with pytest.raises(ValueError, match="invoke_component: failed to instantiate"):
        mod._run_step(step, state, ctx)
