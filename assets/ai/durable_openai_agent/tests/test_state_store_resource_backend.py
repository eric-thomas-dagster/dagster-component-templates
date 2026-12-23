"""Optional `state_store_resource_key` backend for the replay journal + HITL checkpoint.

Strictly additive: when unset, behavior is identical to the plain `journal_dir`/`approval_dir`
paths (covered by test_durable_openai_agent.py / test_hitl_park_resume.py, unmodified). These
tests prove the resource-backed path specifically -- using a REAL `StateStoreResource` instance
(loaded from its own component.py the same way test_durable_openai_agent_target.py in the
approval-gate components cross-loads this component: a test-only importlib load, not a production
import), never a bare Mock, so the actual get/set/clear logic is exercised.

The pending-approval record itself is proven to stay a real file in `approval_dir` either way --
that's what keeps slack_approval_gate/teams_approval_gate compatibility intact; only the journal
and the RunState checkpoint blob move into the resource.
"""
import asyncio
import importlib.util
import json
import pathlib
import sys
import uuid

import pytest

from .conftest import load_component_module, requires_agents_sdk

HERE = pathlib.Path(__file__).resolve().parent
STATE_STORE_RESOURCE_PY = HERE.parents[3] / "resources" / "state_store_resource" / "component.py"


@pytest.fixture()
def mod():
    return load_component_module()


def _load_state_store_resource_module():
    if not STATE_STORE_RESOURCE_PY.exists():
        pytest.skip("resources/state_store_resource not present")
    spec = importlib.util.spec_from_file_location(
        f"state_store_resource_for_durable_openai_agent_test_{uuid.uuid4().hex}", STATE_STORE_RESOURCE_PY
    )
    assert spec is not None and spec.loader is not None
    ssr_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ssr_mod)
    return ssr_mod


@pytest.fixture()
def state_store(tmp_path):
    ssr_mod = _load_state_store_resource_module()
    return ssr_mod.StateStoreResource(storage_uri=str(tmp_path / "state_store.json"))


# --- journal: get/put/clear via the resource, strictly mirroring the plain-path tests ------

def test_journal_roundtrip_and_clear_via_state_resource(mod, state_store):
    journal = mod._Journal("/unused", "run-1", "my_asset", state_resource=state_store)
    assert journal.get("k1") is None
    journal.put("k1", '{"v": 1}')
    assert journal.get("k1") == '{"v": 1}'
    journal.clear()
    journal2 = mod._Journal("/unused", "run-1", "my_asset", state_resource=state_store)
    assert journal2.get("k1") is None


def test_journal_persists_across_instances_same_run_id_via_state_resource(mod, state_store):
    """Simulates a Dagster retry: a new _Journal instance (same run_id/asset_name, same
    underlying StateStoreResource storage_uri) sees entries written by the attempt before it."""
    j1 = mod._Journal("/unused", "run-1", "my_asset", state_resource=state_store)
    j1.put("k1", '{"v": 42}')

    j2 = mod._Journal("/unused", "run-1", "my_asset", state_resource=state_store)
    assert j2.get("k1") == '{"v": 42}'


def test_journal_scoped_by_run_id_and_asset_name_via_state_resource(mod, state_store):
    j1 = mod._Journal("/unused", "run-1", "asset-a", state_resource=state_store)
    j1.put("k1", "v1")
    j_other_run = mod._Journal("/unused", "run-2", "asset-a", state_resource=state_store)
    j_other_asset = mod._Journal("/unused", "run-1", "asset-b", state_resource=state_store)
    assert j_other_run.get("k1") is None
    assert j_other_asset.get("k1") is None


def test_journal_clear_only_removes_its_own_run_asset_prefix(mod, state_store):
    """clear() must not blow away a DIFFERENT run/asset's journal entries sharing the same
    underlying store -- proves the clear(prefix=...) scoping, not a blind clear(). """
    j1 = mod._Journal("/unused", "run-1", "asset-a", state_resource=state_store)
    j1.put("k1", "v1")
    j_other = mod._Journal("/unused", "run-2", "asset-a", state_resource=state_store)
    j_other.put("k1", "v2")

    j1.clear()
    assert j1.get("k1") is None
    assert j_other.get("k1") == "v2", "a different run_id's journal entry must survive j1.clear()"


# --- model-call journal replay via the resource (mirrors test_journaled_model_replays_on_retry_* ) ---

@requires_agents_sdk
def test_journaled_model_replays_on_retry_without_recalling_inner_via_state_resource(mod, state_store):
    import agents

    calls = {"n": 0}

    class _FakeInner:
        async def get_response(self, *a, **k):
            calls["n"] += 1
            return agents.ModelResponse(
                output=[{"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
                         "content": [{"type": "output_text", "text": "hi", "annotations": []}]}],
                usage=agents.Usage(input_tokens=1, output_tokens=1, total_tokens=2),
                response_id="resp_1",
            )

        async def stream_response(self, *a, **k):
            raise NotImplementedError

    kwargs = dict(
        system_instructions="be nice", input="hello", model_settings=agents.ModelSettings(),
        tools=[], output_schema=None, handoffs=[], tracing=None,
        previous_response_id=None, conversation_id=None, prompt=None,
    )

    # Attempt 1: a fresh _Journal (resource-backed), same shape a retried op sees.
    journal1 = mod._Journal("/unused", "run-1", "my_asset", state_resource=state_store)
    model1 = mod._build_journaled_model(_FakeInner(), journal1)
    r1 = asyncio.run(model1.get_response(**kwargs))
    assert r1.response_id == "resp_1"
    assert calls["n"] == 1
    assert journal1.model_replays == 0

    # Attempt 2 ("the retry"): a NEW journal instance, same run_id/asset_name/state_resource.
    journal2 = mod._Journal("/unused", "run-1", "my_asset", state_resource=state_store)
    model2 = mod._build_journaled_model(_FakeInner(), journal2)
    r2 = asyncio.run(model2.get_response(**kwargs))
    assert r2.response_id == "resp_1"
    assert calls["n"] == 1, "the retry must replay from the resource-backed journal, not call the inner model again"
    assert journal2.model_replays == 1


# --- end-to-end HITL park/resume with the checkpoint stored via state_store_resource_key -------

def _install_fixture_tool(tmp_path, monkeypatch):
    tmp_path.mkdir(parents=True, exist_ok=True)
    modname = f"doa_ssr_fixture_{uuid.uuid4().hex}"
    (tmp_path / f"{modname}.py").write_text(
        "CALLS = []\n"
        "def lookup_account(account_id: str) -> dict:\n"
        "    CALLS.append(account_id)\n"
        "    return {'id': account_id, 'status': 'active'}\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return f"{modname}:lookup_account", modname


def _fake_responses_model(monkeypatch, *, responses):
    import agents

    calls = {"n": 0}

    class _FakeModel:
        def __init__(self, model, openai_client, **kw):
            pass

        async def get_response(self, system_instructions, input, model_settings, tools,
                                output_schema, handoffs, tracing, *, previous_response_id,
                                conversation_id, prompt):
            i = calls["n"]
            calls["n"] += 1
            return responses[min(i, len(responses) - 1)]

        async def stream_response(self, *a, **k):
            raise NotImplementedError

    monkeypatch.setattr(agents, "OpenAIResponsesModel", _FakeModel)
    return calls


def _function_call_response(agents_mod, *, call_id="call_1"):
    return agents_mod.ModelResponse(
        output=[{"type": "function_call", "name": "lookup_account", "arguments": '{"account_id": "4821"}', "call_id": call_id}],
        usage=agents_mod.Usage(input_tokens=1, output_tokens=1, total_tokens=2),
        response_id=f"resp_{call_id}",
    )


def _final_text_response(agents_mod, text="Account 4821 is active.", *, response_id="resp_final"):
    return agents_mod.ModelResponse(
        output=[{"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
                 "content": [{"type": "output_text", "text": text, "annotations": []}]}],
        usage=agents_mod.Usage(input_tokens=1, output_tokens=1, total_tokens=2),
        response_id=response_id,
    )


@requires_agents_sdk
def test_hitl_park_and_resume_with_state_store_resource_key(monkeypatch, mod, tmp_path, state_store):
    import agents
    import dagster as dg

    tool_path, modname = _install_fixture_tool(tmp_path / "src", monkeypatch)
    _fake_responses_model(monkeypatch, responses=[
        _function_call_response(agents),
        _final_text_response(agents),
    ])

    approval_dir = tmp_path / "approvals"
    component = mod.DurableOpenAIAgentComponent(
        asset_name="support_agent", prompt="Look up account 4821.",
        tools=[tool_path], tools_requiring_approval=[tool_path],
        approval_dir=str(approval_dir), api_key_env_var="FAKE_KEY",
        state_store_resource_key="my_state_store",
    )
    monkeypatch.setenv("FAKE_KEY", "sk-fake")

    defs = component.build_defs(context=None).with_resources({"my_state_store": state_store})
    asset_def = list(defs.assets)[0]
    instance = dg.DagsterInstance.ephemeral()

    result = dg.materialize([asset_def], instance=instance, resources={"my_state_store": state_store}, run_config={})
    assert result.success
    event = next(e for e in result.get_asset_materialization_events())
    metadata = {k: v.value if hasattr(v, "value") else v for k, v in event.materialization.metadata.items()}
    assert metadata["status"] == "pending_approval"
    key = metadata["pending_approval_key"]

    # The pending record is STILL a real file -- gate compatibility depends on this.
    pending_path = approval_dir / "pending" / f"{key}.json"
    assert pending_path.exists()
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert pending["checkpoint_backend"] == "resource"
    # checkpoint_path is now a state-store key, NOT a filesystem path.
    checkpoint_key = pending["checkpoint_path"]
    assert not (approval_dir / "checkpoints").exists(), "no checkpoints/ directory should be created when resource-backed"
    assert state_store.get(checkpoint_key) is not None, "the RunState checkpoint must actually be in the resource"

    fixture_module = sys.modules[modname]
    assert fixture_module.CALLS == [], "gated tool must not run before approval"

    # Write the decision token exactly like a human (or an unmodified gate) would.
    token = {
        **pending["approve_by_writing"]["json"],
        "approved": True, "approver": "a_human", "reason": "looks fine",
        "fingerprint": pending["fingerprint"],
    }
    (approval_dir / f"{key}.json").write_text(json.dumps(token), encoding="utf-8")

    sensor_def = defs.get_sensor_def("support_agent_approval_resume_sensor")
    sctx = dg.build_sensor_context(instance=instance, definitions=defs)
    out = sensor_def(sctx)
    run_requests = list(out.run_requests or []) if isinstance(out, dg.SensorResult) else list(out)
    assert len(run_requests) == 1
    rr = run_requests[0]
    assert rr.tags["durable_openai_agent/resume_checkpoint"] == checkpoint_key

    resumed = dg.materialize(
        [asset_def], instance=instance, resources={"my_state_store": state_store}, tags=rr.tags, run_config={},
    )
    assert resumed.success
    resumed_event = next(e for e in resumed.get_asset_materialization_events())
    resumed_metadata = {k: v.value if hasattr(v, "value") else v for k, v in resumed_event.materialization.metadata.items()}
    assert resumed_metadata["status"] == "completed"
    assert "Account 4821" in resumed_metadata["final_output"]
    assert fixture_module.CALLS == ["4821"]
