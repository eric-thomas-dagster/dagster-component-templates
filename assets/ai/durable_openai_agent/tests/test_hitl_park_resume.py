"""HITL park/resume: `tools_requiring_approval` + `approval_dir`.

Exercises the REAL `agents.Runner.run_sync` loop (not a reimplementation of it) so the actual
SDK interruption/RunState/approve/reject mechanics are proven, not assumed. Only the model's
`get_response` (the one unavoidable "paid call") is faked -- the approval-gated tool itself is a
real Python function, invoked for real once (and only once) approval is granted.
"""
import importlib
import sys
import uuid
from pathlib import Path

import pytest

from .conftest import load_component_module, requires_agents_sdk


@pytest.fixture()
def mod():
    return load_component_module()


def _install_fixture_tool(tmp_path: Path, monkeypatch) -> str:
    """Writes a real, importable module with one plain function + a CALLS list, returns its
    dotted 'module:function' reference. A unique module name per test avoids cross-test
    sys.modules caching of the CALLS list."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    modname = f"doa_fixture_{uuid.uuid4().hex}"
    (tmp_path / f"{modname}.py").write_text(
        "CALLS = []\n"
        "def lookup_account(account_id: str) -> dict:\n"
        "    CALLS.append(account_id)\n"
        "    return {'id': account_id, 'status': 'active'}\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return f"{modname}:lookup_account", modname


def _fake_responses_model(monkeypatch, *, responses=None, response_fn=None):
    """Patches `agents.OpenAIResponsesModel` (the class `_run_durable_agent` instantiates) with
    a fake whose `get_response` returns `responses[call_index]` in order (clamped to the last
    entry) -- or, if `response_fn` is given, `response_fn(call_index)` -- real-constructing real
    `agents.ModelResponse`/typed output items each time so the genuine SDK run loop -- interruption
    detection, RunState, approve/reject -- processes real objects, not stand-ins."""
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
            if response_fn is not None:
                return response_fn(i)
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


def _run_asset(mod, component, *, tags=None, run_id="run-1"):
    import dagster as dg

    defs = component.build_defs(context=None)
    asset_def = list(defs.assets)[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([asset_def], instance=instance, tags=tags or {}, run_config={})
    assert result.success
    event = next(e for e in result.get_asset_materialization_events())
    return {k: v.value if hasattr(v, "value") else v for k, v in event.materialization.metadata.items()}, result


@requires_agents_sdk
def test_park_writes_pending_record_and_checkpoint(monkeypatch, mod, tmp_path):
    import agents

    tool_path, modname = _install_fixture_tool(tmp_path / "src", monkeypatch)

    _fake_responses_model(monkeypatch, responses=[_function_call_response(agents)])

    approval_dir = tmp_path / "approvals"
    component = mod.DurableOpenAIAgentComponent(
        asset_name="support_agent", prompt="Look up account 4821.",
        tools=[tool_path], tools_requiring_approval=[tool_path],
        approval_dir=str(approval_dir), api_key_env_var="FAKE_KEY",
    )
    monkeypatch.setenv("FAKE_KEY", "sk-fake")

    metadata, _ = _run_asset(mod, component)
    assert metadata["status"] == "pending_approval"
    key = metadata["pending_approval_key"]
    assert key

    pending_path = approval_dir / "pending" / f"{key}.json"
    assert pending_path.exists()
    import json
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert pending["component"] == "durable_openai_agent"
    assert pending["asset_name"] == "support_agent"
    assert pending["fingerprint"]
    assert "lookup_account" in pending["summary"]
    assert pending["approve_by_writing"]["json"]["fingerprint"] == pending["fingerprint"]

    checkpoint_path = Path(pending["checkpoint_path"])
    assert checkpoint_path.exists(), "RunState checkpoint must be written alongside the pending record"

    fixture_module = sys.modules[modname]
    assert fixture_module.CALLS == [], "the gated tool must NOT run before approval"


@requires_agents_sdk
def test_resume_approved_invokes_tool_and_completes(monkeypatch, mod, tmp_path):
    import agents
    import dagster as dg

    tool_path, modname = _install_fixture_tool(tmp_path / "src", monkeypatch)

    calls = _fake_responses_model(monkeypatch, responses=[
        _function_call_response(agents),
        _final_text_response(agents),
    ])

    approval_dir = tmp_path / "approvals"
    component = mod.DurableOpenAIAgentComponent(
        asset_name="support_agent", prompt="Look up account 4821.",
        tools=[tool_path], tools_requiring_approval=[tool_path],
        approval_dir=str(approval_dir), api_key_env_var="FAKE_KEY",
    )
    monkeypatch.setenv("FAKE_KEY", "sk-fake")

    metadata, _ = _run_asset(mod, component)
    assert metadata["status"] == "pending_approval"
    key = metadata["pending_approval_key"]

    # Simulate a human (or an unmodified slack_approval_gate/teams_approval_gate
    # `target: agentic_pipeline` instance) writing the decision token.
    import json
    pending = json.loads((approval_dir / "pending" / f"{key}.json").read_text(encoding="utf-8"))
    token = {
        **pending["approve_by_writing"]["json"],
        "approved": True, "approver": "a_human", "reason": "looks fine",
        "fingerprint": pending["fingerprint"],
    }
    (approval_dir / f"{key}.json").write_text(json.dumps(token), encoding="utf-8")

    # The resume sensor should now fire a RunRequest.
    defs = component.build_defs(context=None)
    sensor_def = defs.get_sensor_def("support_agent_approval_resume_sensor")
    instance = dg.DagsterInstance.ephemeral()
    sctx = dg.build_sensor_context(instance=instance, definitions=defs)
    out = sensor_def(sctx)
    run_requests = list(out.run_requests or []) if isinstance(out, dg.SensorResult) else list(out)
    assert len(run_requests) == 1
    rr = run_requests[0]
    assert rr.tags["durable_openai_agent/decision"] == "approved"

    fixture_module = sys.modules[modname]
    assert fixture_module.CALLS == [], "must not have run yet -- only the sensor fired, nothing resumed"

    # Actually resume: materialize with the sensor's own tags.
    asset_def = list(defs.assets)[0]
    resumed = dg.materialize([asset_def], instance=instance, tags=rr.tags, run_config={})
    assert resumed.success
    event = next(e for e in resumed.get_asset_materialization_events())
    resumed_metadata = {k: v.value if hasattr(v, "value") else v for k, v in event.materialization.metadata.items()}
    assert resumed_metadata["status"] == "completed"
    assert "Account 4821" in resumed_metadata["final_output"]
    assert fixture_module.CALLS == ["4821"], "the previously-gated tool must run exactly once, after approval"
    assert calls["n"] == 2, "expected exactly 2 model calls total: the interrupting turn + the post-approval follow-up"


@requires_agents_sdk
def test_resume_rejected_does_not_invoke_tool(monkeypatch, mod, tmp_path):
    import agents
    import dagster as dg

    tool_path, modname = _install_fixture_tool(tmp_path / "src", monkeypatch)

    _fake_responses_model(monkeypatch, responses=[
        _function_call_response(agents),
        _final_text_response(agents, text="OK, I will not look that up."),
    ])

    approval_dir = tmp_path / "approvals"
    component = mod.DurableOpenAIAgentComponent(
        asset_name="support_agent", prompt="Look up account 4821.",
        tools=[tool_path], tools_requiring_approval=[tool_path],
        approval_dir=str(approval_dir), api_key_env_var="FAKE_KEY",
    )
    monkeypatch.setenv("FAKE_KEY", "sk-fake")

    metadata, _ = _run_asset(mod, component)
    key = metadata["pending_approval_key"]

    defs = component.build_defs(context=None)
    instance = dg.DagsterInstance.ephemeral()
    asset_def = list(defs.assets)[0]

    import json
    pending = json.loads((approval_dir / "pending" / f"{key}.json").read_text(encoding="utf-8"))
    tags = {
        "durable_openai_agent/resume_checkpoint": pending["checkpoint_path"],
        "durable_openai_agent/decision": "rejected",
        "durable_openai_agent/rejection_message": "not authorized",
        "durable_openai_agent/resume_count": "1",
        "durable_openai_agent/of_run": pending["of_run"],
    }
    resumed = dg.materialize([asset_def], instance=instance, tags=tags, run_config={})
    assert resumed.success

    fixture_module = sys.modules[modname]
    assert fixture_module.CALLS == [], "a rejected tool call must never actually run"


@requires_agents_sdk
def test_max_resumes_exceeded_raises_failure_instead_of_parking_forever(monkeypatch, mod, tmp_path):
    """An agent that keeps re-requesting the same approval-gated call on every resume must fail
    loudly once max_resumes is exhausted, not park forever."""
    import agents
    import dagster as dg

    tool_path, modname = _install_fixture_tool(tmp_path / "src", monkeypatch)

    # Every model call (first run AND every resume) requests a FRESH approval-gated call (a new
    # call_id each time, so each is a genuinely new, not-yet-approved interruption -- an agent
    # that never converges, not a replay of one already-approved call).
    _fake_responses_model(monkeypatch, response_fn=lambda i: _function_call_response(agents, call_id=f"call_{i}"))

    approval_dir = tmp_path / "approvals"
    component = mod.DurableOpenAIAgentComponent(
        asset_name="support_agent", prompt="Look up account 4821.",
        tools=[tool_path], tools_requiring_approval=[tool_path],
        approval_dir=str(approval_dir), api_key_env_var="FAKE_KEY", max_resumes=1,
    )
    monkeypatch.setenv("FAKE_KEY", "sk-fake")

    defs = component.build_defs(context=None)
    asset_def = list(defs.assets)[0]
    instance = dg.DagsterInstance.ephemeral()

    # First run: parks (attempt_count=0 < max_resumes=1).
    result = dg.materialize([asset_def], instance=instance, run_config={})
    assert result.success
    event = next(e for e in result.get_asset_materialization_events())
    key = event.materialization.metadata["pending_approval_key"].value

    import json
    pending = json.loads((approval_dir / "pending" / f"{key}.json").read_text(encoding="utf-8"))
    assert pending["resume_count"] == 0

    # Resume (attempt_count=1 -- this is the resume the tag says is attempt #1): the fake model
    # requests the SAME tool call again -- attempt_count(1) >= max_resumes(1) -> must fail, not park.
    tags = {
        "durable_openai_agent/resume_checkpoint": pending["checkpoint_path"],
        "durable_openai_agent/decision": "approved",
        "durable_openai_agent/rejection_message": "",
        "durable_openai_agent/resume_count": "1",
        "durable_openai_agent/of_run": pending["of_run"],
    }
    resumed = dg.materialize([asset_def], instance=instance, tags=tags, run_config={}, raise_on_error=False)
    assert not resumed.success
    failure_events = [e for e in resumed.all_events if e.event_type_value == "STEP_FAILURE"]
    assert failure_events, "expected a step failure once max_resumes is exceeded"
    assert "max_resumes" in str(failure_events[0].event_specific_data.error)
