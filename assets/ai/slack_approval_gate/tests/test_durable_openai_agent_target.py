"""Proves (not asserts) that this component's EXISTING, UNMODIFIED `target: agentic_pipeline`
code path -- which reads only `key`/`fingerprint`/`summary` (or `preview`) off a pending record
and writes a decision token via `_approve_pending_record()` -- also works against a real pending
record written by `durable_openai_agent`'s own HITL park/resume mechanism (`tools_requiring_
approval` + `approval_dir`), with ZERO changes to this gate. durable_openai_agent's pending-record
shape was deliberately written to match agentic_pipeline's field-for-field on the subset this gate
actually reads; this test is the proof, not an assumption.

End-to-end: durable_openai_agent runs for real (agents.Runner.run_sync, only the model's
get_response is faked) until it parks on an approval-gated tool call -> this gate's REAL sensor
(only the Slack SDK calls faked) reaches quorum and writes the real decision token ->
durable_openai_agent's OWN `{asset_name}_approval_resume_sensor` sees it and requests a resume ->
the resumed run actually invokes the previously-gated tool.
"""
import importlib.util
import json
import pathlib
import sys
import uuid

import dagster as dg
import pytest

from .conftest import load_component_module

HERE = pathlib.Path(__file__).resolve().parent
DURABLE_OPENAI_AGENT_PY = HERE.parents[1] / "durable_openai_agent" / "component.py"

pytest.importorskip("agents", reason="requires openai-agents (pip install openai-agents)")


@pytest.fixture
def mod():
    return load_component_module()


def _load_durable_openai_agent():
    if not DURABLE_OPENAI_AGENT_PY.exists():
        pytest.skip("durable_openai_agent not present")
    spec = importlib.util.spec_from_file_location("durable_openai_agent_for_slack_gate_test", DURABLE_OPENAI_AGENT_PY)
    doa = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(doa)
    except Exception as e:  # sibling mid-edit by another session: do not fail this component's suite
        pytest.skip(f"durable_openai_agent not importable right now: {e}")
    return doa


def _install_fixture_tool(tmp_path, monkeypatch):
    tmp_path.mkdir(parents=True, exist_ok=True)
    modname = f"doa_slack_fixture_{uuid.uuid4().hex}"
    (tmp_path / f"{modname}.py").write_text(
        "CALLS = []\n"
        "def lookup_account(account_id: str) -> dict:\n"
        "    CALLS.append(account_id)\n"
        "    return {'id': account_id, 'status': 'active'}\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return f"{modname}:lookup_account", modname


def _fake_responses_model(monkeypatch, responses):
    import agents

    calls = {"n": 0}

    class _FakeModel:
        def __init__(self, model, openai_client, **kw):
            pass

        async def get_response(self, system_instructions, input, model_settings, tools,
                                output_schema, handoffs, tracing, *, previous_response_id,
                                conversation_id, prompt):
            i = min(calls["n"], len(responses) - 1)
            calls["n"] += 1
            return responses[i]

        async def stream_response(self, *a, **k):
            raise NotImplementedError

    monkeypatch.setattr(agents, "OpenAIResponsesModel", _FakeModel)
    return calls


def _function_call_response(agents_mod):
    return agents_mod.ModelResponse(
        output=[{"type": "function_call", "name": "lookup_account", "arguments": '{"account_id": "4821"}', "call_id": "call_1"}],
        usage=agents_mod.Usage(input_tokens=1, output_tokens=1, total_tokens=2),
        response_id="resp_1",
    )


def _final_text_response(agents_mod):
    return agents_mod.ModelResponse(
        output=[{"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
                 "content": [{"type": "output_text", "text": "Account 4821 is active.", "annotations": []}]}],
        usage=agents_mod.Usage(input_tokens=1, output_tokens=1, total_tokens=2),
        response_id="resp_2",
    )


def _fake_slack(monkeypatch, mod, *, reactions_by_ts):
    """Same fake as test_agentic_pipeline_target.py: posting records a (channel, text) pair and
    returns an incrementing message_ts; reactions_get returns whatever `reactions_by_ts` has."""
    posted = []
    state = {"n": 0}

    class _FakeClient:
        def auth_test(self):
            return {"user_id": "U_BOT"}

    def fake_post(client, channel, text, approve_emoji, reject_emoji, ping_users):
        state["n"] += 1
        ts = f"{state['n']}.000"
        posted.append({"channel": channel, "text": text, "ts": ts})
        return {"message_ts": ts, "channel_id": "C1"}

    def fake_fetch(client, channel_id, message_ts):
        return reactions_by_ts.get(message_ts, {})

    monkeypatch.setattr(mod, "_get_slack_client", lambda token_env_var: _FakeClient())
    monkeypatch.setattr(mod, "_post_slack_message", fake_post)
    monkeypatch.setattr(mod.SlackFunctions, "reactions", fake_fetch)
    return posted


def test_durable_openai_agent_parks_slack_gate_approves_and_resume_completes(monkeypatch, mod, tmp_path):
    import agents

    doa = _load_durable_openai_agent()
    tool_path, modname = _install_fixture_tool(tmp_path / "src", monkeypatch)
    _fake_responses_model(monkeypatch, responses=[_function_call_response(agents), _final_text_response(agents)])

    approval_dir = str(tmp_path / "approvals")
    component = doa.DurableOpenAIAgentComponent(
        asset_name="support_agent", prompt="Look up account 4821.",
        tools=[tool_path], tools_requiring_approval=[tool_path],
        approval_dir=approval_dir, api_key_env_var="FAKE_KEY",
    )
    monkeypatch.setenv("FAKE_KEY", "sk-fake")

    ddefs = component.build_defs(context=None)
    asset_def = list(ddefs.assets)[0]
    instance = dg.DagsterInstance.ephemeral()

    # 1. Run until it parks -- real materialization, writes a real pending/<key>.json + checkpoint.
    result = dg.materialize([asset_def], instance=instance, run_config={})
    assert result.success
    event = next(e for e in result.get_asset_materialization_events())
    key = event.materialization.metadata["pending_approval_key"].value
    pending_path = tmp_path / "approvals" / "pending" / f"{key}.json"
    assert pending_path.exists(), "expected a real pending record after the park"
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert pending["summary"] and "lookup_account" in pending["summary"]
    assert pending["component"] == "durable_openai_agent"

    # 2. This gate's EXISTING, UNMODIFIED target: agentic_pipeline code, watching the same dir.
    gate = mod.SlackApprovalGateComponent(
        asset_name="gate_slack", target="agentic_pipeline", approval_dir=approval_dir,
        slack_channel="C1", approver_allowlist=["U1"], required_approvers=1, poll_interval_seconds=1,
    )
    gdefs = gate.build_defs(None)
    watcher = gdefs.get_sensor_def("gate_slack_pending_watcher")

    reactions_by_ts = {}
    posted = _fake_slack(monkeypatch, mod, reactions_by_ts=reactions_by_ts)

    gctx = dg.build_sensor_context(instance=instance, definitions=gdefs)
    out = watcher(gctx)
    skip_msg = out.skip_reason if isinstance(out, dg.SensorResult) else out.skip_message
    assert f"{key}: posted" in skip_msg
    assert len(posted) == 1 and pending["summary"][:50] in posted[0]["text"], (
        "the Slack message must carry durable_openai_agent's own pending-record summary"
    )

    # 3. Vote lands; next tick reaches quorum and writes the real decision token via
    # this gate's OWN, unmodified _approve_pending_record.
    reactions_by_ts[posted[0]["ts"]] = {"white_check_mark": ["U1"]}
    out = watcher(gctx)
    skip_msg = out.skip_reason if isinstance(out, dg.SensorResult) else out.skip_message
    assert f"{key}: wrote decision (approved)" in skip_msg

    token_path = tmp_path / "approvals" / f"{key}.json"
    assert token_path.exists()
    token = json.loads(token_path.read_text(encoding="utf-8"))
    assert token["approved"] is True
    assert token["fingerprint"] == pending["fingerprint"], "token must carry the pending record's own fingerprint"

    # 4. durable_openai_agent's OWN resume sensor now sees a valid token and requests a resume; run it for real.
    resume_sensor = ddefs.get_sensor_def("support_agent_approval_resume_sensor")
    rctx = dg.build_sensor_context(instance=instance, definitions=ddefs)
    sensor_out = resume_sensor(rctx)
    run_requests = list(sensor_out.run_requests or []) if isinstance(sensor_out, dg.SensorResult) else list(sensor_out)
    assert len(run_requests) == 1, "expected exactly one resume run request once the token is valid"
    rr = run_requests[0]
    assert rr.tags["durable_openai_agent/decision"] == "approved"

    fixture_module = sys.modules[modname]
    assert fixture_module.CALLS == [], "the gated tool must not have run before the resume"

    resumed = dg.materialize([asset_def], instance=instance, tags=rr.tags, run_config={})
    assert resumed.success
    revent = next(e for e in resumed.get_asset_materialization_events())
    resumed_metadata = {k: v.value if hasattr(v, "value") else v for k, v in revent.materialization.metadata.items()}
    assert resumed_metadata["status"] == "completed"
    assert fixture_module.CALLS == ["4821"], "the previously-gated tool must actually run, exactly once, after Slack approval"
