"""Proves (not asserts) that this component's EXISTING, UNMODIFIED `target: agentic_pipeline`
code path also works against a real pending record written by `durable_openai_agent`'s HITL
park/resume mechanism, with ZERO changes to this gate -- the Teams-side counterpart to
`assets/ai/slack_approval_gate/tests/test_durable_openai_agent_target.py` (see that file's
docstring for the full rationale; not repeated here).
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


def _load_durable_openai_agent():
    if not DURABLE_OPENAI_AGENT_PY.exists():
        pytest.skip("durable_openai_agent not present")
    spec = importlib.util.spec_from_file_location("durable_openai_agent_for_teams_gate_test", DURABLE_OPENAI_AGENT_PY)
    doa = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(doa)
    except Exception as e:
        pytest.skip(f"durable_openai_agent not importable right now: {e}")
    return doa


def _install_fixture_tool(tmp_path, monkeypatch):
    tmp_path.mkdir(parents=True, exist_ok=True)
    modname = f"doa_teams_fixture_{uuid.uuid4().hex}"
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


def _fake_graph(monkeypatch, mod, *, replies_by_message_id):
    posted = []
    state = {"n": 0}

    def fake_bearer(fs, tenant_env, client_id_env, client_secret_env, refresh_token_env):
        return "fake-bearer"

    def fake_post(bearer, team_id, channel_id, html):
        state["n"] += 1
        mid = f"msg-{state['n']}"
        posted.append({"team_id": team_id, "channel_id": channel_id, "html": html, "message_id": mid})
        return {"message_id": mid, "web_url": f"https://teams.example/{mid}"}

    def fake_replies(bearer, team_id, channel_id, message_id):
        return replies_by_message_id.get(message_id, [])

    monkeypatch.setattr(mod, "_get_teams_bearer", fake_bearer)
    monkeypatch.setattr(mod, "_post_teams_message", fake_post)
    monkeypatch.setattr(mod, "_get_teams_replies", fake_replies)
    return posted


def test_durable_openai_agent_parks_teams_gate_approves_and_resume_completes(monkeypatch, tmp_path):
    import agents

    mod = load_component_module()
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

    result = dg.materialize([asset_def], instance=instance, run_config={})
    assert result.success
    event = next(e for e in result.get_asset_materialization_events())
    key = event.materialization.metadata["pending_approval_key"].value
    pending_path = pathlib.Path(approval_dir) / "pending" / f"{key}.json"
    assert pending_path.exists()
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert pending["summary"] and "lookup_account" in pending["summary"]
    assert pending["component"] == "durable_openai_agent"

    gate = mod.TeamsApprovalGateComponent(
        asset_name="gate_teams", target="agentic_pipeline", approval_dir=approval_dir,
        teams_team_id="T1", teams_channel_id="C1",
        approver_allowlist=["U1"], required_approvers=1, poll_interval_seconds=1, mode="reply",
    )
    gdefs = gate.build_defs(None)
    watcher = gdefs.get_sensor_def("gate_teams_pending_watcher")

    replies_by_message_id = {}
    posted = _fake_graph(monkeypatch, mod, replies_by_message_id=replies_by_message_id)

    gctx = dg.build_sensor_context(instance=instance, definitions=gdefs)
    out = watcher(gctx)
    skip_msg = out.skip_reason if isinstance(out, dg.SensorResult) else out.skip_message
    assert f"{key}: posted" in skip_msg
    assert len(posted) == 1 and pending["summary"][:30] in posted[0]["html"]

    replies_by_message_id[posted[0]["message_id"]] = [{"from": {"user": {"id": "U1"}}, "body": {"content": "APPROVE"}}]
    out = watcher(gctx)
    skip_msg = out.skip_reason if isinstance(out, dg.SensorResult) else out.skip_message
    assert f"{key}: wrote decision (approved)" in skip_msg

    token_path = pathlib.Path(approval_dir) / f"{key}.json"
    assert token_path.exists()
    token = json.loads(token_path.read_text(encoding="utf-8"))
    assert token["approved"] is True
    assert token["fingerprint"] == pending["fingerprint"]

    resume_sensor = ddefs.get_sensor_def("support_agent_approval_resume_sensor")
    rctx = dg.build_sensor_context(instance=instance, definitions=ddefs)
    sensor_out = resume_sensor(rctx)
    run_requests = list(sensor_out.run_requests or []) if isinstance(sensor_out, dg.SensorResult) else list(sensor_out)
    assert len(run_requests) == 1
    rr = run_requests[0]
    assert rr.tags["durable_openai_agent/decision"] == "approved"

    fixture_module = sys.modules[modname]
    assert fixture_module.CALLS == []

    resumed = dg.materialize([asset_def], instance=instance, tags=rr.tags, run_config={})
    assert resumed.success
    revent = next(e for e in resumed.get_asset_materialization_events())
    resumed_metadata = {k: v.value if hasattr(v, "value") else v for k, v in revent.materialization.metadata.items()}
    assert resumed_metadata["status"] == "completed"
    assert fixture_module.CALLS == ["4821"]
