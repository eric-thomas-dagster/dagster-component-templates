"""system_prompt gets the same placeholders as prompt_template: `{input}` / `{partition_key}` even when the
system_prompt comes from a persona, and `{port_name}` ports in every op's (and sub-config's) system_prompt."""
import pytest

from .conftest import new_state


def _system(call):
    msg = next(m for m in call["messages"] if m["role"] == "system")
    c = msg["content"]
    return c if isinstance(c, str) else "".join(part.get("text", "") for part in c)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "k")


def test_persona_system_prompt_gets_run_input(mod, fake_litellm, ctx):
    state = new_state()
    state["__ctx__"]["run_input"] = "billing"
    state["__personas__"] = {"expert": {"system_prompt": "You are a {input} expert."}}
    mod._run_step({"id": "a", "op": "llm_call", "model": "gpt-4o-mini", "persona": "expert",
                   "prompt_template": "Q: {input}"}, state, ctx)
    assert _system(fake_litellm.calls[0]) == "You are a billing expert."


def test_verify_system_prompt_gets_ports(mod, fake_litellm, ctx):
    state = new_state(text="the answer")
    fake_litellm.reply('{"verdict": "supported", "score": 1}')
    mod._run_step({"id": "v", "op": "verify", "model": "gpt-4o-mini",
                   "system_prompt": "Check against the {region} policy.",
                   "inputs": {"evidence": {"literal": "E"}, "region": {"literal": "EU"}}}, state, ctx)
    assert _system(fake_litellm.calls[0]).startswith("Check against the EU policy.\n\nReturn ONLY JSON")


def test_substitute_system_prompt_ports_reaches_sub_configs(mod):
    state = new_state()
    step = {"id": "r", "op": "route_to_specialist", "inputs": {"tier": {"literal": "gold"}},
            "router": {"system_prompt": "Route {tier} tickets."},
            "specialists": [{"name": "a", "system_prompt": "Serve {tier}.", "prompt_template": "{tier} stays"}]}
    out = mod._substitute_system_prompt_ports(step, state)
    assert out["router"]["system_prompt"] == "Route gold tickets."
    assert out["specialists"][0]["system_prompt"] == "Serve gold."
    assert out["specialists"][0]["prompt_template"] == "{tier} stays"  # only system prompts here
    assert step["router"]["system_prompt"] == "Route {tier} tickets."  # input not mutated


def test_unresolvable_inputs_leave_step_unchanged(mod):
    step = {"id": "x", "inputs": {"p": {"from": "missing"}}, "system_prompt": "{p}"}
    assert mod._substitute_system_prompt_ports(step, new_state()) is step
