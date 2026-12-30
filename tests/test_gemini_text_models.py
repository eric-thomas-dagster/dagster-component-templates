"""What gemini_llm and gemini_agent send to old and new Gemini models. Gemini 3 and later take a thinking level, not a number of tokens, and
from 3.5 on they take no temperature, top_p or top_k. Runs against a fake client built on the real google.genai.types."""
import asyncio
import importlib.util
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import dagster as dg

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(f"{name}_under_test", ROOT / "assets" / "ai" / name / "component.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


llm, agent = load("gemini_llm"), load("gemini_agent")


@pytest.mark.parametrize("mod", [llm, agent])
@pytest.mark.parametrize("model, budget, sent", [
    ("gemini-2.5-flash", 0, {"thinking_budget": 0}), ("gemini-2.5-pro", 2000, {"thinking_budget": 2000}), ("gemini-2.5-flash", None, {}),
    ("gemini-3.8-flash", 0, {"thinking_level": "low"}), ("gemini-3.8-flash", 1024, {"thinking_level": "low"}), ("gemini-4-neon", 8192, {"thinking_level": "medium"}),
    ("models/gemini-4-carbon", 9000, {"thinking_level": "high"}), ("gemini-flash-latest", 0, {"thinking_level": "low"}),
    ("gemini-3.8-flash", -1, {}), ("gemini-3.8-flash", None, {})])
def test_a_budget_becomes_what_the_model_takes(mod, model, budget, sent):
    assert mod._thinking(model, budget) == sent


@pytest.mark.parametrize("model, budget, effort, sent", [
    ("gemini-3.8-flash", 0, "High", {"thinking_level": "high"}), ("gemini-2.5-flash", 0, "medium", {"thinking_budget": 8192}),
    ("gemini-2.5-flash", 500, "high", {"thinking_budget": 500}), ("gemini-3.8-flash", None, "low", {"thinking_level": "low"})])
def test_an_effort_becomes_what_the_model_takes(model, budget, effort, sent):
    assert agent._thinking(model, budget, effort) == sent


def test_an_unknown_effort_is_named():
    with pytest.raises(ValueError, match="low, medium or high"):
        agent._thinking("gemini-2.5-flash", 0, "enormous")


@pytest.mark.parametrize("mod", [llm, agent])
def test_which_models_take_a_temperature(mod):
    assert [mod._takes_sampling(m) for m in ("gemini-2.5-flash", "gemini-3.1-flash-lite", "gemini-3.5-flash-lite", "gemini-3.8-flash", "gemini-4-neon", "gemini-helium")] == [True, True, False, False, False, False]


@pytest.fixture
def calls(monkeypatch):
    genai = pytest.importorskip("google.genai")
    from google.genai import types
    made = []

    def answer(**kw):
        made.append(kw)
        if kw["config"].max_output_tokens == 1:
            return types.GenerateContentResponse(candidates=[types.Candidate(finish_reason="MAX_TOKENS")])
        content = types.Content(role="model", parts=[types.Part.from_text(text="fine")])
        return types.GenerateContentResponse(candidates=[types.Candidate(content=content, finish_reason="STOP")])

    async def answer_later(**kw):
        return answer(**kw)

    monkeypatch.setattr(genai, "Client", lambda **kw: SimpleNamespace(models=SimpleNamespace(generate_content=answer), aio=SimpleNamespace(models=SimpleNamespace(generate_content=answer_later))))
    monkeypatch.setenv("GEMINI_API_KEY", "x")
    return made


def sent(call):
    return call["config"].model_dump(exclude_none=True)


def summarize(**kw):
    @dg.asset
    def tickets():
        return pd.DataFrame({"text": ["It broke"]})

    c = llm.GeminiLLMComponent(asset_name="summaries", upstream_asset_key="tickets", input_column="text", rate_limit_delay=0, max_retries=0, **kw)
    return dg.materialize([tickets, *c.build_defs(None).assets]).output_for_node("summaries")


def test_a_new_model_gets_no_settings_it_refuses(calls):
    assert summarize(thinking_budget=0, temperature=0.3, top_p=0.9, top_k=40)["gemini_response"][0] == "fine"
    config = sent(calls[0])
    assert calls[0]["model"] == "gemini-3.8-flash" and not {"temperature", "top_p", "top_k"} & set(config)
    assert config["thinking_config"] == {"thinking_level": "LOW"}


def test_an_old_model_gets_what_it_always_got(calls):
    summarize(text_model="gemini-2.5-flash", thinking_budget=0, temperature=0.3, top_k=40)
    config = sent(calls[0])
    assert (config["temperature"], config["top_k"], config["thinking_config"]) == (0.3, 40, {"thinking_budget": 0})


def test_a_row_cut_off_while_thinking_says_so(calls):
    assert "max_output_tokens" in summarize(max_output_tokens=1)["gemini_response_error"][0]


def run_agent(**kw):
    c = agent.GeminiAgentComponent(asset_name="a", prompt="hi", **kw)
    result = dg.materialize(c.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    return result.output_for_node("a")


def test_the_agent_with_its_defaults(calls):
    pytest.importorskip("mcp")
    assert run_agent()["final_answer"] == "fine"
    assert calls[0]["model"] == "gemini-3.8-flash" and "temperature" not in sent(calls[0]) and sent(calls[0])["thinking_config"] == {"thinking_level": "LOW"}


def test_the_agent_says_when_it_was_cut_off(calls):
    pytest.importorskip("mcp")
    assert run_agent(max_output_tokens=1)["stopped_reason"] == "max_output_tokens"


class Log:
    warning = staticmethod(lambda text: None)


def ask_again(answers, monkeypatch, max_retries=4):
    """What comes out when Gemini gives these answers one after another, and how long it waited in between."""
    waits, left = [], list(answers)

    async def sleep(seconds):
        waits.append(seconds)

    async def call():
        answer = left.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(asyncio, "sleep", sleep)
    try:
        return asyncio.run(agent._when_busy_again(call, max_retries, Log)), waits
    except Exception as e:
        return e, waits


class Refused(Exception):
    def __init__(self, code):
        super().__init__(f"{code}")
        self.code = code


def test_the_agent_asks_again_while_gemini_is_busy(monkeypatch):
    httpx = pytest.importorskip("httpx")
    assert ask_again([Refused(503), Refused(429), httpx.ConnectError("off"), "fine"], monkeypatch) == ("fine", [2, 4, 8])


def test_the_agent_gives_up_in_the_end(monkeypatch):
    pytest.importorskip("httpx")
    error, waits = ask_again([Refused(503)] * 3, monkeypatch, max_retries=2)
    assert error.code == 503 and waits == [2, 4]


@pytest.mark.parametrize("code", [400, 402, 403, 404])
def test_the_agent_does_not_ask_again_for_what_wont_change(code, monkeypatch):
    pytest.importorskip("httpx")
    error, waits = ask_again([Refused(code), "fine"], monkeypatch)
    assert error.code == code and waits == []


def test_a_busy_gemini_does_not_fail_the_agents_run(calls, monkeypatch):
    pytest.importorskip("mcp")
    from google import genai
    from google.genai import errors
    client, busy = genai.Client(), [1]
    answer = client.aio.models.generate_content

    async def busy_once(**kw):
        if busy:
            busy.pop()
            raise errors.ServerError(503, {"error": {"code": 503, "message": "high demand", "status": "UNAVAILABLE"}})
        return await answer(**kw)

    client.aio.models.generate_content = busy_once
    monkeypatch.setattr(genai, "Client", lambda **kw: client)
    assert run_agent()["final_answer"] == "fine"


def test_no_component_starts_with_a_retired_gemini():
    old = re.compile(r"""default["']?\s*[=:]\s*["'](?:gemini/|google/)?gemini-(?:1\.|2\.0-|2\.5-(?:pro|flash)["'])""")
    found = [str(p.relative_to(ROOT)) for kind in ("component.py", "schema.json") for p in ROOT.glob(f"*/**/{kind}") if old.search(p.read_text(encoding="utf-8"))]
    assert found == []
