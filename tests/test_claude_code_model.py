"""claude-code/<model> as a model: the Claude Code on the machine answers, with its own sign-in and no key.

The block is copied into each component that has it. Here a stand-in takes the place of Claude Code's program."""
import importlib.util
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
MARK = re.compile(r"# BEGIN claude code as a model.*?# END claude code as a model\n", re.S)
HAVE_IT = ["agentic_pipeline", "data_enricher", "image_captioner", "image_llm_extractor", "synthetic_data", "video_moment_picker"]
TEXT = {i: (ROOT / "assets" / "ai" / i / "component.py").read_text(encoding="utf-8") for i in HAVE_IT}
MODEL = "claude-code/claude-opus-5-6"


def test_the_copies_are_identical():
    assert len({MARK.search(t)[0] for t in TEXT.values()}) == 1


@pytest.mark.parametrize("component", HAVE_IT)
def test_every_model_call_goes_through_it(component):
    own = MARK.sub("", TEXT[component])
    assert "_ask_model(" in own
    assert not re.search(r"(?<!_)\b(?:litellm\.)?completion\((?!\*\*\{)", re.sub(r'""".*?"""|#.*', "", own, flags=re.S))


def load(component):
    name = f"claude_model_{component}"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, ROOT / "assets" / "ai" / component / "component.py")
        sys.modules[name] = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sys.modules[name])
    return sys.modules[name]


@pytest.fixture
def claude(monkeypatch):
    """What it was asked is in `asked`; `answers` says what it answers, in order (the last one stays)."""
    pytest.importorskip("litellm")
    seen = SimpleNamespace(asked=[], answers=[{"result": "Fine."}], program="/usr/bin/claude", code=0, stderr="")

    def run(cmd, **how):
        assert cmd[0] == seen.program
        told = Path(cmd[cmd.index("--system-prompt-file") + 1]).read_text(encoding="utf-8")
        seen.asked.append(SimpleNamespace(cmd=cmd, env=how["env"], system=told, content=json.loads(how["input"])["message"]["content"],
                                          schema=json.loads(cmd[cmd.index("--json-schema") + 1]) if "--json-schema" in cmd else None))
        answer = seen.answers.pop(0) if len(seen.answers) > 1 else seen.answers[0]
        lines = [json.dumps({"type": "system", "subtype": "init"}), "not json"]
        if answer is not None:
            lines.append(json.dumps({"type": "result", "subtype": "success", "is_error": False, "usage": {"input_tokens": 10, "output_tokens": 5}, "total_cost_usd": 0.5, **answer}))
        return SimpleNamespace(stdout="\n".join(lines), stderr=seen.stderr, returncode=seen.code)

    real = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name, *a, **k: seen.program if name == "claude" else real(name, *a, **k))
    monkeypatch.setattr(subprocess, "run", run)
    return seen


SYSTEM_AND_USER = [{"role": "system", "content": "Be short."}, {"role": "user", "content": "Hi"}]
TOOL = {"type": "function", "function": {"name": "note", "parameters": {"type": "object", "properties": {"title": {"type": "string"}}, "required": ["title"]}}}


def ask(**call):
    return load("data_enricher")._ask_model(None, model=MODEL, messages=call.pop("messages", SYSTEM_AND_USER), **call)


def test_answers_without_tools_or_settings_and_never_on_a_key(claude, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-not-this-one")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "the-plan")
    answer = ask(api_key="sk-of-somebody-else", max_tokens=5, temperature=0.0, num_retries=2)
    sent = claude.asked[0]
    assert answer.choices[0].message.content == "Fine." and answer.usage["total_tokens"] == 15
    assert sent.system == "Be short." and sent.content == [{"type": "text", "text": "Hi"}]
    after = lambda flag: sent.cmd[sent.cmd.index(flag) + 1]
    assert (after("--model"), after("--tools"), after("--setting-sources")) == ("claude-opus-5-6", "", "") and "--strict-mcp-config" in sent.cmd
    assert "ANTHROPIC_API_KEY" not in sent.env and sent.env["CLAUDE_CODE_OAUTH_TOKEN"] == "the-plan"
    assert "sk-" not in json.dumps([sent.cmd, sent.env])


def test_another_model_is_asked_the_usual_way():
    assert load("data_enricher")._ask_model(lambda **call: call, model="gpt-5.4-mini", messages=[]) == {"model": "gpt-5.4-mini", "messages": []}


def test_a_tool_it_has_to_call_becomes_the_form_of_the_answer(claude):
    claude.answers = [{"result": "", "structured_output": {"title": "Één"}}]
    call = ask(tools=[TOOL], tool_choice="required").choices[0].message.tool_calls[0].function
    assert claude.asked[0].schema == TOOL["function"]["parameters"] and (call.name, json.loads(call.arguments)) == ("note", {"title": "Één"})


def test_npms_script_on_windows_is_asked_in_words(claude):
    claude.program = "C:\\npm\\claude.CMD"
    claude.answers = [{"result": 'Here it is:\n```json\n{"title": "One"}\n```'}]
    call = ask(tools=[TOOL], tool_choice="required").choices[0].message.tool_calls[0].function
    assert claude.asked[0].schema is None and '"title"' in claude.asked[0].system and json.loads(call.arguments) == {"title": "One"}


def test_chooses_one_of_several_tools(claude):
    claude.answers = [{"structured_output": {"tool": "refund", "input": {"reasoning": "late"}}}]
    tools = [TOOL, {"type": "function", "function": {"name": "refund", "description": "Pays back", "parameters": {"type": "object"}}}]
    call = ask(tools=tools, tool_choice="required").choices[0].message.tool_calls[0].function
    assert claude.asked[0].schema["properties"]["tool"]["enum"] == ["note", "refund"] and "Pays back" in claude.asked[0].system
    assert (call.name, json.loads(call.arguments)) == ("refund", {"reasoning": "late"})


def test_a_step_that_uses_tools_says_what_to_use_instead(claude):
    with pytest.raises(ValueError, match="claude_code step"):
        ask(tools=[TOOL], tool_choice="auto")


def test_pictures_go_along(claude):
    ask(messages=[{"role": "user", "content": [{"type": "text", "text": "What is it?"}, {"type": "image_url", "image_url": {"url": "data:image/jpg;base64,QUJD"}},
                                              {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}]}])
    assert [c.get("source") for c in claude.asked[0].content] == [None, {"type": "base64", "media_type": "image/jpeg", "data": "QUJD"}, {"type": "url", "url": "https://example.com/a.png"}]


@pytest.mark.parametrize("answer, says", [
    ({"is_error": True, "result": "Not logged in · Please run /login"}, "claude auth login"),
    ({"is_error": True, "subtype": "error_during_execution", "errors": ["overloaded"]}, "overloaded"),
    (None, "exit code 3. no such model")])
def test_says_why_there_is_no_answer(claude, answer, says):
    claude.answers, claude.code, claude.stderr = [answer], 3, "no such model"
    with pytest.raises(RuntimeError, match=re.escape(says)):
        ask()


def test_says_so_where_it_isnt_installed(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="was not found on this machine"):
        ask()


def made(component, settings, **upstream):
    """What the component's one asset makes."""
    module = load(component)
    cls = next(v for k, v in vars(module).items() if k.endswith("Component") and isinstance(v, type) and v.__module__ == module.__name__)
    defs = cls(**settings).build_defs(None)
    def source(name, value):
        @dg.asset(name=name)
        def made_before():
            return value
        return made_before

    result = dg.materialize([*(source(n, v) for n, v in upstream.items()), *defs.assets])
    assert result.success
    return result


def test_fills_in_columns(claude):
    claude.answers = [{"result": '{"feeling": "happy"}'}]
    result = made("data_enricher", dict(asset_name="felt", upstream_asset_key="reviews", model=MODEL, enrichment_fields={"feeling": "happy or not"}),
                  reviews=pd.DataFrame({"text": ["Good", "Great"]}))
    assert list(result.asset_value("felt")["feeling"]) == ["happy", "happy"] and len(claude.asked) == 2


def test_an_agent_that_writes_and_one_that_fills_in_a_form(claude):
    claude.answers = [{"result": "A draft."}, {"structured_output": {"title": "Late"}}]
    result = made("agentic_pipeline", dict(
        asset_name_prefix="note", source={"kind": "literal", "text": "Late again."}, outputs={"assets": ["draft", "form"]}, steps=[
            {"id": "draft", "op": "llm_call", "model": MODEL, "source": "source", "prompt_template": "{text}", "reasoning_effort": "low"},
            {"id": "form", "op": "extract", "model": MODEL, "source": "draft", "output_schema": TOOL["function"]["parameters"]}]))
    assert claude.asked[0].cmd[-2:] == ["--effort", "low"] and claude.asked[1].content[0]["text"] == "A draft."
    form = result.asset_value("note_form")
    assert form["extracted"] == {"title": "Late"} and form["cost_usd"] == 0  # nothing is billed on a plan
