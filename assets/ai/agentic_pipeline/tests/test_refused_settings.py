"""The newest Claude models take no temperature: the step answers anyway, and doesn't ask twice every time."""
import types

import pytest

from .conftest import load_component_module

ap = load_component_module()


class BadRequestError(Exception):
    pass


def _model(refuses, message="`temperature` is deprecated for this model."):
    calls = []

    def completion(**kwargs):
        calls.append(kwargs)
        if refuses in kwargs:
            raise BadRequestError(message)
        return "answer"
    return types.SimpleNamespace(completion=completion), calls


def test_a_refused_setting_is_left_out_and_remembered(monkeypatch):
    monkeypatch.setattr(ap, "_REFUSED", {})
    litellm, calls = _model("temperature")
    ask = {"model": "anthropic/new", "temperature": 0.0, "max_tokens": 9}
    assert ap._complete(litellm, ask) == ap._complete(litellm, ask) == "answer"
    assert [("temperature" in c) for c in calls] == [True, False, False] and calls[1]["max_tokens"] == 9
    ap._complete(_model("nothing")[0], {**ask, "model": "openai/other"})
    assert not ap._REFUSED["openai/other"]


def test_any_other_refusal_is_reported(monkeypatch):
    monkeypatch.setattr(ap, "_REFUSED", {})
    litellm, calls = _model("model", "credit balance is too low")
    with pytest.raises(BadRequestError):
        ap._complete(litellm, {"model": "m", "temperature": 0.0})
    assert len(calls) == 1


def test_a_model_that_cant_be_made_to_call_a_tool_is_asked_to(monkeypatch):
    """Claude 5.6: `tool_choice: type "tool" and "any" are not supported for this model`."""
    monkeypatch.setattr(ap, "_REFUSED", {})
    calls = []

    def completion(**kwargs):
        calls.append(kwargs)
        if kwargs.get("tool_choice") == "required":
            raise BadRequestError('tool_choice: type "tool" and "any" are not supported for this model.')
        if "temperature" in kwargs:
            raise BadRequestError("`temperature` is deprecated for this model.")
        return "answer"
    ask = {"model": "anthropic/new", "temperature": 0.0, "tool_choice": "required", "tools": [{"type": "function", "function": {"name": "pick"}}],
           "messages": [{"role": "user", "content": "Which?"}]}
    model = types.SimpleNamespace(completion=completion)
    assert ap._complete(model, ask) == ap._complete(model, ask) == "answer"
    assert [c["tool_choice"] for c in calls] == ["required", "auto", "auto", "auto"]
    assert calls[-1]["messages"][0]["content"].startswith("Which?\n\nAnswer only by calling the `pick` tool") and ask["messages"][0]["content"] == "Which?"


def test_a_forced_tool_that_was_quietly_made_optional_is_asked_for_again(monkeypatch):
    """LiteLLM does that for Claude 5.6 with drop_params, so there is no refusal to act on."""
    def said(tools, why="stop"):
        return types.SimpleNamespace(choices=[types.SimpleNamespace(finish_reason=why, message=types.SimpleNamespace(tool_calls=tools))])
    ask = {"model": "anthropic/new", "tool_choice": "required", "tools": [{"type": "function", "function": {"name": "pick"}}], "messages": [{"role": "user", "content": "Which?"}]}
    calls = []

    def completion(**kwargs):
        calls.append(kwargs["messages"][0]["content"])
        return said(["pick"] if "Answer only by calling" in calls[-1] else None)
    monkeypatch.setattr(ap, "_REFUSED", {})
    model = types.SimpleNamespace(completion=completion)
    assert ap._complete(model, ask).choices[0].message.tool_calls and ap._complete(model, ask).choices[0].message.tool_calls
    assert ["Answer only" in c for c in calls] == [False, True, True]
    for answer in (said(["pick"]), said(None, "length")):
        monkeypatch.setattr(ap, "_REFUSED", {})
        asked = []
        assert ap._complete(types.SimpleNamespace(completion=lambda **k: asked.append(1) or answer), ask) is answer and len(asked) == 1
    assert ap._complete(types.SimpleNamespace(completion=lambda **k: said(None)), {**ask, "tool_choice": "auto"})
