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
