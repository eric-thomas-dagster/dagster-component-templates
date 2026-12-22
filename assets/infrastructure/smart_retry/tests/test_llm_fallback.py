"""llm_fallback is provider-agnostic (LiteLLM) and needs an explicit model."""
import sys
import types

import pytest

from .conftest import load_component_module

sr = load_component_module()


class _Resp:
    def __init__(self, text):
        msg = types.SimpleNamespace(content=text)
        self.choices = [types.SimpleNamespace(message=msg)]


@pytest.fixture
def fake_litellm(monkeypatch):
    calls = []
    mod = types.ModuleType("litellm")

    def completion(**kwargs):
        calls.append(kwargs)
        return _Resp(mod.answer)

    mod.completion = completion
    mod.answer = "transient"
    monkeypatch.setitem(sys.modules, "litellm", mod)
    return mod, calls


@pytest.mark.parametrize("model", ["anthropic/claude-haiku-5-5", "bedrock/some-model", "ollama/llama3.2"])
def test_any_litellm_model_is_passed_through(fake_litellm, model):
    mod, calls = fake_litellm
    assert sr._llm_classify(TimeoutError("timed out"), {"model": model}) == "transient"
    assert calls[-1]["model"] == model
    assert "api_key" not in calls[-1]  # provider's standard env vars are used


def test_permanent_and_unparseable(fake_litellm):
    mod, _ = fake_litellm
    mod.answer = "Permanent."
    assert sr._llm_classify(ValueError("bad"), {"model": "openai/x"}) == "permanent"
    mod.answer = "maybe"
    assert sr._llm_classify(ValueError("bad"), {"model": "openai/x"}) is None


def test_api_key_env_var_and_api_base(fake_litellm, monkeypatch):
    _, calls = fake_litellm
    monkeypatch.setenv("MY_LLM_KEY", "k")
    sr._llm_classify(TimeoutError("t"), {"model": "openai/x", "api_key_env_var": "MY_LLM_KEY", "api_base": "http://proxy/v1", "timeout_seconds": 3})
    assert calls[-1]["api_key"] == "k" and calls[-1]["api_base"] == "http://proxy/v1" and calls[-1]["timeout"] == 3.0


def test_named_key_var_missing_skips_call(fake_litellm, monkeypatch):
    _, calls = fake_litellm
    monkeypatch.delenv("MISSING_KEY_VAR", raising=False)
    assert sr._llm_classify(TimeoutError("t"), {"model": "openai/x", "api_key_env_var": "MISSING_KEY_VAR"}) is None
    assert calls == []


def test_llm_error_falls_through(monkeypatch):
    mod = types.ModuleType("litellm")
    def boom(**kwargs):
        raise RuntimeError("provider down")
    mod.completion = boom
    monkeypatch.setitem(sys.modules, "litellm", mod)
    assert sr._llm_classify(TimeoutError("t"), {"model": "openai/x"}) is None


def test_model_is_required():
    with pytest.raises(ValueError, match="llm_fallback.model is required"):
        sr._validate_llm_fallback({"api_key_env_var": "X"})
    sr._validate_llm_fallback(None)
    sr._validate_llm_fallback({"model": "anthropic/claude-haiku-5-5"})


def test_decorator_rejects_missing_model():
    with pytest.raises(ValueError, match="llm_fallback.model is required"):
        sr.smart_retry(llm_fallback={"timeout_seconds": 5})
