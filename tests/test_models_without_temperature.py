"""The newest Claude models take no temperature, and LiteLLM raises for one unless it may leave it out (`drop_params`)."""
import ast
import importlib.util
import logging
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FILES = [p for d in ("assets", "asset_checks", "jobs", "resources", "sensors") for p in sorted((ROOT / d).rglob("component.py")) if "litellm" in p.read_text(encoding="utf-8")]


def _asks_litellm(node) -> bool:
    return isinstance(node, ast.Call) and (ast.unparse(node.func) in ("litellm.completion", "litellm.acompletion", "completion", "acompletion"))


def _temperature_as_it_is(source: str) -> list:
    """The functions that hand a temperature to LiteLLM and don't deal with a model that takes none."""
    if "litellm.drop_params = True" in source:
        return []
    out = []
    for f in ast.walk(ast.parse(source)):
        if isinstance(f, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(_asks_litellm(n) for n in ast.walk(f)):
            gives = any(isinstance(n, ast.keyword) and n.arg == "temperature" for n in ast.walk(f)) or \
                any(isinstance(n, ast.Dict) and any(isinstance(k, ast.Constant) and k.value == "temperature" for k in n.keys) for n in ast.walk(f))
            text = ast.unparse(f)
            if gives and "drop_params" not in text and "_NO_TEMPERATURE" not in text:
                out.append(f.name)
    return out


def test_no_component_insists_on_a_temperature():
    assert len(FILES) > 50
    wrong = {str(p.parent.relative_to(ROOT)): found for p in FILES if (found := _temperature_as_it_is(p.read_text(encoding="utf-8")))}
    assert wrong == {}


@pytest.fixture
def newest(monkeypatch):
    """A model that takes no temperature, the way LiteLLM treats one."""
    fake = types.ModuleType("litellm")
    fake.answer = "[]"

    def completion(**kw):
        if "temperature" in kw and not kw.get("drop_params"):
            raise ValueError("litellm.UnsupportedParamsError: claude-opus-5-6 does not support temperature=0.0.")
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=types.SimpleNamespace(content=fake.answer))])
    fake.completion = completion
    monkeypatch.setitem(sys.modules, "litellm", fake)
    return fake


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"{name}_no_temperature", ROOT / "assets" / "ai" / name / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


MODEL = "anthropic/claude-opus-5-6"


@pytest.mark.parametrize("name", ["knowledge_graph_builder", "knowledge_graph_capture_server"])
def test_a_graph_is_read_from_text(newest, name):
    assert _load(name)._extract_llm_call("Ann knows Bob.", model=MODEL, api_key_env_var=None, entity_types=None, relation_types=None) == []


def test_names_that_may_be_the_same_are_judged(newest):
    newest.answer = "yes"
    assert _load("knowledge_graph_builder")._llm_adjudicate_merge("Ann", "Anne", None, model=MODEL, api_key_env_var=None) is True


def test_an_answer_is_scored(newest):
    newest.answer = "SCORE: 9\nREASON: good"
    assert _load("llm_evaluator")._ask_judge(logging.getLogger("t"), "Judge this.", MODEL, {}, 0.0, 100)[0] == 0.9


def test_passages_are_enriched(newest):
    import pandas as pd
    newest.answer = "About returns."
    context = types.SimpleNamespace(log=logging.getLogger("t"))
    made = _load("context_engineering_pipeline")._do_enrich(pd.DataFrame({"chunk_text": ["Swap it."]}), {"op": "enrich", "model": MODEL}, context)
    assert made["enrichment_context"].tolist() == ["About returns."]
