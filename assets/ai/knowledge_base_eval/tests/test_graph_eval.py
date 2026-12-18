"""knowledge_base_eval against a knowledge graph: a real graph written by knowledge_graph_builder,
read back through knowledge_graph_search_server's real resource (both loaded by path)."""
import importlib.util
import json
import pathlib

import pandas as pd
import pytest

from .conftest import load_component_module

AI = pathlib.Path(__file__).resolve().parents[2]


def _load(name):
    spec = importlib.util.spec_from_file_location(f"{name}_for_graph_eval", AI / name / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


@pytest.fixture()
def graph_resource(tmp_path, monkeypatch):
    pytest.importorskip("networkx")
    litellm = pytest.importorskip("litellm")
    kgb, kgs = _load("knowledge_graph_builder"), _load("knowledge_graph_search_server")
    triples = {
        "Schedules": [("schedule", "triggers", "job"), ("schedule", "uses", "cron expression")],
        "Sensors": [("sensor", "triggers", "job")],
    }

    class _R:
        def __init__(self, c):
            self.choices = [type("C", (), {"message": type("M", (), {"content": c})()})()]

    def fake(model, messages, api_key, temperature):
        for key, ts in triples.items():
            if key in messages[0]["content"]:
                return _R(json.dumps([{"subject": s, "relation": r, "object": o, "confidence": 0.9,
                                       "evidence": f"{s} {r} {o}"} for s, r, o in ts]))
        return _R("[]")

    monkeypatch.setattr(litellm, "completion", fake)
    df = pd.DataFrame([
        {"url": "u1", "chunk_id": "c1", "content_hash": "h1", "chunk_text": "Schedules run jobs on a cron."},
        {"url": "u2", "chunk_id": "c2", "content_hash": "h2", "chunk_text": "Sensors start jobs."},
    ])

    class _Ctx:
        class log:
            info = warning = staticmethod(lambda m: None)

    path = str(tmp_path / "g.json")
    extracted = kgb._do_extract(df, {"method": "llm", "model": "m"}, "url", _Ctx())
    kgb._do_write_graph(extracted, {"provider": "networkx", "path": path}, "url", _Ctx(), False)
    return kgs.KnowledgeGraphSearchResource(provider="networkx", path=path)


def test_graph_entity_relations_are_scored(mod, graph_resource):
    r = mod._score_question(graph_resource, "What does a schedule connect to?", ["job", "cron"], [], 5,
                            query="schedule")
    assert r["score"] == 1.0 and r["missing_terms"] == []
    assert r["sources"] == [{"entity": "schedule"}] and r["query"] == "schedule"


def test_graph_missing_relation_lowers_score(mod, graph_resource):
    r = mod._score_question(graph_resource, "sensor", ["job", "cron"], [], 5)
    assert r["score"] == 0.5 and r["missing_terms"] == ["cron"]


def test_unknown_entity_scores_zero(mod, graph_resource):
    r = mod._score_question(graph_resource, "partition", ["job"], [], 5)
    assert r["score"] == 0.0 and r["sources"] == []
