"""LiteLLM's own decisions call, against a local stand-in for TypeSafe's API."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

QUESTIONS = [
    {"name": "wants_refund", "question": "Is it a refund?"},
    {"name": "team", "question": "Who answers?", "type": "choice", "options": {"billing": "money", "tech": ""}},
    {"name": "urgency", "question": "How urgent?", "type": "score", "options": ["low", "mid", "high"]},
]


@pytest.fixture
def typesafe(monkeypatch):
    seen = []

    class Api(BaseHTTPRequestHandler):
        def do_POST(self):
            asked = json.loads(self.rfile.read(int(self.headers["content-length"])))
            seen.append((self.path, self.headers["authorization"], asked))
            broken = "broken" in json.dumps(asked["state"])
            answers = {"wants_refund": {"type": "noul", "noul": 0.1}, "team": {"type": "choice", "choice": "tech", "confidence": 0.8, "probabilities": {"tech": 0.8, "billing": 0.2}},
                       "urgency": {"type": "score", "score": 1.5, "confidence": 0.6, "legend": {"0": "low", "1": "mid", "2": "high"}, "probabilities": {"0": 0.1, "1": 0.3, "2": 0.6}}}
            body = json.dumps({"error": "no"} if broken else {"model": "jev-1.14.0", "answers": answers, "usage": {"input_tokens": 10, "output_tokens": 0}}).encode()
            self.send_response(400 if broken else 200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("KEY", "k1")
    monkeypatch.setenv("BASE", f"http://127.0.0.1:{server.server_port}")
    yield seen
    server.shutdown()


def run(rows, **more):
    made = load_component_module().LiteLLMDecisionsComponent(**{"asset_name": "out", "upstream_asset_key": "raw", "questions": QUESTIONS, "api_key_env_var": "KEY", "api_base_env_var": "BASE", **more})

    @dg.asset
    def raw():
        return pd.DataFrame(rows)
    result = dg.materialize([raw, *made.build_defs(None).assets])
    return result.output_for_node("out"), result.asset_materializations_for_node("out")[0].metadata


def test_answers_become_columns(typesafe):
    out, about = run([{"text": "It crashes", "secret": "x"}, {"text": "Again", "secret": None}], input_columns=["text"])
    assert out["wants_refund"].tolist() == [False, False] and out["wants_refund_confidence"].tolist() == [0.9, 0.9]
    assert out["team"].tolist() == ["tech", "tech"] and out["urgency"].tolist() == [1.5, 1.5]
    assert out["decision_error"].isna().all() and about["llm/total_tokens"].value == 20
    path, key, asked = typesafe[0]
    assert path == "/v1/systemone" and key == "Bearer k1" and "secret" not in json.dumps(asked["state"])
    assert asked["questions"]["team"]["criteria"]["billing"] == "money"


def test_one_row_that_fails_does_not_lose_the_rest(typesafe):
    out, about = run([{"text": "fine"}, {"text": "broken"}])
    assert out["team"].tolist()[0] == "tech" and pd.isna(out["team"].tolist()[1])
    assert out["decision_error"][1] and about["rows_not_answered"].value == 1


def test_it_fails_when_nothing_worked_or_when_asked_to(typesafe):
    with pytest.raises(RuntimeError, match="No row could be answered"):
        run([{"text": "broken"}])
    with pytest.raises(Exception):
        run([{"text": "fine"}, {"text": "broken"}], on_error="fail")


def test_no_rows(typesafe):
    out, _ = run({"text": []})
    assert {"team", "team_confidence"} <= set(out.columns) and typesafe == []


def test_a_choice_needs_options():
    with pytest.raises(ValueError, match="at least two options"):
        load_component_module().LiteLLMDecisionsComponent(asset_name="o", upstream_asset_key="r", questions=[{"name": "a", "question": "b", "type": "choice"}])
