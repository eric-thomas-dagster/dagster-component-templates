"""One unanswered question about a Fabric job doesn't end the run, and every copy of the helper is the same."""
import re
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

ROOT = Path(__file__).resolve().parents[1]
FILES = [ROOT / "jobs/fabric_pipeline_trigger_job/component.py", ROOT / "integrations/fabric_workspace/component.py"]
BLOCKS = [re.search(r"# BEGIN fabric job state.*?# END fabric job state", f.read_text(encoding="utf-8"), re.S).group(0) for f in FILES]


def _ask(monkeypatch, *answers):
    answers, slept, sent = list(answers), [], []

    def get(url, headers, timeout):
        sent.append(headers["Authorization"])
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        response = requests.Response()
        response.status_code = answer
        response._content = b'{"status": "Completed"}'
        return response

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(time, "sleep", slept.append)
    scope = {}
    exec(BLOCKS[0], scope)
    state = scope["_fabric_job_state"]("https://x", {"Authorization": "Bearer old"}, lambda: "new", SimpleNamespace(warning=lambda *_: None))
    return state, sent


def test_copies_are_the_same():
    assert BLOCKS[0] == BLOCKS[1]


def test_busy_unreachable_and_expired(monkeypatch):
    state, sent = _ask(monkeypatch, 503, requests.exceptions.ConnectionError("gone"), 429, 401, 200)
    assert state == {"status": "Completed"} and sent[-2:] == ["Bearer old", "Bearer new"]


def test_a_real_refusal_is_reported(monkeypatch):
    with pytest.raises(requests.exceptions.HTTPError):
        _ask(monkeypatch, 403)
    with pytest.raises(requests.exceptions.HTTPError):
        _ask(monkeypatch, *[503] * 6)
