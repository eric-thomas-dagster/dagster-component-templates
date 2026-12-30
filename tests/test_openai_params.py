"""The components that call OpenAI themselves adapt to what the chosen model takes."""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BLOCK = re.compile(r"# BEGIN openai params.*?# END openai params\n", re.S)
FILES = [p for d in ("ai", "analytics") for p in sorted((ROOT / "assets" / d).glob("*/component.py")) if "# BEGIN openai params" in p.read_text(encoding="utf-8")]


class Refused(Exception):
    status_code = 400


def ask():
    space: dict = {}
    exec(BLOCK.search(FILES[0].read_text(encoding="utf-8"))[0], space)
    return space["_openai_create"]


def model(refuses: dict):
    """A model that turns down one setting at a time, in OpenAI's words."""
    calls = []

    def create(**kwargs):
        calls.append(kwargs)
        for name, said in refuses.items():
            if name in kwargs:
                raise Refused(said)
        return "answer"
    return create, calls


MAX = "Unsupported parameter: 'max_tokens' is not supported with this model. Use 'max_completion_tokens' instead."
HOT = "Unsupported value: 'temperature' does not support 0 with this model. Only the default (1) value is supported."


def test_every_copy_is_the_same():
    assert len(FILES) >= 14
    assert len({BLOCK.search(p.read_text(encoding="utf-8"))[0] for p in FILES}) == 1


def test_a_component_that_limits_the_length_goes_through_it():
    direct = re.compile(r"(?<!_openai_create\()\b[\w.]+\.chat\.completions\.create\(")
    assert [p.parent.name for p in FILES if direct.search(p.read_text(encoding="utf-8"))] == []


def test_an_older_model_gets_everything_as_it_is():
    create, calls = model({})
    assert ask()(create, model="m", temperature=0, max_tokens=5, top_p=None) == "answer"
    assert calls == [{"model": "m", "temperature": 0, "max_tokens": 5}]


def test_a_newer_model_gets_what_it_takes_and_is_asked_only_once():
    create, calls = model({"max_tokens": MAX, "temperature": HOT})
    asked = ask()
    assert asked(create, model="m", temperature=0, max_tokens=5) == "answer"
    assert calls[-1] == {"model": "m", "max_completion_tokens": 5}
    before = len(calls)
    asked(create, model="m", temperature=0, max_tokens=7)
    assert calls[before:] == [{"model": "m", "max_completion_tokens": 7}]


@pytest.mark.parametrize("said, status", [("max_tokens is too large: 900000", 400), (MAX, 500), ("The model 'x' does not exist", 404)])
def test_other_problems_come_through(said, status):
    def create(**_):
        e = Refused(said)
        e.status_code = status
        raise e
    with pytest.raises(Refused):
        ask()(create, model="m", max_tokens=5)
