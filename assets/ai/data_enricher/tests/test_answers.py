"""What the model is shown, how its answer is read, and what happens when it can't answer."""
import json
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

ROWS = pd.DataFrame({"name": ["Ada", "Bo"], "note": ["x" * 50, "short"]})


@pytest.fixture()
def run(monkeypatch):
    mod = load_component_module()
    asked = []

    def go(answer, **settings):
        def completion(messages, **kwargs):
            asked.append((messages, kwargs))
            text = answer(messages[1]["content"])
            return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=text))])

        import litellm
        monkeypatch.setattr(litellm, "completion", completion)

        @dg.asset
        def people():
            return ROWS

        defs = mod.DataEnricherComponent(asset_name="out", upstream_asset_key="people", enrichment_fields={"mood": "how they feel"}, **settings).build_defs(None)
        result = dg.materialize([people, *defs.assets], raise_on_error=True)
        return result.output_for_node("out")

    go.asked = asked
    return go


def test_every_column_is_shown_unless_some_are_named(run):
    out = run(lambda text: 'Sure!\n```json\n{"mood": "fine"}\n```', instructions="Be kind.", max_characters_per_column=10, max_tokens=77)
    assert list(out["mood"]) == ["fine", "fine"]
    messages, kwargs = next(a for a in run.asked if "Ada" in a[0][1]["content"])
    assert messages[1]["content"] == "name: Ada\nnote: " + "x" * 10
    assert messages[0]["content"].startswith("Be kind.") and kwargs["max_tokens"] == 77
    run.asked.clear()
    run(lambda text: "{}", context_columns=["name"])
    assert all("note" not in a[0][1]["content"] for a in run.asked)


def test_lists_and_objects_become_text(run):
    answers = {"Ada": {"mood": ["calm", "glad"]}, "Bo": {"mood": {"now": "calm", "later": ["glad", "sad"]}}}
    out = run(lambda text: json.dumps(next(a for n, a in answers.items() if n in text)))
    assert list(out["mood"]) == ["calm; glad", "now: calm; later: glad; sad"]
    assert list(run(lambda text: '{"mood": "null"}')["mood"].isna()) == [True, True]


def test_a_row_that_fails_is_left_empty_and_all_of_them_failing_fails(run):
    out = run(lambda text: json.dumps({"mood": "fine"}) if "Ada" in text else "I can't")
    assert out["mood"][0] == "fine" and pd.isna(out["mood"][1])
    with pytest.raises(Exception, match="No row could be done.*didn't answer"):
        run(lambda text: "no")
    with pytest.raises(Exception, match="didn't answer"):
        run(lambda text: json.dumps({"mood": "fine"}) if "Ada" in text else "I can't", on_error="fail")


def test_only_the_columns_to_keep_in_their_order(run):
    out = run(lambda text: '{"mood": "fine"}', keep_columns=["mood", "name", "gone"])
    assert list(out.columns) == ["mood", "name"]
