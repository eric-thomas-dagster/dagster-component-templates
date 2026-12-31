"""An asset holds one value, and people ask at the same time. The reply and approval steps for Slack and Teams each have an identical
copy of how they tell whose text it is."""
import importlib.util
import re
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
PATHS = ["assets/sinks/slack_reply", "assets/sinks/teams_reply", "assets/ai/slack_approval_gate", "assets/ai/teams_approval_gate"]


def _block(path):
    return re.search(r"# BEGIN whose answer .*?# END whose answer", (ROOT / path / "component.py").read_text(encoding="utf-8"), re.S).group(0)


@pytest.mark.parametrize("path", PATHS[1:])
def test_copies_are_identical(path):
    assert _block(path) == _block(PATHS[0])


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("whose_answer", ROOT / PATHS[0] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("key,metadata", [("shop_answer", "answer__text"), ("agents/helper", "final_answer")])
def test_a_reply_uses_what_its_own_run_made(mod, key, metadata):
    got = []

    @dg.asset(key=dg.AssetKey.from_user_string(key))
    def made(context):
        context.add_output_metadata({metadata: dg.MetadataValue.md("mine")})

    @dg.asset(deps=[made])
    def reads(context):
        got.extend(mod._text_of_this_run(context, key, loaded) for loaded in ("somebody else's", "mine, and longer than the record"))

    assert dg.materialize([made, reads], instance=dg.DagsterInstance.ephemeral()).success
    assert got == ["mine", "mine, and longer than the record"]


def test_a_reply_to_something_made_earlier_uses_the_asset(mod):
    got = []

    @dg.asset
    def reads(context):
        got.append((mod._text_of_this_run(context, "made_yesterday", "as it is"), mod._approved_text(context, "made_yesterday")))

    assert dg.materialize([reads], instance=dg.DagsterInstance.ephemeral()).success
    assert got == [("as it is", None)]
