"""Settings that only count for one value of another setting say so, so a form shows only what the choice needs."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
from add_visible_when import RULE, missing, rule_for  # noqa: E402

KINDS = {"kind": {"enum": ["a", "b"]}}


def test_only_wordings_that_rule_the_others_out_count():
    def rule(text):
        return rule_for("x", {"description": text}, KINDS)
    assert rule("kind='a': the host.") == {"field": "kind", "values": ["a"]}
    assert rule("For kind='a' only: how many.") == {"field": "kind", "values": ["a"]}
    assert rule("Required when kind='a'.") is None  # may still count otherwise, and hidden values are dropped
    assert rule("kind='a': the host. With 'b', the port.") is None
    assert rule("kind='zzz': not a choice.") is None


def test_no_schema_is_missing_one():
    left = {}
    for p in ROOT.glob("*/**/schema.json"):
        schema = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(schema, dict) and (found := missing(schema)):
            left[p.parent.name] = sorted(found)
    assert not left, f"run python tools/add_visible_when.py: {left}"


def test_context_sql_asks_only_for_the_chosen_database():
    fields = json.loads((ROOT / "assets/ai/context_sql_tool_server/schema.json").read_text(encoding="utf-8"))["attributes"]
    for database in fields["warehouse"]["enum"]:
        own = [n for n in fields if n.startswith(database + "_") and n != "snowflake"]
        assert all(fields[n][RULE] == {"field": "warehouse", "values": [database]} for n in own), database
