"""`summary` is what people read on a component's card in Dagster Designer, so it is written for people who don't know
Dagster or pandas. The technical detail belongs in `description`."""
import json
import re
from pathlib import Path

MANIFEST = Path(__file__).resolve().parent.parent / "manifest.json"
JARGON = re.compile(r"data ?frame|reverse.?etl|\bsinks?\b|\bupserts?\b|materializ|dlt-supported|\basset (key|check|graph)|`", re.I)


def test_summaries_are_plain_and_short():
    components = json.loads(MANIFEST.read_text(encoding="utf-8"))["components"]
    # "Materialized view" is what the databases themselves call it.
    text = {c["id"]: re.sub(r"materialized view", "", c.get("summary") or "", flags=re.I) for c in components}
    assert {i: s for i, s in text.items() if not s or JARGON.search(s)} == {}
    assert {i: len(s) for i, s in text.items() if len(s) > 190} == {}
