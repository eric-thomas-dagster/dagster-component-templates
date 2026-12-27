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


def test_names_are_written_for_people_and_tell_components_apart():
    components = json.loads(MANIFEST.read_text(encoding="utf-8"))["components"]
    names = {c["id"]: c["name"] for c in components}
    technical = re.compile(r"\b(upsert|io ?manager|dataframe|sensor|ingestion|sink|asset|resource)$|IOManager|[a-z](Asset|Assets|Sensor|Integration|Resource)$", re.I)
    assert {i: n for i, n in names.items() if technical.search(n)} == {}
    seen: dict[str, list[str]] = {}
    for i, n in names.items():
        seen.setdefault(n.lower(), []).append(i)
    assert {n: ids for n, ids in seen.items() if len(ids) > 1} == {}
