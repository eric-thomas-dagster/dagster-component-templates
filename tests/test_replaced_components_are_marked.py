"""A component that tells people to use another one is marked as replaced in manifest.json, so that the website,
Dagster Designer and the CLI stop offering it. Existing projects keep working: nothing is removed."""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPONENTS = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]
BY_ID = {c["id"]: c for c in COMPONENTS}


def _says_replaced(component):
    source = ROOT / (component.get("path") or "-") / "component.py"
    if not source.exists():
        return False
    text = source.read_text(encoding="utf-8")
    return bool(re.search(r'^    """Deprecated: use ', text, re.M) or re.search(r"[\"']%s is deprecated: use " % re.escape(component["id"]), text))


def test_components_that_name_a_replacement_are_marked():
    missing = [c["id"] for c in COMPONENTS if _says_replaced(c) and not c.get("deprecated")]
    assert not missing, f"add deprecated: true and superseded_by to manifest.json for {missing}"


def test_a_replacement_exists_and_is_current():
    for c in COMPONENTS:
        if c.get("deprecated"):
            new = BY_ID.get(c.get("superseded_by"))
            assert new, f"{c['id']}: superseded_by must name a component"
            assert not new.get("deprecated"), f"{c['id']} points at {new['id']}, which is replaced too"
