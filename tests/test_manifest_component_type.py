"""Every manifest.json entry carries the `component_type` its own schema.json declares.

Consumers (quickstart tests, registry UIs) map a YAML `type:` string back to a component through
this field, so an entry without it, or with a stale value, breaks them. generate_manifest.py copies
it from schema.json; tools/backfill_component_type.py repairs an existing manifest."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_every_manifest_entry_matches_its_schema_component_type():
    manifest = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))
    problems = []
    for entry in manifest["components"]:
        schema_path = ROOT / entry["path"] / "schema.json"
        if not schema_path.exists():
            continue
        expected = json.loads(schema_path.read_text(encoding="utf-8")).get("component_type")
        if expected and entry.get("component_type") != expected:
            problems.append(f"{entry['id']}: manifest {entry.get('component_type')!r}, schema.json {expected!r}")
    assert not problems, "run tools/backfill_component_type.py --override:\n" + "\n".join(problems)
