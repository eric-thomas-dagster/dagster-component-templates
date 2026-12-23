#!/usr/bin/env python3
"""Backfill `component_type` on every manifest entry.

Each component's `schema.json` already carries an authoritative
`component_type` string (e.g. "dagster_community_components.ABControlsComponent"
-- the exact value a `type:` field in a component's YAML resolves against).
This reads that value straight from `<entry.path>/schema.json` and copies it
onto the matching `manifest.json` entry, so `manifest.json` -- already shipped
in the wheel via pyproject.toml's force-include -- becomes a complete,
generated type-string -> component-id index. That's sturdier than parsing
`dagster_community_components/__init__.py`'s hand-maintained `_CLASS_PATHS`
dict (whose own docstring says as much) to go from a `type:` string to a
component id, which is what every prior consumer of that mapping had to do.

Idempotent: an entry that already has `component_type` is left untouched
unless --override is passed (entries can't legitimately disagree with their
own schema.json, so --override only matters if schema.json changed after
the manifest was last backfilled).

Usage:
    python3 tools/backfill_component_type.py                # write manifest.json in place
    python3 tools/backfill_component_type.py --dry-run       # show proposed changes only
    python3 tools/backfill_component_type.py --only kafka     # substring filter on id
    python3 tools/backfill_component_type.py --override       # overwrite existing values too

Written via targeted line insertion, NOT a full json.loads/json.dumps
round-trip -- manifest.json's existing `\\uXXXX`-escaped non-ASCII text
(em-dashes, etc.) would otherwise get re-serialized as literal unicode by
`ensure_ascii=False` (or vice versa), turning nearly every line of the file
into diff noise unrelated to this backfill. Known hazard, same one the
schema.json description backfill hit previously.
"""

import argparse
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "manifest.json"

_ID_LINE = re.compile(r'^(\s*)"id": "(.*)",\s*$')
_COMPONENT_TYPE_LINE = re.compile(r'^(\s*)"component_type": ".*",\s*$')


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="show proposed changes without writing")
    parser.add_argument("--only", default=None, help="substring filter on component id")
    parser.add_argument("--override", action="store_true", help="overwrite existing component_type values too")
    args = parser.parse_args()

    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))

    to_set: dict[str, str] = {}
    no_schema = 0
    no_component_type = 0

    for c in manifest["components"]:
        cid = c.get("id", "")
        if args.only and args.only not in cid:
            continue
        if c.get("component_type") and not args.override:
            continue

        schema_path = ROOT / c["path"] / "schema.json"
        if not schema_path.exists():
            no_schema += 1
            continue
        try:
            schema = json.loads(schema_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            no_schema += 1
            continue

        component_type = schema.get("component_type")
        if not component_type:
            no_component_type += 1
            continue

        to_set[cid] = component_type

    print(f"Proposed: {len(to_set)} component_type backfills")
    print(f"  no schema.json / unparseable: {no_schema}")
    print(f"  schema.json missing component_type: {no_component_type}")
    print()
    print("Sample changes:")
    for cid, ct in list(to_set.items())[:20]:
        print(f"  {cid:45s} -> {ct}")

    if args.dry_run:
        print("\n(--dry-run: manifest not written)")
        return 0

    # Entries already carrying a component_type (only relevant with --override,
    # where to_set can include them) get their existing line replaced in place;
    # everything else gets a fresh line inserted right after its "id" line.
    had_component_type_already = {c.get("id", ""): bool(c.get("component_type")) for c in manifest["components"]}

    lines = MANIFEST.read_text(encoding="utf-8").splitlines(keepends=True)
    out_lines: list[str] = []
    current_cid: str | None = None
    replaced = 0
    inserted = 0
    for line in lines:
        id_match = _ID_LINE.match(line)
        if id_match:
            current_cid = id_match.group(2)
            out_lines.append(line)
            if current_cid in to_set and not had_component_type_already.get(current_cid):
                indent = id_match.group(1)
                out_lines.append(f'{indent}"component_type": {json.dumps(to_set[current_cid])},\n')
                inserted += 1
            continue

        ct_match = _COMPONENT_TYPE_LINE.match(line)
        if ct_match and current_cid in to_set and had_component_type_already.get(current_cid):
            indent = ct_match.group(1)
            out_lines.append(f'{indent}"component_type": {json.dumps(to_set[current_cid])},\n')
            replaced += 1
            continue

        out_lines.append(line)

    MANIFEST.write_text("".join(out_lines), encoding="utf-8")
    print(f"\nWrote {MANIFEST} ({inserted} inserted, {replaced} replaced in place)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
