#!/usr/bin/env python3
"""Complete the destination-credential metadata on every ingestion schema.json that has
a `destination` field, using `notion_ingestion/schema.json` as the canonical reference.

A UI building a destination-picker form needs three things per component:
  - `destination`: an `enum` of supported dlt destinations + `"ui:widget": "select"`
  - `destination_credentials_url` (+ `destination_credentials_env_var`): the
    `x-dagster-destination-fields` map of per-destination credential fields/templates
  - `bucket_url` (+ `athena_query_result_bucket`): `x-dagster-visible-when` so these only
    appear for `filesystem`/`databricks`/`athena` destinations

As of 0.10.201, 155 of 190 `destination`-bearing ingestion schemas have all of this; 35
don't (29 with no `destination` metadata at all, 6 with an `enum` but no credential rule).
See dagster-component-templates feedback: "Ingestion schemas: declare destinations and
field rules in schema.json, so every UI can build the form from it".

This script copies notion_ingestion's own text for these 5 keys byte-for-byte (same
indentation depth in every schema.json, confirmed -- no reformatting needed) into any
other schema.json that is missing or incomplete on that key, WITHOUT touching anything
else in the file (text splice, not a JSON round-trip -- many schema.json files don't
round-trip cleanly through json.dump). It only adds/replaces these 5 keys; it never
removes a component's own `destination` enum additions (e.g. dlt_load_collection and
dlt_rest_api_source legitimately list "sqlalchemy" too -- those already count as
"complete" below and are left untouched).

Usage:
    python3 tools/sync_destination_schema_fields.py            # report
    python3 tools/sync_destination_schema_fields.py --fix      # apply
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REFERENCE = ROOT / "assets/ingestion/notion_ingestion/schema.json"
KEYS = [
    "destination",
    "destination_credentials_url",
    "destination_credentials_env_var",
    "bucket_url",
    "athena_query_result_bucket",
]


def _key_value_span(text: str, key: str) -> tuple[int, int] | None:
    """Offsets of a top-level attributes `"key": {...}` value's braces, or None if absent."""
    m = re.search(r'"' + re.escape(key) + r'"\s*:\s*', text)
    if not m or m.end() >= len(text) or text[m.end()] != "{":
        return None
    start = i = m.end()
    depth, in_str = 0, False
    while i < len(text):
        c = text[i]
        if in_str:
            if c == "\\":
                i += 1
            elif c == '"':
                in_str = False
        elif c == '"':
            in_str = True
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return start, i + 1
        i += 1
    return None


def _key_line_span(text: str, key: str) -> tuple[int, int]:
    """Offsets spanning the whole `"key": {...}` entry, including the leading key text."""
    m = re.search(r'"' + re.escape(key) + r'"\s*:\s*', text)
    assert m
    _, end = _key_value_span(text, key)
    return m.start(), end


def _attr_span(text: str) -> tuple[int, int]:
    m = re.search(r'"attributes"\s*:\s*\{', text)
    assert m, "no attributes object"
    start = m.end() - 1
    depth, i, in_str = 0, start, False
    while i < len(text):
        c = text[i]
        if in_str:
            if c == "\\":
                i += 1
            elif c == '"':
                in_str = False
        elif c == '"':
            in_str = True
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return start, i
        i += 1
    raise AssertionError("unterminated attributes object")


def canonical_blocks() -> dict[str, str]:
    """Raw text (not re-serialized) for each of the 5 keys, taken from the reference file."""
    text = REFERENCE.read_text(encoding="utf-8")
    out = {}
    for key in KEYS:
        span = _key_value_span(text, key)
        assert span, f"reference is missing {key}"
        out[key] = text[span[0]: span[1]]
        json.loads(out[key])  # must be valid JSON on its own
    return out


def is_complete(attrs: dict, key: str) -> bool:
    if key not in attrs:
        return False
    if key == "destination":
        return "enum" in attrs[key]
    if key == "destination_credentials_url":
        return "x-dagster-destination-fields" in attrs[key]
    if key in ("bucket_url", "athena_query_result_bucket"):
        return "x-dagster-visible-when" in attrs[key]
    # destination_credentials_env_var: presence is enough
    return True


def fix_file(path: Path, canon: dict[str, str]) -> list[str]:
    """Returns the list of keys fixed (added or replaced); empty if nothing to do."""
    data = json.loads(path.read_text(encoding="utf-8"))
    attrs = data.get("attributes") or {}
    if "destination" not in attrs:
        return []
    todo = [k for k in KEYS if not is_complete(attrs, k)]
    if not todo:
        return []

    text = path.read_text(encoding="utf-8")
    # Replace keys that already exist (in reverse text order so earlier offsets stay valid).
    replace, insert = [], []
    for k in todo:
        (replace if k in attrs else insert).append(k)
    spans = sorted(((_key_line_span(text, k), k) for k in replace), reverse=True)
    for (start, end), k in spans:
        key_part = re.match(r'"[^"]+"\s*:\s*', text[start:end]).group(0).split(":")[0]
        text = text[:start] + f'{key_part}: {canon[k]}' + text[end:]

    if insert:
        attr_start, attr_end = _attr_span(text)
        body = text[attr_start + 1: attr_end]
        km = re.search(r"\n([ \t]+)\"", body)
        key_indent = km.group(1) if km else "    "
        closing_indent = text[text.rfind("\n", 0, attr_end) + 1: attr_end]
        chunks = [f'{key_indent}"{k}": {canon[k]}' for k in insert]
        stripped = body.rstrip()
        sep = "," if stripped.strip() else ""
        text = (
            text[: attr_start + 1] + stripped + sep + "\n" + ",\n".join(chunks) + "\n"
            + closing_indent + text[attr_end:]
        )

    json.loads(text)  # must still be valid JSON
    path.write_text(text, encoding="utf-8")
    return todo


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fix", action="store_true")
    args = ap.parse_args()

    canon = canonical_blocks()
    fixed: dict[str, list[str]] = {}
    for p in sorted(ROOT.glob("assets/ingestion/*/schema.json")):
        if p == REFERENCE:
            continue
        data = json.loads(p.read_text(encoding="utf-8"))
        attrs = data.get("attributes") or {}
        if "destination" not in attrs:
            continue
        todo = [k for k in KEYS if not is_complete(attrs, k)]
        if not todo:
            continue
        if args.fix:
            todo = fix_file(p, canon)
        if todo:
            fixed[str(p.relative_to(ROOT))] = todo

    verb = "Fixed" if args.fix else "Would fix"
    print(f"{verb} {len(fixed)} schema.json files:")
    for path, keys in sorted(fixed.items()):
        print(f"  {path}: {', '.join(keys)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
