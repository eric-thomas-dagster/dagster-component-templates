"""Add `x-dagster-visible-when` to settings whose description says they only count for one value of another setting.

Only the wordings that rule out every other value are used: "mode='x': ...", "mode='x' only ...", "Only used when mode='x'"
and "(when mode='x')". "Required when mode='x'" isn't one: the setting may still count otherwise, and a form drops hidden values.
Run it with component folders to change only those, or with none for the whole library. `--check` lists what is missing.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RULE = "x-dagster-visible-when"
SET = r"[`'\"]?(\w+)[`'\"]?\s*={1,2}\s*['\"`]+(\w+)['\"`]+"
ONLY = [
    re.compile(rf"^{SET}\s*:"),
    re.compile(rf"^{SET}\s+only\b"),
    re.compile(rf"^For {SET}\s+only\b"),
    re.compile(rf"^(?:Only (?:used|meaningful|relevant) (?:when|with|for)|Only affects) {SET}\s*[.:]"),
    re.compile(rf"^Name for DynamicPartitionsDefinition \(when {SET}"),
]


def rule_for(name, field, siblings):
    """The rule a field's own description gives, or None when it doesn't rule the other values out."""
    text = field.get("description") or ""
    if RULE in field or field.get("required"):
        return None
    hit = next((m for p in ONLY if (m := p.search(text))), None)
    if hit is None or hit[1] == name:
        return None
    trigger, value = hit[1], hit[2]
    choices = [str(v) for v in (siblings.get(trigger) or {}).get("enum") or []]
    # A second value of the same setting further on means it counts there too.
    others = set(re.findall(rf"{trigger}[`'\"]?\s*={{1,2}}\s*['\"`]+(\w+)", text)) - {value}
    also = any(re.search(rf"['\"`]{re.escape(c)}['\"`]", text) for c in choices if c != value)
    if value not in choices or others or also:
        return None
    return {"field": trigger, "values": [value]}


def missing(schema):
    fields = schema.get("attributes") or {}
    found = {n: rule_for(n, f, fields) for n, f in fields.items() if isinstance(f, dict)}
    return {n: r for n, r in found.items() if r}


def insert(raw, name, rule):
    """Adds the rule as the setting's first key and leaves the rest of the file as it is written."""
    start = raw.index('"attributes"')
    indent = re.search(r'\{\r?\n([ \t]+)"', raw[start:])[1]
    at = re.compile(rf'^{indent}"{re.escape(name)}":\s*\{{(\r?\n)([ \t]+)', re.M).search(raw, start)
    return raw[:at.end()] + f'"{RULE}": {json.dumps(rule)},{at[1]}{at[2]}' + raw[at.end():]


def main(argv):
    check = "--check" in argv
    named = [ROOT / a / "schema.json" for a in argv if not a.startswith("-")]
    left = 0
    for path in named or sorted(ROOT.glob("*/**/schema.json")):
        raw = path.read_bytes().decode("utf-8")
        schema = json.loads(raw)
        rules = missing(schema) if isinstance(schema, dict) else {}
        if not rules:
            continue
        left += len(rules)
        print(path.relative_to(ROOT).as_posix(), ", ".join(f"{n} ({r['field']}={r['values'][0]})" for n, r in rules.items()))
        if check:
            continue
        for n, r in rules.items():
            raw = insert(raw, n, r)
        assert not missing(json.loads(raw)), path
        path.write_bytes(raw.encode("utf-8"))
    print(f"{left} setting(s) {'without a rule' if check else 'changed'}")
    return 1 if check and left else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
