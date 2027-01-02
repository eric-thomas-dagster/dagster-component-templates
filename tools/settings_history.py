"""settings_history.json: the version each setting of each component came in with, and which settings a component requires.

Two things use it. A project that runs an older version can be told (or given) the version a setting needs, instead of failing on
a setting it doesn't know. And tests/test_old_projects_keep_working.py holds every new version to it: a setting, once released,
is accepted for good.

After adding a component or a setting (generate_manifest.py does it too):

    python tools/settings_history.py

Starting over, from what each release has (needs the release tags):

    python tools/settings_history.py --from-tags
"""
from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PATH = ROOT / "settings_history.json"
FIRST = "0.10.226"  # the oldest version that can still be installed
FILES = ("schema.json", "component.py")
SAYS = ("The version each component's settings came in with. Settings without a version are as old as 'since_the_start'. 'required' is "
        "what had to be filled in when it was released: a later version may not ask for more. Written by tools/settings_history.py.")


def number(version: str) -> tuple[int, ...]:
    return tuple(int(n) for n in re.findall(r"\d+", version))


def next_version() -> str:
    """What is added now goes out with the release after the one pyproject.toml names."""
    now = re.search(r'(?m)^version = "([^"]+)"', (ROOT / "pyproject.toml").read_text(encoding="utf-8"))[1]
    *front, last = now.split(".")
    return ".".join([*front, str(int(last) + 1)])


def added(history: dict, fields: dict[str, list[str]], required: dict[str, list[str]], version: str) -> dict:
    """The history with the components and settings it doesn't have yet, as new in `version`. Nothing is ever taken out."""
    start = history.get("since_the_start") or version
    components = {k: {**v, "settings": dict(v["settings"])} for k, v in (history.get("components") or {}).items()}
    for name, settings in fields.items():
        new = name not in components
        entry = components.setdefault(name, {"settings": {}, "required": []})
        if new:
            if version != start:
                entry["since"] = version
            entry["required"] = sorted(required.get(name) or [])
        else:  # asking for less is fine, and stays so
            entry["required"] = sorted(set(entry["required"]) & set(required.get(name) or []))
        for s in settings:
            entry["settings"].setdefault(s, None if version in (start, entry.get("since")) else version)
    return {"description": SAYS, "since_the_start": start,
            "components": {k: {**({"since": v["since"]} if v.get("since") else {}), "required": v["required"],
                               "settings": dict(sorted(v["settings"].items()))} for k, v in sorted(components.items())}}


def written(history: dict) -> str:
    """One line for each component, so that two changes to different ones don't get in each other's way."""
    rows = ",\n".join(f"{json.dumps(k)}:{json.dumps(v, separators=(',', ':'))}" for k, v in history["components"].items())
    return f'{{"description":{json.dumps(history["description"])},\n"since_the_start":{json.dumps(history["since_the_start"])},\n"components":{{\n{rows}\n}}}}\n'


def declared(source: str) -> dict[str, bool]:
    """What a component.py reads, by the name a project writes it with, and whether it has to be there."""
    try:
        classes = [n for n in ast.parse(source).body if isinstance(n, ast.ClassDef) and n.name.endswith("Component")]
    except SyntaxError:
        return {}
    out: dict[str, bool] = {}
    for field in (n for c in classes for n in c.body if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)):
        if field.target.id.startswith("_") or field.target.id == "model_config" or "ClassVar" in ast.unparse(field.annotation):
            continue
        given, name = field.value, field.target.id
        needed = given is None
        if isinstance(given, ast.Call):
            said = {k.arg: k.value for k in given.keywords}
            # Of several names only the first is one: Dagster's own check of a project (dg check yaml) turns down the others.
            name = next((n.value for k in ("alias", "validation_alias") if k in said for n in ast.walk(said[k])
                         if isinstance(n, ast.Constant) and isinstance(n.value, str)), name)
            if ast.unparse(given.func).split(".")[-1] == "Field":
                needed = "default" not in said and "default_factory" not in said and (not given.args or ast.unparse(given.args[0]) == "...")
        out[name] = needed
    return out


def settings_of(schema: str, source: str) -> tuple[list[str], list[str]]:
    """All settings a component has, those its form doesn't offer included, and the ones it can't do without."""
    try:
        attributes = json.loads(schema).get("attributes") or {}
    except ValueError:
        attributes = {}
    read = declared(source)
    needed = {k: isinstance(v, dict) and v.get("required") is True for k, v in attributes.items()} | read
    return list(needed), [k for k, v in needed.items() if v]


def now() -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    fields, required = {}, {}
    for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]:
        texts = [(ROOT / c["path"] / f).read_text(encoding="utf-8") if (ROOT / c["path"] / f).exists() else "" for f in FILES]
        if any(texts):
            fields[c["id"]], required[c["id"]] = settings_of(*texts)
    return fields, required


def brought_up_to_date() -> str:
    before = json.loads(PATH.read_text(encoding="utf-8")) if PATH.exists() else {}
    return written(added(before, *now(), next_version()))


def _git(*a: str, given: str | None = None) -> bytes:
    return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, input=given.encode() if given else None, check=True).stdout


def from_tags() -> dict:
    tags = [t for t in sorted(_git("tag", "--list", "v*").decode().split(), key=number) if number(t) >= number(FIRST)]
    trees: dict[str, dict[str, dict[str, str]]] = {}
    for t in tags:
        tree = trees[t] = {}
        for sha, name, file in re.findall(r"(?m)^\d+ blob ([0-9a-f]+)\t\S+/([^/\s]+)/(schema\.json|component\.py)$", _git("ls-tree", "-r", t).decode()):
            tree.setdefault(name, {})[file] = sha
    blobs = sorted({sha for tree in trees.values() for files in tree.values() for sha in files.values()})
    out, text, at = _git("cat-file", "--batch", given="\n".join(blobs) + "\n"), {"": ""}, 0
    for _ in blobs:
        end = out.index(b"\n", at)
        sha, _kind, size = out[at:end].decode().split()
        text[sha] = out[end + 1:end + 1 + int(size)].decode("utf-8", "replace")
        at = end + 2 + int(size)
    ours = {c["id"] for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}
    known: dict[tuple, tuple] = {}
    history: dict = {}
    for tag in tags:
        fields, required = {}, {}
        for name, files in trees[tag].items():
            if name in ours:
                key = tuple(files.get(f, "") for f in FILES)
                if key not in known:
                    known[key] = settings_of(*(text[sha] for sha in key))
                fields[name], required[name] = known[key]
        history = added(history, fields, required, tag.lstrip("v"))
    return history


if __name__ == "__main__":
    if sys.argv[1:] not in ([], ["--from-tags"]):
        sys.exit(__doc__)
    text = written(from_tags()) if sys.argv[1:] else brought_up_to_date()
    with open(PATH, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    found = json.loads(text)["components"]
    print(f"{PATH.name}: {len(found)} components, {sum(len(c['settings']) for c in found.values())} settings")
