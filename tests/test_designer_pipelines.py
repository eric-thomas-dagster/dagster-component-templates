"""designer_templates/pipelines.json: every template has to give steps that load, with the answers its own form suggests.

`build` here does what Dagster Designer does with a template (frontend/src/lib/pipelineTemplates.ts)."""
import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

import pytest

ROOT = Path(__file__).resolve().parents[1]
FILE = json.loads((ROOT / "designer_templates" / "pipelines.json").read_text(encoding="utf-8"))
MANIFEST = {c["id"]: c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}
TYPES = {"text", "long_text", "number", "yes_no", "choice", "list", "file", "folder", "key", "connection"}
HOLE = re.compile(r"\{\{(\$?\w+)(?::(\w+))?(?:\|([^{}]*))?\}\}")


def empty(v):
    return v is None or v == "" or v == [] or v == {}


def slug(text):
    return re.sub(r"[^a-z0-9]+", "_", str(text).lower()).strip("_") or "value"


def fill(value, known):
    """A setting with its {{holes}} filled in. One that is only a hole keeps the answer's own type."""
    if isinstance(value, dict):
        if "$join" in value:
            return ",".join(map(str, fill(value["$join"], known) or []))
        if "$count" in value:
            return len(fill(value["$count"], known) or [])
        if "$each" in value:
            items = fill(value["$each"], known) or []
            made = [fill(value["make"], {**known, "item": i}) for i in items]
            return dict(zip([fill(value["key"], {**known, "item": i}) for i in items], made)) if "key" in value else made
        return {fill(k, known): fill(v, known) for k, v in value.items()}
    if isinstance(value, list):
        out = []
        for v in value:
            got = fill(v, known)
            out += got if isinstance(v, dict) and "$each" in v else [got]
        return out
    if not isinstance(value, str):
        return value

    def one(m):
        name, how, otherwise = m.groups()
        assert name in known, f"nothing is called {name}"
        got = known[name]
        if empty(got):
            return otherwise or ""
        if how == "url":
            return quote(str(got), safe="")
        if how == "id":
            return slug(got)
        if how == "folder":
            return re.sub(r"[\\/]+$", "", str(got)).replace("\\", "/")
        return got

    whole = HOLE.fullmatch(value)
    if whole:
        return one(whole)
    return HOLE.sub(lambda m: ", ".join(map(str, v)) if isinstance(v := one(m), list) else str(v), value)


def parts_of(template):
    """The template with the shared endings it uses written out."""
    form, steps = list(template["form"]), list(template["steps"])
    for use in template.get("use", []):
        part = FILE["parts"][use["part"]]
        own = {f"${k}": v for k, v in use.get("with", {}).items()}

        def put(v):
            if isinstance(v, dict):
                return {k: put(x) for k, x in v.items()}
            if isinstance(v, list):
                return [put(x) for x in v]
            m = HOLE.fullmatch(v) if isinstance(v, str) else None
            if m and m[1] in own:
                return own[m[1]]
            return re.sub(r"\{\{(\$\w+)\}\}", lambda m: str(own[m[1]]), v) if isinstance(v, str) else v
        form += part["form"]
        steps += put(part["steps"])
    return form, steps


def shown(when, answers):
    return all(answers.get(k) in (v if isinstance(v, list) else [v]) for k, v in (when or {}).items())


def build(template, given, name=None, model="openai/gpt-4o-mini", account=None):
    form, steps = parts_of(template)
    name = name or template["name"]
    fields = [f for s in form for f in s["fields"]]
    answers = {f["id"]: given.get(f["id"], fill(f.get("default"), {"name": name})) for f in fields}
    known = {"name": name}
    for f in fields:
        v = answers[f["id"]] if shown(f.get("when"), answers) else None
        if f.get("find") and isinstance(v, str):
            m = re.search(f["find"], v.strip())
            v = next((g for g in m.groups() if g), v) if m else v
        known[f["id"]] = v
    out = []
    for step in steps:
        if not shown(step.get("when"), answers):
            continue
        settings = fill(step["settings"], known)
        for f in fields:
            where, _, setting = f.get("setting", "").partition(".")
            if where == step["id"] and shown(f.get("when"), answers):
                settings[setting] = known[f["id"]]
        if step["component"] == "agentic_pipeline":
            settings["asset_name_prefix"] = name
            for s in settings["steps"]:
                s.update(account or {}, model=model)
        else:
            settings["asset_name"] = f"{name}_{step['id']}"
            if step.get("ai"):
                settings.update(account or {}, model=model)
        settings["group_name"] = name
        out.append({"id": step["id"], "component": step["component"], "attributes": {k: v for k, v in settings.items() if not empty(v)}})
    return out


def component_class(component_id):
    if component_id not in LOADED:
        path = ROOT / MANIFEST[component_id]["path"]
        spec = importlib.util.spec_from_file_location(f"for_templates_{component_id}", path / "component.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        schema = json.loads((path / "schema.json").read_text(encoding="utf-8"))["attributes"]
        LOADED[component_id] = getattr(module, MANIFEST[component_id]["component_type"].rsplit(".", 1)[-1]), schema
    return LOADED[component_id]


LOADED = {}


def ways(template):
    """The suggested answers, once for every ending the form offers."""
    form, _ = parts_of(template)
    fields = [f for s in form for f in s["fields"]]
    sample = {}
    for f in fields:
        v = f.get("example") if empty(f.get("default")) else None
        if v is None and empty(f.get("default")) and f.get("required"):
            v = {"file": "C:/files/one.csv", "folder": "C:/files"}.get(f.get("type"), "my_connection")
        if v is not None:
            sample[f["id"]] = v
    ending = next((f for f in fields if f["id"] in ("send_to", "save_to")), None)
    return [{**sample, ending["id"]: o["value"]} for o in ending["options"]] if ending else [sample]


CONNECTIONS = """type: dagster_community_components.SMTPResourceComponent
attributes: {resource_key: my_connection, host: localhost}
---
type: dagster_community_components.ServiceLoginResourceComponent
attributes: {resource_key: my_inbox, service: 'Email inbox (IMAP)', base_url: localhost, username_env_var: MAIL_USER, password_env_var: MAIL_PASSWORD}
"""


@pytest.mark.parametrize("template", FILE["templates"], ids=lambda t: t["id"])
def test_loads(template, tmp_path, monkeypatch):
    import dagster as dg
    monkeypatch.setenv("MAIL_PASSWORD", "x")
    (tmp_path / "defs" / "connections").mkdir(parents=True)
    (tmp_path / "defs" / "connections" / "defs.yaml").write_text(CONNECTIONS, encoding="utf-8")
    context = SimpleNamespace(path=tmp_path / "defs")
    form, steps = parts_of(template)
    for field in ("title", "description", "category", "needs", "name", "words", "shows"):
        assert template.get(field), field
    fields = [f for s in form for f in s["fields"]]
    ids = [f["id"] for f in fields]
    assert len(set(ids)) == len(ids) and not {"name", "item"} & set(ids)
    by_id = {s["id"]: s for s in steps}
    assert len(by_id) == len(steps)
    for f in fields:
        assert f["label"] and set(f.get("when", {})) <= set(ids), f["id"]
        assert ("setting" in f or "type" in f) and f.get("type", "text") in TYPES, f["id"]
        if "setting" in f:
            where, setting = f["setting"].split(".")
            _, schema = component_class(by_id[where]["component"])
            assert setting in schema, f["setting"]
        if f.get("find") and f.get("example"):
            assert re.search(f["find"], f["example"]), f["id"]
    for answers in ways(template):
        made = build(template, answers)
        have, needed = set(), set()
        for step in made:
            cls, schema = component_class(step["component"])
            attributes = step["attributes"]
            assert "{{" not in json.dumps(attributes), step["id"]
            unknown = set(attributes) - set(schema)
            assert not unknown, f"{step['id']}: {unknown}"
            missing = [k for k, v in schema.items() if v.get("required") is True and k not in attributes]
            assert not missing, f"{step['id']}: {missing}"
            if step["component"] == "imap_inbox_source":
                attributes = {**attributes, "resource_key": "my_inbox"}
            defs = cls(**attributes).build_defs(context)
            for a in defs.assets or []:
                if isinstance(a, dg.AssetsDefinition):
                    have |= {k.to_user_string() for k in a.keys}
                    needed |= {k.to_user_string() for k in a.dependency_keys}
        assert needed <= have, f"nothing makes {needed - have}"


def test_library_versions_are_of_components_that_are_used():
    used = {s["component"] for t in FILE["templates"] for s in t["steps"]} | {s["component"] for p in FILE["parts"].values() for s in p["steps"]}
    assert set(FILE["library"]) <= used
    assert all(re.fullmatch(r"\d+\.\d+\.\d+", v) for v in FILE["library"].values())


def test_ids_are_unique():
    assert len({t["id"] for t in FILE["templates"]}) == len(FILE["templates"])
