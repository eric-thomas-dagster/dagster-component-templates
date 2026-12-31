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
TYPES = {"text", "long_text", "number", "yes_no", "choice", "list", "file", "folder", "key", "connection", "accounts", "one_way"}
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
        if step.get("last"):  # only when everything before it worked
            settings["deps"] = assets_of(out, name)
        out.append({"id": step["id"], "component": step["component"], "attributes": {k: v for k, v in settings.items() if not empty(v)}})
    watch = template.get("watch")
    if watch and "each" in watch and shown(watch.get("when"), answers):
        # One run for each file: every step is about that file only.
        where, _, setting = watch["each"].partition(".")
        for step in out:
            step["attributes"].update(partition_type="dynamic", dynamic_partition_name=f"{name}_files")
            if step["id"] == where:
                step["attributes"][setting] = fill(watch["folder"], known).rstrip("/\\") + "/{partition_key}"
    return out


def assets_of(steps, name):
    return [f"{name}_digest" if s["component"] == "agentic_pipeline" else s["attributes"]["asset_name"] for s in steps]


def watcher(template, given, name, steps):
    """What runs the steps when a file arrives in a folder, or a file changes."""
    watch, known = template["watch"], {"name": name, **given}
    if "file" in watch:
        folder, _, file = str(fill(watch["file"], known)).replace("\\", "/").rpartition("/")
        files = f"^{re.escape(file)}$"
    else:
        folder, files = fill(watch["folder"], known), watch["files"]
    each = {"partition_mode": "dynamic_partition", "partition_key_template": "{file_name}", "dynamic_partitions_name": f"{name}_files"}
    return [
        {"component": "asset_job", "attributes": {"job_name": f"{name}_job", "asset_keys": assets_of(steps, name)}},
        {"component": "filesystem_monitor", "attributes": {
            "sensor_name": f"{name}_new_files", "directory_path": folder or ".", "file_pattern": files, "job_name": f"{name}_job",
            "minimum_interval_seconds": 30, "min_age_seconds": 5, "track_each_file": True, "recursive": bool(watch.get("recursive")),
            **(each if "each" in watch else {"batch_into_one_run": True}),
        }},
    ]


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
    """The suggested answers, once for every ending the form offers, and once for every app the rows can come from."""
    form, _ = parts_of(template)
    fields = [f for s in form for f in s["fields"]]
    sample = {}
    for f in fields:
        v = f.get("example") if empty(f.get("default")) else None
        if v is None and empty(f.get("default")) and f.get("required"):
            v = {"file": "C:/files/one.csv", "folder": "C:/files", "accounts": ["home_account", "work_account"]}.get(f.get("type"), "my_connection")
        if v is not None:
            sample[f["id"]] = v
    ending = next((f for f in fields if f["id"] in ("send_to", "save_to", "put_online")), None)
    app = next((f for f in fields if f["id"] == "app"), None)
    apps = [{**sample, "app": o["value"]} for o in app["options"]] if app else []
    one_way = [{**sample, f["id"]: [sample[f["of"]][0]]} for f in fields if f.get("type") == "one_way"]
    return one_way + ([{**sample, ending["id"]: o["value"]} for o in ending["options"]] if ending else [] if apps else [sample]) + apps


CONNECTIONS = """type: dagster_community_components.SMTPResourceComponent
attributes: {resource_key: my_connection, host: localhost}
---
type: dagster_community_components.ServiceLoginResourceComponent
attributes: {resource_key: my_inbox, service: 'Email inbox (IMAP)', base_url: localhost, username_env_var: MAIL_USER, password_env_var: MAIL_PASSWORD}
"""


def saved_connection(component_id, wanted, project):
    """A connection of the kind this component takes, with every detail that kind has."""
    kind = wanted["x-dagster-resource-type"][0]
    made = next(c for c in MANIFEST.values() if c["component_type"].endswith(f".{kind}Component"))
    fields = json.loads((ROOT / made["path"] / "schema.json").read_text(encoding="utf-8"))["attributes"]
    key = f"{component_id}_connection"
    given = {k: "MY_KEY" if k.endswith("_env_var") else "https://acme.test" if "url" in k else "acme"
             for k, v in fields.items() if v.get("type") == "string" and not v.get("enum") and (k.endswith("_env_var") or v.get("default") is None)}
    given.update({"service": wanted["x-dagster-resource-service"]} if "x-dagster-resource-service" in wanted else {}, resource_key=key)
    folder = project / key
    folder.mkdir(exist_ok=True)
    (folder / "defs.yaml").write_text(json.dumps({"type": made["component_type"], "attributes": given}), encoding="utf-8")
    return key


@pytest.mark.parametrize("template", FILE["templates"], ids=lambda t: t["id"])
def test_loads(template, tmp_path, monkeypatch):
    import dagster as dg
    from dagster.components.resolved.context import ResolutionContext
    monkeypatch.setenv("MAIL_PASSWORD", "x")
    monkeypatch.setenv("MY_KEY", "x")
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
            if step["component"].endswith("_ingestion") and "resource_key" in attributes:
                attributes["resource_key"] = saved_connection(step["component"], schema["resource_key"], context.path)
            if step["component"] == "imap_inbox_source":
                attributes = {**attributes, "resource_key": "my_inbox"}
            # In a project's file, text like True, 1 or "a phrase" is read as a value.
            read = ResolutionContext.default().resolve_value(attributes)
            if step["component"] == "pandas_pipeline":
                assert read["steps"] == attributes["steps"], step["id"]
            attributes = read
            defs = cls(**attributes).build_defs(context)
            for a in defs.assets or []:
                if isinstance(a, dg.AssetsDefinition):
                    have |= {k.to_user_string() for k in a.keys}
                    needed |= {k.to_user_string() for k in a.dependency_keys}
        assert needed <= have, f"nothing makes {needed - have}"


@pytest.mark.parametrize("template", [t for t in FILE["templates"] if "watch" in t], ids=lambda t: t["id"])
def test_a_new_file_starts_it(template, tmp_path):
    """The real sensor finds the file, also one with an old date, and its job loads with the steps of the template."""
    import os

    import dagster as dg
    watch = template["watch"]
    answers = {**ways(template)[0], **{k: v for k, v in watch.get("when", {}).items()}}
    folder = tmp_path / "in"
    folder.mkdir()
    file = folder / ("one [1]." + ("mp4" if "mp4" in watch.get("files", "") and "mp3" not in watch["files"] else "mp3" if "mp3" in watch.get("files", "") else next(k for k in ("csv", "pdf", "png") if k in watch.get("files", "csv") or watch.get("files") == ".*")))
    asked = HOLE.fullmatch(watch.get("file") or watch["folder"])[1]
    answers[asked] = str(file if "file" in watch else folder)
    steps = build(template, answers, name="mine")
    context = SimpleNamespace(path=tmp_path)
    made = []
    for step in steps + watcher(template, answers, "mine", steps):
        cls, schema = component_class(step["component"])
        assert set(step["attributes"]) <= set(schema), step["component"]
        made.append(cls(**step["attributes"]).build_defs(context))
    defs = dg.Definitions.merge(*made, dg.Definitions(resources={"my_connection": object()}))
    sensor, job = defs.resolve_sensor_def("mine_new_files"), defs.resolve_job_def("mine_job")
    with dg.DagsterInstance.ephemeral() as instance:
        def check(cursor):
            tick = sensor(dg.build_sensor_context(instance=instance, cursor=cursor, definitions=defs))
            return tick, [r.partition_key for r in tick.run_requests or []]
        assert check(None)[1] == []
        file.write_text("x", encoding="utf-8")
        os.utime(file, (1_600_000_000, 1_600_000_000))
        tick, found = check("{}")
        assert found == [file.name if "each" in watch else None]
        assert check(tick.cursor)[1] == []
        assert bool(job.partitions_def) == ("each" in watch)


@pytest.mark.parametrize("works", [True, False])
def test_a_file_is_moved_only_when_it_is_done(works, tmp_path):
    import dagster as dg
    template = next(t for t in FILE["templates"] if t["id"] == "podcast_notes")
    (tmp_path / "a [1].mp3").write_text("x", encoding="utf-8")
    *before, move = build(template, {**ways(template)[0], "listen_to": "folder", "folder": str(tmp_path), "when_done": "move"}, name="mine")
    parts = dg.DynamicPartitionsDefinition(name="mine_files")

    def stand_in(key, last):
        @dg.asset(name=key, partitions_def=parts)
        def made():
            if last and not works:
                raise ValueError("no")
        return made
    made = [stand_in(k, k == "mine_message") for k in assets_of(before, "mine")]
    cls, _ = component_class(move["component"])
    with dg.DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions("mine_files", ["a [1].mp3"])
        dg.materialize([*made, *cls(**move["attributes"]).build_defs(None).assets], partition_key="a [1].mp3", instance=instance, raise_on_error=False)
    assert (tmp_path / "done" / "a [1].mp3").exists() == works
    assert (tmp_path / "a [1].mp3").exists() != works


def test_library_versions_are_of_components_that_are_used():
    used = {"asset_job", "filesystem_monitor"} | {s["component"] for t in FILE["templates"] for s in t["steps"]} | {s["component"] for p in FILE["parts"].values() for s in p["steps"]}
    assert set(FILE["library"]) <= used
    assert all(re.fullmatch(r"\d+\.\d+\.\d+", v) for v in FILE["library"].values())


def test_ids_are_unique():
    assert len({t["id"] for t in FILE["templates"]}) == len(FILE["templates"])


def test_the_email_layout_fits_the_step():
    schema = json.loads((ROOT / "assets/sinks/smtp_send_asset/schema.json").read_text(encoding="utf-8"))["attributes"]
    for key, part in FILE["parts"].items():
        if any(s["component"] == "smtp_send_asset" for s in part["steps"]):
            assert set(part["email_layout"]["settings"]) <= set(schema), key


def test_the_slack_layout_fits_the_step_and_its_words_are_there():
    schema = json.loads((ROOT / "assets/sinks/slack_message_send/schema.json").read_text(encoding="utf-8"))["attributes"]
    for key, part in FILE["parts"].items():
        if not any(s["component"] == "slack_message_send" for s in part["steps"]):
            continue
        assert set(part["slack_layout"]["settings"]) <= set(schema), key
        texts = {t["id"]: json.dumps(t["steps"], ensure_ascii=False) for t in FILE["templates"] if any(u["part"] == key for u in t.get("use", []))}
        for said, instead in part["slack_layout"]["words"].items():
            said, instead = (json.dumps(x, ensure_ascii=False)[1:-1] for x in (said, instead))
            assert any(said in text for text in texts.values()), f"no template says this any more: {said[:80]}"
            texts = {t: text.replace(said, instead) for t, text in texts.items()}
        for t, text in texts.items():
            assert "without Markdown" not in text, t
