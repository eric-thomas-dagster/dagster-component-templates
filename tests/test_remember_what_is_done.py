"""What keeps a folder that is watched cheap and complete: files are found whatever their date, and rows are asked about once."""
import importlib.util
import json
import os
import sys
import types
from pathlib import Path

import dagster as dg
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def load(path):
    spec = importlib.util.spec_from_file_location("remember_" + Path(path).name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_a_file_with_an_old_date_is_found(tmp_path):
    def put(name, when):
        (tmp_path / name).write_text("x", encoding="utf-8")
        os.utime(tmp_path / name, (when, when))

    def sensor(track):
        made = load("sensors/filesystem_monitor").FilesystemMonitorSensorComponent(
            sensor_name="s", directory_path=str(tmp_path), job_name="j", batch_into_one_run=True, track_each_file=track)
        return made.build_defs(None).sensors[0]

    with dg.DagsterInstance.ephemeral() as instance:
        def check(track, cursor):
            ctx = dg.build_sensor_context(instance=instance, cursor=cursor)
            tick = sensor(track)(ctx)
            return len(tick.run_requests or []), tick.cursor or ctx.cursor
        put("new.txt", 2_000)
        n, plain = check(False, None)
        assert (n, plain) == (1, "2000.0")
        put("old.txt", 1_000)
        assert check(False, plain)[0] == 0  # as it always was
        n, cursor = check(True, plain)  # switching over: what the number covers counts as done
        assert n == 0
        put("older.txt", 500)
        n, cursor = check(True, cursor)
        assert n == 1 and len(json.loads(cursor)) == 3
        assert check(True, cursor)[0] == 0
        put("older.txt", 600)
        n, cursor = check(True, cursor)
        assert n == 1
        os.remove(tmp_path / "older.txt")
        n, cursor = check(True, cursor)
        assert n == 0 and len(json.loads(cursor)) == 2
        put("older.txt", 700)
        assert check(True, cursor)[0] == 1


def test_a_row_is_asked_about_once(tmp_path, monkeypatch):
    asked = []

    def completion(messages, **_):
        asked.append(messages[1]["content"])
        if "bad" in messages[1]["content"]:
            raise ValueError("no")
        message = types.SimpleNamespace(content=json.dumps({"kind": "K " + messages[1]["content"]}))
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=message)])

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(completion=completion))
    monkeypatch.setenv("OPENAI_API_KEY", "x")
    module = load("assets/ai/data_enricher")
    cls = next(v for v in vars(module).values() if isinstance(v, type) and v.__module__ == module.__name__ and hasattr(v, "build_defs"))
    store = tmp_path / "answers" / "a.json"

    def run(rows, **more):
        enricher = cls(**{"asset_name": "out", "upstream_asset_key": "src", "model": "openai/x", "on_error": "leave_empty",
                          "enrichment_fields": {"kind": "what"}, "remember_answers_in": str(store), **more})
        src = dg.asset(name="src")(lambda: pd.DataFrame({"t": rows}))
        asked.clear()
        result = dg.materialize([src, *enricher.build_defs(None).assets], instance=dg.DagsterInstance.ephemeral())
        return list(result.output_for_node("out")["kind"]), len(asked)

    assert run(["a", "b"]) == (["K t: a", "K t: b"], 2)
    assert run(["b", "c"]) == (["K t: b", "K t: c"], 1)
    assert run(["a", "bad"])[1] == 1
    assert run(["a", "bad"])[1] == 1  # a row that failed is tried again
    assert run(["a"], enrichment_fields={"kind": "something else"})[1] == 1
    store.write_text("not json", encoding="utf-8")
    assert run(["a"])[1] == 1
    assert run(["a"], remember_answers_in=None)[1] == 1


def test_files_with_brackets_in_their_names_are_read(tmp_path):
    (tmp_path / "in").mkdir()
    for name in ("one [1].txt", "two.txt"):
        (tmp_path / "in" / name).write_text(name, encoding="utf-8")
    cls = load("assets/source/file_lister").FileListerComponent

    def listed(path):
        made = cls(asset_name="files", path=path, download_dir=str(tmp_path / "copies")).build_defs(None).assets
        found = dg.materialize(made, instance=dg.DagsterInstance.ephemeral()).output_for_node("files")
        return [Path(p).read_text(encoding="utf-8") for p in found["local_path"]]

    assert sorted(listed(f"{tmp_path}/in/*.txt")) == ["one [1].txt", "two.txt"]
    assert listed(f"{tmp_path}/in/one [1].txt") == ["one [1].txt"]
