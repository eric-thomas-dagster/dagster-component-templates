"""dbt_docs_site: dbt is a fake executable script (a real subprocess) that writes the docs files the way
`dbt docs generate` does; publishing goes to a local fsspec folder."""
import importlib.util
import json
import pathlib
import sys

import dagster as dg
import pytest

_spec = importlib.util.spec_from_file_location("_dbt_docs_site", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

FAKE_DBT = r'''
import json, os, sys
args = sys.argv[1:]
open(os.environ["FAKE_DBT_LOG"], "w").write(json.dumps(args))
if os.environ.get("FAKE_DBT_FAIL"):
    print("Compilation Error in model orders"); sys.exit(2)
proj = args[args.index("--project-dir") + 1]
target = args[args.index("--target-path") + 1] if "--target-path" in args else "target"
target = target if os.path.isabs(target) else os.path.join(proj, target)
os.makedirs(target, exist_ok=True)
names = ["static_index.html"] if "--static" in args else ["index.html", "manifest.json", "catalog.json"]
for n in names:
    open(os.path.join(target, n), "w").write("<html>docs</html>" if n.endswith("html") else "{}")
print("Catalog written to " + target)
'''


@pytest.fixture()
def fake_dbt(tmp_path, monkeypatch):
    script = tmp_path / "fake_dbt.py"
    script.write_text(FAKE_DBT, encoding="utf-8")
    if sys.platform == "win32":
        exe = tmp_path / "dbt.cmd"
        exe.write_text(f'@"{sys.executable}" "{script}" %*\n', encoding="utf-8")
    else:
        exe = tmp_path / "dbt"
        exe.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n', encoding="utf-8")
        exe.chmod(0o755)
    log = tmp_path / "args.json"
    monkeypatch.setenv("FAKE_DBT_LOG", str(log))
    proj = tmp_path / "proj"
    proj.mkdir()
    return str(exe), proj, log


def test_generate_and_publish(fake_dbt, tmp_path):
    exe, proj, log = fake_dbt
    site = tmp_path / "site"
    comp = mod.DbtDocsSiteComponent(asset_name="dbt_docs", project_dir=str(proj), site_url=str(site),
                                    profiles_dir="/p", profile="prof", target="prod", dbt_executable=exe,
                                    public_url="https://dbt-docs.example.com")
    result = dg.materialize(comp.build_defs(None).assets)
    assert result.success
    args = json.loads(log.read_text(encoding="utf-8"))
    assert args[:4] == ["docs", "generate", "--project-dir", str(proj)]
    assert args[args.index("--profile") + 1] == "prof" and args[args.index("--target") + 1] == "prod"
    assert sorted(p.name for p in site.iterdir()) == ["catalog.json", "index.html", "manifest.json"]
    md = result.asset_materializations_for_node("dbt_docs")[0].metadata
    assert md["docs_url"].value == "https://dbt-docs.example.com"
    assert "Catalog written" in md["dbt_log_tail"].value


def test_static_publishes_single_index(fake_dbt, tmp_path):
    exe, proj, _ = fake_dbt
    site = tmp_path / "site"
    comp = mod.DbtDocsSiteComponent(asset_name="d", project_dir=str(proj), site_url=str(site), static=True,
                                    target_path="docs_target", dbt_executable=exe)
    assert dg.materialize(comp.build_defs(None).assets).success
    assert [p.name for p in site.iterdir()] == ["index.html"]
    md_url = dg.materialize(comp.build_defs(None).assets).asset_materializations_for_node("d")[0].metadata["docs_url"]
    assert md_url.value.endswith("site/index.html")


def test_dbt_failure_fails_asset_and_uploads_nothing(fake_dbt, tmp_path, monkeypatch):
    exe, proj, _ = fake_dbt
    monkeypatch.setenv("FAKE_DBT_FAIL", "1")
    site = tmp_path / "site"
    comp = mod.DbtDocsSiteComponent(asset_name="d", project_dir=str(proj), site_url=str(site), dbt_executable=exe)
    result = dg.materialize(comp.build_defs(None).assets, raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "exited with code 2" in failure.event_specific_data.error.message
    assert not site.exists()


def test_missing_dbt_executable(tmp_path):
    comp = mod.DbtDocsSiteComponent(asset_name="d", project_dir=str(tmp_path), site_url=str(tmp_path / "s"),
                                    dbt_executable="no-such-dbt-binary-xyz")
    result = dg.materialize(comp.build_defs(None).assets, raise_on_error=False)
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "pip install dbt-core" in failure.event_specific_data.error.message


def test_publish_requires_all_files(tmp_path):
    (tmp_path / "index.html").write_text("x", encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="catalog.json"):
        mod.publish_dbt_docs(str(tmp_path), str(tmp_path / "s"))
    assert not (tmp_path / "s").exists()
