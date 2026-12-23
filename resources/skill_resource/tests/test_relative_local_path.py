"""A relative local_path resolves against the component's defs folder, not the process's working directory."""
import importlib.util
import pathlib
import types

_PY = pathlib.Path(__file__).resolve().parent.parent / "component.py"
_spec = importlib.util.spec_from_file_location("skill_resource_relpath_test", _PY)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)


def test_relative_local_path_resolves_against_defs_folder(tmp_path, monkeypatch):
    defs = tmp_path / "defs" / "skills"
    skill = defs / "dagster-expert"
    skill.mkdir(parents=True)
    (skill / "SKILL.md").write_text("---\nname: dagster-expert\ndescription: Dagster help\n---\nBody\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)  # cwd is NOT the defs folder
    comp = _mod.SkillResourceComponent(resource_key="dagster_expert", local_path="dagster-expert")
    defs_obj = comp.build_defs(types.SimpleNamespace(path=defs))
    res = defs_obj.resources["dagster_expert"]
    assert res.local_path == str(skill.resolve())
    assert res.name == "dagster-expert"
