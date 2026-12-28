"""local_path mode is exercised for real (plain filesystem I/O, no mocking needed). git_url
mode mocks only the `git clone` subprocess call -- the one external-process boundary."""
import pytest

from .conftest import SAMPLE_SKILL_MD


def _write_local_skill(tmp_path, content=SAMPLE_SKILL_MD, dirname="pdf-report"):
    skill_dir = tmp_path / dirname
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(content, encoding="utf-8")
    return str(skill_dir)


def test_requires_exactly_one_source_when_neither_set(mod):
    with pytest.raises(ValueError, match="exactly one of"):
        mod.SkillResourceComponent(resource_key="skill")


def test_requires_exactly_one_source_when_both_set(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    with pytest.raises(ValueError, match="exactly one of"):
        mod.SkillResourceComponent(resource_key="skill", git_url="https://example.com/x.git", local_path=local_path)


def test_name_and_description_resolved_from_front_matter(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    defs = component.build_defs(None)
    resource = defs.resources["pdf_skill"]
    assert resource.describe() == {
        "key": "pdf_skill", "name": "pdf-report", "description": "Generate a formatted PDF report from a DataFrame.",
        "runnable_here": True,
    }


def test_deprecated_description_logs_a_warning(mod, tmp_path, caplog):
    local_path = _write_local_skill(
        tmp_path, content=SAMPLE_SKILL_MD.replace(
            "Generate a formatted PDF report from a DataFrame.",
            "Deprecated -- carries no guidance, use the real skill instead.",
        ),
    )
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    with caplog.at_level("WARNING", logger="skill_resource"):
        component.build_defs(None)
    assert any("deprecated" in r.getMessage().lower() for r in caplog.records)


def test_explicit_name_and_description_override_front_matter(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    component = mod.SkillResourceComponent(
        resource_key="pdf_skill", local_path=local_path, name="custom-name", description="custom description",
    )
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.name == "custom-name"
    assert resource.description == "custom description"


def test_load_returns_full_text_and_bundled_file_list(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "pdf-report" / "reference.md").write_text("extra reference material", encoding="utf-8")
    (tmp_path / "pdf-report" / "scripts").mkdir()
    (tmp_path / "pdf-report" / "scripts" / "render.py").write_text("print('hi')", encoding="utf-8")

    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    resource = component.build_defs(None).resources["pdf_skill"]
    loaded = resource.load()
    assert "## Instructions" in loaded["content"]
    assert set(loaded["files"]) == {"reference.md", "scripts/render.py"}


def test_read_file_returns_bundled_file_content(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "pdf-report" / "reference.md").write_text("extra reference material", encoding="utf-8")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.read_file("reference.md") == "extra reference material"


def test_read_file_rejects_path_escaping_the_folder(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "secret.txt").write_text("nope", encoding="utf-8")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    resource = component.build_defs(None).resources["pdf_skill"]
    with pytest.raises(ValueError, match="escapes the skill folder"):
        resource.read_file("../secret.txt")


def test_missing_skill_md_fails_at_load_naming_the_path(mod, tmp_path):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    component = mod.SkillResourceComponent(resource_key="broken_skill", local_path=str(empty_dir))
    with pytest.raises(ValueError, match=str(empty_dir)):
        component.build_defs(None)


def test_no_description_anywhere_fails_at_load(mod, tmp_path):
    local_path = _write_local_skill(tmp_path, content="---\nname: pdf-report\n---\nbody only")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    with pytest.raises(ValueError, match="no `description`"):
        component.build_defs(None)


def test_git_clone_invoked_with_depth_1_and_ref(mod, monkeypatch):
    """Mocks only subprocess.run (the one external-process boundary) -- the fake `git clone`
    writes the skill dir for real into the dir git_clone was asked to target, so the rest of
    the real Path/file-reading logic runs unmodified."""
    import subprocess as real_subprocess
    from pathlib import Path

    calls = []

    class _FakeResult:
        returncode = 0
        stderr = ""

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        dest = Path(cmd[-1])
        (dest / "skills" / "pdf-report").mkdir(parents=True)
        (dest / "skills" / "pdf-report" / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
        return _FakeResult()

    monkeypatch.setattr(real_subprocess, "run", fake_run)

    component = mod.SkillResourceComponent(
        resource_key="pdf_skill", git_url="https://example.com/skills-unique-1.git", git_path="skills/pdf-report", git_ref="v2",
    )
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.name == "pdf-report"
    assert any("--depth" in c and "1" in c for c in calls)
    assert any("v2" in c for c in calls)


def test_git_checkout_is_cached_across_components_for_same_url_and_ref(mod, monkeypatch):
    import subprocess as real_subprocess
    from pathlib import Path

    calls = []

    class _FakeResult:
        returncode = 0
        stderr = ""

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        dest = Path(cmd[-1])
        (dest / "pdf-report").mkdir(parents=True)
        (dest / "pdf-report" / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
        return _FakeResult()

    monkeypatch.setattr(real_subprocess, "run", fake_run)

    url = "https://example.com/skills-unique-2.git"
    mod.SkillResourceComponent(resource_key="a", git_url=url, git_path="pdf-report", git_ref="main").build_defs(None)
    mod.SkillResourceComponent(resource_key="b", git_url=url, git_path="pdf-report", git_ref="main").build_defs(None)
    assert len(calls) == 1


def test_git_token_env_var_sent_as_auth_header(mod, monkeypatch):
    import subprocess as real_subprocess
    from pathlib import Path

    calls = []

    class _FakeResult:
        returncode = 0
        stderr = ""

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        dest = Path(cmd[-1])
        dest.mkdir(parents=True)
        (dest / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
        return _FakeResult()

    monkeypatch.setattr(real_subprocess, "run", fake_run)
    monkeypatch.setenv("MY_GIT_TOKEN", "secret-token")

    component = mod.SkillResourceComponent(
        resource_key="pdf_skill", git_url="https://example.com/skills-unique-3.git", git_ref="main",
        git_token_env_var="MY_GIT_TOKEN",
    )
    component.build_defs(None)
    assert any("secret-token" in c for c in calls[0])


def test_unreachable_git_source_fails_clearly(mod, monkeypatch):
    import subprocess as real_subprocess

    class _FakeResult:
        returncode = 128
        stderr = "fatal: repository not found"

    monkeypatch.setattr(real_subprocess, "run", lambda cmd, **kwargs: _FakeResult())

    component = mod.SkillResourceComponent(resource_key="broken_skill", git_url="https://example.com/nope-unique.git")
    with pytest.raises(RuntimeError, match="git clone"):
        component.build_defs(None)


# --- describe(): runnable_here / needs_code_execution classification -------------------

def test_describe_flags_a_bundled_script_as_needing_code_execution(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "pdf-report" / "scripts").mkdir()
    (tmp_path / "pdf-report" / "scripts" / "render.py").write_text("print('hi')", encoding="utf-8")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result["runnable_here"] is False
    assert result["needs_code_execution"] is True
    assert result["code_execution_files"] == ["scripts/render.py"]


def test_describe_flags_a_top_level_py_file_even_outside_scripts_dir(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "pdf-report" / "helper.py").write_text("print('hi')", encoding="utf-8")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result["needs_code_execution"] is True
    assert result["code_execution_files"] == ["helper.py"]


def test_describe_is_runnable_here_with_only_markdown_bundled_files(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "pdf-report" / "reference.md").write_text("extra reference material", encoding="utf-8")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result == {
        "key": "pdf_skill", "name": "pdf-report", "description": "Generate a formatted PDF report from a DataFrame.",
        "runnable_here": True,
    }


def test_describe_flags_skill_md_text_that_tells_the_model_to_run_a_script(mod, tmp_path):
    content = (
        "---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\n"
        "## Instructions\n\nRun the python script to render the report.\n"
    )
    local_path = _write_local_skill(tmp_path, content=content)
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result["needs_code_execution"] is True
    assert result["code_execution_files"] == []


# --- skill_kind: explicit override, skips the heuristic entirely -----------------------

def test_skill_kind_markdown_overrides_a_heuristic_that_would_say_code_execution(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    (tmp_path / "pdf-report" / "scripts").mkdir()
    (tmp_path / "pdf-report" / "scripts" / "render.py").write_text("print('hi')", encoding="utf-8")
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path, skill_kind="markdown")
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result["runnable_here"] is True
    assert "needs_code_execution" not in result


def test_skill_kind_code_execution_overrides_a_heuristic_that_would_say_markdown(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)  # no scripts, no run-hint text -- heuristic alone would say runnable_here
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path, skill_kind="code_execution")
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result["runnable_here"] is False
    assert result["needs_code_execution"] is True
    assert result["code_execution_files"] == []  # directory deliberately not walked when skill_kind is set


def test_skill_kind_unset_falls_back_to_the_heuristic(mod, tmp_path):
    local_path = _write_local_skill(tmp_path)
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path)
    result = component.build_defs(None).resources["pdf_skill"].describe()
    assert result["runnable_here"] is True


def test_skill_kind_rejected_with_mode_collection(mod, tmp_path):
    collection_root = tmp_path / "skills"
    collection_root.mkdir()
    _write_local_skill(collection_root, dirname="pdf-report")
    with pytest.raises(ValueError, match="mode='collection'"):
        mod.SkillResourceComponent(mode="collection", local_path=str(collection_root), skill_kind="markdown")


# --- publish_as_custom_skill: upload to Anthropic's Skills API, idempotent by content hash --------

def test_publish_as_custom_skill_uploads_and_exposes_skill_id(mod, monkeypatch, tmp_path):
    content = "---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nbody\n"
    local_path = _write_local_skill(tmp_path, content=content)
    calls = []

    import requests

    class _Resp:
        status_code = 200

        def raise_for_status(self):
            pass

        def json(self):
            return {"id": "skill_abc123", "latest_version_id": "skver_1"}

    def fake_post(url, headers=None, files=None, timeout=None):
        calls.append((url, files))
        return _Resp()

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-fake")

    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path, publish_as_custom_skill=True)
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.anthropic_skill_id == "skill_abc123"
    assert resource.describe()["anthropic_skill_id"] == "skill_abc123"
    assert len(calls) == 1
    assert calls[0][0] == "https://api.anthropic.com/v1/skills"


def test_publish_as_custom_skill_is_idempotent_by_content_hash(mod, monkeypatch, tmp_path):
    content = "---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nbody\n"
    local_path = _write_local_skill(tmp_path, content=content)
    calls = []

    import requests

    class _Resp:
        status_code = 200

        def raise_for_status(self):
            pass

        def json(self):
            return {"id": "skill_abc123"}

    def fake_post(url, headers=None, files=None, timeout=None):
        calls.append(url)
        return _Resp()

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-fake")

    mod.SkillResourceComponent(resource_key="a", local_path=local_path, publish_as_custom_skill=True).build_defs(None)
    mod.SkillResourceComponent(resource_key="b", local_path=local_path, publish_as_custom_skill=True).build_defs(None)
    assert len(calls) == 1  # second component load found the unchanged content already registered


def test_publish_as_custom_skill_uploads_a_new_version_when_content_changes(mod, monkeypatch, tmp_path):
    import requests

    calls = []

    class _Resp:
        status_code = 200

        def raise_for_status(self):
            pass

        def json(self):
            return {"id": "skill_abc123"}

    def fake_post(url, headers=None, files=None, timeout=None):
        calls.append(url)
        return _Resp()

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-fake")

    local_path = _write_local_skill(
        tmp_path, content="---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nv1\n",
    )
    mod.SkillResourceComponent(resource_key="a", local_path=local_path, publish_as_custom_skill=True).build_defs(None)
    assert calls == ["https://api.anthropic.com/v1/skills"]

    (tmp_path / "pdf-report" / "SKILL.md").write_text(
        "---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nv2\n", encoding="utf-8",
    )
    mod.SkillResourceComponent(resource_key="b", local_path=local_path, publish_as_custom_skill=True).build_defs(None)
    assert calls == ["https://api.anthropic.com/v1/skills", "https://api.anthropic.com/v1/skills/skill_abc123/versions"]


def test_publish_as_custom_skill_rejects_an_invalid_name(mod, tmp_path):
    local_path = _write_local_skill(
        tmp_path, content="---\nname: PDF_Report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nbody\n",
    )
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path, publish_as_custom_skill=True)
    with pytest.raises(ValueError, match="lowercase letters, digits, and hyphens"):
        component.build_defs(None)


def test_publish_as_custom_skill_rejects_a_reserved_word(mod, tmp_path):
    local_path = _write_local_skill(
        tmp_path, content="---\nname: anthropic-pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nbody\n",
    )
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path, publish_as_custom_skill=True)
    with pytest.raises(ValueError, match="reserved word"):
        component.build_defs(None)


def test_publish_as_custom_skill_requires_api_key(mod, tmp_path, monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    content = "---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nbody\n"
    local_path = _write_local_skill(tmp_path, content=content)
    component = mod.SkillResourceComponent(resource_key="pdf_skill", local_path=local_path, publish_as_custom_skill=True)
    with pytest.raises(RuntimeError, match="ANTHROPIC_API_KEY"):
        component.build_defs(None)


# --- lazy clone: explicit name+description skip the eager fetch entirely --------------

def test_explicit_name_and_description_with_git_url_never_clones_at_build_defs(mod, monkeypatch):
    """The crash-prevention fix: an unreachable/broken git source no longer takes down
    build_defs() at all when name+description are both given explicitly -- nothing here
    needs the actual skill content."""
    import subprocess as real_subprocess

    def fail_run(cmd, **kwargs):
        raise AssertionError("git clone should not be invoked when name+description are both explicit")

    monkeypatch.setattr(real_subprocess, "run", fail_run)

    component = mod.SkillResourceComponent(
        resource_key="pdf_skill", git_url="https://example.com/unreachable-unique.git",
        name="pdf-report", description="Generate a formatted PDF report from a DataFrame.",
    )
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.name == "pdf-report"
    assert resource.description == "Generate a formatted PDF report from a DataFrame."


def test_explicit_name_and_description_resource_still_fetches_lazily_on_first_real_use(mod, monkeypatch):
    import subprocess as real_subprocess
    from pathlib import Path

    calls = []

    class _FakeResult:
        returncode = 0
        stderr = ""

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        dest = Path(cmd[-1])
        dest.mkdir(parents=True)
        (dest / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
        return _FakeResult()

    monkeypatch.setattr(real_subprocess, "run", fake_run)

    component = mod.SkillResourceComponent(
        resource_key="pdf_skill", git_url="https://example.com/lazy-fetch-unique.git",
        name="pdf-report", description="Generate a formatted PDF report from a DataFrame.",
    )
    resource = component.build_defs(None).resources["pdf_skill"]
    assert calls == []  # still nothing at build_defs time
    loaded = resource.load()
    assert calls != []  # the real clone only happens once load() is actually called
    assert "Instructions" in loaded["content"]


def test_publish_as_custom_skill_disables_the_lazy_path_even_with_explicit_name_and_description(mod, tmp_path, monkeypatch):
    """publish_as_custom_skill needs the real file contents to upload, so it must still
    fetch eagerly even when name/description are both given."""
    content = "---\nname: pdf-report\ndescription: Generate a formatted PDF report from a DataFrame.\n---\n\nbody\n"
    local_path = _write_local_skill(tmp_path, content=content)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "key")

    calls = []

    class _FakeResp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"id": "skill_abc"}

    import requests
    monkeypatch.setattr(requests, "post", lambda url, **kw: (calls.append(url), _FakeResp())[1])

    component = mod.SkillResourceComponent(
        resource_key="pdf_skill", local_path=local_path,
        name="pdf-report", description="Generate a formatted PDF report from a DataFrame.",
        publish_as_custom_skill=True,
    )
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.anthropic_skill_id == "skill_abc"
    assert calls == ["https://api.anthropic.com/v1/skills"]


# --- cache self-healing: a cache dir without the completion marker is re-fetched -------

def test_git_cache_missing_completion_marker_is_wiped_and_refetched(mod, monkeypatch):
    import subprocess as real_subprocess
    from pathlib import Path

    calls = []

    class _FakeResult:
        returncode = 0
        stderr = ""

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        dest = Path(cmd[-1])
        dest.mkdir(parents=True)
        (dest / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
        return _FakeResult()

    monkeypatch.setattr(real_subprocess, "run", fake_run)

    url, ref = "https://example.com/stale-cache-unique.git", "main"
    stale_cache_dir = mod._git_checkout_cache_dir(url, ref)
    stale_cache_dir.mkdir(parents=True)
    (stale_cache_dir / "SKILL.md").write_text("stale content, no completion marker", encoding="utf-8")

    component = mod.SkillResourceComponent(resource_key="pdf_skill", git_url=url, git_ref=ref)
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.name == "pdf-report"  # re-fetched, not the stale content
    assert len(calls) == 1


def test_git_cache_with_completion_marker_is_reused_without_recloning(mod, monkeypatch):
    import subprocess as real_subprocess
    from pathlib import Path

    calls = []

    def fail_run(cmd, **kwargs):
        calls.append(cmd)
        raise AssertionError("should not re-clone a cache dir with a completion marker")

    monkeypatch.setattr(real_subprocess, "run", fail_run)

    url, ref = "https://example.com/good-cache-unique.git", "main"
    cache_dir = mod._git_checkout_cache_dir(url, ref)
    cache_dir.mkdir(parents=True)
    (cache_dir / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
    mod._mark_cache_complete(cache_dir)

    component = mod.SkillResourceComponent(resource_key="pdf_skill", git_url=url, git_ref=ref)
    resource = component.build_defs(None).resources["pdf_skill"]
    assert resource.name == "pdf-report"
    assert calls == []


def test_completion_marker_file_is_never_listed_as_a_bundled_file(mod, monkeypatch):
    import subprocess as real_subprocess
    from pathlib import Path

    class _FakeResult:
        returncode = 0
        stderr = ""

    def fake_run(cmd, **kwargs):
        dest = Path(cmd[-1])
        dest.mkdir(parents=True)
        (dest / "SKILL.md").write_text(SAMPLE_SKILL_MD, encoding="utf-8")
        (dest / "reference.md").write_text("extra material", encoding="utf-8")
        return _FakeResult()

    monkeypatch.setattr(real_subprocess, "run", fake_run)

    component = mod.SkillResourceComponent(resource_key="pdf_skill", git_url="https://example.com/marker-hidden-unique.git")
    resource = component.build_defs(None).resources["pdf_skill"]
    loaded = resource.load()
    assert loaded["files"] == ["reference.md"]
