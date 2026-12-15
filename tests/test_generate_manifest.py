"""generate_manifest.py keeps hand-curated manifest values and only checks availability on request."""
import json

import generate_manifest as g


def _component(root, cid, schema, requirements=None):
    d = root / "assets" / cid
    d.mkdir(parents=True)
    (d / "schema.json").write_text(json.dumps(schema), encoding="utf-8")
    if requirements is not None:
        (d / "requirements.txt").write_text(requirements, encoding="utf-8")
    return d


def test_curated_name_and_tags_survive_when_schema_has_none(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "REPO_ROOT", tmp_path)
    d = _component(tmp_path, "adls_cleanup_job", {"description": "x"})
    existing = {"name": "ADLS Cleanup Job", "tags": ["adls", "cleanup"]}
    e = g.build_derivable_fields(d, existing)
    assert e["name"] == "ADLS Cleanup Job"
    assert e["tags"] == ["adls", "cleanup"]


def test_schema_name_equal_to_id_is_not_a_display_name(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "REPO_ROOT", tmp_path)
    d = _component(tmp_path, "agent_review_queue", {"name": "agent_review_queue"})
    assert g.build_derivable_fields(d, {"name": "Agent Review Queue"})["name"] == "Agent Review Queue"
    assert g.build_derivable_fields(d, None)["name"] == "Agent Review Queue"  # fallback


def test_schema_values_still_win(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "REPO_ROOT", tmp_path)
    d = _component(tmp_path, "llamaparse_document_extractor",
                   {"name": "LlamaParse Document Extractor", "tags": ["pdf"]})
    e = g.build_derivable_fields(d, {"name": "Llamaparse Document Extractor", "tags": ["old"]})
    assert e["name"] == "LlamaParse Document Extractor"
    assert e["tags"] == ["pdf"]


def test_availability_only_checked_on_request(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "REPO_ROOT", tmp_path)
    d = _component(tmp_path, "needs_missing_pkg", {"name": "Needs It"}, "definitelynotinstalledpkg>=1\n")
    assert "unavailable_reason" not in g.build_derivable_fields(d, None)
    reason = g.build_derivable_fields(d, None, check_availability=True)["unavailable_reason"]
    assert "definitelynotinstalledpkg" in reason


def test_sync_keeps_existing_unavailable_reason_without_flag(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(g, "MANIFEST_PATH", tmp_path / "manifest.json")
    monkeypatch.setattr(g, "FIELD_INDEX_PATH", tmp_path / "field_index.json")
    d = _component(tmp_path, "comp_a", {"name": "Comp A", "tags": ["a"]}, "definitelynotinstalledpkg\n")
    (d / "component.py").write_text("", encoding="utf-8")
    url = f"{g.BASE_URL}/assets/comp_a"
    entry = {"id": "comp_a", "name": "Comp A", "category": "other", "description": "", "path": "assets/comp_a",
             "tags": ["a"], "readme_url": f"{url}/README.md", "component_url": f"{url}/component.py",
             "schema_url": f"{url}/schema.json", "example_url": f"{url}/example.yaml",
             "requirements_url": f"{url}/requirements.txt", "unavailable_reason": "curated reason",
             "dependencies": {"pip": ["definitelynotinstalledpkg"]}}
    (tmp_path / "manifest.json").write_text(json.dumps({"components": [entry]}), encoding="utf-8")
    assert g.sync(check_only=False) == 0
    out = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))["components"][0]
    assert out["unavailable_reason"] == "curated reason"
    raw = (tmp_path / "manifest.json").read_bytes()
    assert b"\r\n" not in raw


def test_every_manifest_entry_has_a_first_added_timestamp():
    """The registry site's "New in the catalog" sorts by first_added (UTC ISO, set once by
    generate_manifest.py from git history), so every entry needs one and it must parse."""
    import json
    from datetime import datetime
    from pathlib import Path

    components = json.loads((Path(__file__).resolve().parents[1] / "manifest.json").read_text(encoding="utf-8"))["components"]
    missing = [c["id"] for c in components if not c.get("first_added")]
    assert not missing, f"no first_added: {missing[:10]}"
    for c in components:
        assert datetime.fromisoformat(c["first_added"]).utcoffset().total_seconds() == 0, c["id"]
