"""What the published wheel carries: every component whole, and no component's own tests. The tests were over 4,000 of its
14,000 files, all installed into every project, and on Windows installing is mostly a matter of how many files there are."""
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def shipped():
    wheel = pytest.importorskip("hatchling.builders.wheel")
    builder = wheel.WheelBuilder(str(ROOT))
    with builder.config.set_build_data({"force_include": {}, "artifacts": [], "dependencies": [], "shared_data": {}, "shared_scripts": {}}) \
            if hasattr(builder.config, "set_build_data") else _null():
        return {f.distribution_path.replace("\\", "/") for f in builder.recurse_included_files()}


class _null:
    def __enter__(self): return None
    def __exit__(self, *a): return False


def test_no_tests_are_shipped(shipped):
    assert not [p for p in shipped if "/tests/" in p]


def test_every_component_is_shipped_whole(shipped):
    import json
    manifest = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))
    missing = []
    for c in manifest["components"]:
        for name in ("component.py", "schema.json", "README.md", "example.yaml", "requirements.txt"):
            if (ROOT / c["path"] / name).exists() and f"dagster_community_components/{c['path']}/{name}" not in shipped:
                missing.append(f"{c['path']}/{name}")
    assert not missing, missing[:10]


def test_the_package_index_files_are_shipped(shipped):
    for name in ("__init__.py", "manifest.json", "library_snapshot.json"):
        assert f"dagster_community_components/{name}" in shipped, name
