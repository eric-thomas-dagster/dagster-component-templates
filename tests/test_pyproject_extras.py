"""Per-component extras in pyproject.toml: an extra named after a component id must install every hard
(uncommented) line of that component's requirements.txt, except the base dependencies."""
import pathlib
import re

import pytest

tomllib = pytest.importorskip("tomllib")

ROOT = pathlib.Path(__file__).resolve().parent.parent
SKIP_DIRS = {".venv", "node_modules", ".claude", "dist", "site-packages"}


def _name(spec: str) -> str:
    return re.split(r"[<>=!~\[\s;]", spec.strip(), maxsplit=1)[0].lower().replace("_", "-")


def _component_dirs():
    out = {}
    for req in ROOT.rglob("requirements.txt"):
        if SKIP_DIRS & set(req.relative_to(ROOT).parts) or not (req.parent / "component.py").exists():
            continue
        out[req.parent.name] = req
    return out


def test_component_extras_cover_the_component_requirements():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    base = {_name(d) for d in project["dependencies"]}
    extras = project["optional-dependencies"]
    components = _component_dirs()
    checked = 0
    for extra, specs in extras.items():
        if extra not in components:
            continue
        hard = {_name(line.split("#", 1)[0]) for line in components[extra].read_text(encoding="utf-8").splitlines()
                if line.split("#", 1)[0].strip()}
        missing = hard - base - {_name(s) for s in specs}
        assert not missing, f"extra [{extra}] is missing {sorted(missing)} from {components[extra]}"
        checked += 1
    assert checked >= 4


def test_sftp_extra_has_paramiko():
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["optional-dependencies"]
    assert {"fsspec", "paramiko"} <= {_name(s) for s in extras["sftp"]}
