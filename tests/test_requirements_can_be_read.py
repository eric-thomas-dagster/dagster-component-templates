"""Installers and Designer read requirements.txt line by line: one that isn't a requirement is a package nobody gets."""
from pathlib import Path

from packaging.requirements import InvalidRequirement, Requirement

ROOT = Path(__file__).resolve().parent.parent


def test_every_line_is_a_requirement():
    wrong = []
    for f in sorted(p for p in ROOT.glob("*/**/requirements.txt") if not any(x.startswith(".") or x in ("node_modules", "dist", "build") for x in p.relative_to(ROOT).parts)):
        for line in f.read_text(encoding="utf-8").splitlines():
            text = line.split(" #")[0].strip()
            if not text or text.startswith(("#", "-")):
                continue
            try:
                Requirement(text)
            except InvalidRequirement:
                wrong.append(f"{f.relative_to(ROOT).as_posix()}: {text}")
    assert wrong == []
