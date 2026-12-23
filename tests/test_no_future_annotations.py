"""Guard: no `from __future__ import annotations` anywhere in the repo.

Dagster resolves type hints at runtime (ops, components, resolvable models). Postponed annotations turn
every hint into a string and break that resolution, so the statement is banned in every Python file here,
tools and tests included.
"""

import re
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
THIS_FILE = Path(__file__).resolve()
PATTERN = re.compile(r"^\s*from\s+__future__\s+import\s+(\([^)]*\bannotations\b|.*\bannotations\b)", re.MULTILINE)
SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".tox", "build", "dist"}


def _python_files():
    try:
        out = subprocess.run(
            ["git", "ls-files", "*.py"], cwd=REPO_ROOT, capture_output=True, text=True, check=True, encoding="utf-8", errors="replace"
        ).stdout
        files = [REPO_ROOT / line for line in out.splitlines() if line.strip()]
        if files:
            return files
    except (OSError, subprocess.CalledProcessError):
        pass
    return [p for p in REPO_ROOT.rglob("*.py") if not SKIP_DIRS.intersection(p.relative_to(REPO_ROOT).parts)]


def test_no_future_annotations():
    offenders = []
    for path in _python_files():
        if path.resolve() == THIS_FILE or not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        if PATTERN.search(text):
            offenders.append(path.relative_to(REPO_ROOT).as_posix())
    assert not offenders, (
        "`from __future__ import annotations` is banned (Dagster resolves type hints at runtime). "
        "Remove it from:\n  " + "\n  ".join(sorted(offenders))
    )
