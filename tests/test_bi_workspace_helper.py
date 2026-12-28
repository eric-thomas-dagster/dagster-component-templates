"""The BI workspace helper is written into each component that uses it (components don't share code). The copies have to stay the same."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_copies_are_identical():
    blocks = {}
    for path in [*ROOT.glob("integrations/*/component.py"), *ROOT.glob("assets/*/*/component.py")]:
        found = re.search(r"# BEGIN BI workspace helper.*?# END BI workspace helper", path.read_text(encoding="utf-8"), re.S)
        if found:
            blocks[path.parent.name] = found.group(0)
    assert len(blocks) >= 4
    assert len(set(blocks.values())) == 1, f"the copies differ: {sorted(blocks)}"
