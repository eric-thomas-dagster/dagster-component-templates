"""How an approved agent notices that the run continuing it is gone: one block, copied into each component that parks."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BLOCK = re.compile(r"# BEGIN resume runs.*?# END resume runs\n", re.S)


def test_every_copy_is_the_same():
    texts = {p: p.read_text(encoding="utf-8") for p in sorted((ROOT / "assets" / "ai").glob("*/component.py"))}
    copies = {p.parent.name: BLOCK.search(t)[0] for p, t in texts.items() if "# BEGIN resume runs" in t}
    assert set(copies) >= {"agentic_pipeline", "durable_openai_agent"}
    assert len(set(copies.values())) == 1, "the copies differ"
