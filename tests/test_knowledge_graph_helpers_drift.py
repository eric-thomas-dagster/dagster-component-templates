"""knowledge_graph_builder's _validate_entity_fields (entity_schema enforcement) and _embed_texts/
_cosine (embedding-similarity resolution) are duplicated, not imported, into
knowledge_graph_capture_server -- this repo's standalone-component convention. Keeps the copies
byte-identical so a fix (or a new bug) in one lands in both."""
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent / "assets" / "ai"
COMPONENTS = ["knowledge_graph_builder", "knowledge_graph_capture_server"]
BLOCKS = {
    "entity_schema-validation": ("# BEGIN entity_schema-validation", "# END entity_schema-validation"),
    "embed-helpers": ("# BEGIN embed-helpers", "# END embed-helpers"),
    "cosine-helper": ("# BEGIN cosine-helper", "# END cosine-helper"),
}


def _block(rel: str, begin: str, end: str) -> str:
    src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
    assert begin in src and end in src, f"{rel}: {begin!r}/{end!r} block missing"
    return src[src.index(begin): src.index(end) + len(end)]


@pytest.mark.parametrize("block_name", sorted(BLOCKS))
def test_shared_helper_blocks_are_identical_across_components(block_name):
    begin, end = BLOCKS[block_name]
    blocks = {rel: _block(rel, begin, end) for rel in COMPONENTS}
    ref_rel = COMPONENTS[0]
    for rel, blk in blocks.items():
        assert blk == blocks[ref_rel], f"{rel} drifted from {ref_rel}'s {block_name!r} block"
