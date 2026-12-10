"""knowledge_graph_builder's _validate_entity_fields (entity_schema enforcement) is duplicated,
not imported, into knowledge_graph_capture_server -- this repo's standalone-component convention.
Keeps the two copies byte-identical so a fix (or a new bug) in one lands in both."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent / "assets" / "ai"
COMPONENTS = ["knowledge_graph_builder", "knowledge_graph_capture_server"]
BEGIN = "# BEGIN entity_schema-validation"
END = "# END entity_schema-validation"


def _block(rel: str) -> str:
    src = (ROOT / rel / "component.py").read_text()
    assert BEGIN in src and END in src, f"{rel}: entity_schema-validation block missing"
    return src[src.index(BEGIN): src.index(END) + len(END)]


def test_validate_entity_fields_copies_are_identical():
    blocks = {rel: _block(rel) for rel in COMPONENTS}
    ref_rel = COMPONENTS[0]
    for rel, blk in blocks.items():
        assert blk == blocks[ref_rel], f"{rel} drifted from {ref_rel}'s entity_schema-validation block"
