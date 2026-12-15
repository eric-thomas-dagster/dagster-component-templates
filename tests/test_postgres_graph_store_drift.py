"""The postgres graph store helper (provider='postgres': <table_prefix>_nodes/_edges tables,
read-only _pg_graph_load and locked read-modify-write _pg_graph_session) is inlined, not
imported, into every knowledge-graph component -- this repo's standalone-component convention.
Keeps the copies byte-identical so the builder, the capture server and both search servers
always agree on the table layout."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent / "assets" / "ai"
COMPONENTS = [
    "knowledge_graph_builder",
    "knowledge_graph_search_server",
    "knowledge_graph_capture_server",
    "hybrid_knowledge_search_server",
]
BEGIN = "# BEGIN postgres graph store helper"
END = "# END postgres graph store helper"


def _block(rel: str) -> str:
    src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
    assert src.count(BEGIN) == 1 and src.count(END) == 1, f"{rel}: postgres graph store helper block missing or duplicated"
    return src[src.index(BEGIN): src.index(END) + len(END)]


def test_postgres_graph_store_helper_is_identical_across_components():
    blocks = {rel: _block(rel) for rel in COMPONENTS}
    ref = COMPONENTS[0]
    for rel, blk in blocks.items():
        assert blk == blocks[ref], f"{rel} drifted from {ref}'s postgres graph store helper"
