"""The destination -> Dagster-kind map (dlt destination name, e.g. "snowflake", -> the asset-kind
badge it should show, e.g. "snowflake") is inlined (components are self-contained -- no shared
module) into every ingestion component that infers kinds from a configurable `destination` field.
This keeps the copies byte-identical so the mapping (and any future addition to it) lands
everywhere at once, rather than silently drifting component-by-component.

Each component always keeps its own hardcoded source kind (s3, gcs, azure, sftp, ...) and only
adds the destination-inferred kind on top -- "python" is a last-resort fallback for when nothing
else can be inferred, not an unconditional badge (see dagster-component-templates feedback:
file-source ingestion components should report the destination as a kind)."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
COMPONENTS = [
    "assets/ingestion/notion_ingestion",
    "assets/ingestion/s3_ingestion",
    "assets/ingestion/gcs_ingestion",
    "assets/ingestion/adls_ingestion",
    "assets/ingestion/sftp_ingestion",
]
BEGIN = "# BEGIN destination kind inference"
END = "# END destination kind inference"


def _block(rel):
    src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
    assert BEGIN in src and END in src, f"{rel}: destination kind inference block missing"
    return src[src.index(BEGIN): src.index(END) + len(END)]


def test_destination_kind_map_copies_are_identical():
    blocks = {rel: _block(rel) for rel in COMPONENTS}
    ref_rel = COMPONENTS[0]
    for rel, blk in blocks.items():
        assert blk == blocks[ref_rel], f"{rel} drifted from {ref_rel}'s destination kind map"
