"""The shared dbt CLI block (build_dbt_args, run_dbt_process, run_dbt_in_process,
summarise_dbt_artifact) is inlined into each dbt component so every component.py works as a
single-file copy. This keeps the copies byte-identical so a fix lands in all three."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
COMPONENTS = [
    "resources/dbt_command_resource",
    "assets/infrastructure/dbt_command_asset",
    "jobs/dbt_run_job",
]
BEGIN = "# BEGIN shared dbt CLI"
END = "# END shared dbt CLI"


def _block(rel):
    src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
    assert BEGIN in src and END in src, f"{rel}: shared dbt CLI block missing"
    return src[src.index(BEGIN): src.index(END) + len(END)]


def test_shared_dbt_cli_copies_are_identical():
    blocks = {rel: _block(rel) for rel in COMPONENTS}
    ref = blocks[COMPONENTS[0]]
    for rel, blk in blocks.items():
        assert blk == ref, f"{rel} drifted from {COMPONENTS[0]}'s shared dbt CLI block"


def test_components_do_not_load_each_other():
    for rel in COMPONENTS[1:]:
        src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
        assert "spec_from_file_location" not in src, f"{rel} loads another file"
        assert "dagster_community_components.resources" not in src, f"{rel} imports another component"
