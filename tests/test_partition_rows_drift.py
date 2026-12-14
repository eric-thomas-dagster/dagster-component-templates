"""`partition_rows` (row-valued static partitions, `{partition.<column>}` tokens) is inlined per component
(no shared helper module, this repo's self-contained-component convention). This test guards against
drift between the copies, like test_on_window_closed_drift.py does for its blocks."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

PARTITION_ROWS = [
    "assets/data-warehouse/sql_asset", "assets/sinks/email_send_asset",
    "assets/infrastructure/sap_job_trigger_asset", "jobs/dbt_cloud_trigger_job",
    "assets/infrastructure/shell_command_asset", "assets/infrastructure/task_chain_asset",
]


def _blocks():
    begin, end = "# BEGIN partition_rows", "# END partition_rows"
    found = {}
    for p in sorted(ROOT.glob("**/component.py")):
        parts = p.relative_to(ROOT).parts
        if ".venv" in parts or "site-packages" in parts or parts[0] in ("dist", "quickstarts"):
            continue
        text = p.read_text(encoding="utf-8")
        if begin in text:
            block = text[text.index(begin): text.index(end) + len(end)]
            found.setdefault(block, []).append(p.parent.relative_to(ROOT).as_posix())
    return found


def test_partition_rows_blocks_are_identical_and_present_where_declared():
    blocks = _blocks()
    assert len(blocks) == 1, {k[:80]: v for k, v in blocks.items()}
    assert set(PARTITION_ROWS) <= set(next(iter(blocks.values())))


def test_every_component_with_the_block_declares_the_field():
    for rel in next(iter(_blocks().values())):
        text = (ROOT / rel / "component.py").read_text(encoding="utf-8")
        assert "    partition_rows: Optional[List[Dict[str, Any]]] = Field(" in text, rel
