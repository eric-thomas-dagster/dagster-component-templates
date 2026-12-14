"""`on_window_closed` and `failure_check` are inlined per component (no shared helper module, this repo's
self-contained-component convention). This test guards against drift between the copies, like
test_run_window_drift.py and test_freshness_policy_compat.py do for their blocks."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

ON_WINDOW_CLOSED = [
    "assets/infrastructure/shell_command_asset", "assets/data-warehouse/sql_asset",
    "assets/infrastructure/task_chain_asset", "assets/infrastructure/sap_job_trigger_asset",
    "assets/sinks/email_send_asset", "jobs/dbt_cloud_trigger_job", "assets/ingestion/sql_to_file_asset",
]
FAILURE_CHECK = [
    "assets/infrastructure/shell_command_asset", "assets/infrastructure/task_chain_asset",
    "assets/data-warehouse/sql_asset", "assets/sinks/email_send_asset",
    "assets/infrastructure/sap_job_trigger_asset", "jobs/dbt_cloud_trigger_job",
]


def _component_files():
    for p in sorted(ROOT.glob("**/component.py")):
        parts = p.relative_to(ROOT).parts
        if ".venv" in parts or "site-packages" in parts or parts[0] in ("dist", "quickstarts"):
            continue
        yield p


def _blocks(name):
    begin, end = f"# BEGIN {name}", f"# END {name}"
    found = {}
    for p in _component_files():
        text = p.read_text(encoding="utf-8")
        if begin in text:
            block = text[text.index(begin): text.index(end) + len(end)]
            found.setdefault(block, []).append(p.parent.relative_to(ROOT).as_posix())
    return found


def test_on_window_closed_blocks_are_identical_and_present_where_declared():
    blocks = _blocks("on_window_closed")
    assert len(blocks) == 1, {k[:80]: v for k, v in blocks.items()}
    assert set(ON_WINDOW_CLOSED) <= set(next(iter(blocks.values())))


def test_failure_check_blocks_are_identical_and_present_where_declared():
    blocks = _blocks("failure_check")
    assert len(blocks) == 1, {k[:80]: v for k, v in blocks.items()}
    assert set(FAILURE_CHECK) <= set(next(iter(blocks.values())))


def test_every_component_with_the_block_declares_the_field_with_the_same_literal():
    for p in _component_files():
        text = p.read_text(encoding="utf-8")
        if "# BEGIN on_window_closed" in text:
            assert 'on_window_closed: Literal["skip_downstream", "continue"]' in text, p
        if "# BEGIN failure_check" in text:
            assert 'failure_check: Literal["none", "warn"]' in text, p


def test_the_on_window_closed_field_declaration_is_identical_everywhere():
    decls = set()
    for p in _component_files():
        text = p.read_text(encoding="utf-8")
        if "# BEGIN on_window_closed" in text:
            i = text.index('    on_window_closed: Literal["skip_downstream", "continue"]')
            decls.add(text[i: text.index("\n    )\n", i)])
    assert len(decls) == 1, decls
