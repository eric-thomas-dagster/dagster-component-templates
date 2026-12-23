"""dagster_community_components/library_snapshot.json must stay in sync with the live component
registry -- a stale file would silently serve a wrong (outdated) schema to the add-component
picker. Mirrors the exact drift-test convention tests/test_ops_schema_json_drift.py already
uses for agentic_pipeline's ops_schema.json."""
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_library_snapshot_json_matches_the_live_component_registry():
    result = subprocess.run(
        [sys.executable, str(REPO_ROOT / "tools" / "gen_library_snapshot.py")],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=120, encoding="utf-8", errors="replace",
    )
    assert result.returncode == 0, (
        "dagster_community_components/library_snapshot.json is stale. It only matches when generated with the "
        "exact packages the `tests` workflow installs (.github/actions/install-test-deps), so a local "
        "`python tools/gen_library_snapshot.py --fix` usually gives a different file. To refresh it, either:\n"
        "  - download the `library-snapshot` artifact from the failed `tests` run (3.12 job) and commit it as "
        "dagster_community_components/library_snapshot.json, or\n"
        "  - run the `regen library snapshot` workflow (Actions tab) with ref = your branch; it commits the "
        "file there (ref = main opens a PR instead).\n"
        f"{result.stderr}"
    )
