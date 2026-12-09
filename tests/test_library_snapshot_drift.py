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
        timeout=120,
    )
    assert result.returncode == 0, (
        "dagster_community_components/library_snapshot.json is stale -- run: "
        f"python3 tools/gen_library_snapshot.py --fix\n{result.stderr}"
    )
