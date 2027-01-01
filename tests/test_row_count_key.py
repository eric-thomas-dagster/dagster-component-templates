"""A step that reports how many rows it has must use Dagster's own key for it, so Dagster's pages can show it."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OWN_NAME = re.compile(r'''["'](?:row_count|num_rows)["']\s*:\s*(?:(?:dg\.)?MetadataValue\.int\(|len\()''')

# They put the number of rows in the text of a message, not in their result.
MESSAGES = {"msteams_message_send", "slack_message_send", "smtp_send_asset"}


def test_rows_are_reported_under_dagsters_own_key():
    missing = [
        str(f.relative_to(ROOT).parent)
        for folder in ("assets", "io_managers", "sinks", "ingestion", "transforms", "external_assets", "observations")
        for f in sorted((ROOT / folder).rglob("component.py"))
        if f.parent.name not in MESSAGES and OWN_NAME.search(text := f.read_text(encoding="utf-8")) and "dagster/row_count" not in text
    ]
    assert not missing, f'add "dagster/row_count" next to the count in: {missing}'
