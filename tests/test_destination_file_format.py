"""`destination_file_format`: files a person can open, from any ingestion that writes to a folder or bucket."""
import csv
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BUILDS_FILES = sorted(p.parent for p in (ROOT / "assets" / "ingestion").glob("*/component.py")
                      if "return dlt.destinations.filesystem(bucket_url=self.bucket_url" in p.read_text(encoding="utf-8"))
# Writes through its own loader, not the shared destination code.
WITHOUT = {"notion_mcp_documents"}


def test_every_ingestion_that_writes_files_offers_the_choice():
    missing = []
    for d in BUILDS_FILES:
        if d.name in WITHOUT:
            continue
        attrs = json.loads((d / "schema.json").read_text(encoding="utf-8"))["attributes"]
        source = (d / "component.py").read_text(encoding="utf-8")
        if attrs.get("destination_file_format", {}).get("enum") != ["csv", "jsonl", "parquet"] \
                or "preferred_loader_file_format=self.destination_file_format" not in source:
            missing.append(d.name)
    assert len(BUILDS_FILES) > 150 and not missing, missing


@pytest.mark.parametrize("fmt", ["csv", "jsonl"])
def test_files_open_as_they_are(tmp_path, fmt):
    dlt = pytest.importorskip("dlt")
    pytest.importorskip("dagster")
    spec = importlib.util.spec_from_file_location("sf_ingestion", ROOT / "assets/ingestion/salesforce_ingestion/component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    folder = tmp_path / "out put"
    component = module.SalesforceIngestionComponent(
        asset_name="sf", destination="filesystem", bucket_url=str(folder), destination_file_format=fmt)
    pipeline = dlt.pipeline("fmt_" + fmt, destination=component._resolve_destination_with_bucket(),
                            dataset_name="sf", pipelines_dir=str(tmp_path / "state"))
    pipeline.run(dlt.resource([{"Id": "1", "Name": "Acme, Inc"}, {"Id": "2", "Name": "Zoë"}], name="account"))
    [written] = list((folder / "sf" / "account").glob(f"*.{fmt}"))
    text = written.read_text(encoding="utf-8")
    rows = list(csv.DictReader(text.splitlines())) if fmt == "csv" else [json.loads(line) for line in text.splitlines()]
    assert [r["name"] for r in rows] == ["Acme, Inc", "Zoë"]
