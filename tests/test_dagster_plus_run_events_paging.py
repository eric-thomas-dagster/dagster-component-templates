"""dagster_plus_run_events_ingestion pages runsOrError by run ID (the response has no cursor) and adds
dashboard-ready time columns. Checked live against a local dagster-webserver; this pins the behavior."""
import importlib.util
from pathlib import Path
from unittest import mock

import dagster as dg

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("runs_ingest", ROOT / "ingestion/dagster_plus_run_events_ingestion/component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

RUNS = [{"runId": f"r{i:03d}", "status": "FAILURE" if i % 4 == 0 else "SUCCESS", "jobName": "etl",
         "creationTime": 1_700_000_000 + (300 - i) * 60, "startTime": 1_700_000_010 + (300 - i) * 60,
         "endTime": 1_700_000_040 + (300 - i) * 60} for i in range(250)]  # newest first, like runsOrError


def _server(calls):
    def post(url, json, headers, timeout):
        calls.append(json["variables"])
        v = json["variables"]
        start = 0 if not v.get("cursor") else [r["runId"] for r in RUNS].index(v["cursor"]) + 1
        page = RUNS[start:start + v["limit"]]
        return mock.Mock(status_code=200, raise_for_status=lambda: None,
                         json=lambda: {"data": {"runsOrError": {"results": page}}})
    return post


def _run(monkeypatch, **kw):
    monkeypatch.setenv("DAGSTER_PLUS_USER_TOKEN", "t")
    calls = []
    comp = mod.DagsterPlusRunEventsIngestionComponent(asset_name="runs", endpoint_url="https://x.dagster.cloud/prod/graphql",
                                                      lookback_minutes=None, page_size=100, **kw)
    with mock.patch("requests.post", _server(calls)):
        res = dg.materialize([comp.build_defs(None).assets[0]])
    return res.output_for_node("runs"), calls


def test_pages_by_run_id_until_a_short_page(monkeypatch):
    df, calls = _run(monkeypatch)
    assert len(df) == 250 and df.runId.is_unique
    assert [c.get("cursor") for c in calls] == [None, "r099", "r199"]


def test_max_records_stops_early(monkeypatch):
    df, calls = _run(monkeypatch, max_records=150)
    assert len(df) == 150 and len(calls) == 2


def test_derived_columns(monkeypatch):
    df, _ = _run(monkeypatch)
    assert str(df.started_at.dt.tz) == "UTC"
    assert df.duration_seconds.iloc[0] == 30
    assert df.is_failure.mean() == 0.252
