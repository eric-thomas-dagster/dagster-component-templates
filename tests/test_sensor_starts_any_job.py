"""Every event sensor can start a job that runs assets.

Without an op_name, what happened was put on an op called "config", which Dagster allows no job to have, so every run failed
with "unexpected config entry". And the sensors that only took asset_keys take a job_name too."""
import ast
import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
BEGIN, END = "# BEGIN run settings helper", "# END run settings helper"
SOURCES = {p.parent.name: p.read_text(encoding="utf-8") for p in sorted((ROOT / "sensors").glob("*/component.py"))}
FITTED = [name for name, text in SOURCES.items() if BEGIN in text]
# These start assets, or put settings only on an op the user names.
OTHER = {"jira_issue_sensor", "zendesk_ticket_sensor", "slack_agent_request_sensor", "teams_agent_request_sensor", "filesystem_monitor"}
EITHER = {
    "commit_watch_sensor": {"github_repo": "o/r"}, "github_event_sensor": {"repo": "o/r"}, "gitlab_event_sensor": {"project_id": "1"},
    "http_poll_sensor": {"url": "https://example.com"}, "jira_issue_sensor": {"jql": "x", "base_url": "https://j", "email": "e"}, "linear_issue_sensor": {},
    "notion_database_sensor": {"database_id": "d"}, "pagerduty_incident_sensor": {}, "rss_feed_sensor": {"feed_url": "https://example.com"},
    "salesforce_record_sensor": {"sobject": "Lead", "resource_key": "sf"}, "stripe_event_sensor": {}, "zendesk_ticket_sensor": {"subdomain": "s", "email": "e"},
}


@dg.asset
def report(context):
    context.add_output_metadata({"event": context.run.tags.get("sensor/event", "")})


def _load(name):
    spec = importlib.util.spec_from_file_location(f"any_job_{name}", ROOT / "sensors" / name / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    kind = json.loads((ROOT / "sensors" / name / "schema.json").read_text(encoding="utf-8"))["component_type"].rsplit(".", 1)[-1]
    return module, getattr(module, kind)


def _project(sensor=None):
    return dg.Definitions(assets=[report], jobs=[dg.define_asset_job("by_asset", ["report"])], resources={"sf": object()}, sensors=[sensor] if sensor else [])


def _context(project):
    return dg.build_sensor_context(definitions=project, sensor_name="s", instance=dg.DagsterInstance.ephemeral())


def test_one_helper():
    copies = {text[text.index(BEGIN):text.index(END)] for text in (SOURCES[n].replace("\r\n", "\n") for n in FITTED)}
    assert len(copies) == 1
    assert len(FITTED) >= 48


def _calls(name):
    return [n for n in ast.walk(ast.parse(SOURCES[name])) if isinstance(n, ast.Call)]


@pytest.mark.parametrize("name", [n for n in SOURCES if n not in OTHER])
def test_no_run_gets_settings_without_the_helper(name):
    called = lambda c: getattr(c.func, "id", None) or getattr(c.func, "attr", None)
    makes = [c for c in _calls(name) if called(c) in ("RunRequest", "_message_run", "_build_run_request")
             and (called(c) != "RunRequest" or any(k.arg == "run_config" for k in c.keywords))]
    if not makes:
        return
    assert "_for_any_job" in SOURCES[name], f"{name} gives a run settings its job may have no op for"
    assert any(called(c) == "_for_any_job" for c in _calls(name))


@pytest.mark.parametrize("name", FITTED)
def test_a_job_of_assets_runs(name):
    try:
        fit = _load(name)[0]._for_any_job
    except ModuleNotFoundError as exc:  # the vendor's own library; test_one_helper covers this copy
        pytest.skip(f"needs {exc.name}, which is not installed here")
    request = dg.RunRequest(run_key="1", run_config={"ops": {"config": {"config": {"topic": "t", "n": 2}}}}, tags={"a": "b"})
    out = fit(request)
    assert out.run_key == "1" and out.tags["a"] == "b" and json.loads(out.tags["sensor/event"]) == {"topic": "t", "n": 2}
    assert _project().resolve_job_def("by_asset").execute_in_process(run_config=out.run_config, tags=out.tags).success
    long = json.loads(fit(dg.RunRequest(run_config={"ops": {"config": {"config": {"table": "t", "rows": ["x" * 90] * 90}}}})).tags["sensor/event"])
    assert long == {"table": "t", "left_out": ["rows"]}
    named = dg.RunRequest(run_key="1", run_config={"ops": {"report": {"config": {"n": 2}}}})
    assert fit(named) is named  # settings for an op the user named stay as they are


@pytest.mark.parametrize("name", EITHER)
def test_job_or_assets(name):
    make = _load(name)[1]
    (by_job,) = make(sensor_name="s", job_name="by_asset", **EITHER[name]).build_defs(SimpleNamespace(path=ROOT)).sensors
    assert by_job.job_name == "by_asset"
    _project(by_job).get_repository_def()
    (by_asset,) = make(sensor_name="s", asset_keys=["report"], **EITHER[name]).build_defs(SimpleNamespace(path=ROOT)).sensors
    _project(by_asset).get_repository_def()
    for wrong in ({}, {"job_name": "by_asset", "asset_keys": ["report"]}):
        with pytest.raises(ValueError, match="job_name or asset_keys"):
            make(sensor_name="s", **wrong, **EITHER[name]).build_defs(SimpleNamespace(path=ROOT))


def test_a_feed_starts_a_job(monkeypatch):
    feed = ModuleType("feedparser")
    feed.parse = lambda _: SimpleNamespace(bozo=False, entries=[{"id": "x", "title": "New"}])
    monkeypatch.setitem(sys.modules, "feedparser", feed)
    (sensor,) = _load("rss_feed_sensor")[1](sensor_name="s", job_name="by_asset", feed_url="f").build_defs(None).sensors
    with _context(_project(sensor)) as context:
        (run,) = sensor.evaluate_tick(context).run_requests
    assert run.tags["feed_title"] == "New" and not run.asset_selection


def test_a_table_row_starts_a_job_of_assets(monkeypatch, tmp_path):
    import sqlite3
    with sqlite3.connect(tmp_path / "t.db") as db:
        db.execute("create table orders (id integer, at text)")
        db.execute("insert into orders values (1, '2026-01-01')")
    db.close()
    monkeypatch.setenv("DB", f"sqlite:///{(tmp_path / 't.db').as_posix()}")
    pytest.importorskip("sqlalchemy")
    (sensor,) = _load("sql_monitor")[1](
        sensor_name="s", job_name="by_asset", table_name="orders", watermark_column="id", connection_string_env_var="DB",
        process_existing_on_start=True).build_defs(None).sensors
    project = _project(sensor)
    with _context(project) as context:
        result = sensor.evaluate_tick(context)
    (run,) = result.run_requests
    assert "orders" in run.tags["sensor/event"]
    assert project.resolve_job_def("by_asset").execute_in_process(run_config=run.run_config, tags=run.tags).success
