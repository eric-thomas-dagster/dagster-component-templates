"""scheduled_report_delivery: filter encoding for dashboards and workbooks, headline numbers from the rows, the email /
Slack / Teams payloads in dry-run, a real headless render of a local page (skipped without Chromium), and the asset +
schedule in Dagster. Nothing is sent."""
import base64
import email
import json
from datetime import datetime, timedelta, timezone
from email import policy

import pytest

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def _rows():
    rows = []
    for i in range(12):
        rows.append({"team": "Data" if i % 3 else "Growth", "status": "FAILURE" if i % 4 == 0 else "SUCCESS",
                     "credits": float(i), "started_at": NOW - timedelta(days=i)})
    return rows


def _comp(mod, tmp_path, **kw):
    base = dict(asset_name="weekly_report", title="Ops weekly", page_url="https://ops.example.com/dashboard/",
                render="none", output_dir=str(tmp_path / "out"), dry_run=True)
    base.update(kw)
    return mod.ScheduledReportDeliveryComponent(**base)


class _Log:
    def info(self, m):
        pass

    warning = info


def test_dashboard_query_matches_the_page_encoding(mod):
    q = mod.dashboard_query(filters={"team": ["Data Platform", None], "status": "FAILURE"}, search={"job": "ingest"},
                            ranges={"credits": [0, 10.5]}, date_from="2026-12-01", date_to="2026-12-07", tab="Costs")
    assert q == "f.team=Data%20Platform|(empty)&f.status=FAILURE&q.job=ingest&r.credits=0~10.5&from=2026-12-01&to=2026-12-07&tab=Costs"
    assert mod.dashboard_query(ranges={"credits": [None, 5]}) == "r.credits=~5"
    url = mod.with_state("https://x.example.com/d/?embed=1", "dashboard", filters={"team": "A"}, extra_query="t0.kind=bar")
    assert url == "https://x.example.com/d/?embed=1&f.team=A&t0.kind=bar"


def test_workbook_hash_decodes_like_the_page(mod):
    url = mod.with_state("https://x.example.com/workbook/", "workbook", filters={"team": ["A", "(empty)"]}, search={"job": "in"},
                         time_column="started_at", date_from="2026-12-01")
    frag = url.split("#v=")[1]
    state = json.loads(base64.b64decode(frag.replace("-", "+").replace("_", "/") + "=" * (-len(frag) % 4)))
    assert state == {"q": {"team": {"v": ["A", None]}, "job": {"s": "in"}, "started_at": {"from": "2026-12-01", "to": ""}}}


def test_presets_and_filters(mod):
    assert mod.resolve_date("7d", NOW) == "2026-12-07" and mod.resolve_date("2w", NOW) == "2026-11-30"
    assert mod.resolve_date("1m", NOW) == "2026-11-14" and mod.resolve_date("2026-01-02") == "2026-01-02"
    rows = _rows()
    got = mod.filter_rows(rows, filters={"team": "Data"}, ranges={"credits": [2, 8]}, time_column="started_at",
                          date_from="2026-12-08", date_to="2026-12-12")
    assert [r["credits"] for r in got] == [2.0, 4.0, 5.0]
    assert mod.filter_rows([{"t": None}, {"t": "x"}], filters={"t": "(empty)"}) == [{"t": None}]


def test_headlines_with_period_change(mod, tmp_path):
    c = _comp(mod, tmp_path, upstream_asset_key="runs", time_column="started_at", period="week",
              headlines=[{"label": "Runs"}, {"label": "Failures", "where": {"status": "FAILURE"}, "good": "down"},
                         {"label": "Credits", "value": "credits", "agg": "sum", "format": "currency"}])
    h = {x["label"]: x for x in c.headline_values(_rows(), NOW)}
    # this week = days 1-7 back (a row stamped exactly now is not before the end), last week = days 8-11
    assert h["Runs"]["value"] == 7 and h["Runs"]["previous"] == 4 and h["Runs"]["change"] == "+75.0%" and h["Runs"]["tone"] == "good"
    assert h["Failures"]["value"] == 1 and h["Failures"]["previous"] == 1 and h["Failures"]["tone"] == "flat"
    assert h["Credits"]["text"] == "$28.00"
    c.headlines[1].where = None
    c.headlines[1].good = "down"
    assert c.headline_values(_rows(), NOW)[1]["tone"] == "bad"


def test_dry_run_builds_every_payload(mod, tmp_path):
    c = _comp(mod, tmp_path, upstream_asset_key="runs", filters={"team": "Data"}, headlines=[{"label": "Runs"}],
              intro="Hello **team**.",
              email={"to": ["a@example.com"], "from_addr": "Reports <r@example.com>", "provider": "smtp", "smtp_host": "smtp.example.com",
                     "smtp_password_env_var": "SMTP_PASSWORD"},
              slack={"webhook_url_env_var": "SLACK_WEBHOOK_URL"}, teams={"webhook_url_env_var": "TEAMS_WEBHOOK_URL"})
    out = c.deliver(_Log(), rows=_rows(), now=NOW)
    assert out["link"] == "https://ops.example.com/dashboard/?f.team=Data" and out["snapshot"] is None
    assert out["subject"] == "Ops weekly · 2026-12-14" and all(s["ok"] for s in out["sent"])
    msg = email.message_from_bytes(open(out["payload_files"]["email"], "rb").read(), policy=policy.default)
    assert msg["To"] == "a@example.com" and "Runs: 8" in msg.get_body(("plain",)).get_content()
    assert "https://ops.example.com/dashboard/?f.team=Data" in msg.get_body(("html",)).get_content()
    slack = json.load(open(out["payload_files"]["slack"], encoding="utf-8"))
    assert slack["via"] == "webhook" and slack["env_var"] == "SLACK_WEBHOOK_URL"
    assert slack["payload"]["blocks"][2]["text"]["text"] == "Hello *team*."
    teams = json.load(open(out["payload_files"]["teams"], encoding="utf-8"))
    assert teams["payload"]["attachments"][0]["content"]["actions"][0]["url"] == out["link"]


def test_resend_and_sendgrid_payloads_carry_the_snapshot(mod, tmp_path):
    png = tmp_path / "s.png"
    png.write_bytes(b"\x89PNG fake")
    for provider in ("resend", "sendgrid"):
        c = _comp(mod, tmp_path, render="png", email={"to": ["a@example.com"], "from_addr": "Reports <r@example.com>", "provider": provider})
        files = {}
        c._send_email("S", [], "https://l", "sub", str(png), png.read_bytes(), str(tmp_path), files)
        body = json.load(open(files["email"], encoding="utf-8"))["body"]
        att = body["attachments"][0]
        assert att["content"] == base64.b64encode(b"\x89PNG fake").decode() and att["content_id"]
        assert ("cid:" + att["content_id"]) in json.dumps(body)


def test_config_errors_and_schedule(mod, tmp_path):
    import dagster as dg
    with pytest.raises(ValueError, match="page_url, site_asset_key or site_dir"):
        mod.ScheduledReportDeliveryComponent(asset_name="x", title="t")
    with pytest.raises(ValueError, match="headlines need upstream_asset_key"):
        _comp(mod, tmp_path, headlines=[{"label": "Runs"}])
    with pytest.raises(ValueError, match="smtp_host"):
        _comp(mod, tmp_path, email={"to": ["a@example.com"], "from_addr": "r@example.com"})
    defs = _comp(mod, tmp_path, cron_schedule="0 8 * * 1", timezone="America/New_York", job_selection=["runs"]).build_defs(None)
    s = defs.schedules[0]
    assert s.name == "weekly_report_schedule" and s.cron_schedule == "0 8 * * 1" and s.execution_timezone == "America/New_York"
    assert s.default_status == dg.DefaultScheduleStatus.STOPPED
    mod.ScheduledReportDeliveryComponent.model()  # resolves like `dg check defs`


def test_materializes_in_dagster(mod, tmp_path):
    import dagster as dg
    import pandas as pd

    @dg.asset(name="runs")
    def runs():
        return pd.DataFrame(_rows())

    c = _comp(mod, tmp_path, upstream_asset_key="runs", headlines=[{"label": "Runs"}], slack={"webhook_url_env_var": "SLACK_WEBHOOK_URL"})
    res = dg.materialize([runs, *c.build_defs(None).assets], resources={"io_manager": dg.mem_io_manager})
    assert res.success
    md = [e for e in res.get_asset_materialization_events() if e.asset_key.path == ["weekly_report"]][0].materialization.metadata
    assert md["dry_run"].value is True and "| Runs | 12 |" in md["headlines"].value and md["payload_slack"].value


def test_renders_a_local_site_folder(mod, tmp_path):
    """The real path: serve a folder on 127.0.0.1 and capture it in headless Chromium, with the filters in the URL."""
    pytest.importorskip("playwright")
    site = tmp_path / "site" / "dashboard"
    site.mkdir(parents=True)
    (site / "index.html").write_text(
        '<!doctype html><html><body><script type="application/json" id="dashcfg">{}</script><div id="dash"></div>'
        '<script>document.getElementById("dash").textContent = location.search;</script></body></html>', encoding="utf-8")
    c = _comp(mod, tmp_path, site_dir=str(tmp_path / "site"), page_path="dashboard", render="png", filters={"team": "Data"},
              wait_ms=0, viewport_width=400, viewport_height=300)
    try:
        out = c.deliver(_Log(), now=NOW)
    except Exception as e:  # noqa: BLE001
        if "Executable doesn't exist" in str(e) or "playwright install" in str(e):
            pytest.skip("Chromium is not installed for Playwright")
        raise
    assert out["page_type"] == "dashboard" and out["snapshot"].endswith("snapshot.png")
    assert open(out["snapshot"], "rb").read(4) == b"\x89PNG"
    assert out["render"]["final_url"].endswith("/dashboard/?f.team=Data")
