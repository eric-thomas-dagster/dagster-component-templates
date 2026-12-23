"""metric_threshold_alert: the metric, the conditions, cooldown / recovery state read back from the check's own
history, the dry-run payloads, and the check + schedule in Dagster. Nothing is sent."""
import json
from datetime import datetime, timedelta, timezone

import pytest

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def _rows(fail_this_week=3, fail_last_week=1):
    rows = []
    for i in range(10):  # this week: 10 runs
        rows.append({"team": "Data" if i % 2 == 0 else "Growth", "status": "FAILURE" if i < fail_this_week else "SUCCESS",
                     "credits": 2.0, "started_at": NOW - timedelta(days=1, hours=i)})
    for i in range(10):  # last week: 10 runs
        rows.append({"team": "Data" if i % 2 == 0 else "Growth", "status": "FAILURE" if i < fail_last_week else "SUCCESS",
                     "credits": 1.0, "started_at": NOW - timedelta(days=8, hours=i)})
    return rows


def _alert(mod, tmp_path, **kw):
    base = dict(check_name="failures_alert", asset_key="runs", label="Failures", where={"status": "FAILURE"},
                condition="above", threshold=2, dry_run=True, output_dir=str(tmp_path / "alerts"),
                slack={"webhook_url_env_var": "SLACK_WEBHOOK_URL"}, dashboard_url="https://ops.example.com/dashboard/")
    base.update(kw)
    return mod.MetricThresholdAlertComponent(**base)


class _Log:
    def __init__(self):
        self.warnings = []

    def warning(self, m):
        self.warnings.append(m)

    info = warning


def test_conditions(mod):
    ev = mod.evaluate_condition
    assert ev("above", 5, 6, None, 1) == (True, None)
    assert ev("below", 5, 6, None, 1) == (False, None)
    assert ev("change_above", 2, 10, 7, 1) == (True, 3)
    assert ev("pct_change_below", -20, 70, 100, 1) == (True, -30.0)
    assert ev("pct_change_below", -20, 90, 100, 1)[0] is False
    assert ev("pct_change_above", 10, 5, 0, 1) == (False, None)  # no percent change from zero
    assert ev("change_above", 1, 5, None, 1) == (False, None)  # nothing to compare with yet
    assert ev("no_data", None, None, None, 0) == (True, None)
    assert ev("no_data", None, 3, None, 4) == (False, None)
    assert ev("above", 1, None, None, 0) == (False, None)


def test_metric_period_filters_and_sql(mod, tmp_path):
    a = _alert(mod, tmp_path, time_column="started_at", period="week", filters={"team": "Data"})
    m = a.compute(_rows(), NOW)
    assert m == {"value": 2.0, "previous": 1.0, "rows": 5, "previous_rows": 5}  # Data-team failures: i = 0, 2 this week; 0 last
    s = _alert(mod, tmp_path, where=None, sql="SELECT avg(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) FROM rows",
               format="percent", threshold=0.25, time_column="started_at", period="week")
    pytest.importorskip("duckdb")
    m = s.compute(_rows(), NOW)
    assert m["value"] == pytest.approx(0.3) and m["previous"] == pytest.approx(0.1)
    assert a.compute([], NOW)["value"] == 0 and s.compute([], NOW)["value"] is None


def test_cooldown_reminder_and_recovery(mod):
    d = mod.decide
    assert d(True, None, NOW, 60, False) == ("firing", "alert")
    firing = {"alert_state": "firing", "alert_last_notified_at": (NOW - timedelta(minutes=30)).isoformat()}
    assert d(True, firing, NOW, 60, False) == ("firing", None)  # inside the cooldown
    assert d(True, firing, NOW, 20, False) == ("firing", "reminder")
    assert d(False, firing, NOW, 60, False) == ("ok", None)
    assert d(False, firing, NOW, 60, True) == ("ok", "recovery")
    assert d(False, {"alert_state": "ok"}, NOW, 60, True) == ("ok", None)


def test_evaluate_writes_payloads_and_link(mod, tmp_path):
    a = _alert(mod, tmp_path, time_column="started_at", period="week", filters={"team": ["Data", "Growth"]},
               teams={"webhook_url_env_var": "TEAMS_WEBHOOK_URL"},
               email={"to": ["oncall@example.com"], "from_addr": "alerts@example.com", "provider": "resend"})
    passed, md, desc = a.evaluate(_rows(), [], _Log(), NOW)
    assert passed is False and md["alert_state"] == "firing" and md["alert_notification"] == "alert"
    assert md["alert_value"] == 3 and md["alert_previous"] == 1 and "crossed" in desc
    assert md["dashboard"] == "https://ops.example.com/dashboard/?f.team=Data|Growth&from=2026-12-07"
    sent = {s["channel"]: s for s in md["alert_channels"]}
    assert set(sent) == {"slack", "teams", "email"} and all(s["ok"] and s["dry_run"] for s in sent.values())
    slack = json.load(open(sent["slack"]["file"], encoding="utf-8"))
    assert slack["via"] == "webhook" and "Failures: crossed" in slack["payload"]["text"]
    assert slack["payload"]["blocks"][-1]["elements"][0]["url"] == md["dashboard"]
    teams = json.load(open(sent["teams"]["file"], encoding="utf-8"))["attachments"][0]["content"]
    assert teams["actions"][0]["url"] == md["dashboard"] and teams["body"][2]["facts"][0] == {"title": "Value", "value": "3"}
    email = json.load(open(sent["email"]["file"], encoding="utf-8"))
    assert email["url"] == "https://api.resend.com/emails" and email["api_key_env_var"] == "RESEND_API_KEY"
    assert email["body"]["to"] == ["oncall@example.com"] and "RESEND" not in json.dumps(email["body"])


def test_change_without_period_uses_last_recorded_value(mod, tmp_path):
    a = _alert(mod, tmp_path, where=None, condition="pct_change_below", threshold=-30)
    passed, md, _ = a.evaluate(_rows()[:5], [{"alert_state": "ok", "alert_value": 20}], _Log(), NOW)
    assert passed is False and md["alert_previous"] == 20 and md["alert_value"] == 5


def test_config_errors(mod, tmp_path):
    with pytest.raises(ValueError, match="needs a threshold"):
        _alert(mod, tmp_path, threshold=None)
    with pytest.raises(ValueError, match="needs value"):
        _alert(mod, tmp_path, agg="sum")
    with pytest.raises(ValueError, match="period needs time_column"):
        _alert(mod, tmp_path, period="week")
    with pytest.raises(ValueError, match="slack"):
        _alert(mod, tmp_path, slack={"channel": "C1"})
    _alert(mod, tmp_path, condition="no_data", threshold=None)
    mod.MetricThresholdAlertComponent.model()  # resolves like `dg check defs`


def test_check_in_dagster_with_cooldown_and_recovery(mod, tmp_path):
    import dagster as dg

    data = {"rows": _rows(fail_this_week=3)}

    @dg.asset(name="runs")
    def runs():
        import pandas as pd
        return pd.DataFrame(data["rows"])

    a = _alert(mod, tmp_path, cooldown_minutes=600, notify_on_recovery=True, cron_schedule="*/30 * * * *")
    defs = a.build_defs(None)
    assert [s.name for s in defs.schedules] == ["failures_alert_schedule"]
    assert defs.schedules[0].default_status == dg.DefaultScheduleStatus.STOPPED
    instance = dg.DagsterInstance.ephemeral()

    def run():
        res = dg.materialize([runs, *defs.asset_checks], instance=instance, resources={"io_manager": dg.mem_io_manager})
        ev = res.get_asset_check_evaluations()[0]
        return ev.passed, {k: getattr(v, "value", v) for k, v in ev.metadata.items()}

    passed, md = run()
    assert not passed and md["alert_notification"] == "alert" and md["alert_last_notified_at"]
    passed, md2 = run()
    assert not passed and md2["alert_notification"] == "none"  # cooldown: no repeat
    assert md2["alert_last_notified_at"] == md["alert_last_notified_at"]
    data["rows"] = _rows(fail_this_week=1)
    passed, md3 = run()
    assert passed and md3["alert_notification"] == "recovery" and md3["alert_state"] == "ok"
    passed, md4 = run()
    assert passed and md4["alert_notification"] == "none"
    assert len(list((tmp_path / "alerts").glob("*_slack.json"))) == 2  # the alert and the recovery
