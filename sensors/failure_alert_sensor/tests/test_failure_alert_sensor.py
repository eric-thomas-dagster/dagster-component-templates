"""Failure alert sensor against a real (ephemeral) Dagster instance: real runs, real event logs, dry-run payloads."""
import importlib.util
import json
import logging
import os
import types

import dagster as dg
import pytest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location("failure_alert_sensor_component", os.path.join(HERE, "component.py"))
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)
FailureAlertSensorComponent = mod.FailureAlertSensorComponent

LOG = logging.getLogger("test")
STATE = {"orders_fail": False, "check_pass": True}


@dg.asset(key=["raw", "orders"])
def orders():
    if STATE["orders_fail"]:
        raise Exception("source API returned 503")
    return 1


@dg.asset
def other():
    return 2


@dg.asset_check(asset=orders, name="has_rows")
def has_rows():
    return dg.AssetCheckResult(passed=STATE["check_pass"])


@dg.asset_check(asset=orders, name="soft", )
def soft():
    return dg.AssetCheckResult(passed=False, severity=dg.AssetCheckSeverity.WARN)


def _run(instance, *assets, checks=(), fail_ok=True):
    return dg.materialize(list(assets), instance=instance, raise_on_error=False,
                          selection=None) if not checks else dg.materialize(list(assets) + list(checks), instance=instance, raise_on_error=False)


def _component(tmp_path, **kw):
    attrs = dict(sensor_name="notify_orders", assets=["raw/orders"], checks=["raw/orders:has_rows", "raw/orders:soft"],
                 ui_url="https://acme.dagster.cloud/prod", slack={"webhook_url_env_var": "SLACK_WEBHOOK_URL", "mention": "<!here>"},
                 teams={"webhook_url_env_var": "TEAMS_WEBHOOK_URL"}, dry_run=True, output_dir=str(tmp_path / "out"))
    attrs.update(kw)
    return FailureAlertSensorComponent(**attrs)


def test_alerts_once_per_failure_streak_and_on_recovery(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    c = _component(tmp_path, notify_on_recovery=True)
    cursor, res = c.tick(instance, None, LOG, now=0)          # first tick only sets the cursor
    assert res == [] and json.loads(cursor)["after"] == 0

    STATE.update(orders_fail=True)
    _run(instance, orders, other)
    cursor, res = c.tick(instance, cursor, LOG)
    assert [r["message"]["title"] for r in res] == ["🔴 asset raw/orders failed"]
    m = res[0]["message"]
    assert "source API returned 503" in m["body"]
    assert m["link"].startswith("https://acme.dagster.cloud/prod/runs/")
    assert dict(m["facts"])["Launched by"] == "unknown"
    assert {s["channel"] for s in res[0]["sent"]} == {"slack", "teams"} and all(s["ok"] and s["dry_run"] for s in res[0]["sent"])
    slack = json.load(open([s for s in res[0]["sent"] if s["channel"] == "slack"][0]["file"], encoding="utf-8"))
    assert slack["via"] == "webhook" and slack["payload"]["text"].startswith("<!here> 🔴")
    assert json.loads(cursor)["failing"].keys() == {"raw/orders"}

    _run(instance, orders)                                      # still failing: no second alert
    cursor, res = c.tick(instance, cursor, LOG)
    assert res == []

    cursor, res = c.tick(instance, cursor, LOG)                 # nothing new
    assert res == []

    STATE.update(orders_fail=False)
    _run(instance, orders)
    cursor, res = c.tick(instance, cursor, LOG)
    assert [r["message"]["title"] for r in res] == ["✅ asset raw/orders recovered"]
    assert res[0]["message"]["body"].startswith("It works again")
    assert json.loads(cursor)["failing"] == {}


def test_checks_fail_and_warnings_are_opt_in(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    c = _component(tmp_path, assets=None)
    cursor, _ = c.tick(instance, None, LOG, now=0)
    STATE.update(orders_fail=False, check_pass=False)
    _run(instance, orders, checks=[has_rows, soft])
    cursor, res = c.tick(instance, cursor, LOG)
    assert [r["message"]["title"] for r in res] == ["🔴 check has_rows on raw/orders failed"]   # soft is WARN: skipped

    c2 = _component(tmp_path, assets=None, include_warnings=True)
    cur2, _ = c2.tick(instance, None, LOG, now=0)
    cur2, res2 = c2.tick(instance, cur2, LOG)
    assert sorted(r["message"]["title"] for r in res2) == ["🔴 check has_rows on raw/orders failed", "🔴 check soft on raw/orders failed"]

    STATE.update(check_pass=True)
    _run(instance, orders, checks=[has_rows])
    cursor, res = c.tick(instance, cursor, LOG)                 # recovery without notify_on_recovery: silent, but cleared
    assert res == [] and json.loads(cursor)["failing"] == {}
    STATE.update(check_pass=True)


def test_a_check_that_never_ran_in_a_failed_run_counts_as_failed(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    c = _component(tmp_path, assets=None, checks=["raw/orders:has_rows"])
    cursor, _ = c.tick(instance, None, LOG, now=0)
    STATE.update(orders_fail=True)
    _run(instance, orders, checks=[has_rows])
    cursor, res = c.tick(instance, cursor, LOG)
    STATE.update(orders_fail=False)
    assert [r["message"]["title"] for r in res] == ["🔴 check has_rows on raw/orders failed"]
    assert "503" in res[0]["message"]["body"]


def test_runs_launched_by_a_schedule_or_retry_say_so():
    assert mod.launched_by({"dagster/schedule_name": "daily"}) == "schedule daily"
    assert mod.launched_by({"dagster/parent_run_id": "abcdef123456", "dagster/schedule_name": "daily"}) == "retry of abcdef12"
    assert mod.launched_by({"dagster/sensor_name": "s"}) == "sensor s"
    assert mod.launched_by({"user": "pat@acme.com"}) == "pat@acme.com"


def test_label_and_email_payload(tmp_path):
    note = {"kind": "alert", "target": "raw/orders", "why": "boom",
            "run": {"run_id": "1234567890ab", "status": "FAILURE", "ts": 10, "tags": {"dagster/sensor_name": "s"}, "job": "nightly"}}
    m = mod.message(note, None, "Orders sync")
    assert m["title"] == "🔴 Orders sync failed" and m["link"] is None and ("Job", "nightly") in m["facts"]
    email = mod.EmailTarget(to=["pat@acme.com"], from_addr="alerts@acme.com", provider="resend")
    sent = mod.send_notifications(kind="alert", title=m["title"], body=m["body"], facts=m["facts"], link=None, link_label="Open",
                                  email=email, slack=None, teams=None, dry_run=True, out_dir=str(tmp_path), log=LOG)
    body = json.load(open(sent[0]["file"], encoding="utf-8"))
    assert body["api_key_env_var"] == "RESEND_API_KEY" and body["body"]["to"] == ["pat@acme.com"]


def test_validation():
    base = dict(sensor_name="n", slack={"webhook_url_env_var": "SLACK_WEBHOOK_URL"})
    with pytest.raises(Exception, match="assets and / or checks"):
        FailureAlertSensorComponent(**base)
    with pytest.raises(Exception, match="<asset key>:<check name>"):
        FailureAlertSensorComponent(**base, checks=["orders"])
    with pytest.raises(Exception, match="at least one of"):
        FailureAlertSensorComponent(sensor_name="n", assets=["a"])
    with pytest.raises(Exception, match="environment variable"):
        FailureAlertSensorComponent(sensor_name="n", assets=["a"], slack={"webhook_url_env_var": "https://hooks.slack.com/x"})
    with pytest.raises(Exception, match="dry_run needs output_dir"):
        FailureAlertSensorComponent(**base, assets=["a"], dry_run=True)


def test_builds_a_sensor(tmp_path):
    c = _component(tmp_path, default_status="stopped", requested_by="@pat")
    defs = c.build_defs(None)
    s = defs.resolve_sensor_def("notify_orders")
    assert s.default_status == dg.DefaultSensorStatus.STOPPED and "Requested by @pat" in s.description
    instance = dg.DagsterInstance.ephemeral()
    ctx = dg.build_sensor_context(instance=instance)
    result = s(ctx)
    assert json.loads(result.cursor)["failing"] == {}


_DAILY = dg.StaticPartitionsDefinition(["2025-01-01", "2025-01-02"])


@dg.asset(key=["raw", "events"], partitions_def=_DAILY)
def events():
    return 1


@dg.asset_check(asset=events, name="fresh_rows")
def fresh_rows():
    return dg.AssetCheckResult(passed=False, metadata={"row_count": 0, "expected_min": 10, "table": "raw.events",
                                                       "x_extra": 1, "y_extra": 2})


def _slack_payload(res):
    return json.load(open(next(s["file"] for s in res[0]["sent"] if s["channel"] == "slack"), encoding="utf-8"))["payload"]


def test_check_details_are_opt_in(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    base = dict(assets=None, checks=["raw/events:fresh_rows"], teams=None)
    plain = _component(tmp_path / "plain", **base)
    detailed = _component(tmp_path / "detailed", include_check_details=True, check_details_max_metadata=3, **base)
    cur_plain, _ = plain.tick(instance, None, LOG, now=0)
    cur_det, _ = detailed.tick(instance, None, LOG, now=0)
    dg.materialize([events, fresh_rows], instance=instance, partition_key="2025-01-02", raise_on_error=False)

    _, res = plain.tick(instance, cur_plain, LOG)
    facts = dict(res[0]["message"]["facts"])
    assert "Partition" not in facts and "row_count" not in facts   # default unchanged

    _, res = detailed.tick(instance, cur_det, LOG)
    facts = res[0]["message"]["facts"]
    assert ("Check", "fresh_rows") in facts
    assert ("Partition", "2025-01-02") in facts
    assert ("row_count", "0") in facts and ("expected_min", "10") in facts and ("table", "raw.events") in facts
    assert not any(k in ("x_extra", "y_extra") for k, _ in facts)                           # capped at 3 entries
    text = json.dumps(_slack_payload(res))
    assert "2025-01-02" in text and "row_count" in text and "fresh_rows" in text


def test_a_failed_check_is_named_next_to_the_label_with_its_reason():
    said = types.SimpleNamespace(asset_key=dg.AssetKey("bot"), check_name="usual_cost", passed=False, severity=dg.AssetCheckSeverity.ERROR, description="Twice as much as usual.", metadata={})
    event = types.SimpleNamespace(dagster_event=types.SimpleNamespace(event_type_value="ASSET_CHECK_EVALUATION", event_specific_data=said))
    why = mod.outcomes_of_run("SUCCESS", [event], set(), {"bot:usual_cost"}, False)["bot:usual_cost"]["why"]
    m = mod.message({"kind": "alert", "target": "bot:usual_cost", "why": why, "run": {"run_id": "1234567890ab", "status": "SUCCESS", "ts": 10}}, None, "Bot")
    assert m["title"] == "🔴 Bot: check usual_cost failed"
    assert m["body"] == "Twice as much as usual." and ("Asset", "bot") in m["facts"] and ("Check", "usual_cost") in m["facts"]


def test_an_answer_from_a_service_reads_as_what_it_said():
    why = ('litellm.exceptions.NotFoundError: litellm.NotFoundError: AnthropicException - {"type":"error","error":'
           '{"type":"not_found_error","message":"model: no-such-model"},"request_id":"req_1"}')
    assert mod.plain_reason(why) == "Not found error: model: no-such-model"
    assert mod.plain_reason("requests.exceptions.ConnectionError: no route to host") == "No route to host"
    assert mod.plain_reason("KeyError: 'id'") == "KeyError: 'id'"


def test_slack_gets_a_title_the_reason_and_one_quiet_line(tmp_path):
    run = {"run_id": "1234567890", "status": "FAILURE", "ts": 1.0, "tags": {}, "job": None}
    m = mod.message({"kind": "alert", "target": "bot", "run": run, "why": "a <b> & c"}, "https://acme.dagster.cloud/prod", "Bot")
    [sent] = mod.send_notifications(kind="alert", title=m["title"], body=m["body"], facts=m["facts"], link=m["link"], link_label="Open the run",
                                    email=None, slack=mod.SlackTarget(webhook_url_env_var="X"), teams=None, dry_run=True, out_dir=str(tmp_path), log=None)
    blocks = json.load(open(sent["file"], encoding="utf-8"))["payload"]["blocks"]
    assert [b["type"] for b in blocks] == ["header", "section", "context", "actions"]
    assert blocks[0]["text"]["text"] == "🔴 Bot failed" and blocks[1]["text"]["text"] == "A &lt;b&gt; &amp; c"
    assert blocks[2]["elements"][0]["text"] == "Asset: bot  ·  Run: 12345678"   # not who launched it, when that's unknown


def test_runs_open_on_dagster_plus_without_being_told_where(monkeypatch):
    class Plus:
        dagit_url = "https://acme.dagster.cloud/"
    monkeypatch.delenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", raising=False)
    assert mod.run_base(None, Plus()) is None
    monkeypatch.setenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "prod")
    assert mod.run_base(None, Plus()) == "https://acme.dagster.cloud/prod"
    assert mod.run_base("https://mine", Plus()) == "https://mine"
    assert mod.run_base(None, object()) is None
