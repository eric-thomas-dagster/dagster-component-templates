"""AssetCheckAlertSensorComponent against a real ephemeral instance: assets with @asset_check checks are materialized,
the sensor is evaluated with build_sensor_context, and only HTTP is faked (requests.post is monkeypatched)."""
import json
import sys

import dagster as dg
import pytest
import requests

# ---------------------------------------------------------------------------- the assets under watch
# FLAGS[name] = (passed, severity) for each check; "raise" makes the check error.
FLAGS: dict = {}


def _result(name: str) -> dg.AssetCheckResult:
    flag = FLAGS.get(name, (True, "ERROR"))
    if flag == "raise":
        raise RuntimeError(f"{name} blew up")
    passed, sev = flag
    return dg.AssetCheckResult(passed=passed, severity=dg.AssetCheckSeverity[sev], description=None if passed else f"{name} is off",
                               metadata={"diff": 1234.5, "detail": "x" * 500})


@dg.asset
def orders():
    return 1


@dg.asset_check(asset=orders)
def revenue_reconciliation():
    return _result("revenue_reconciliation")


@dg.asset_check(asset=orders)
def not_null_id():
    return _result("not_null_id")


@dg.asset_check(asset=orders)
def row_count():
    return _result("row_count")


@dg.asset
def customers():
    return 1


@dg.asset_check(asset=customers)
def not_null_email():
    return _result("not_null_email")


DAILY = dg.DailyPartitionsDefinition(start_date="2024-01-01")


@dg.asset(partitions_def=DAILY)
def daily_revenue():
    return 1


@dg.asset_check(asset=daily_revenue, partitions_def=DAILY)   # partition-aware check: the evaluation carries the partition
def reconcile(context):
    return _result("reconcile")


@dg.asset_check(asset=daily_revenue)   # plain check: partition=None on the evaluation, taken from the run's tag
def plain_reconcile():
    return _result("plain_reconcile")


ALL = [orders, customers, revenue_reconciliation, not_null_id, row_count, not_null_email]
DEFS = dg.Definitions(assets=[orders, customers, daily_revenue],
                      asset_checks=[revenue_reconciliation, not_null_id, row_count, not_null_email, reconcile, plain_reconcile])


def run(instance, **flags):
    FLAGS.clear()
    FLAGS.update(flags)
    return dg.materialize(ALL, instance=instance, raise_on_error=False)


# ---------------------------------------------------------------------------- harness

class Http:
    def __init__(self):
        self.calls = []

    def __call__(self, url, json=None, headers=None, timeout=None):
        self.calls.append({"url": url, "json": json, "headers": headers or {}})

        class R:
            status_code = 200
            text = "ok"

            @staticmethod
            def json():
                return {"ok": True}
        return R()

    def to(self, host):
        return [c for c in self.calls if host in c["url"]]


@pytest.fixture()
def http(monkeypatch):
    h = Http()
    monkeypatch.setattr(requests, "post", h)
    monkeypatch.setenv("SLACK_URL", "https://hooks.slack.test/abc")
    monkeypatch.setenv("TEAMS_URL", "https://teams.test/hook")
    monkeypatch.setenv("PD_KEY", "pd-routing-key")
    monkeypatch.setenv("HOOK_URL", "https://hook.test/in")
    monkeypatch.setenv("HOOK_AUTH", "Bearer t0k")
    monkeypatch.delenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", raising=False)
    return h


class Sensor:
    def __init__(self, mod, instance, **attrs):
        attrs.setdefault("sensor_name", "check_alerts")
        attrs.setdefault("ui_url", "https://acme.dagster.cloud/prod")
        self.comp = mod.AssetCheckAlertSensorComponent(**attrs)
        self.sensor = next(iter(self.comp.build_defs(None).sensors))
        self.instance, self.cursor = instance, None
        self.tick()   # first tick sets the cursor at the end of the log

    def tick(self):
        data = self.sensor.evaluate_tick(dg.build_sensor_context(instance=self.instance, cursor=self.cursor, definitions=DEFS))
        self.cursor = data.cursor
        return data

    @property
    def state(self):
        return json.loads(self.cursor)


SLACK = {"webhook_url_env_var": "SLACK_URL"}
PD = {"routing_key_env_var": "PD_KEY"}


def slack_titles(http):
    return [c["json"]["blocks"][0]["text"]["text"] for c in http.to("slack")]


# ---------------------------------------------------------------------------- validation / build

def test_build_defs_without_env_vars_and_default_status(mod, monkeypatch):
    for k in ("SLACK_URL", "PD_KEY"):
        monkeypatch.delenv(k, raising=False)
    comp = mod.AssetCheckAlertSensorComponent(sensor_name="s", rules=[{"checks": ["orders:revenue_*"], "slack": SLACK, "pagerduty": PD}])
    sensor = next(iter(comp.build_defs(None).sensors))
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED
    assert sensor.minimum_interval_seconds == 60
    assert comp.rules[0].alert_on == ["failed_error", "execution_failure"]


@pytest.mark.parametrize("rules, err", [
    ([], "at least one rule"),
    ([{"checks": ["orders"], "slack": SLACK}], "must be <asset key>:<check name>"),
    ([{"checks": ["orders:x"]}], "at least one destination"),
    ([{"checks": ["orders:x"], "slack": {"channel": "C1"}}], "webhook_url_env_var, or bot_token_env_var"),
    ([{"checks": ["orders:x"], "pagerduty": {"routing_key_env_var": "abc-123-secret"}}], "must name an environment variable"),
    ([{"checks": ["orders:x"], "slack": SLACK}, {"checks": ["orders:x"], "slack": SLACK}], "distinct `name`s"),
    ([{"checks": ["orders:x"], "slack": SLACK, "alert_on": []}], "alert_on"),
])
def test_validation(mod, rules, err):
    with pytest.raises(Exception, match=err):
        mod.AssetCheckAlertSensorComponent(sensor_name="s", rules=rules)


# ---------------------------------------------------------------------------- selection

def test_only_the_selected_check_alerts(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "slack": SLACK}])
    run(instance, revenue_reconciliation=(False, "ERROR"), not_null_id=(False, "ERROR"), not_null_email=(False, "ERROR"))
    s.tick()
    titles = slack_titles(http)
    assert len(titles) == 1 and "orders:revenue_reconciliation" in titles[0]
    body = http.to("slack")[0]["json"]
    text = json.dumps(body)
    assert "revenue_reconciliation is off" in text and "diff" in text and "1234.5" in text
    assert "x" * 199 in text and "x" * 201 not in text   # metadata truncated
    assert "https://acme.dagster.cloud/prod/assets/orders?view=checks&checkDetail=revenue_reconciliation" in text


def test_globs_and_excludes(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["*:not_null_*"], "exclude_checks": ["customers:*"], "slack": SLACK}])
    run(instance, revenue_reconciliation=(False, "ERROR"), not_null_id=(False, "ERROR"), not_null_email=(False, "ERROR"))
    s.tick()
    titles = slack_titles(http)
    assert len(titles) == 1 and "orders:not_null_id" in titles[0]


def test_severity_filters(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"name": "err", "checks": ["orders:*"], "slack": SLACK}])
    run(instance, row_count=(False, "WARN"))
    s.tick()
    assert http.calls == []   # WARN not alerted by default
    s2 = Sensor(mod, instance, rules=[{"name": "warn", "checks": ["orders:*"], "alert_on": ["failed_warn"], "slack": SLACK}])
    run(instance, row_count=(False, "WARN"), not_null_id=(False, "ERROR"))
    s2.tick()
    titles = slack_titles(http)
    assert len(titles) == 1 and "orders:row_count" in titles[0]


# ---------------------------------------------------------------------------- noise control

def test_state_change_dedupe_across_ticks(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "slack": SLACK}])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    s.tick()
    assert len(http.calls) == 1
    run(instance)   # passes: recovery, but notify_on_recovery is off
    s.tick()
    assert len(http.calls) == 1
    run(instance, revenue_reconciliation=(False, "ERROR"))   # fails again: new alert
    s.tick()
    assert len(http.calls) == 2


def test_realert_interval(mod, instance, http, monkeypatch):
    clock = [1_000_000.0]
    monkeypatch.setattr(mod, "_now", lambda: clock[0])
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "realert_after_minutes": 30, "slack": SLACK}])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    clock[0] += 10 * 60
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    assert len(http.calls) == 1
    clock[0] += 25 * 60
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    titles = slack_titles(http)
    assert len(titles) == 2 and "still failing" in titles[1] and "Failing for 35m" in titles[1] + json.dumps(http.calls[1]["json"])
    clock[0] += 60
    s.tick()   # no new evaluation: no re-alert
    assert len(http.calls) == 2


def test_recovery_and_pagerduty_resolve(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "notify_on_recovery": True, "slack": SLACK, "pagerduty": PD}])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    run(instance)
    s.tick()
    pd = [c["json"] for c in http.to("pagerduty")]
    assert [p["event_action"] for p in pd] == ["trigger", "resolve"]
    assert pd[0]["dedup_key"] == pd[1]["dedup_key"] == "dagster-check:orders:revenue_reconciliation"
    assert pd[0]["routing_key"] == "pd-routing-key" and pd[0]["payload"]["severity"] == "error"
    assert pd[0]["payload"]["component"] == "orders" and pd[0]["payload"]["group"] == "revenue_reconciliation"
    assert pd[0]["links"][0]["href"].endswith("checkDetail=revenue_reconciliation")
    titles = slack_titles(http)
    assert "failed" in titles[0] and "recovered" in titles[1]
    assert s.state["failing"] == {}


def test_pagerduty_resolves_even_without_chat_recovery(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "slack": SLACK, "pagerduty": PD}])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    run(instance)
    s.tick()
    assert [c["json"]["event_action"] for c in http.to("pagerduty")] == ["trigger", "resolve"]
    assert len(http.to("slack")) == 1


def test_execution_failure(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "slack": SLACK, "pagerduty": PD}])
    res = run(instance, revenue_reconciliation="raise", not_null_id="raise")
    assert not res.success
    s.tick()
    titles = slack_titles(http)
    assert len(titles) == 1 and "orders:revenue_reconciliation" in titles[0]
    assert "failed to execute" in json.dumps(http.to("slack")[0]["json"])
    assert s.state["pending"] == {}
    run(instance)
    s.tick()
    assert [c["json"]["event_action"] for c in http.to("pagerduty")] == ["trigger", "resolve"]


def test_execution_failure_not_alerted_when_not_selected_condition(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "alert_on": ["failed_error"], "slack": SLACK}])
    run(instance, revenue_reconciliation="raise")
    s.tick()
    assert http.calls == [] and s.state["pending"] == {}


def run_partition(instance, part, **flags):
    FLAGS.clear()
    FLAGS.update(flags)
    return dg.materialize([daily_revenue, reconcile, plain_reconcile], instance=instance, partition_key=part, raise_on_error=False)


@pytest.mark.parametrize("check", ["reconcile", "plain_reconcile"])
def test_per_partition_dedup_keys_and_rollup(mod, instance, http, check):
    s = Sensor(mod, instance, rules=[
        {"name": "per", "checks": [f"daily_revenue:{check}"], "pagerduty": PD},
        {"name": "roll", "checks": [f"daily_revenue:{check}"], "partition_mode": "rollup", "webhook": {"url_env_var": "HOOK_URL"}},
    ])
    run_partition(instance, "2024-01-01", **{check: (False, "ERROR")})
    run_partition(instance, "2024-01-02", **{check: (False, "ERROR")})
    s.tick()
    pd = [c["json"] for c in http.to("pagerduty")]
    assert sorted(p["dedup_key"] for p in pd) == [f"dagster-check:daily_revenue:{check}:2024-01-01",
                                                  f"dagster-check:daily_revenue:{check}:2024-01-02"]
    hooks = [c["json"] for c in http.to("hook.test")]
    assert len(hooks) == 1 and hooks[0]["partitions"] == ["2024-01-01"]   # rollup: one alert per check
    run_partition(instance, "2024-01-01")
    s.tick()
    assert [c["json"]["event_action"] for c in http.to("pagerduty")][-1] == "resolve"
    assert http.to("pagerduty")[-1]["json"]["dedup_key"].endswith(":2024-01-01")
    assert len(http.to("hook.test")) == 1   # rollup still failing on 01-02, and no recovery notice configured
    run_partition(instance, "2024-01-02")
    s.tick()
    assert len(http.to("pagerduty")) == 4
    assert s.state["failing"] == {}


def test_partitioned_execution_failure(mod, instance, http):
    s = Sensor(mod, instance, rules=[{"checks": ["daily_revenue:reconcile"], "pagerduty": PD}])
    run_partition(instance, "2024-01-03", reconcile="raise")
    s.tick()
    pd = [c["json"] for c in http.to("pagerduty")]
    assert len(pd) == 1 and pd[0]["dedup_key"] == "dagster-check:daily_revenue:reconcile:2024-01-03"


def test_dry_run_sends_nothing(mod, instance, http):
    s = Sensor(mod, instance, dry_run=True, rules=[{"checks": ["orders:*"], "slack": SLACK, "pagerduty": PD, "teams": {"webhook_url_env_var": "TEAMS_URL"}}])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    data = s.tick()
    assert http.calls == []
    assert "dry run" in (data.skip_message or "")
    assert s.state["failing"]   # the state still advances


def test_multiple_rules_route_to_different_destinations(mod, instance, http):
    s = Sensor(mod, instance, rules=[
        {"name": "page", "checks": ["orders:revenue_reconciliation"], "pagerduty": PD},
        {"name": "chat", "checks": ["*:*"], "exclude_checks": ["orders:revenue_reconciliation"], "teams": {"webhook_url_env_var": "TEAMS_URL"}},
    ])
    run(instance, revenue_reconciliation=(False, "ERROR"), not_null_email=(False, "ERROR"))
    s.tick()
    assert len(http.to("pagerduty")) == 1 and "revenue_reconciliation" in json.dumps(http.to("pagerduty")[0]["json"])
    teams = http.to("teams.test")
    assert len(teams) == 1 and "customers:not_null_email" in json.dumps(teams[0]["json"])


# ---------------------------------------------------------------------------- payload shapes

def test_payload_shapes(mod, instance, http, monkeypatch):
    monkeypatch.setenv("SLACK_BOT", "xoxb-test")
    monkeypatch.setitem(sys.modules, "slack_sdk", None)   # without the package it's a plain request; with it: tests/test_slack_functions.py
    s = Sensor(mod, instance, rules=[
        {"name": "a", "checks": ["orders:revenue_reconciliation"], "notify_on_recovery": True,
         "slack": {"bot_token_env_var": "SLACK_BOT", "channel": "C123", "mention": "<!here>"},
         "teams": {"webhook_url_env_var": "TEAMS_URL"},
         "pagerduty": {"routing_key_env_var": "PD_KEY", "severity": "critical", "source": "prod"},
         "webhook": {"url_env_var": "HOOK_URL", "authorization_env_var": "HOOK_AUTH"}},
        {"name": "b", "checks": ["orders:revenue_reconciliation"], "slack": SLACK},
    ])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    bot = http.to("slack.com/api/chat.postMessage")[0]
    assert bot["headers"]["Authorization"] == "Bearer xoxb-test" and bot["json"]["channel"] == "C123"
    assert bot["json"]["text"].startswith("<!here> ") and bot["json"]["blocks"][-1]["type"] == "actions"
    hook = http.to("hooks.slack.test")[0]["json"]
    assert "channel" not in hook and hook["blocks"][0]["type"] == "section"
    card = http.to("teams.test")[0]["json"]["attachments"][0]
    assert card["contentType"] == "application/vnd.microsoft.card.adaptive"
    assert card["content"]["type"] == "AdaptiveCard" and card["content"]["actions"][0]["type"] == "Action.OpenUrl"
    pd = http.to("events.pagerduty.com/v2/enqueue")[0]["json"]
    assert pd["payload"]["severity"] == "critical" and pd["payload"]["source"] == "prod" and pd["event_action"] == "trigger"
    wh = http.to("hook.test")[0]
    assert wh["headers"]["Authorization"] == "Bearer t0k"
    assert wh["json"]["event"] == "asset_check.failed" and wh["json"]["asset_key"] == "orders"
    assert wh["json"]["check_name"] == "revenue_reconciliation" and wh["json"]["severity"] == "ERROR"
    assert wh["json"]["metadata"]["diff"] == "1234.5"
    run(instance)
    http.calls.clear()
    s.tick()
    assert json.loads(json.dumps(http.to("hook.test")[0]["json"]))["event"] == "asset_check.recovered"
    assert not http.to("slack.com/api/chat.postMessage")[0]["json"]["text"].startswith("<!here>")
    assert http.to("hooks.slack.test") == []   # rule b has no notify_on_recovery


def test_failed_destination_does_not_stop_others(mod, instance, http, monkeypatch):
    monkeypatch.delenv("TEAMS_URL")
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "teams": {"webhook_url_env_var": "TEAMS_URL"}, "slack": SLACK}])
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s.tick()
    assert len(http.to("slack")) == 1


def test_first_tick_skips_history(mod, instance, http):
    run(instance, revenue_reconciliation=(False, "ERROR"))
    s = Sensor(mod, instance, rules=[{"checks": ["orders:*"], "slack": SLACK}])
    s.tick()
    assert http.calls == []


def test_small_batches_keep_order(mod, instance, http):
    """Catching up over many runs in small batches applies fail / pass in log order: run 1 errors, run 2 passes,
    run 3 fails (ERROR). Expect alert (execution failure), recovery, alert -- and the check failing at the end."""
    s = Sensor(mod, instance, max_events_per_tick=10,
               rules=[{"checks": ["customers:not_null_email"], "notify_on_recovery": True, "slack": SLACK}])
    run(instance, not_null_email="raise")
    run(instance)
    run(instance, not_null_email=(False, "ERROR"))
    for _ in range(6):
        s.tick()
    titles = slack_titles(http)
    assert len(titles) == 3, titles
    assert "failed" in titles[0] and "recovered" in titles[1] and "failed" in titles[2]
    texts = [json.dumps(c["json"]) for c in http.to("slack")]
    assert "failed to execute" in texts[0] and "severity ERROR" in texts[2]
    assert s.state["pending"] == {} and len(s.state["failing"]) == 1


def test_superseded_by_later_run_still_alerts_in_order(mod, instance, http):
    """Both runs finish between two ticks: the errored run's execution failure is applied before the later pass."""
    s = Sensor(mod, instance, rules=[{"checks": ["orders:revenue_reconciliation"], "pagerduty": PD}])
    run(instance, revenue_reconciliation="raise")
    run(instance)
    s.tick()
    assert [c["json"]["event_action"] for c in http.to("pagerduty")] == ["trigger", "resolve"]
    assert s.state["failing"] == {} and s.state["pending"] == {}
