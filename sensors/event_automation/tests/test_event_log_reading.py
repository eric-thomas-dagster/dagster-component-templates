"""Triggers that read the event log: every storage, every page, once per event."""
import contextlib

import dagster as dg
import pytest

from .conftest import load_component_module

comp_mod = load_component_module()

STORAGES = {
    "one_file_per_run": {},
    "one_log": {
        "event_log_storage": {
            "module": "dagster._core.storage.event_log",
            "class": "ConsolidatedSqliteEventLogStorage",
            "config": {"base_dir": None},
        }
    },
}


@pytest.fixture(params=list(STORAGES))
def instance(request, tmp_path):
    overrides = STORAGES[request.param]
    if overrides:
        overrides = {"event_log_storage": {**overrides["event_log_storage"], "config": {"base_dir": str(tmp_path / "log")}}}
    with dg.instance_for_test(overrides=overrides) as inst:
        yield inst


@dg.asset
def bad():
    raise RuntimeError("exited 4")


@dg.asset
def good():
    return 1


def _check(passed):
    @dg.asset_check(asset="good", name="quality")
    def quality():
        return dg.AssetCheckResult(passed=passed)

    return quality


class Watcher:
    """One sensor, looked at again and again with the cursor it saved."""

    def __init__(self, instance, build, trigger):
        action = comp_mod.MaterializeAction(asset_keys=["alert"], partition_key="{run_id}|{asset_key}")
        self.sensor = build("t", trigger, [action], dg.DefaultSensorStatus.STOPPED)
        self.instance, self.cursor = instance, None

    def look(self):
        ctx = dg.build_sensor_context(instance=self.instance, cursor=self.cursor)
        result = self.sensor(ctx)
        assert "failed" not in (getattr(result, "skip_message", None) or "")
        self.cursor = ctx.cursor
        return len(getattr(result, "run_requests", None) or [])


def _step_errors(instance, **kw):
    return Watcher(instance, comp_mod._build_step_error_sensor, comp_mod.StepErrorTrigger(asset_keys=["bad"], **kw))


def _fail(instance, times=1):
    for _ in range(times):
        dg.materialize([bad], instance=instance, raise_on_error=False)


def test_each_failure_fires_once(instance):
    watcher = _step_errors(instance)
    assert watcher.look() == 0
    for _ in range(3):
        _fail(instance)
        assert watcher.look() == 1
        assert watcher.look() == 0
    _fail(instance, 2)
    assert watcher.look() == 2


def test_stored_failures_fire_unless_skipped(instance):
    _fail(instance, 2)
    assert _step_errors(instance).look() == 2
    watcher = _step_errors(instance, skip_past_events=True)
    assert watcher.look() == 0
    _fail(instance)
    assert watcher.look() == 1
    assert watcher.look() == 0


def test_skipping_past_events_with_an_empty_log(instance):
    watcher = _step_errors(instance, skip_past_events=True)
    assert watcher.look() == 0
    _fail(instance)
    assert watcher.look() == 1


def test_a_run_that_changes_later_does_not_fire_again(instance):
    watcher = _step_errors(instance)
    _fail(instance)
    assert watcher.look() == 1
    for run in instance.get_runs():
        instance.add_run_tags(run.run_id, {"seen_by": "ops"})
    assert watcher.look() == 0


def test_more_events_than_one_page(instance, monkeypatch):
    real = comp_mod._new_events
    monkeypatch.setattr(comp_mod, "_new_events", lambda *a, **k: real(*a, **{**k, "limit": 2}))
    _fail(instance, 5)
    watcher = _step_errors(instance)
    assert [watcher.look() for _ in range(4)] == [2, 2, 1, 0]


def test_a_failed_check_after_a_page_of_passed_ones(instance, monkeypatch):
    real = comp_mod._new_events
    monkeypatch.setattr(comp_mod, "_new_events", lambda *a, **k: real(*a, **{**k, "limit": 2}))
    watcher = Watcher(
        instance, comp_mod._build_asset_check_failed_sensor, comp_mod.AssetCheckFailedTrigger(check_names=["quality"])
    )
    for _ in range(5):
        dg.materialize([good, _check(True)], instance=instance)
    dg.materialize([good, _check(False)], instance=instance)
    assert sum(watcher.look() for _ in range(5)) == 1
    assert watcher.look() == 0


def test_severity_only_counts_failed_checks(instance):
    watcher = Watcher(
        instance, comp_mod._build_asset_check_severity_sensor, comp_mod.AssetCheckSeverityTrigger(severity="ERROR")
    )
    dg.materialize([good, _check(True)], instance=instance)
    assert watcher.look() == 0
    dg.materialize([good, _check(False)], instance=instance)
    assert (watcher.look(), watcher.look()) == (1, 0)


def test_a_message_about_a_materialization_is_sent_once(instance, monkeypatch):
    sent = []
    monkeypatch.setattr(comp_mod, "_execute_action", lambda action, tokens, log, instance=None: sent.append(tokens["asset_key"]))
    sensor = comp_mod._build_asset_materialized_sensor(
        "t", comp_mod.AssetMaterializedTrigger(asset_keys=["good"]),
        [comp_mod.LogAction(message="done")], dg.DefaultSensorStatus.STOPPED,
    )
    defs, cursor = dg.Definitions(assets=[good], sensors=[sensor]), None
    for expected in (0, 1, 1, 2, 2):
        if expected > len(sent):
            dg.materialize([good], instance=instance)
        ctx = dg.build_sensor_context(instance=instance, cursor=cursor, definitions=defs)
        cursor = defs.resolve_sensor_def("t").evaluate_tick(ctx).cursor
        assert len(sent) == expected


def test_op_output_and_metadata_match(instance):
    outputs = Watcher(instance, comp_mod._build_op_output_sensor, comp_mod.OpOutputTrigger(step_key_pattern="^good$"))
    rows = Watcher(
        instance, comp_mod._build_metadata_match_sensor,
        comp_mod.MetadataMatchTrigger(asset_key="good", metadata_key="rows", include_observations=True),
    )
    for _ in range(2):
        dg.materialize([good], instance=instance)
        instance.report_runless_asset_event(dg.AssetMaterialization("good", metadata={"rows": 1}))
        instance.report_runless_asset_event(dg.AssetObservation("good", metadata={"rows": 1}))
        assert (outputs.look(), outputs.look()) == (1, 0)
        assert (rows.look(), rows.look()) == (2, 0)


def test_observations_and_partitions(instance):
    seen = Watcher(instance, comp_mod._build_asset_observation_sensor, comp_mod.AssetObservationTrigger(asset_keys=["good"]))
    parts = Watcher(
        instance, comp_mod._build_asset_partition_materialized_sensor,
        comp_mod.AssetPartitionMaterializedTrigger(asset_keys=["good"], partition_key="2026-03-02"),
    )
    instance.report_runless_asset_event(dg.AssetObservation("other"))
    instance.report_runless_asset_event(dg.AssetObservation("good"))
    for day in ("2026-03-01", "2026-03-02"):
        instance.report_runless_asset_event(dg.AssetMaterialization("good", partition=day))
    assert (seen.look(), seen.look()) == (1, 0)
    assert (parts.look(), parts.look()) == (1, 0)


def test_a_number_saved_by_an_earlier_version_starts_from_now():
    with dg.instance_for_test() as inst:
        _fail(inst, 2)
        watcher = _step_errors(inst)
        watcher.cursor = "7"
        assert watcher.look() == 0
        _fail(inst)
        assert watcher.look() == 1


class _Smtp(contextlib.AbstractContextManager):
    calls = []

    def __init__(self, host, port):
        self.calls.append(("connect", host))

    def __exit__(self, *exc):
        return None

    def starttls(self):
        self.calls.append(("tls",))

    def login(self, user, password):
        self.calls.append(("login", user))

    def sendmail(self, sender, to, text):
        self.calls.append(("send", tuple(to)))


def _mail(monkeypatch, **kw):
    import logging
    import smtplib

    monkeypatch.setattr(smtplib, "SMTP", _Smtp)
    monkeypatch.setattr(_Smtp, "calls", [])
    monkeypatch.setenv("SMTP_HOST", "mail.internal")
    action = comp_mod.EmailAction(
        smtp_host_env_var="SMTP_HOST", from_addr="a@example.com", to=["b@example.com"], use_tls=False, **kw
    )
    comp_mod._execute_action(action, {}, logging.getLogger("t"))
    return _Smtp.calls


def test_mail_server_without_a_login(monkeypatch):
    assert _mail(monkeypatch) == [("connect", "mail.internal"), ("send", ("b@example.com",))]


def test_mail_with_a_login_that_is_not_set_is_not_sent(monkeypatch):
    monkeypatch.delenv("SMTP_USER", raising=False)
    monkeypatch.setenv("SMTP_PASSWORD", "x")
    named = {"smtp_user_env_var": "SMTP_USER", "smtp_password_env_var": "SMTP_PASSWORD"}
    assert _mail(monkeypatch, **named) == []
    monkeypatch.setenv("SMTP_USER", "u")
    assert ("login", "u") in _mail(monkeypatch, **named)


def test_a_readable_time_in_a_message():
    render, tokens = comp_mod._render_template, {"timestamp": 1782873000, "logical_date": "2026-06-30", "run_id": "r1"}
    assert render("{timestamp:%Y-%m-%d %H:%M}", tokens) == "2026-07-01 02:30"
    assert render("{timestamp@America/New_York:%Y-%m-%d %H:%M}", tokens) == "2026-06-30 22:30"
    assert render("{logical_date@America/New_York:%d/%m/%Y} {timestamp}", tokens) == "30/06/2026 1782873000"
    same = "a@b.com {run_id:%Y} {timestamp@Mars/X:%Y} {other:%Y}"
    assert render(same, tokens) == same


def test_one_mail_after_all_retries(instance):
    @dg.asset(retry_policy=dg.RetryPolicy(max_retries=2))
    def flaky():
        raise RuntimeError("no")

    sensor = comp_mod._build_step_error_sensor(
        "t", comp_mod.StepErrorTrigger(), [comp_mod.MaterializeAction(asset_keys=["good"])], dg.DefaultSensorStatus.STOPPED)
    defs = dg.Definitions(assets=[good, flaky], sensors=[sensor])
    defs.resolve_implicit_global_asset_job_def().get_subset(asset_selection={dg.AssetKey("flaky")}).execute_in_process(
        instance=instance, raise_on_error=False)
    ctx = dg.build_sensor_context(instance=instance, definitions=defs)
    assert len(defs.resolve_sensor_def("t").evaluate_tick(ctx).run_requests) == 1
