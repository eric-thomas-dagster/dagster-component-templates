"""Committed tests for EmailSendAssetComponent.

Mocks ONLY the registered resource's send_email(...) (the smtp_resource/sendgrid_resource
boundary); attachment file reading, dry_run, run_window, and metadata are exercised for real
through dg.materialize().
"""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class FakeEmailResource:
    def __init__(self):
        self.calls: list = []

    def send_email(self, **kwargs):
        self.calls.append(kwargs)


def _make_component(mod, **overrides):
    kwargs = dict(
        asset_key="notifications/nightly_close_complete",
        provider="smtp",
        resource_key="smtp_resource",
        to=["ops@example.com"],
        subject="Nightly close complete",
        body="The nightly close chain finished successfully.",
    )
    kwargs.update(overrides)
    return mod.EmailSendAssetComponent(**kwargs)


def _materialize(component, resource=None):
    asset_def = component.build_defs(context=None).assets[0]
    resources = {component.resource_key: resource} if resource is not None else {}
    result = dg.materialize([asset_def], resources=resources)
    return result, asset_def


def test_sends_via_the_registered_resource(mod):
    resource = FakeEmailResource()
    component = _make_component(mod)
    result, asset_def = _materialize(component, resource)

    assert result.success
    assert len(resource.calls) == 1
    call = resource.calls[0]
    assert call["to"] == "ops@example.com"
    assert call["subject"] == "Nightly close complete"
    assert call["cc"] is None
    assert call["bcc"] is None
    assert call["attachments"] is None

    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["dry_run"].value is False
    assert md["to"].value == ["ops@example.com"]
    assert md["attachment_count"].value == 0


def test_multiple_to_cc_bcc_joined_and_passed_through(mod):
    resource = FakeEmailResource()
    component = _make_component(
        mod, to=["a@example.com", "b@example.com"], cc=["cc@example.com"], bcc=["hidden@example.com"],
    )
    result, _ = _materialize(component, resource)
    assert result.success
    call = resource.calls[0]
    assert call["to"] == "a@example.com, b@example.com"
    assert call["cc"] == ["cc@example.com"]
    assert call["bcc"] == ["hidden@example.com"]


def test_attachment_paths_are_read_from_disk(mod, tmp_path):
    report = tmp_path / "report.csv"
    report.write_bytes(b"a,b\n1,2")
    resource = FakeEmailResource()
    component = _make_component(mod, attachment_paths=[str(report)])
    result, asset_def = _materialize(component, resource)

    assert result.success
    attachments = resource.calls[0]["attachments"]
    assert attachments == [("report.csv", b"a,b\n1,2", "text/csv")]
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["attachment_count"].value == 1


def test_sendgrid_requires_from_addr_at_config_time(mod):
    with pytest.raises(Exception, match="requires from_addr"):
        _make_component(mod, provider="sendgrid", resource_key="sendgrid")


def test_sendgrid_with_from_addr_is_accepted(mod):
    resource = FakeEmailResource()
    component = _make_component(mod, provider="sendgrid", resource_key="sendgrid", from_addr="me@example.com")
    result, _ = _materialize(component, resource)
    assert result.success
    assert resource.calls[0]["from_addr"] == "me@example.com"


def test_dry_run_never_looks_up_the_resource(mod):
    component = _make_component(mod, dry_run=True)
    result, asset_def = _materialize(component, resource=None)  # no resources at all
    assert result.success
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["dry_run"].value is True


def test_run_window_outside_the_window_skips_cleanly(mod):
    component = _make_component(mod, dry_run=True, run_window="00:00-00:01 UTC")
    result, asset_def = _materialize(component, resource=None)
    assert result.success  # skip, not fail
    assert result.asset_materializations_for_node(asset_def.op.name) == []


def test_run_window_covering_all_day_always_runs(mod):
    component = _make_component(mod, dry_run=True, run_window="00:00-23:59 UTC")
    result, asset_def = _materialize(component, resource=None)
    assert result.success
    assert len(result.asset_materializations_for_node(asset_def.op.name)) == 1


def test_run_window_exclude_dates_skips_even_inside_the_window(mod):
    from datetime import datetime, timezone
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    component = _make_component(mod, dry_run=True, run_window="00:00-23:59 UTC", run_window_exclude_dates=[today])
    result, asset_def = _materialize(component, resource=None)
    assert result.success  # skip, not fail
    assert result.asset_materializations_for_node(asset_def.op.name) == []


def test_run_window_exclude_dates_other_date_still_runs(mod):
    component = _make_component(mod, dry_run=True, run_window="00:00-23:59 UTC", run_window_exclude_dates=["2000-01-01"])
    result, asset_def = _materialize(component, resource=None)
    assert result.success
    assert len(result.asset_materializations_for_node(asset_def.op.name)) == 1


def test_run_window_exclude_dates_rejects_unrecognized_value(mod):
    # A truly unrecognized string (not a real date, not a supported named rule) used to be
    # silently accepted and then silently excluded nothing at runtime. It must now raise at
    # config-resolution time instead.
    with pytest.raises(Exception, match="not_a_real_rule"):
        _make_component(mod, dry_run=True, run_window_exclude_dates=["not_a_real_rule"])


@pytest.mark.parametrize(
    "rule",
    ["last_business_day", "first_business_day", "month_end", "month_start", "weekend"],
)
def test_run_window_exclude_dates_accepts_named_rules(mod, rule):
    _make_component(mod, dry_run=True, run_window_exclude_dates=[rule])


def test_run_window_named_rule_weekend_skips(mod, monkeypatch):
    import time
    from datetime import datetime, timezone
    saturday_ts = datetime(2026, 2, 28, 12, 0, tzinfo=timezone.utc).timestamp()  # a Saturday
    monkeypatch.setattr(time, "time", lambda: saturday_ts)
    component = _make_component(mod, dry_run=True, run_window="00:00-23:59 UTC", run_window_exclude_dates=["weekend"])
    result, asset_def = _materialize(component, resource=None)
    assert result.success  # skip, not fail
    assert result.asset_materializations_for_node(asset_def.op.name) == []


# --- run-config / env-var recipient and subject resolution ------------------------------------

def _materialize_with_run_config(component, resource, run_config):
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={component.resource_key: resource}, run_config=run_config)
    return result, asset_def


def test_to_and_subject_are_optional_when_unset_at_build_time(mod):
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        body="body",
    )
    assert component.to is None
    assert component.subject is None


def test_no_recipients_resolved_anywhere_fails_clearly(mod):
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        subject="s", body="b",
    )
    asset_def = component.build_defs(context=None).assets[0]
    with pytest.raises(Exception, match="no recipients resolved"):
        dg.materialize([asset_def], resources={"smtp_resource": resource})
    assert resource.calls == []


def test_no_subject_resolved_anywhere_fails_clearly(mod):
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        to=["a@example.com"], body="b",
    )
    asset_def = component.build_defs(context=None).assets[0]
    with pytest.raises(Exception, match="no subject resolved"):
        dg.materialize([asset_def], resources={"smtp_resource": resource})
    assert resource.calls == []


def test_env_var_fallback_resolves_to_and_subject(mod, monkeypatch):
    monkeypatch.setenv("TEST_TO", "a@example.com, b@example.com")
    monkeypatch.setenv("TEST_SUBJECT", "From env")
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        body="b", to_env_var="TEST_TO", subject_env_var="TEST_SUBJECT",
    )
    result, asset_def = _materialize(component, resource)
    assert result.success
    assert resource.calls[0]["to"] == "a@example.com, b@example.com"
    assert resource.calls[0]["subject"] == "From env"


def test_static_field_takes_precedence_over_env_var(mod, monkeypatch):
    monkeypatch.setenv("TEST_TO", "env@example.com")
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        subject="s", body="b", to=["static@example.com"], to_env_var="TEST_TO",
    )
    result, asset_def = _materialize(component, resource)
    assert result.success
    assert resource.calls[0]["to"] == "static@example.com"


def test_run_config_override_takes_precedence_over_everything(mod, monkeypatch):
    monkeypatch.setenv("TEST_TO", "env@example.com")
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        subject="static subject", body="b", to=["static@example.com"], to_env_var="TEST_TO",
    )
    asset_def = component.build_defs(context=None).assets[0]
    run_config = {"ops": {asset_def.op.name: {"config": {"to": ["caller@example.com"], "subject": "from caller"}}}}
    result, asset_def2 = _materialize_with_run_config(component, resource, run_config)
    assert result.success
    assert resource.calls[0]["to"] == "caller@example.com"
    assert resource.calls[0]["subject"] == "from caller"


# --- run-config body/html_body resolution (same precedence as to/cc/bcc/subject) ---------------

def test_body_is_optional_when_unset_at_build_time(mod):
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        to=["a@example.com"], subject="s",
    )
    assert component.body is None


def test_no_body_resolved_anywhere_fails_clearly(mod):
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        to=["a@example.com"], subject="s",
    )
    asset_def = component.build_defs(context=None).assets[0]
    with pytest.raises(Exception, match="no body resolved"):
        dg.materialize([asset_def], resources={"smtp_resource": resource})
    assert resource.calls == []


def test_static_body_and_html_body_used_when_no_run_config(mod):
    resource = FakeEmailResource()
    component = _make_component(mod, html_body="<p>static html</p>")
    result, asset_def = _materialize(component, resource)
    assert result.success
    assert resource.calls[0]["body"] == "The nightly close chain finished successfully."
    assert resource.calls[0]["html_body"] == "<p>static html</p>"


def test_run_config_overrides_body_and_html_body(mod):
    resource = FakeEmailResource()
    component = _make_component(mod, html_body="<p>static html</p>")
    asset_def = component.build_defs(context=None).assets[0]
    run_config = {
        "ops": {
            asset_def.op.name: {
                "config": {"body": "caller body", "html_body": "<p>caller html</p>"}
            }
        }
    }
    result, asset_def2 = _materialize_with_run_config(component, resource, run_config)
    assert result.success
    assert resource.calls[0]["body"] == "caller body"
    assert resource.calls[0]["html_body"] == "<p>caller html</p>"


# --- run_window calendar rules (run_window_only_on etc.) ---------------------------------------

def test_run_window_only_on_other_date_skips_cleanly(mod):
    component = _make_component(mod, dry_run=True, run_window_only_on=["2000-01-01"])
    result, asset_def = _materialize(component, resource=None)
    assert result.success  # skip, not fail
    assert result.asset_materializations_for_node(asset_def.op.name) == []


def test_run_window_only_on_today_runs(mod):
    from datetime import datetime, timezone
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    component = _make_component(mod, dry_run=True, run_window_only_on=[today])
    result, asset_def = _materialize(component, resource=None)
    assert result.success
    assert len(result.asset_materializations_for_node(asset_def.op.name)) == 1


# --- html_body with no body (Airflow EmailOperator html_content alone) --------------------------

def test_html_body_alone_sends_html_only(mod):
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        to=["a@example.com"], subject="s", html_body="<p>only html</p>",
    )
    result, _ = _materialize(component, resource)
    assert result.success
    assert resource.calls[0]["body"] == ""
    assert resource.calls[0]["html_body"] == "<p>only html</p>"


def test_html_body_from_run_config_alone_is_enough(mod):
    resource = FakeEmailResource()
    component = mod.EmailSendAssetComponent(
        asset_key="notifications/x", provider="smtp", resource_key="smtp_resource",
        to=["a@example.com"], subject="s",
    )
    asset_def = component.build_defs(context=None).assets[0]
    run_config = {"ops": {asset_def.op.name: {"config": {"html_body": "<p>caller html</p>"}}}}
    result, _ = _materialize_with_run_config(component, resource, run_config)
    assert result.success
    assert resource.calls[0]["body"] == ""
    assert resource.calls[0]["html_body"] == "<p>caller html</p>"
