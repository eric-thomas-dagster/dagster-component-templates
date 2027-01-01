"""Slack and email actions sign in with a connection of the project."""
import importlib.util
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parents[3]


def _load(path):
    spec = importlib.util.spec_from_file_location(path.replace("/", "_"), ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


mod = _load("sensors/event_automation")
SENT = []


class Slack(dg.ConfigurableResource):
    def post_message(self, channel=None, text=None, **more):
        SENT.append(("slack", channel, text, more))


class Mail(dg.ConfigurableResource):
    def send_email(self, to, subject, body="", from_addr=""):
        SENT.append(("mail", to, subject, body, from_addr))


THEN = [
    {"type": "slack", "resource_key": "slack", "channel": "#data", "message": "{job_name} {status}", "username": "bot"},
    {"type": "email", "resource_key": "mail", "from_addr": "a@example.com", "to": ["b@example.com", "c@example.com"],
     "subject_template": "{job_name} failed", "body_template": "run {run_id}"},
]


@dg.op
def bad():
    raise Exception("no")


@dg.job
def nightly():
    bad()


def _sensor(when, then=THEN):
    return mod.EventAutomationComponent(name="alerts", when=[when], then=then).build_defs(None).sensors[0]


def test_a_failed_run_is_told_through_the_connections():
    SENT.clear()
    sensor = _sensor({"type": "run_status", "status": "FAILURE"})
    assert sensor.required_resource_keys == {"slack", "mail"}
    defs = dg.Definitions(jobs=[nightly], sensors=[sensor], resources={"slack": Slack(), "mail": Mail()})
    dg.Definitions.validate_loadable(defs)
    with dg.DagsterInstance.ephemeral() as instance:
        result = nightly.execute_in_process(instance=instance, raise_on_error=False)
        event = next(e for e in result.all_events if e.event_type_value == "PIPELINE_FAILURE")
        context = dg.build_run_status_sensor_context(
            sensor_name=sensor.name, dagster_instance=instance, dagster_run=result.dagster_run, dagster_event=event,
            resources={"slack": Slack(), "mail": Mail()})
        sensor(context)
    assert SENT == [
        ("slack", "#data", "nightly FAILURE", {"username": "bot"}),
        ("mail", "b@example.com, c@example.com", "nightly failed", f"run {result.run_id}", "a@example.com"),
    ]


@pytest.mark.parametrize("when", [
    {"type": "asset_materialized", "asset_keys": ["a"]}, {"type": "schedule", "cron": "0 0 * * *"}, {"type": "run_duration", "max_duration_seconds": 5},
])
def test_other_triggers_ask_for_the_connections_too(when):
    try:
        sensor = _sensor(when)
    except Exception as e:  # noqa: BLE001
        pytest.fail(f"{when}: {e}")
    assert sensor.required_resource_keys == {"slack", "mail"}


@pytest.mark.parametrize("action", [
    {"type": "slack"}, {"type": "slack", "resource_key": "s", "webhook_url_env_var": "W"},
    {"type": "email", "from_addr": "a@b.c", "to": ["d@e.f"]},
])
def test_one_way_to_sign_in(action):
    with pytest.raises(Exception, match="set either resource_key"):
        mod.EventAutomationComponent(name="x", when=[{"type": "run_status", "status": "FAILURE"}], then=[action])
