"""RMJ-H: api_style presets (scheduler_api / inbound_rest) and submit_path / status_path /
output_path / event_path overrides with {job_definition} / {id}; mocked HTTP, no live tenant."""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _Resp:
    def __init__(self, payload, text=""):
        self._payload, self.text, self.ok = payload, text, True

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


@pytest.fixture()
def http(monkeypatch):
    import requests

    calls = []

    def fake_post(url, **kw):
        calls.append(("POST", url, kw))
        return _Resp({"uniqueId": 4711} if "/rest/v1/" in url else {"processId": "P1"})

    def fake_get(url, **kw):
        calls.append(("GET", url, kw))
        return _Resp({"status": "Completed"}, text="a\nb")

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setenv("RUNMYJOBS_USER", "svc")
    monkeypatch.setenv("RUNMYJOBS_PASSWORD", "pw")
    return calls


def _run(mod, **kw):
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=0, endpoint="https://tenant.example/redwood",
        jobs=[mod.RunMyJobsJobSpec(job_definition="GLOBAL.System_Sleep", asset_name="x",
                                   queue="Q1", parameters={"MilliSeconds": "10", "D": "{partition_key}"})],
        **kw,
    )
    asset = comp.build_defs(None).get_assets_def(dg.AssetKey(["x"]))
    assert dg.materialize([asset], partition_key="2024-06-01").success


def test_scheduler_api_default_paths_unchanged(mod, http):
    _run(mod)
    urls = [(m, u) for m, u, _ in http]
    assert urls == [
        ("POST", "https://tenant.example/redwood/scheduler/api/submitjob"),
        ("GET", "https://tenant.example/redwood/scheduler/api/processes/P1"),
        ("GET", "https://tenant.example/redwood/scheduler/api/processes/P1/stdout"),
        ("POST", "https://tenant.example/redwood/scheduler/api/processes/P1/events"),
    ]
    assert http[0][2]["json"]["jobDefinition"] == "GLOBAL.System_Sleep"


def test_inbound_rest_preset(mod, http, monkeypatch):
    monkeypatch.setenv("RMJ_API_KEY", "k-123")
    _run(mod, api_style="inbound_rest", api_key_env="RMJ_API_KEY")
    (m1, submit, kw), (m2, status, kw2) = http  # no output / event calls in this preset
    assert (m1, submit) == ("POST", "https://tenant.example/redwood/rest/v1/Job/GLOBAL.System_Sleep/submit")
    assert kw["json"] == {"params": {"MilliSeconds": "10", "D": "2024-06-01"}, "queue": "Q1"}  # the definition's parameters
    assert kw["headers"]["X-API-KEY"] == "k-123" and "Authorization" not in kw["headers"]
    assert (m2, status) == ("GET", "https://tenant.example/redwood/rest/v1/Job/4711")


def test_path_overrides_with_placeholders(mod, http):
    _run(mod, api_style="inbound_rest", status_path="/rest/v1/Process/{id}/status",
         output_path="/rest/v1/Process/{id}/files/stdout.log", event_path="")
    urls = [u for _, u, _ in http]
    assert urls[1] == "https://tenant.example/redwood/rest/v1/Process/4711/status"
    assert urls[2] == "https://tenant.example/redwood/rest/v1/Process/4711/files/stdout.log"
    assert len(urls) == 3


def test_custom_submit_path_on_scheduler_style(mod, http):
    _run(mod, submit_path="/api-rest/scheduler/api/submit/{job_definition}")
    assert http[0][1] == "https://tenant.example/redwood/api-rest/scheduler/api/submit/GLOBAL.System_Sleep"


def test_missing_api_key_fails(mod, http, monkeypatch):
    monkeypatch.delenv("RMJ_API_KEY", raising=False)
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=0, api_style="inbound_rest", api_key_env="RMJ_API_KEY",
        jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")])
    asset = comp.build_defs(None).get_assets_def(dg.AssetKey(["x"]))
    assert not dg.materialize([asset], partition_key="2024-06-01", raise_on_error=False).success


def test_empty_status_path_rejected(mod):
    with pytest.raises(ValueError, match="status_path"):
        mod._rmj_paths("scheduler_api", status_path="")
