"""Per-job parameters / deps / timeout_seconds, optional partitioning, pool, dry_run and
verify_ssl -- `requests` is mocked; no live RunMyJobs call."""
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
def fake_requests(monkeypatch):
    import requests

    calls = {"post": [], "get": []}

    def fake_post(url, **kw):
        calls["post"].append((url, kw))
        return _Resp({"processId": "P1"})

    def fake_get(url, **kw):
        calls["get"].append((url, kw))
        return _Resp({"status": "Completed"}, text="line1\nline2")

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setenv("RUNMYJOBS_USER", "svc")
    monkeypatch.setenv("RUNMYJOBS_PASSWORD", "pw")
    return calls


def _job_asset(comp, name="x"):
    defs = comp.build_defs(None)
    return defs.get_assets_def(dg.AssetKey([name]))


def test_parameters_are_posted(mod, fake_requests):
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=0,
        jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x", parameters={"P": "1", "D": "{partition_key}"})],
    )
    result = dg.materialize([_job_asset(comp)], partition_key="2024-06-01")
    assert result.success
    submit_url, submit_kw = fake_requests["post"][0]
    assert submit_url.endswith("/scheduler/api/submitjob")
    assert submit_kw["json"]["parameters"] == {"P": "1", "D": "2024-06-01"}
    assert submit_kw["verify"] is False  # verify_ssl default keeps today's behaviour


def test_parameters_default_to_empty_object(mod, fake_requests):
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=0, jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")],
    )
    assert dg.materialize([_job_asset(comp)], partition_key="2024-06-01").success
    assert fake_requests["post"][0][1]["json"]["parameters"] == {}


def test_verify_ssl_true_is_passed_to_every_call(mod, fake_requests):
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=0, verify_ssl=True,
        jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")],
    )
    assert dg.materialize([_job_asset(comp)], partition_key="2024-06-01").success
    assert all(kw["verify"] is True for _, kw in fake_requests["post"] + fake_requests["get"])


def test_partition_type_null_is_unpartitioned(mod, fake_requests):
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=0, partition_type=None,
        jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")],
    )
    asset = _job_asset(comp)
    assert asset.partitions_def is None
    assert dg.materialize([asset]).success
    assert len(fake_requests["post"][0][1]["json"]["scheduledTime"]) == 10  # today's date


def test_partition_type_default_daily_and_monthly(mod):
    daily = mod.RunMyJobsIntegrationComponent(jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")])
    assert isinstance(_job_asset(daily).partitions_def, dg.DailyPartitionsDefinition)
    monthly = mod.RunMyJobsIntegrationComponent(partition_type="monthly", jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")])
    assert isinstance(_job_asset(monthly).partitions_def, dg.MonthlyPartitionsDefinition)
    hourly = mod.RunMyJobsIntegrationComponent(partition_type="hourly", jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")])
    assert isinstance(_job_asset(hourly).partitions_def, dg.HourlyPartitionsDefinition)


def test_dry_run_makes_no_http_call(mod, fake_requests):
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, dry_run=True, jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x", parameters={"P": "1"})],
    )
    result = dg.materialize([_job_asset(comp)], partition_key="2024-06-01")
    assert result.success
    assert fake_requests["post"] == [] and fake_requests["get"] == []
    md = result.asset_materializations_for_node("x")[0].metadata
    assert md["dry_run"].value is True


def test_per_job_deps_and_pool(mod):
    comp = mod.RunMyJobsIntegrationComponent(
        upstream_deps=["shared"], pool="rmj",
        jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x", deps=["raw/orders"])],
    )
    asset = _job_asset(comp)
    deps = {k for keys in asset.asset_deps.values() for k in keys}
    assert deps == {dg.AssetKey(["shared"]), dg.AssetKey(["raw", "orders"])}
    assert asset.op.pool == "rmj"
    assert _job_asset(mod.RunMyJobsIntegrationComponent(jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x")])).op.pool is None


def test_per_job_timeout_seconds_short_wait(mod, monkeypatch, fake_requests):
    import requests

    monkeypatch.setattr(requests, "get", lambda url, **kw: _Resp({"status": "Running"}))
    comp = mod.RunMyJobsIntegrationComponent(
        demo_mode=False, poll_interval_seconds=1, poll_timeout_seconds=3600, max_retries=0,
        jobs=[mod.RunMyJobsJobSpec(job_definition="J", asset_name="x", timeout_seconds=1)],
    )
    result = dg.materialize([_job_asset(comp)], partition_key="2024-06-01", raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "timed out after 1s" in str(failure.event_specific_data.error)
