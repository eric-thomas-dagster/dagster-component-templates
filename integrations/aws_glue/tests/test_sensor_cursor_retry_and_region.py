"""Tests for the 3 gaps confirmed in a customer demo report (sensor/retry/sensor-name):

  1. The observation sensor had no cursor and no partition attribution -- it
     re-fetched the last 5 runs every tick and re-reported every SUCCEEDED one
     forever, with no way to attribute a run to a partition even though job
     assets support partitions_def. Fixed with a per-asset-key cursor (keyed
     by StartedOn, since Glue JobRun `Id` is an opaque token, not sortable)
     and an opt-in `partition_argument_name`.
  2. `retry_policy_max_retries`/`_delay_seconds`/`_backoff` were wired to
     CRAWLER assets only -- Glue job throttling (ConcurrentRunsExceededException,
     capacity) is the transient failure a retry policy is actually for, and
     job assets never got one. Fixed by building the RetryPolicy once and
     passing it to both job-asset factories too.
  3. The sensor name "{group_name}_observation_sensor" collided when two
     component instances shared a group_name (e.g. two regions on the same
     account). Fixed by folding in region_name (sanitized, since region names
     contain hyphens) -- this DOES rename the sensor for every existing
     single-region deployment too, resetting its cursor/tick history once on
     upgrade (a deliberate, documented tradeoff, not an oversight).

Only the boto3 Glue client boundary is mocked; `dg.materialize()` /
`dg.build_sensor_context()` are real throughout, same convention as
test_feedback_gaps.py in this same directory.
"""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


class _FakeGlueClient:
    def __init__(self):
        self.start_job_run_calls = []
        self._runs_by_job: dict[str, list] = {}

    def start_job_run(self, JobName, Arguments=None):
        self.start_job_run_calls.append({"JobName": JobName, "Arguments": Arguments or {}})
        return {"JobRunId": "run-1"}

    def get_job_run(self, JobName, RunId):
        raise AssertionError("not used by these tests")

    def get_job_runs(self, JobName, MaxResults=25):
        return {"JobRuns": self._runs_by_job.get(JobName, [])}


def _state(**job_overrides):
    job = {
        "name": "etl-job", "description": None, "role": "arn:aws:iam::000:role/x",
        "command_name": "glueetl", "max_capacity": 2.0, "timeout": 60, "tags": {}, "default_arguments": {},
    }
    job.update(job_overrides)
    return {"jobs": [job], "crawlers": [], "workflows": [], "databrew_jobs": [], "data_quality_rulesets": [], "catalog_tables": []}


@pytest.fixture()
def fake_glue(monkeypatch):
    client = _FakeGlueClient()
    monkeypatch.setattr(mod, "_make_glue_client", lambda **kw: client)
    return client


CREDS = dict(region_name="us-east-1", aws_access_key_id=None, aws_secret_access_key=None, aws_session_token=None)


def _build(fake_glue, **kw):
    defaults = dict(
        state=_state(), group_name="aws_glue", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=True, import_catalog_tables=False, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
    )
    defaults.update(CREDS)
    defaults.update(kw)
    return mod._build_glue_defs(**defaults)


# ── 1. Sensor cursor + partition attribution ─────────────────────────────────

def test_sensor_does_not_re_report_the_same_run_across_ticks(fake_glue):
    defs = _build(fake_glue)
    fake_glue._runs_by_job["etl-job"] = [
        {"Id": "run-1", "JobRunState": "SUCCEEDED", "StartedOn": "2024-01-01 00:00:00", "CompletedOn": None, "ExecutionTime": 1, "Arguments": {}},
    ]
    sensor_def = next(iter(defs.sensors))

    result1 = sensor_def(dg.build_sensor_context())
    assert len(result1.asset_events) == 1

    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    assert len(result2.asset_events) == 0


def test_sensor_reports_only_new_runs_since_cursor_oldest_first(fake_glue):
    defs = _build(fake_glue)
    fake_glue._runs_by_job["etl-job"] = [
        {"Id": "run-1", "JobRunState": "SUCCEEDED", "StartedOn": "2024-01-01 00:00:00", "CompletedOn": None, "ExecutionTime": 1, "Arguments": {}},
    ]
    sensor_def = next(iter(defs.sensors))
    result1 = sensor_def(dg.build_sensor_context())
    assert len(result1.asset_events) == 1

    # A second, later run appears between ticks.
    fake_glue._runs_by_job["etl-job"].append(
        {"Id": "run-2", "JobRunState": "SUCCEEDED", "StartedOn": "2024-01-02 00:00:00", "CompletedOn": None, "ExecutionTime": 1, "Arguments": {}},
    )
    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    assert len(result2.asset_events) == 1
    assert result2.asset_events[0].metadata["run_id"].value == "run-2"


def test_sensor_attaches_partition_from_arguments_when_configured(fake_glue):
    defs = _build(fake_glue, partition_argument_name="--business_date")
    fake_glue._runs_by_job["etl-job"] = [
        {"Id": "run-1", "JobRunState": "SUCCEEDED", "StartedOn": "2024-01-01 00:00:00", "CompletedOn": None,
         "ExecutionTime": 1, "Arguments": {"--business_date": "2024-01-01"}},
    ]
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    assert len(result.asset_events) == 1
    assert result.asset_events[0].partition == "2024-01-01"


def test_sensor_leaves_partition_unset_without_partition_argument_name(fake_glue):
    defs = _build(fake_glue)  # no partition_argument_name
    fake_glue._runs_by_job["etl-job"] = [
        {"Id": "run-1", "JobRunState": "SUCCEEDED", "StartedOn": "2024-01-01 00:00:00", "CompletedOn": None,
         "ExecutionTime": 1, "Arguments": {"--business_date": "2024-01-01"}},
    ]
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    assert result.asset_events[0].partition is None


def test_sensor_skips_runs_with_no_started_on(fake_glue):
    defs = _build(fake_glue)
    fake_glue._runs_by_job["etl-job"] = [
        {"Id": "run-1", "JobRunState": "SUCCEEDED", "StartedOn": None, "CompletedOn": None, "ExecutionTime": 1, "Arguments": {}},
    ]
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    assert result.asset_events == []


def test_sensor_cursor_is_scoped_per_asset_key_for_one_job_two_assets(fake_glue):
    defs = _build(fake_glue, assets_by_job_name={"etl-job": [{"key": "a/first"}, {"key": "b/second"}]})
    fake_glue._runs_by_job["etl-job"] = [
        {"Id": "run-1", "JobRunState": "SUCCEEDED", "StartedOn": "2024-01-01 00:00:00", "CompletedOn": None, "ExecutionTime": 1, "Arguments": {}},
    ]
    sensor_def = next(iter(defs.sensors))
    result1 = sensor_def(dg.build_sensor_context())
    # The single run materializes both mapped assets -- not a dedup false positive.
    assert len(result1.asset_events) == 2

    result2 = sensor_def(dg.build_sensor_context(cursor=result1.cursor))
    assert len(result2.asset_events) == 0


# ── 2. RetryPolicy wired to job assets, not just crawlers ────────────────────

def test_retry_policy_applies_to_job_assets():
    defs = mod._build_glue_defs(
        state=_state(), group_name="aws_glue", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=False, import_catalog_tables=False, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
        retry_policy_max_retries=3, retry_policy_delay_seconds=5, retry_policy_backoff="exponential",
        **CREDS,
    )
    job_asset = next(iter(defs.assets))
    assert job_asset.op.retry_policy is not None
    assert job_asset.op.retry_policy.max_retries == 3


def test_retry_policy_still_applies_to_crawler_assets():
    state = {"jobs": [], "crawlers": [{"name": "my-crawler", "description": None, "role": None, "database_name": None}],
              "workflows": [], "databrew_jobs": [], "data_quality_rulesets": [], "catalog_tables": []}
    defs = mod._build_glue_defs(
        state=state, group_name="aws_glue", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=False, import_catalog_tables=False, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
        retry_policy_max_retries=2, retry_policy_delay_seconds=1, retry_policy_backoff="fixed",
        **CREDS,
    )
    crawler_asset = next(iter(defs.assets))
    assert crawler_asset.op.retry_policy is not None
    assert crawler_asset.op.retry_policy.max_retries == 2


def test_no_retry_policy_by_default():
    defs = mod._build_glue_defs(
        state=_state(), group_name="aws_glue", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=False, import_catalog_tables=False, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
        **CREDS,
    )
    job_asset = next(iter(defs.assets))
    assert job_asset.op.retry_policy is None


# ── 3. Sensor name folds in (sanitized) region, preventing cross-instance collision ──

def test_sensor_name_includes_sanitized_region(fake_glue):
    defs = _build(fake_glue)
    sensor_def = next(iter(defs.sensors))
    assert sensor_def.name == "aws_glue_us_east_1_observation_sensor"


def test_sensor_name_differs_across_regions_sharing_group_name(monkeypatch):
    client = _FakeGlueClient()
    monkeypatch.setattr(mod, "_make_glue_client", lambda **kw: client)

    defs_a = mod._build_glue_defs(
        state=_state(), group_name="shared_group", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=True, import_catalog_tables=False, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
        region_name="us-east-1", aws_access_key_id=None, aws_secret_access_key=None, aws_session_token=None,
    )
    defs_b = mod._build_glue_defs(
        state=_state(), group_name="shared_group", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=True, import_catalog_tables=False, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
        region_name="eu-west-1", aws_access_key_id=None, aws_secret_access_key=None, aws_session_token=None,
    )
    name_a = next(iter(defs_a.sensors)).name
    name_b = next(iter(defs_b.sensors)).name
    assert name_a != name_b
