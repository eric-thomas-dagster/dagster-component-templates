"""Real, committed tests for a confirmed gap found by independent code review this session
(customer-facing technical due-diligence context -- precision matters here):

Both a CANCELLED ADF pipeline run and a polling TIMEOUT used to fall through to the exact
same unconditional `yield dg.MaterializeResult(...)` the SUCCEEDED path uses -- no exception,
no failure signal. A cancelled or still-running (past max_wait_seconds) ADF pipeline showed up
as a clean, green Dagster asset materialization. Fixed: both now record the same visibility
metadata in the catalog first (so nothing is lost), then raise, so the Dagster run is actually
reported as failed -- matching how "Failed" was already (correctly) handled before this fix.
"""
import importlib.util
import pathlib
import sys
import types
from datetime import datetime, timedelta, timezone

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("adf_cancel_timeout_test", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


@pytest.fixture(autouse=True)
def _fake_azure_sdk(monkeypatch):
    """Same fake-module-chain injection as test_execution_seam_and_sensor_keys.py's own
    fixture -- the real azure-mgmt-datafactory package isn't installed in this test
    environment, and the activity-metadata path unconditionally imports RunFilterParameters."""
    class RunFilterParameters:
        def __init__(self, last_updated_after=None, last_updated_before=None, filters=None):
            self.last_updated_after = last_updated_after
            self.last_updated_before = last_updated_before
            self.filters = filters

    class RunQueryFilter:
        def __init__(self, operand=None, operator=None, values_property=None):
            self.operand = operand
            self.operator = operator
            self.values_property = values_property

    class RunQueryFilterOperand:
        PIPELINE_NAME = "PipelineName"

    class RunQueryFilterOperator:
        EQUALS = "Equals"

    if "azure" in sys.modules:
        azure_mod = sys.modules["azure"]
    else:
        azure_mod = types.ModuleType("azure")
        monkeypatch.setitem(sys.modules, "azure", azure_mod)
    if "azure.mgmt" in sys.modules:
        mgmt_mod = sys.modules["azure.mgmt"]
    else:
        mgmt_mod = types.ModuleType("azure.mgmt")
        monkeypatch.setitem(sys.modules, "azure.mgmt", mgmt_mod)
        monkeypatch.setattr(azure_mod, "mgmt", mgmt_mod, raising=False)
    if "azure.mgmt.datafactory" in sys.modules:
        df_mod = sys.modules["azure.mgmt.datafactory"]
    else:
        df_mod = types.ModuleType("azure.mgmt.datafactory")
        monkeypatch.setitem(sys.modules, "azure.mgmt.datafactory", df_mod)
        monkeypatch.setattr(mgmt_mod, "datafactory", df_mod, raising=False)
    if "azure.mgmt.datafactory.models" in sys.modules and hasattr(sys.modules["azure.mgmt.datafactory.models"], "RunFilterParameters"):
        models_mod = sys.modules["azure.mgmt.datafactory.models"]
    else:
        models_mod = types.ModuleType("azure.mgmt.datafactory.models")
        models_mod.RunFilterParameters = RunFilterParameters
        models_mod.RunQueryFilter = RunQueryFilter
        models_mod.RunQueryFilterOperand = RunQueryFilterOperand
        models_mod.RunQueryFilterOperator = RunQueryFilterOperator
        monkeypatch.setitem(sys.modules, "azure.mgmt.datafactory.models", models_mod)
        monkeypatch.setattr(df_mod, "models", models_mod, raising=False)


class _FakeRun:
    def __init__(self, status, run_id="run-1"):
        self.status = status
        self.run_id = run_id
        self.run_start = datetime.now(timezone.utc) - timedelta(minutes=5)
        self.run_end = datetime.now(timezone.utc)
        self.message = None


class _FakeCreatedRun:
    def __init__(self, run_id="run-1"):
        self.run_id = run_id


class _FakeClient:
    """Stands in for DataFactoryManagementClient, exercising the actual polling path
    (pipelines.create_run + pipeline_runs.get), not just the sensor's query_by_factory."""

    def __init__(self, poll_statuses):
        # One status per .get() call, in order -- lets a test simulate N polls
        # before reaching a terminal status (or never reaching one, for timeout).
        self._poll_statuses = list(poll_statuses)

        class _Pipelines:
            def create_run(self_inner, rg, factory, name, **kwargs):
                return _FakeCreatedRun()

        class _PipelineRuns:
            def __init__(self_inner):
                pass

            def get(self_inner, rg, factory, run_id):
                status = self._poll_statuses.pop(0) if self._poll_statuses else "Succeeded"
                return _FakeRun(status, run_id=run_id)

            def query_by_factory(self_inner, rg, factory, filter_params):
                # These tests exercise the terminal-status/timeout behavior, not the
                # duplicate-run guard -- always report "no active run" so create_run
                # proceeds exactly as before this guard was added.
                class _R:
                    value = []
                return _R()

        self.pipelines = _Pipelines()
        self.pipeline_runs = _PipelineRuns()


def _build(poll_statuses, max_wait_seconds=3600, run_poll_interval_seconds=0):
    fake = _FakeClient(poll_statuses)
    defs = mod._build_adf_defs(
        pipelines=[{"name": "nightly_ingest"}], trigger_names=[],
        subscription_id="s", resource_group_name="rg", factory_name="f",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="adf", import_pipelines=True, import_triggers=False,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        max_wait_seconds=max_wait_seconds, run_poll_interval_seconds=run_poll_interval_seconds,
        wait_for_completion=True, capture_activity_metadata=False,
        get_client_fn=lambda *a: fake,
    )
    pipeline_asset = next(iter(defs.assets))
    return pipeline_asset


def test_cancelled_pipeline_run_fails_the_dagster_run_not_silently_succeeds():
    pipeline_asset = _build(["Cancelled"])
    result = dg.materialize([pipeline_asset], raise_on_error=False)
    assert result.success is False, "a cancelled ADF run must fail the Dagster run, not succeed"
    assert not result.get_asset_materialization_events()
    events = result.get_asset_observation_events()
    assert len(events) == 1, "the cancellation outcome must still be recorded in the catalog before failing"
    md = events[0].asset_observation_data.asset_observation.metadata
    assert md["outcome"].value == "cancelled"
    assert md["status"].value == "Cancelled"


def test_pipeline_run_timeout_fails_the_dagster_run_not_silently_succeeds():
    # max_wait_seconds=0 -> the `while elapsed < _max_wait_seconds` loop body never
    # executes even once (elapsed starts at 0), falling straight to the `else` timeout
    # branch -- a fast, deterministic way to exercise the timeout path without a real wait.
    pipeline_asset = _build([], max_wait_seconds=0)
    result = dg.materialize([pipeline_asset], raise_on_error=False)
    assert result.success is False, "a polling timeout must fail the Dagster run, not succeed"
    assert not result.get_asset_materialization_events()
    events = result.get_asset_observation_events()
    assert len(events) == 1, "the timeout outcome must still be recorded in the catalog before failing"
    md = events[0].asset_observation_data.asset_observation.metadata
    assert md["outcome"].value == "timeout"
    assert md["status"].value == "Timeout"


def test_succeeded_pipeline_run_still_succeeds_unaffected_by_this_fix():
    pipeline_asset = _build(["Succeeded"])
    result = dg.materialize([pipeline_asset], raise_on_error=False)
    assert result.success is True
    events = result.get_asset_materialization_events()
    assert len(events) == 1
    assert events[0].materialization.metadata["status"].value == "Succeeded"


def test_failed_pipeline_run_is_news_and_no_new_data():
    pipeline_asset = _build(["Failed"])
    result = dg.materialize([pipeline_asset], raise_on_error=False)
    assert result.success is False
    assert not result.get_asset_materialization_events()
    events = result.get_asset_observation_events()
    assert len(events) == 1
    assert events[0].asset_observation_data.asset_observation.metadata["outcome"].value == "failed"
