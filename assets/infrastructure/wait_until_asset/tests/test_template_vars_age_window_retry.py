"""template_vars, min_age_seconds / max_age_seconds, run-window fields + on_window_closed, retry
policy fields and the op name -- real dg.materialize() runs against local files."""
import os
import time
import types

import dagster as dg
import pytest

from .conftest import materialize, metadata_for


def _touch(path, age_seconds=0.0):
    path.write_text("x", encoding="utf-8")
    if age_seconds:
        t = time.time() - age_seconds
        os.utime(path, (t, t))
    return path


def _file_wait(mod, pattern, **kw):
    kw.setdefault("poll_seconds", 0.01)
    kw.setdefault("timeout_seconds", 0.2)
    return mod.WaitUntilAssetComponent(asset_name="w", condition="file_exists", file_pattern=str(pattern), **kw)


_TICK = {"dagster/scheduled_execution_time": "2026-01-03T06:00:00+00:00"}


# --- template_vars ------------------------------------------------------------------------

def test_template_vars_render_ds_nodash_into_file_pattern(mod, tmp_path):
    _touch(tmp_path / "file_20260103.csv")
    component = _file_wait(mod, tmp_path / "file_{ds_nodash}.csv", template_vars=True)
    result = materialize(component, tags=_TICK)
    assert result.success
    assert metadata_for(result, "w")["met"].value is True


def test_template_vars_off_leaves_braces_literal(mod, tmp_path):
    _touch(tmp_path / "file_20260103.csv")
    component = _file_wait(mod, tmp_path / "file_{ds_nodash}.csv", on_timeout="skip")
    result = materialize(component, tags=_TICK)
    assert result.success
    assert metadata_for(result, "w") is None  # timed out -> skipped: the literal name never exists


def test_template_vars_other_day_does_not_match(mod, tmp_path):
    _touch(tmp_path / "file_20260103.csv")
    component = _file_wait(mod, tmp_path / "file_{ds_nodash}.csv", template_vars=True, on_timeout="skip")
    result = materialize(component, tags={"dagster/scheduled_execution_time": "2026-01-04T06:00:00+00:00"})
    assert metadata_for(result, "w") is None


def test_template_vars_render_command_and_headers_on_a_copy(mod):
    component = mod.WaitUntilAssetComponent(
        asset_name="w", condition="shell_exit_zero", template_vars=True,
        command="test -f /in/ok_{ds}", http_headers={"X-Day": "{ds_nodash}"},
    )
    ctx = types.SimpleNamespace(has_partition_key=False, has_partition_key_range=False,
                                run=types.SimpleNamespace(run_id="r1", tags=_TICK))
    rendered = mod._render_condition(component, ctx)
    assert rendered.command == "test -f /in/ok_2026-01-03"
    assert rendered.http_headers == {"X-Day": "20260103"}
    assert component.command == "test -f /in/ok_{ds}"  # the component itself is untouched


# --- min_age_seconds / max_age_seconds ----------------------------------------------------

def test_min_age_waits_for_a_file_to_settle(mod, tmp_path):
    _touch(tmp_path / "a.csv")  # brand new
    result = materialize(_file_wait(mod, tmp_path / "*.csv", min_age_seconds=60, on_timeout="skip"))
    assert metadata_for(result, "w") is None
    _touch(tmp_path / "b.csv", age_seconds=120)
    result = materialize(_file_wait(mod, tmp_path / "*.csv", min_age_seconds=60))
    assert metadata_for(result, "w")["met"].value is True


def test_max_age_ignores_stale_files(mod, tmp_path):
    _touch(tmp_path / "old.csv", age_seconds=3600)
    result = materialize(_file_wait(mod, tmp_path / "*.csv", max_age_seconds=600, on_timeout="skip"))
    assert metadata_for(result, "w") is None
    _touch(tmp_path / "new.csv")
    result = materialize(_file_wait(mod, tmp_path / "*.csv", max_age_seconds=600))
    assert metadata_for(result, "w")["met"].value is True


def test_age_validation(mod, tmp_path):
    with pytest.raises(Exception, match="min_age_seconds must be <= max_age_seconds"):
        _file_wait(mod, tmp_path / "*.csv", min_age_seconds=10, max_age_seconds=5)
    with pytest.raises(Exception, match="must be >= 0"):
        _file_wait(mod, tmp_path / "*.csv", min_age_seconds=-1)


# --- run window ---------------------------------------------------------------------------

_CLOSED = "00:00-00:00 UTC"  # an empty window: always closed
_OPEN = "00:00-24:00 UTC"


def test_closed_window_skips_without_checking(mod, tmp_path):
    _touch(tmp_path / "a.csv")
    result = materialize(_file_wait(mod, tmp_path / "*.csv", run_window=_CLOSED))
    assert result.success
    assert metadata_for(result, "w") is None  # skip_downstream: not materialized


def test_closed_window_continue_materializes_skipped(mod):
    component = mod.WaitUntilAssetComponent(
        asset_name="w", condition="delay", delay_seconds=3600, run_window=_CLOSED, on_window_closed="continue",
    )
    md = metadata_for(materialize(component), "w")
    assert md["skipped"].value is True
    assert md["skip_reason"].value == "window_closed"


def test_open_window_waits_as_usual(mod, tmp_path):
    _touch(tmp_path / "a.csv")
    result = materialize(_file_wait(mod, tmp_path / "*.csv", run_window=_OPEN))
    assert metadata_for(result, "w")["met"].value is True


def test_only_on_excluding_today_skips(mod):
    from datetime import datetime, timedelta, timezone
    tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).date().isoformat()
    component = mod.WaitUntilAssetComponent(asset_name="w", condition="delay", delay_seconds=0.01, run_window_only_on=[tomorrow])
    assert metadata_for(materialize(component), "w") is None


def test_bad_run_window_rule_rejected(mod):
    with pytest.raises(Exception):
        mod.WaitUntilAssetComponent(asset_name="w", condition="delay", delay_seconds=0.01, run_window_only_on=["not_a_rule"])


# --- retry policy, op name ----------------------------------------------------------------

def test_retry_policy_and_op_named_after_the_asset(mod):
    component = mod.WaitUntilAssetComponent(
        asset_name="fin/eod_wait", condition="delay", delay_seconds=0.01,
        retry_policy_max_retries=3, retry_policy_delay_seconds=5, retry_policy_backoff="exponential",
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.name == dg.AssetKey(["fin", "eod_wait"]).to_python_identifier()
    policy = asset_def.op.retry_policy
    assert policy.max_retries == 3 and policy.delay == 5 and policy.backoff == dg.Backoff.EXPONENTIAL


def test_no_retry_policy_by_default(mod):
    component = mod.WaitUntilAssetComponent(asset_name="w", condition="delay", delay_seconds=0.01)
    assert component.build_defs(context=None).assets[0].op.retry_policy is None
