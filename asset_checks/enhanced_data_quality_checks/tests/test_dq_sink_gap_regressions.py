"""Regressions for gaps hit while building real projects:

1. percent_delta's documented (and required) `max_delta` was never forwarded, so every check
   compared against the executor's 20% fallback.
2. `exclude_failed_from_history` (opt-in) keeps failed evaluations out of the baseline.
3. Partition auto-inheritance only ran with `selections:`; with only `assets:` every check
   came out unpartitioned.
4. schema.json marked `sample_method` required and carried descriptions cut off at the first
   quote character.
"""
import importlib.util
import json
import pathlib
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("edqc_gaps", _HERE / "component.py")
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

EnhancedDataQualityChecks = _mod.EnhancedDataQualityChecks


def _percent_delta_component(**check):
    c = EnhancedDataQualityChecks(percent_delta=[{"metric": "num_rows", **check}])
    c._asset_name = "orders"
    c._asset_key = dg.AssetKey(["orders"])
    c._partitions_def_for_checks = None
    flat = {}
    c._apply_nested_check_config(flat, "percent_delta", c.percent_delta[0].model_dump())
    c._flat_config = flat
    return c


def _ctx():
    ctx = MagicMock()
    ctx.log = MagicMock()
    return ctx


def test_max_delta_is_the_threshold_used():
    pd = pytest.importorskip("pandas")
    c = _percent_delta_component(max_delta=30)
    c._load_historical_data = lambda *a, **k: {"__total__": [100.0]}
    # 125 rows vs a baseline of 100 is a 25% change: inside max_delta=30, outside the old 20% fallback.
    result = c._analyze_percent_delta(_ctx(), pd.DataFrame({"x": range(125)}), "num_rows")
    assert result["threshold"] == 30
    assert result["passed"] is True


def test_max_delta_still_fails_beyond_its_value():
    pd = pytest.importorskip("pandas")
    c = _percent_delta_component(max_delta=10)
    c._load_historical_data = lambda *a, **k: {"__total__": [100.0]}
    result = c._analyze_percent_delta(_ctx(), pd.DataFrame({"x": range(115)}), "num_rows")
    assert result["passed"] is False


def _record(value, passed):
    data = SimpleNamespace(
        metadata={"historical_data": SimpleNamespace(value={"__total__": value})},
        passed=passed,
    )
    return SimpleNamespace(event_log_entry=SimpleNamespace(dagster_event=SimpleNamespace(event_specific_data=data)))


def _history_ctx(records):
    ctx = _ctx()
    ctx.instance.get_event_records.return_value = records
    return ctx


def test_history_keeps_failed_evaluations_by_default():
    c = _percent_delta_component(max_delta=20)
    ctx = _history_ctx([_record(100.0, True), _record(900.0, False)])
    assert c._load_historical_data(ctx, "percent_delta", "num_rows") == {"__total__": [100.0, 900.0]}


def test_exclude_failed_from_history_drops_failed_evaluations():
    c = _percent_delta_component(max_delta=20, exclude_failed_from_history=True)
    assert c._get_check_config_value("percent_delta_exclude_failed_from_history") is True
    ctx = _history_ctx([_record(100.0, True), _record(900.0, False)])
    assert c._load_historical_data(ctx, "percent_delta", "num_rows", skip_failed=True) == {"__total__": [100.0]}


def test_assets_only_config_inherits_partitions_def(monkeypatch, tmp_path):
    daily = dg.DailyPartitionsDefinition(start_date="2025-01-01")

    @dg.asset(partitions_def=daily)
    def orders():
        return None

    monkeypatch.setattr(_mod, "_build_sibling_defs", lambda context, path: dg.Definitions(assets=[orders]))
    c = EnhancedDataQualityChecks(assets={"orders": {"row_count_check": [{"min_rows": 1}]}})
    defs = c.build_defs(SimpleNamespace(path=tmp_path / "checks"))
    checks = list(defs.asset_checks)
    assert checks
    for check in checks:
        assert check.partitions_def == daily


def test_explicit_partitions_def_skips_discovery(monkeypatch, tmp_path):
    def _boom(context, path):
        raise AssertionError("discovery should not run when every asset sets partitions_def")

    monkeypatch.setattr(_mod, "_build_sibling_defs", _boom)
    c = EnhancedDataQualityChecks(
        assets={"orders": {"partitions_def": False, "row_count_check": [{"min_rows": 1}]}}
    )
    defs = c.build_defs(SimpleNamespace(path=tmp_path / "checks"))
    assert all(check.partitions_def is None for check in defs.asset_checks)


def test_schema_json_matches_component_fields():
    attrs = json.loads((_HERE / "schema.json").read_text(encoding="utf-8"))["attributes"]
    assert attrs["sample_method"]["required"] is False
    assert attrs["sample_method"]["default"] == "random"
    fields = EnhancedDataQualityChecks.model_fields
    for key, entry in attrs.items():
        desc = entry.get("description", "")
        assert desc.strip(), f"{key}: empty description"
        assert not desc.rstrip().endswith((":", "(e.g.,", "{")), f"{key}: truncated description {desc!r}"
        real = fields[key].description or ""
        # schema may say more than the Field(); it must never be a cut-off prefix of it
        assert not (real.startswith(desc) and len(desc) < len(real)), f"{key}: truncated description {desc!r}"
