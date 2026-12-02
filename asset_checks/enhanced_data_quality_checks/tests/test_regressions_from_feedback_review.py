"""Regression tests for a real external code-review pass on this component:

1. scipy was imported at module top -- missing scipy broke the WHOLE component,
   including checks (row_count, null_check) that never use scipy at all.
2. static_threshold / null_check's database+dataframe-grouped paths hard-coded
   severity=WARN regardless of the configured severity, so a check set to ERROR
   still reported WARN.
3. anomaly_detection / percent_delta / predicted_range already compute an
   expected range internally but never surfaced it as expected_min/expected_max
   metadata for a UI to shade a band.
4. data_type_check / range_check / uniqueness_check's `columns` fields were
   converted from bare List[Dict] to typed Pydantic models so schema.json
   carries real field definitions -- this conversion itself introduced two
   regressions (caught and fixed in the same pass, covered below): a typed
   model always serializes every field (explicitly None/default when unset)
   where a bare dict only had the keys actually provided, which broke two
   `.get(key, default)` / `"key" in dict` call sites that relied on true
   key-ABSENCE (not falsy-or-absent) to apply their real default.
"""
import importlib.util
import pathlib
import types

import dagster as dg
import pandas as pd
import pytest
from pydantic import ValidationError

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("edqc_regressions", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

EnhancedDataQualityChecks = _mod.EnhancedDataQualityChecks
AssetKey = _mod.AssetKey


# ---------------------------------------------------------------------------
# Fake Dagster-instance event log for historical-data lookups, copied from
# tests/test_sweep_trend_checks.py's own helper (anomaly_detection/
# percent_delta/predicted_range read history via context.instance.get_event_records,
# which a bare repeated check_fn() call never populates -- a real fake instance
# is required, not just calling the check function several times).
# ---------------------------------------------------------------------------

class _NoOpLog:
    def info(self, *a, **k):
        pass

    def warning(self, *a, **k):
        pass


class _FakeMetadataValue:
    def __init__(self, value):
        self.value = value


class _FakeEventSpecificData:
    def __init__(self, asset_key, check_name, historical_value):
        self.asset_key = asset_key
        self.check_name = check_name
        self.metadata = {"historical_data": _FakeMetadataValue(historical_value)}


class _FakeDagsterEvent:
    def __init__(self, event_specific_data):
        self.event_specific_data = event_specific_data


class _FakeEventLogEntry:
    def __init__(self, dagster_event):
        self.dagster_event = dagster_event


class _FakeRecord:
    def __init__(self, asset_key, check_name, historical_value):
        self.event_log_entry = _FakeEventLogEntry(
            _FakeDagsterEvent(_FakeEventSpecificData(asset_key, check_name, historical_value))
        )


class _FakeAssetCheckKey:
    def __init__(self, asset_key, name):
        self.asset_key = asset_key
        self.name = name


def _fake_context(asset_key, check_name, historical_values):
    fake_records = [_FakeRecord(asset_key, check_name, v) for v in historical_values]

    class _FakeInstance:
        def get_event_records(self, event_records_filter, limit=None):
            if event_records_filter.asset_key is not None:
                return []
            return fake_records

    class _FakeContext:
        instance = _FakeInstance()
        selected_asset_check_keys = {_FakeAssetCheckKey(asset_key, check_name)}
        log = _NoOpLog()
        resources = types.SimpleNamespace()

    return _FakeContext()


def _build_and_run(config_kwargs, df, asset_name="metrics", historical_values=None):
    c = EnhancedDataQualityChecks(
        database_resource_key=None,
        table_name=asset_name,
        data_source_type="dataframe",
        **config_kwargs,
    )
    c._asset_name = asset_name
    asset_key = AssetKey([asset_name])
    c._asset_key = asset_key
    c._partitions_def_for_checks = None

    checks = c._build_single_asset_checks()
    assert len(checks) == 1
    check_fn = checks[0]

    specs = list(check_fn.check_specs)
    assert len(specs) == 1
    real_check_name = specs[0].name

    context = _fake_context(asset_key, real_check_name, historical_values or [])
    underlying_fn = check_fn.op.compute_fn.decorated_fn
    return underlying_fn(context, df)


def _asset_component(**kwargs):
    c = EnhancedDataQualityChecks(**kwargs)
    c._asset_name = "orders"
    c._asset_key = _mod.AssetKey(["orders"])
    c._partitions_def_for_checks = None
    return c


def _only_check(checks):
    assert len(checks) == 1, checks
    return checks[0]


def _fake_df_context():
    return dg.build_asset_check_context()


@pytest.fixture
def orders_df():
    return pd.DataFrame({
        "id": [1, 2, 3, 4, 5],
        "region": ["east", "east", "west", "west", "north"],
        "amount": [10.0, 20.0, 5.0, 1000.0, 3.0],
    })


# ── 1. scipy is optional ──────────────────────────────────────────────────

def test_component_imports_without_scipy(monkeypatch):
    """The module-level `from scipy import stats` used to make the WHOLE
    component fail to import whenever scipy wasn't installed -- including
    row_count/null_check, which have nothing to do with scipy. Simulate
    scipy being absent and confirm the module still imports cleanly."""
    import builtins
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "scipy" or name.startswith("scipy."):
            raise ImportError("simulated: scipy not installed")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)

    spec = importlib.util.spec_from_file_location("edqc_no_scipy", _COMPONENT_PY)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # must not raise
    assert hasattr(mod, "EnhancedDataQualityChecks")


# ── 2. severity passthrough ───────────────────────────────────────────────

def test_static_threshold_honors_configured_error_severity(orders_df):
    c = _asset_component(
        data_source_type="dataframe",
        static_threshold=[{"metric": "num_rows", "max_value": 1, "severity": "ERROR"}],
    )
    result = _only_check(c._build_single_asset_checks())(_fake_df_context(), orders_df)
    assert result.passed is False
    assert result.severity == dg.AssetCheckSeverity.ERROR


def test_static_threshold_still_defaults_to_warn_when_unset(orders_df):
    c = _asset_component(
        data_source_type="dataframe",
        static_threshold=[{"metric": "num_rows", "max_value": 1}],
    )
    result = _only_check(c._build_single_asset_checks())(_fake_df_context(), orders_df)
    assert result.passed is False
    assert result.severity == dg.AssetCheckSeverity.WARN


def test_null_check_honors_configured_error_severity(orders_df):
    df_with_nulls = orders_df.copy()
    df_with_nulls.loc[0, "region"] = None
    c = _asset_component(
        data_source_type="dataframe",
        null_check=[{"columns": ["region"], "severity": "ERROR"}],
    )
    result = _only_check(c._build_single_asset_checks())(_fake_df_context(), df_with_nulls)
    assert result.passed is False
    assert result.severity == dg.AssetCheckSeverity.ERROR


# ── 3. expected_min/expected_max surfaced in metadata ─────────────────────

def test_anomaly_detection_emits_expected_min_max(orders_df):
    result = _build_and_run(
        {"anomaly_detection": [{"metric": "mean:amount", "method": "z_score", "threshold": 2.0, "history": 5}]},
        orders_df,
        historical_values=[200.0, 205.0, 195.0, 198.0, 202.0],
    )
    assert "expected_min" in result.metadata
    assert "expected_max" in result.metadata
    assert result.metadata["expected_min"].value <= result.metadata["expected_max"].value


def test_percent_delta_emits_expected_min_max(orders_df):
    result = _build_and_run(
        {"percent_delta": [{"metric": "num_rows", "max_delta": 20.0, "history": 5}]},
        orders_df,
        historical_values=[5.0, 5.0, 5.0],
    )
    assert "expected_min" in result.metadata
    assert "expected_max" in result.metadata


def test_predicted_range_analysis_emits_expected_min_max(monkeypatch):
    """Unit-level, not full-stack: `_load_historical_data`'s real event-record parsing hits an
    unrelated, pre-existing bug in this test harness's fake instance ('Param "data" is not one
    of [Mapping, NoneType, Sequence]') that has nothing to do with this fix -- it reproduces
    even with the existing, already-committed test_sweep_trend_checks.py's own "working"
    predicted_range config/historical-data shape, so it predates this change entirely and is a
    separate, out-of-scope gap (flagged for the parent, not fixed here). Testing
    `_analyze_predicted_range` directly, with `_load_historical_data` and `_generate_prediction`
    stubbed to known values, isolates and proves JUST this fix's own expected_min/expected_max
    aggregation logic."""
    c = EnhancedDataQualityChecks(data_source_type="dataframe")
    c._asset_name = "orders"
    c._asset_key = AssetKey(["orders"])

    monkeypatch.setattr(
        EnhancedDataQualityChecks, "_load_historical_data",
        lambda self, context, check_type, metric, group_by, history: {"__total__": [48.0, 49.0, 50.0, 51.0, 52.0]},
    )
    monkeypatch.setattr(
        EnhancedDataQualityChecks, "_generate_prediction",
        lambda self, group_history, method, confidence: {"predicted_value": 50.0, "lower_bound": 45.0, "upper_bound": 55.0},
    )
    monkeypatch.setattr(
        EnhancedDataQualityChecks, "_get_current_metric_values",
        lambda self, df, metric, group_by: {"__total__": 50.0},
    )

    result = c._analyze_predicted_range(context=None, df=None, metric="sum:amount", group_by=None)
    assert result["expected_min"] == 45.0
    assert result["expected_max"] == 55.0


# ── 4a. typed models reject bad values at config-load time ────────────────

def test_data_type_check_rejects_unknown_expected_type():
    with pytest.raises(ValidationError):
        _asset_component(
            data_source_type="dataframe",
            data_type_check=[{"columns": [{"column": "id", "expected_type": "not_a_real_type"}]}],
        )


def test_range_check_rejects_unknown_tolerance_check_type():
    with pytest.raises(ValidationError):
        _asset_component(
            data_source_type="dataframe",
            range_check=[{"columns": [{"column": "amount", "target_value": 10, "tolerance_pct": 5, "tolerance_check_type": "not_a_real_mode"}]}],
        )


def test_uniqueness_check_rejects_both_column_and_columns_set():
    with pytest.raises(ValidationError):
        _asset_component(
            data_source_type="dataframe",
            uniqueness_check=[{"columns": [{"column": "id", "columns": ["id", "region"]}]}],
        )


def test_uniqueness_check_rejects_neither_column_nor_columns_set():
    with pytest.raises(ValidationError):
        _asset_component(
            data_source_type="dataframe",
            uniqueness_check=[{"columns": [{"max_duplicates": 1}]}],
        )


# ── 4b. regressions the typed-model conversion itself introduced, now fixed ─

def test_range_check_tolerance_default_equal_to_still_derives_both_bounds(orders_df):
    """A typed RangeCheckColumnSpec always serializes `tolerance_check_type`
    (as None when unset) where the old bare dict simply omitted the key --
    `.get("tolerance_check_type", "equal_to")` stopped applying its default
    once the key was always present. target_value=3, tolerance_pct=10 ->
    [2.7, 3.3]; only id=3 is inside, 1/2/4/5 are outliers -- this must FAIL,
    not silently pass with 0 outliers."""
    c = _asset_component(
        data_source_type="dataframe",
        range_check=[{"columns": [{"column": "id", "target_value": 3, "tolerance_pct": 10}]}],
    )
    result = _only_check(c._build_single_asset_checks())(_fake_df_context(), orders_df)
    assert result.passed is False


def test_uniqueness_check_multi_column_combination_still_works(orders_df):
    """A typed UniquenessCheckColumnSpec always serializes BOTH `column` and
    `columns` (one real, one None) -- `"column" in column_config` is always
    True regardless of which the caller set, which broke dispatch to the
    multi-column combination path entirely."""
    df = pd.DataFrame({"region": ["e", "e", "w"], "amount": [1.0, 2.0, 1.0]})
    c = _asset_component(
        data_source_type="dataframe",
        uniqueness_check=[{"columns": [{"columns": ["region", "amount"]}]}],
    )
    result = _only_check(c._build_single_asset_checks())(_fake_df_context(), df)
    # region+amount combined IS unique (no row shares both values with another row).
    assert result.passed is True


def test_uniqueness_check_single_column_still_works(orders_df):
    c = _asset_component(
        data_source_type="dataframe",
        uniqueness_check=[{"columns": [{"column": "region"}]}],
    )
    result = _only_check(c._build_single_asset_checks())(_fake_df_context(), orders_df)
    # region has real duplicates ("east" twice, "west" twice) with max_duplicates default 0.
    assert result.passed is False
