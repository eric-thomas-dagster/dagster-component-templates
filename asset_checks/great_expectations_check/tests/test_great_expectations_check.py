"""great_expectations_check: gx_version='legacy' (the original 0.x-era path, unchanged) had
no tests at all before this file -- added config/build_defs-shape coverage for it here too.

gx_version='v1' is tested two ways, both through real dg.materialize() runs (never a bare fake
context object -- an early version of this test file tried that and it silently diverged from
reality: AssetCheckExecutionContext has no load_asset_value in this installed Dagster version,
confirmed by actually running it and hitting the real AttributeError before writing the fix):
  - The real ImportError path executes for real (great_expectations genuinely isn't installed
    in this environment -- no mocking needed to prove the graceful-failure behavior).
  - The full dispatch -> GX-1.x-object-model wiring is tested against a `great_expectations`
    module faked via sys.modules injection -- plain Python doubles shaped exactly like the
    real GX 1.x API (confirmed directly against a real installed great_expectations==1.25.0
    before writing this component: get_context(mode=...), data_sources.add_or_update_pandas,
    DataSource.get_asset/add_dataframe_asset, DataFrameAsset.get_batch_definition/
    add_batch_definition_whole_dataframe, ExpectationSuite.add_expectation, the 3 stores'
    .add_or_update, Checkpoint.run(batch_parameters={"dataframe": ...}), and
    CheckpointResult.run_results[...].results[...].{success,expectation_config,result}) --
    not a mock of our own dispatch logic, since that's exactly what's under test. The upstream
    asset's real value reaches the check via a genuine Dagster AssetIn input (additional_ins=/
    ins=), also confirmed directly against a real dg.materialize() run before writing the fix.
"""
import sys
import types

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()


def _stub_upstream_asset(key_path, df):
    @dg.asset(key=dg.AssetKey(key_path))
    def _upstream():
        return df
    return _upstream


# ── gx_version='legacy' (0.x-era path) ──────────────────────────────────────


def test_legacy_is_the_default():
    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
    )
    assert comp.gx_version == "legacy"


def test_legacy_build_defs_falls_back_to_aggregate_check_when_suite_unreadable(tmp_path):
    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir=str(tmp_path / "nope"),
        datasource_name="d", data_asset_name="a", expectation_suite_name="s",
    )
    defs = comp.build_defs(None)
    assert len(list(defs.asset_checks)) == 1


# ── gx_version='v1': config validation (no GX install needed at all) ────────


def test_v1_requires_upstream_asset_key():
    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_expectations=[{"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "id"}}],
    )
    with pytest.raises(ValueError, match="v1_upstream_asset_key"):
        comp.build_defs(None)


def test_v1_ephemeral_requires_inline_expectations():
    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
    )
    with pytest.raises(ValueError, match="v1_expectations"):
        comp.build_defs(None)


def test_v1_file_mode_with_no_inline_expectations_builds_the_aggregate_path():
    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
        v1_context_mode="file",
    )
    defs = comp.build_defs(None)  # must not raise -- v1_expectations unset + file mode is valid (aggregate path)
    assert len(list(defs.asset_checks)) == 1


# ── gx_version='v1': the real "not installed" path, executed for real ───────


def test_v1_reports_a_clear_error_when_great_expectations_is_not_installed():
    assert "great_expectations" not in sys.modules
    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
        v1_expectations=[{"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "id"}}],
    )
    defs = comp.build_defs(None)
    upstream = _stub_upstream_asset(["warehouse", "orders_raw"], pd.DataFrame({"id": [1, 2]}))
    target = _stub_upstream_asset(["warehouse", "orders"], None)

    result = dg.materialize([upstream, target, *defs.asset_checks], raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed is False
    assert "great-expectations not installed" in evals[0].metadata["error"].value


# ── gx_version='v1': real-API-shaped fakes ───────────────────────────────────


class _FakeExpectationConfig:
    def __init__(self, type_, kwargs):
        self.type = type_
        self.kwargs = kwargs


class _FakeExpectation:
    def __init__(self, cls_name, **kwargs):
        self._cls_name = cls_name
        self.kwargs = kwargs

    @property
    def type(self):
        # Mirrors GX 1.x's real PascalCase-class -> snake_case-type convention.
        out = []
        for ch in self._cls_name:
            if ch.isupper() and out:
                out.append("_")
            out.append(ch.lower())
        return "".join(out)


def _make_fake_expectation_classes():
    ns = types.SimpleNamespace()
    for cls_name in ("ExpectColumnValuesToNotBeNull", "ExpectColumnValuesToBeBetween"):
        def _make(cls_name=cls_name):
            def _ctor(**kwargs):
                return _FakeExpectation(cls_name, **kwargs)
            return _ctor
        setattr(ns, cls_name, _make())
    return ns


class _FakeExpectationSuite:
    def __init__(self, name):
        self.name = name
        self.expectations = []

    def add_expectation(self, expectation):
        self.expectations.append(expectation)


class _FakeValidationDefinition:
    def __init__(self, name, data, suite):
        self.name, self.data, self.suite = name, data, suite


class _FakeExpectationResult:
    def __init__(self, type_, kwargs, success, result=None):
        self.expectation_config = _FakeExpectationConfig(type_, kwargs)
        self.success = success
        self.result = result or {}


class _FakeValidationResult:
    def __init__(self, results):
        self.results = results
        self.success = all(r.success for r in results)


class _FakeCheckpointResult:
    def __init__(self, validation_results):
        self.run_results = {f"vr_{i}": vr for i, vr in enumerate(validation_results)}
        self.success = all(vr.success for vr in validation_results)


class _FakeCheckpoint:
    def __init__(self, name, validation_definitions, canned_result=None):
        self.name, self.validation_definitions = name, validation_definitions
        self._canned_result = canned_result
        self.run_calls = []

    def run(self, batch_parameters):
        self.run_calls.append(batch_parameters)
        return self._canned_result


class _FakeBatchDefinition:
    def __init__(self, name):
        self.name = name


class _FakeDataFrameAsset:
    def __init__(self, name):
        self.name = name
        self._batch_defs = {}

    def get_batch_definition(self, name):
        if name not in self._batch_defs:
            raise KeyError(f"BatchDefinition {name} not found")
        return self._batch_defs[name]

    def add_batch_definition_whole_dataframe(self, name):
        bd = _FakeBatchDefinition(name)
        self._batch_defs[name] = bd
        return bd


class _FakePandasDataSource:
    def __init__(self, name):
        self.name = name
        self.assets = {}

    def get_asset(self, name):
        if name not in self.assets:
            raise LookupError(f'"{name}" not found')
        return self.assets[name]

    def add_dataframe_asset(self, name, batch_metadata=None):
        asset = _FakeDataFrameAsset(name)
        self.assets[name] = asset
        return asset


class _FakeDataSourcesStore:
    def __init__(self):
        self.by_name = {}

    def add_or_update_pandas(self, name):
        if name not in self.by_name:
            self.by_name[name] = _FakePandasDataSource(name)
        return self.by_name[name]


class _FakeStore:
    """Generic add_or_update/get store, matching ctx.suites/ctx.validation_definitions/
    ctx.checkpoints' real shared shape."""

    def __init__(self):
        self.by_name = {}

    def add_or_update(self, obj):
        self.by_name[obj.name] = obj
        return obj

    def get(self, name):
        return self.by_name[name]


class _FakeGxContext:
    def __init__(self, canned_result=None):
        self.data_sources = _FakeDataSourcesStore()
        self.suites = _FakeStore()
        self.validation_definitions = _FakeStore()
        self.checkpoints = _FakeStore()
        self._canned_result = canned_result


def _install_fake_gx(monkeypatch, canned_result=None, shared_context=None):
    """Injects a fake `great_expectations` module shaped like the real GX 1.x API.
    `shared_context`, when given, makes get_context always return the SAME context object
    (simulating a persistent file/cloud-backed project reused across separate check runs)."""
    fake_gx = types.ModuleType("great_expectations")
    fake_gx.expectations = _make_fake_expectation_classes()
    fake_gx.ExpectationSuite = _FakeExpectationSuite
    fake_gx.ValidationDefinition = _FakeValidationDefinition

    def _checkpoint_ctor(name, validation_definitions):
        return _FakeCheckpoint(name, validation_definitions, canned_result=canned_result)

    fake_gx.Checkpoint = _checkpoint_ctor

    def _get_context(**kwargs):
        if shared_context is not None:
            return shared_context
        return _FakeGxContext(canned_result=canned_result)

    fake_gx.get_context = _get_context
    monkeypatch.setitem(sys.modules, "great_expectations", fake_gx)
    monkeypatch.setitem(sys.modules, "great_expectations.expectations", fake_gx.expectations)
    return fake_gx


def test_v1_inline_expectations_one_pass_one_fail(monkeypatch):
    canned = _FakeCheckpointResult([
        _FakeValidationResult([
            _FakeExpectationResult("expect_column_values_to_not_be_null", {"column": "id"}, True),
            _FakeExpectationResult("expect_column_values_to_be_between", {"column": "amount"}, False),
        ])
    ])
    _install_fake_gx(monkeypatch, canned_result=canned)

    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
        v1_expectations=[
            {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "id"}},
            {"type": "expect_column_values_to_be_between", "kwargs": {"column": "amount"}},
        ],
    )
    defs = comp.build_defs(None)
    check = list(defs.asset_checks)[0]
    assert len(check.check_specs) == 2

    upstream = _stub_upstream_asset(["warehouse", "orders_raw"], pd.DataFrame({"id": [1, 2], "amount": [10, 2000]}))
    target = _stub_upstream_asset(["warehouse", "orders"], None)
    result = dg.materialize([upstream, target, check], raise_on_error=False)
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert evals["expect_column_values_to_not_be_null__id"].passed is True
    assert evals["expect_column_values_to_be_between__amount"].passed is False


def test_v1_whole_run_exception_fails_every_declared_check(monkeypatch):
    fake_gx = _install_fake_gx(monkeypatch)

    def _boom(**kwargs):
        raise RuntimeError("GX Cloud is unreachable")

    fake_gx.get_context = _boom

    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
        v1_expectations=[{"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "id"}}],
    )
    defs = comp.build_defs(None)
    upstream = _stub_upstream_asset(["warehouse", "orders_raw"], pd.DataFrame({"id": [1]}))
    target = _stub_upstream_asset(["warehouse", "orders"], None)

    result = dg.materialize([upstream, target, *defs.asset_checks], raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed is False
    assert "GX Cloud is unreachable" in evals[0].metadata["error"].value


def test_v1_aggregate_mode_when_no_inline_expectations(monkeypatch):
    canned = _FakeCheckpointResult([
        _FakeValidationResult([
            _FakeExpectationResult("expect_column_values_to_not_be_null", {"column": "id"}, True),
            _FakeExpectationResult("expect_column_values_to_be_between", {"column": "amount"}, True),
        ])
    ])
    shared_ctx = _FakeGxContext(canned_result=canned)
    shared_ctx.suites.add_or_update(_FakeExpectationSuite(name="persisted_suite"))
    _install_fake_gx(monkeypatch, canned_result=canned, shared_context=shared_ctx)

    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
        v1_expectation_suite_name="persisted_suite",
        v1_context_mode="file", v1_context_root_dir="/tmp/fake_gx_project",
    )
    defs = comp.build_defs(None)
    checks = list(defs.asset_checks)
    assert len(checks) == 1  # one aggregate @asset_check, not a multi_asset_check

    upstream = _stub_upstream_asset(["warehouse", "orders_raw"], pd.DataFrame({"id": [1, 2], "amount": [10, 20]}))
    target = _stub_upstream_asset(["warehouse", "orders"], None)
    result = dg.materialize([upstream, target, *checks], raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed is True
    assert evals[0].metadata["evaluated_expectations"].value == 2
    assert evals[0].metadata["unsuccessful_expectations"].value == 0


def test_v1_reuses_existing_dataframe_asset_instead_of_recreating(monkeypatch):
    """add_or_update_pandas + get_asset-then-add-if-missing must not blow up (or silently
    create a duplicate) when a persistent context already has the asset from a prior run."""
    canned = _FakeCheckpointResult([_FakeValidationResult([_FakeExpectationResult("expect_column_values_to_not_be_null", {"column": "id"}, True)])])
    shared_ctx = _FakeGxContext(canned_result=canned)
    _install_fake_gx(monkeypatch, canned_result=canned, shared_context=shared_ctx)

    comp = mod.GreatExpectationsCheckComponent(
        asset_key="warehouse/orders", ge_context_root_dir="./ge", datasource_name="d",
        data_asset_name="a", expectation_suite_name="s",
        gx_version="v1", v1_upstream_asset_key="warehouse/orders_raw",
        v1_expectations=[{"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "id"}}],
        v1_context_mode="file", v1_context_root_dir="/tmp/fake_gx_project",
        v1_datasource_name="my_ds",
    )
    defs = comp.build_defs(None)
    upstream = _stub_upstream_asset(["warehouse", "orders_raw"], pd.DataFrame({"id": [1]}))
    target = _stub_upstream_asset(["warehouse", "orders"], None)

    # Run twice against the SAME underlying fake context object (simulating a persistent
    # file/cloud-backed project reused across two check executions) -- the second run must
    # reuse the already-created DataFrameAsset/BatchDefinition, not raise or duplicate.
    result1 = dg.materialize([upstream, target, *defs.asset_checks], raise_on_error=False)
    result2 = dg.materialize([upstream, target, *defs.asset_checks], raise_on_error=False)
    assert result1.get_asset_check_evaluations()[0].passed is True
    assert result2.get_asset_check_evaluations()[0].passed is True
    assert len(shared_ctx.data_sources.by_name["my_ds"].assets) == 1  # not duplicated
