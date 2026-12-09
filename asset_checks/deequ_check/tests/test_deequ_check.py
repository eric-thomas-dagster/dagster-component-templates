"""deequ_check: pure-logic unit tests (check_name_for/validate_checks/apply_check_kind/
result_rows_to_check_results) run for real, no mocking. Component-level tests exercise the
REAL ImportError path (pydeequ genuinely isn't installed in this environment -- no mocking
needed to prove the graceful-failure behavior), plus one end-to-end test with pydeequ/pyspark
faked via sys.modules injection to prove the full dispatch -> Deequ-check-building ->
result-mapping wiring holds together without needing a real Spark+Java install."""
import sys
import types

import pytest

from .conftest import load_component_module

mod = load_component_module()


# ── pure-logic unit tests ───────────────────────────────────────────────────

def test_check_name_for_prefers_explicit_name():
    assert mod.check_name_for({"kind": "completeness", "column": "x", "name": "my_check"}, 0) == "my_check"


def test_check_name_for_falls_back_to_kind_and_column():
    assert mod.check_name_for({"kind": "completeness", "column": "order_id"}, 0) == "completeness__order_id"


def test_check_name_for_falls_back_to_kind_and_index_when_no_column():
    assert mod.check_name_for({"kind": "size"}, 2) == "size__2"


def test_validate_checks_accepts_every_supported_kind():
    checks = [
        {"kind": "completeness", "column": "a"},
        {"kind": "uniqueness", "column": "a"},
        {"kind": "min", "column": "a", "value": 0},
        {"kind": "max", "column": "a", "value": 10},
        {"kind": "satisfies", "constraint": "a > 0"},
        {"kind": "size"},
    ]
    mod.validate_checks(checks)  # no raise


def test_validate_checks_rejects_unknown_kind():
    with pytest.raises(ValueError, match="not supported"):
        mod.validate_checks([{"kind": "histogram", "column": "a"}])


@pytest.mark.parametrize("kind", ["completeness", "uniqueness", "min", "max"])
def test_validate_checks_requires_column(kind):
    check = {"kind": kind}
    if kind in ("min", "max"):
        check["value"] = 0
    with pytest.raises(ValueError, match="requires 'column'"):
        mod.validate_checks([check])


@pytest.mark.parametrize("kind", ["min", "max"])
def test_validate_checks_requires_value(kind):
    with pytest.raises(ValueError, match="requires 'value'"):
        mod.validate_checks([{"kind": kind, "column": "a"}])


def test_validate_checks_requires_constraint_for_satisfies():
    with pytest.raises(ValueError, match="requires 'constraint'"):
        mod.validate_checks([{"kind": "satisfies"}])


class _FakeDeequCheck:
    """Records which real PyDeequ Check method would have been called, with which args --
    a plain Python double, not a mock, so apply_check_kind's real dispatch logic is exercised
    against something that behaves like the real fluent API (each call returns self)."""

    def __init__(self):
        self.calls = []

    def hasCompleteness(self, column, fn):
        self.calls.append(("hasCompleteness", column, fn(1.0)))
        return self

    def isUnique(self, column):
        self.calls.append(("isUnique", column))
        return self

    def hasMin(self, column, fn):
        self.calls.append(("hasMin", column, fn(5)))
        return self

    def hasMax(self, column, fn):
        self.calls.append(("hasMax", column, fn(5)))
        return self

    def satisfies(self, constraint, name, fn):
        self.calls.append(("satisfies", constraint, name, fn(1.0)))
        return self

    def hasSize(self, fn):
        self.calls.append(("hasSize", fn(10)))
        return self


def test_apply_check_kind_dispatches_completeness_with_min_value_bound():
    fake = _FakeDeequCheck()
    mod.apply_check_kind(fake, {"kind": "completeness", "column": "order_id", "min_value": 0.9}, "n")
    assert fake.calls == [("hasCompleteness", "order_id", True)]  # 1.0 >= 0.9


def test_apply_check_kind_dispatches_uniqueness():
    fake = _FakeDeequCheck()
    mod.apply_check_kind(fake, {"kind": "uniqueness", "column": "order_id"}, "n")
    assert fake.calls == [("isUnique", "order_id")]


def test_apply_check_kind_dispatches_min_and_max():
    fake = _FakeDeequCheck()
    mod.apply_check_kind(fake, {"kind": "min", "column": "amount", "value": 0}, "n")
    mod.apply_check_kind(fake, {"kind": "max", "column": "amount", "value": 100}, "n")
    assert fake.calls == [("hasMin", "amount", True), ("hasMax", "amount", True)]


def test_apply_check_kind_dispatches_satisfies_with_name_and_min_rate():
    fake = _FakeDeequCheck()
    mod.apply_check_kind(fake, {"kind": "satisfies", "constraint": "amount > 0", "min_rate": 0.99}, "positive_amount")
    assert fake.calls == [("satisfies", "amount > 0", "positive_amount", True)]  # 1.0 >= 0.99


def test_apply_check_kind_dispatches_size():
    fake = _FakeDeequCheck()
    mod.apply_check_kind(fake, {"kind": "size", "min_value": 1}, "n")
    assert fake.calls == [("hasSize", True)]  # 10 >= 1


def test_result_rows_to_check_results_maps_success_and_failure():
    rows = [
        {"constraint": "CompletenessConstraint(...)", "constraint_status": "Success", "constraint_message": ""},
        {"constraint": "UniquenessConstraint(...)", "constraint_status": "Failure", "constraint_message": "2 rows failed"},
    ]
    out = mod.result_rows_to_check_results(rows, ["completeness__order_id", "uniqueness__order_id"])
    assert out[0]["passed"] is True
    assert out[1]["passed"] is False
    assert out[1]["constraint_message"] == "2 rows failed"


def test_result_rows_to_check_results_raises_on_count_mismatch():
    with pytest.raises(ValueError, match="cannot reliably map"):
        mod.result_rows_to_check_results([{"constraint_status": "Success"}], ["a", "b"])


# ── component-level validation ──────────────────────────────────────────────

def test_component_requires_exactly_one_of_source_table_or_source_path():
    with pytest.raises(ValueError, match="exactly one of source_table or source_path"):
        mod.DeequCheckComponent(asset_key="warehouse/orders", checks=[{"kind": "size"}])
    with pytest.raises(ValueError, match="exactly one of source_table or source_path"):
        mod.DeequCheckComponent(
            asset_key="warehouse/orders", source_table="orders", source_path="/tmp/x.parquet",
            checks=[{"kind": "size"}],
        )


def test_component_rejects_an_unknown_check_kind_at_construction_time():
    with pytest.raises(ValueError, match="not supported"):
        mod.DeequCheckComponent(asset_key="warehouse/orders", source_table="orders", checks=[{"kind": "nope"}])


def test_component_builds_one_asset_check_spec_per_configured_check():
    component = mod.DeequCheckComponent(
        asset_key="warehouse/orders", source_table="orders",
        checks=[
            {"kind": "completeness", "column": "order_id"},
            {"kind": "uniqueness", "column": "order_id"},
        ],
        blocking=True,
    )
    defs = component.build_defs(None)
    specs = {s.name for check in defs.asset_checks for s in check.check_specs}
    assert specs == {"completeness__order_id", "uniqueness__order_id"}
    assert all(s.blocking is True for check in defs.asset_checks for s in check.check_specs)


# ── graceful failure when pydeequ/pyspark aren't installed (REAL -- not mocked; this
# environment genuinely lacks pydeequ and a usable Java runtime, so this exercises the
# actual except-ImportError branch, not a simulated one) ───────────────────────────────

def test_real_missing_pydeequ_produces_failed_check_results_not_a_crash():
    import dagster as dg

    component = mod.DeequCheckComponent(
        asset_key="warehouse/orders", source_table="orders",
        checks=[{"kind": "completeness", "column": "order_id"}, {"kind": "uniqueness", "column": "order_id"}],
    )
    defs = component.build_defs(None)
    check_def = defs.asset_checks[0]

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return None

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    check_evals = [e for e in result.get_asset_check_evaluations() if e.check_name in ("completeness__order_id", "uniqueness__order_id")]
    assert len(check_evals) == 2
    assert all(not e.passed for e in check_evals)
    assert all("pydeequ/pyspark not installed" in e.metadata["error"].value for e in check_evals)


# ── end-to-end with pydeequ/pyspark faked via sys.modules (proves the full dispatch ->
# Deequ-check-building -> VerificationSuite.run() -> result-mapping wiring holds together,
# without needing a real Spark+Java install) ────────────────────────────────────────────

def test_end_to_end_dispatch_with_faked_pydeequ_and_pyspark(monkeypatch):
    import dagster as dg

    fake_check = _FakeDeequCheck()
    rows = [
        {"constraint_status": "Success", "constraint": "c1", "constraint_message": ""},
        {"constraint_status": "Failure", "constraint": "c2", "constraint_message": "boom"},
    ]

    fake_pydeequ = types.ModuleType("pydeequ")
    fake_pydeequ.deequ_maven_coord = "com.amazon.deequ:deequ:fake"
    fake_pydeequ.f2j_maven_coord = "net.sourceforge.f2j:fake"

    fake_checks_mod = types.ModuleType("pydeequ.checks")
    fake_checks_mod.CheckLevel = types.SimpleNamespace(Error="Error")
    fake_checks_mod.Check = lambda spark, level, name: fake_check

    class _FakeResultDF:
        def collect(self):
            return [types.SimpleNamespace(asDict=lambda r=r: r) for r in rows]

    fake_verification_mod = types.ModuleType("pydeequ.verification")

    class _FakeVerificationSuite:
        def __init__(self, spark):
            pass

        def onData(self, df):
            return self

        def addCheck(self, check):
            return self

        def run(self):
            return "fake_result"

    fake_verification_mod.VerificationSuite = _FakeVerificationSuite
    fake_verification_mod.VerificationResult = types.SimpleNamespace(
        checkResultsAsDataFrame=lambda spark, result: _FakeResultDF()
    )

    class _FakeSparkSession:
        class builder:
            @staticmethod
            def appName(name):
                return _FakeSparkSession.builder

            @staticmethod
            def config(k, v):
                return _FakeSparkSession.builder

            @staticmethod
            def getOrCreate():
                return _FakeSparkSession()

        def table(self, name):
            return "fake_df"

    fake_pyspark_sql_mod = types.ModuleType("pyspark.sql")
    fake_pyspark_sql_mod.SparkSession = _FakeSparkSession

    monkeypatch.setitem(sys.modules, "pydeequ", fake_pydeequ)
    monkeypatch.setitem(sys.modules, "pydeequ.checks", fake_checks_mod)
    monkeypatch.setitem(sys.modules, "pydeequ.verification", fake_verification_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql", fake_pyspark_sql_mod)

    component = mod.DeequCheckComponent(
        asset_key="warehouse/orders", source_table="orders",
        checks=[{"kind": "completeness", "column": "order_id"}, {"kind": "uniqueness", "column": "order_id"}],
    )
    defs = component.build_defs(None)

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return None

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    check_evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert check_evals["completeness__order_id"].passed is True
    assert check_evals["uniqueness__order_id"].passed is False
    # Proves apply_check_kind really drove the fake Check object's fluent API in order.
    assert [c[0] for c in fake_check.calls] == ["hasCompleteness", "isUnique"]
