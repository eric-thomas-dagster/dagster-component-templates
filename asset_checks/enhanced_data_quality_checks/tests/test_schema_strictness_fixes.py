"""Real tests for 3 schema-strictness asks from a customer-facing team
(Dagster Designer) migrating onto this registry, confirmed live against the
current code before any fix was written:

1. A flat singular `column: x` (no list wrapper) is the shape most callers --
   and LLM-generated plans -- naturally produce, but previously failed to
   load entirely for null_check/uniqueness_check/range_check, which each
   require a `columns: [...]` list (of plain strings for null_check, of
   `{column: ...}` dicts for uniqueness_check/range_check). Confirmed live:
   `NullCheckConfig(column="x")`, `UniquenessCheckConfig(columns={"column":
   "x"})`, and `RangeCheckConfig(columns={"column": "x", ...})` all raised
   pydantic ValidationError before this fix. Fixed with a `_coerce_shapes`
   `@model_validator(mode="before")` on each of the 3 config classes (this
   repo's existing singular-to-list coercion convention, e.g. TriggerSpec in
   sensors/slack_run_request_sensor/component.py) that wraps a flat
   `column`/bare-`columns`-string/bare-`columns`-dict into the one-element
   list form the field actually expects.
2. `severity` required exact-case `"WARN"`/`"ERROR"` -- confirmed live,
   `NullCheckConfig(columns=["x"], severity="warn")` raised a pydantic enum
   ValidationError. Fixed by normalizing `severity` to upper-case in a new
   `BaseCheckConfig._normalize_severity_case` `@model_validator(mode="before")`
   (inherited by every check config) before the `CheckSeverity` Enum field
   validates, rather than widening the Enum itself -- so CheckSeverity.WARN/
   .ERROR stay the single canonical pair every executor already compares
   against.
3. A malformed check entry's error message named only a bare pydantic field
   path (e.g. "uniqueness_check.0.columns") with NO indication of which
   asset's YAML block it came from -- confirmed live by constructing a
   multi-asset component with one bad entry and reading the raised message.
   Fixed in `_create_asset_component` (component.py): the
   `type(self)(**component_data)` construction is now wrapped in a
   try/except that re-raises via a new `_describe_check_config_error`
   helper, which names the asset, the check TYPE, and the FIELD from the
   ValidationError's own `.errors()` `loc` path. Still fails the whole code
   location at load time (unchanged, and correctly so for a genuinely
   malformed config) -- only the error MESSAGE improved.

Nothing is mocked: dataframe-mode functional tests use real pandas
DataFrames and go through the exact same `_build_single_asset_checks()`
dispatch a real YAML config goes through, matching this component's
existing test conventions (see test_sweep_shape_checks.py).
"""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd
import pytest
from pydantic import ValidationError

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("edqc_schema_strictness", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

EnhancedDataQualityChecks = _mod.EnhancedDataQualityChecks
NullCheckConfig = _mod.NullCheckConfig
UniquenessCheckConfig = _mod.UniquenessCheckConfig
RangeCheckConfig = _mod.RangeCheckConfig
CheckSeverity = _mod.CheckSeverity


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
        "id": [1, 2, 2, 4, 5],
        "region": ["east", "east", "west", "west", None],
        "amount": [10.0, 20.0, 5.0, 1000.0, 3.0],
    })


# ---------------------------------------------------------------------------
# 1a. null_check -- singular `column:` sugar
# ---------------------------------------------------------------------------

def test_null_check_config_singular_column_equivalent_to_columns_list():
    singular = NullCheckConfig(column="region")
    plural = NullCheckConfig(columns=["region"])
    assert singular.model_dump() == plural.model_dump()


def test_null_check_config_bare_columns_string_is_wrapped_in_list():
    bare = NullCheckConfig(columns="region")
    plural = NullCheckConfig(columns=["region"])
    assert bare.model_dump() == plural.model_dump()


def test_null_check_functional_singular_column_matches_list_form(orders_df):
    c_singular = _asset_component(data_source_type="dataframe", null_check=[{"column": "region"}])
    c_plural = _asset_component(data_source_type="dataframe", null_check=[{"columns": ["region"]}])

    result_singular = _only_check(c_singular._build_single_asset_checks())(_fake_df_context(), orders_df)
    result_plural = _only_check(c_plural._build_single_asset_checks())(_fake_df_context(), orders_df)

    assert result_singular.passed is False  # orders_df has one null region
    assert result_singular.passed == result_plural.passed
    assert result_singular.metadata["query_result"].value == result_plural.metadata["query_result"].value
    assert result_singular.description == result_plural.description


# ---------------------------------------------------------------------------
# 1b. uniqueness_check -- singular `column:` sugar
# ---------------------------------------------------------------------------

def test_uniqueness_check_config_singular_column_equivalent_to_columns_list():
    singular = UniquenessCheckConfig(column="id", max_duplicates=1)
    plural = UniquenessCheckConfig(columns=[{"column": "id", "max_duplicates": 1}])
    assert singular.model_dump() == plural.model_dump()


def test_uniqueness_check_config_bare_columns_dict_is_wrapped_in_list():
    bare = UniquenessCheckConfig(columns={"column": "id"})
    plural = UniquenessCheckConfig(columns=[{"column": "id"}])
    assert bare.model_dump() == plural.model_dump()


def test_uniqueness_check_functional_singular_column_matches_list_form(orders_df):
    # orders_df has id=2 appearing twice -- a real duplicate.
    c_singular = _asset_component(data_source_type="dataframe", uniqueness_check=[{"column": "id"}])
    c_plural = _asset_component(data_source_type="dataframe", uniqueness_check=[{"columns": [{"column": "id"}]}])

    result_singular = _only_check(c_singular._build_single_asset_checks())(_fake_df_context(), orders_df)
    result_plural = _only_check(c_plural._build_single_asset_checks())(_fake_df_context(), orders_df)

    assert result_singular.passed is False  # real duplicate in id
    assert result_singular.passed == result_plural.passed


# ---------------------------------------------------------------------------
# 1c. range_check -- singular `column:` sugar
# ---------------------------------------------------------------------------

def test_range_check_config_singular_column_equivalent_to_columns_list():
    singular = RangeCheckConfig(column="amount", min_value=0, max_value=100)
    plural = RangeCheckConfig(columns=[{"column": "amount", "min_value": 0, "max_value": 100}])
    assert singular.model_dump() == plural.model_dump()


def test_range_check_config_bare_columns_dict_is_wrapped_in_list():
    bare = RangeCheckConfig(columns={"column": "amount", "min_value": 0, "max_value": 100})
    plural = RangeCheckConfig(columns=[{"column": "amount", "min_value": 0, "max_value": 100}])
    assert bare.model_dump() == plural.model_dump()


def test_range_check_functional_singular_column_matches_list_form(orders_df):
    # amount has an outlier (1000.0) outside [0, 100].
    c_singular = _asset_component(
        data_source_type="dataframe",
        range_check=[{"column": "amount", "min_value": 0, "max_value": 100}],
    )
    c_plural = _asset_component(
        data_source_type="dataframe",
        range_check=[{"columns": [{"column": "amount", "min_value": 0, "max_value": 100}]}],
    )

    result_singular = _only_check(c_singular._build_single_asset_checks())(_fake_df_context(), orders_df)
    result_plural = _only_check(c_plural._build_single_asset_checks())(_fake_df_context(), orders_df)

    assert result_singular.passed is False  # real outlier present
    assert result_singular.passed == result_plural.passed


# ---------------------------------------------------------------------------
# 2. severity -- case-insensitive
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw_severity", ["warn", "Warn", "WARN"])
def test_severity_case_insensitive_warn_config_level(raw_severity):
    cfg = NullCheckConfig(columns=["x"], severity=raw_severity)
    assert cfg.severity == CheckSeverity.WARN


@pytest.mark.parametrize("raw_severity", ["error", "Error", "ERROR"])
def test_severity_case_insensitive_error_config_level(raw_severity):
    cfg = NullCheckConfig(columns=["x"], severity=raw_severity)
    assert cfg.severity == CheckSeverity.ERROR


def test_severity_lowercase_functional_matches_uppercase(orders_df):
    c_lower = _asset_component(
        data_source_type="dataframe",
        null_check=[{"columns": ["region"], "severity": "error"}],
    )
    c_upper = _asset_component(
        data_source_type="dataframe",
        null_check=[{"columns": ["region"], "severity": "ERROR"}],
    )

    result_lower = _only_check(c_lower._build_single_asset_checks())(_fake_df_context(), orders_df)
    result_upper = _only_check(c_upper._build_single_asset_checks())(_fake_df_context(), orders_df)

    assert result_lower.passed is False
    assert result_lower.severity == dg.AssetCheckSeverity.ERROR
    assert result_lower.severity == result_upper.severity


# ---------------------------------------------------------------------------
# 3. error message names asset / check type / field
# ---------------------------------------------------------------------------

def test_malformed_check_entry_error_names_asset_check_type_and_field():
    comp = EnhancedDataQualityChecks(assets={
        "marts.mart_orders": {
            "range_check": [
                {"columns": [{"column": "amount", "min_value": "not-a-number", "max_value": 100}]}
            ]
        }
    })

    class _FakeCtx:
        pass

    with pytest.raises(ValueError) as exc_info:
        comp.build_defs(_FakeCtx())

    message = str(exc_info.value)
    assert "marts.mart_orders" in message
    assert "range_check" in message
    assert "min_value" in message


def test_malformed_check_entry_still_fails_the_whole_load_not_silently():
    """The ask is about the error MESSAGE quality, not about making bad
    config silently pass -- fail-loud-at-load-time is unchanged."""
    comp = EnhancedDataQualityChecks(assets={
        "good_asset": {"row_count_check": [{"min_rows": 1}]},
        "bad_asset": {"uniqueness_check": [{"columns": "not-a-valid-shape"}]},
    })

    class _FakeCtx:
        pass

    with pytest.raises(ValueError):
        comp.build_defs(_FakeCtx())


def test_malformed_check_entry_raises_from_original_validation_error():
    """`raise ... from e` keeps the original pydantic ValidationError attached
    as the cause, rather than losing it -- useful for anyone programmatically
    inspecting the chain, and confirms we didn't just swallow it."""
    comp = EnhancedDataQualityChecks(assets={
        "marts.mart_orders": {
            "null_check": [{"columns": [{"not": "a string or int"}]}]
        }
    })

    class _FakeCtx:
        pass

    with pytest.raises(ValueError) as exc_info:
        comp.build_defs(_FakeCtx())
    assert isinstance(exc_info.value.__cause__, ValidationError)
