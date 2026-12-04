"""Three real, reproduced-then-fixed StreamSets-migration gaps on PolarsPipelineComponent
(real polars 2.0.0 throughout, nothing mocked):

1. `with_columns.bulk_python_expressions` -- a selector-based expression (e.g.
   pl.col(pl.String).str.to_uppercase()) applied across several columns at once, without
   the alias-collision `python_expressions` has (confirmed live before this fix: polars
   raises "the name '<name>' passed to with_columns is duplicate" the moment a selector
   expands to more than one column under a single .alias()).
2. `rename.name_expression` -- renames every column by an expression evaluated against
   its OWN current name, instead of requiring an explicit {old: new} mapping.
3. `route`'s `default` lane is now null-safe: a row whose predicate is NULL (not true, not
   false) used to vanish from every lane (NOT NULL is itself NULL); it now lands in the
   default lane, same as a row that matched no predicate's FALSE path.
"""
import os

import dagster as dg
import pytest

from .conftest import load_component_module

pytest.importorskip("polars")
import polars as pl


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(comp):
    result = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    return result


# ── with_columns.bulk_python_expressions ────────────────────────────────────

def test_bulk_python_expressions_uppercases_every_string_column_no_alias_collision(mod):
    comp = mod.PolarsPipelineComponent(
        asset_name="bulk_out",
        steps=[{
            "id": "s",
            "source": {"kind": "inline", "rows": [
                {"a": "x", "b": "p", "id": 1},
                {"a": "y", "b": "q", "id": 2},
            ]},
            "operations": [{"op": "with_columns", "bulk_python_expressions": [
                "pl.col(pl.String).str.to_uppercase()",
            ]}],
        }],
    )
    result = _materialize(comp)
    df = result.asset_value("bulk_out")
    assert sorted(df["a"].to_list()) == ["X", "Y"]
    assert sorted(df["b"].to_list()) == ["P", "Q"]
    assert sorted(df["id"].to_list()) == [1, 2]  # non-string column untouched


def test_bulk_python_expressions_with_selectors_cs_namespace(mod):
    comp = mod.PolarsPipelineComponent(
        asset_name="bulk_cs_out",
        steps=[{
            "id": "s",
            "source": {"kind": "inline", "rows": [
                {"raw_price": 10.0, "name": "a"},
                {"raw_price": 20.0, "name": "b"},
            ]},
            "operations": [{"op": "with_columns", "bulk_python_expressions": [
                "cs.matches('^raw_') * 2",
            ]}],
        }],
    )
    result = _materialize(comp)
    df = result.asset_value("bulk_cs_out")
    assert sorted(df["raw_price"].to_list()) == [20.0, 40.0]


def test_bulk_python_expressions_rejects_alias_with_a_clear_error(mod):
    comp = mod.PolarsPipelineComponent(
        asset_name="bulk_bad",
        steps=[{
            "id": "s",
            "source": {"kind": "inline", "rows": [{"a": "x", "b": "p"}]},
            "operations": [{"op": "with_columns", "bulk_python_expressions": [
                "pl.col(pl.String).str.to_uppercase().alias('bogus')",
            ]}],
        }],
    )
    with pytest.raises(Exception, match="duplicate|bulk_python_expressions"):
        _materialize(comp)


# ── rename.name_expression ──────────────────────────────────────────────────

def test_rename_name_expression_lowercases_every_column_name(mod):
    comp = mod.PolarsPipelineComponent(
        asset_name="renamed_out",
        steps=[{
            "id": "s",
            "source": {"kind": "inline", "rows": [{"Name_ABC": 1, "Other_XYZ": 2}]},
            "operations": [{"op": "rename", "name_expression": "name.lower()"}],
        }],
    )
    result = _materialize(comp)
    df = result.asset_value("renamed_out")
    assert sorted(df.columns) == ["name_abc", "other_xyz"]


def test_rename_name_expression_leaves_unmatched_names_unchanged(mod):
    comp = mod.PolarsPipelineComponent(
        asset_name="renamed_partial",
        steps=[{
            "id": "s",
            "source": {"kind": "inline", "rows": [{"already_lower": 1, "UPPER": 2}]},
            "operations": [{"op": "rename", "name_expression": "name.lower()"}],
        }],
    )
    result = _materialize(comp)
    df = result.asset_value("renamed_partial")
    assert sorted(df.columns) == ["already_lower", "upper"]


# ── route: null-safe default lane ───────────────────────────────────────────

def test_route_default_lane_is_null_safe(mod, tmp_path):
    """A row with flag=None (neither matched nor excluded by a plain NOT(p), since NOT NULL
    is NULL) must land in the default lane alongside the flag=False row -- not vanish."""
    out_path = str(tmp_path / "default_lane.csv")
    comp = mod.PolarsPipelineComponent(
        asset_name="routed_null",
        steps=[
            {"id": "src", "source": {"kind": "inline", "rows": [
                {"id": 1, "flag": True}, {"id": 2, "flag": False}, {"id": 3, "flag": None},
            ]}, "operations": []},
            {"id": "split", "source": {"kind": "ref", "ref": "src"},
             "operations": [{"op": "route", "routes": [{"name": "matched", "predicate": "flag"}], "default": "unmatched"}]},
        ],
        sinks=[{"from": "split.unmatched", "kind": "csv", "path": out_path}],
        primary_step="split",
    )
    _materialize(comp)
    assert os.path.exists(out_path)
    ids = sorted(pl.read_csv(out_path)["id"].to_list())
    assert ids == [2, 3]  # flag=False AND flag=None both land here; flag=True does not
