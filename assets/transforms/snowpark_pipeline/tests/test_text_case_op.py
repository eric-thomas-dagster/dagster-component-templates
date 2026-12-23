"""The `text_case` op on SnowparkPipelineComponent, against stand-in Snowpark functions that record the expression
(no Snowflake account in CI)."""
import sys
import types

import pytest

from .conftest import load_component_module


class _Expr(str):
    def __sub__(self, other):
        return _Expr(f"({self} - {other})")


def _fake_functions():
    F = types.ModuleType("snowflake.snowpark.functions")
    for name in ("col", "upper", "lower", "initcap", "concat", "substring", "length", "lit", "sql_expr"):
        setattr(F, name, (lambda n: lambda *a: _Expr(f"{n}({', '.join(map(str, a))})"))(name))
    return F


class _FakeDF:
    def __init__(self):
        self.cols = {}

    def with_column(self, name, expr):
        self.cols[name] = expr
        return self


@pytest.fixture()
def mod(monkeypatch):
    F = _fake_functions()
    sp = types.ModuleType("snowflake.snowpark")
    sp.functions = F
    root = types.ModuleType("snowflake")
    root.snowpark = sp
    monkeypatch.setitem(sys.modules, "snowflake", root)
    monkeypatch.setitem(sys.modules, "snowflake.snowpark", sp)
    monkeypatch.setitem(sys.modules, "snowflake.snowpark.functions", F)
    return load_component_module()


@pytest.mark.parametrize("case, expected", [
    ("upper", "upper(col(NAME))"),
    ("title", "initcap(col(NAME))"),
    ("sentence", "concat(upper(substring(col(NAME), lit(1), lit(1))), lower(substring(col(NAME), lit(2), length(col(NAME)))))"),
])
def test_expressions(mod, case, expected):
    df = _FakeDF()
    mod._apply_op(None, df, {"op": "text_case", "columns": ["NAME"], "case": case, "suffix": "_X"}, {})
    assert df.cols == {"NAME_X": expected}


def test_valid_op(mod):
    assert "text_case" in mod._VALID_OPS
