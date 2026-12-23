"""The `sample` op on SnowparkPipelineComponent, against a stand-in DataFrame that records the Snowpark calls
(no Snowflake account in CI)."""
import sys
import types

import pytest

from .conftest import load_component_module


class _FakeDF:
    def __init__(self, rows=20, calls=None):
        self.rows, self.calls = rows, calls if calls is not None else []

    def sample(self, frac=None, n=None):
        self.calls.append(("sample", frac, n))
        return self

    def limit(self, n):
        self.calls.append(("limit", n))
        return self

    def count(self):
        return self.rows


@pytest.fixture()
def mod(monkeypatch):
    # _apply_op imports snowflake.snowpark.functions; give it an empty stand-in when Snowpark isn't installed.
    try:
        import snowflake.snowpark.functions  # noqa: F401
    except Exception:
        for name in ("snowflake", "snowflake.snowpark", "snowflake.snowpark.functions"):
            monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
        sys.modules["snowflake"].snowpark = sys.modules["snowflake.snowpark"]
        sys.modules["snowflake.snowpark"].functions = sys.modules["snowflake.snowpark.functions"]
    return load_component_module()


@pytest.mark.parametrize("op, expected", [
    ({"op": "sample", "n": 5}, [("sample", None, 5)]),
    ({"op": "sample", "fraction": 0.25}, [("sample", 0.25, None)]),
    ({"op": "sample", "n": 3, "random": False}, [("limit", 3)]),
    ({"op": "sample", "fraction": 0.5, "random": False}, [("limit", 10)]),
])
def test_sample_calls(mod, op, expected):
    df = _FakeDF()
    mod._apply_op(None, df, op, {})
    assert df.calls == expected


def test_sample_is_a_valid_op(mod):
    assert "sample" in mod._VALID_OPS


@pytest.mark.parametrize("op", [{"op": "sample"}, {"op": "sample", "fraction": 2}])
def test_bad_settings(mod, op):
    with pytest.raises(ValueError, match="sample op"):
        mod._apply_op(None, _FakeDF(), op, {})
