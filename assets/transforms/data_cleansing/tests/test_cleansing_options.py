"""Null filling per column type, character removal and whitespace options."""
from decimal import Decimal

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def clean():
    mod = load_component_module()

    def _run(df, **options):
        @dg.asset(name="upstream")
        def _up():
            return df

        defs = mod.DataCleansingComponent(asset_name="out", upstream_asset_key="upstream", **options).build_defs(load_context=None)
        return dg.materialize([_up, *defs.assets]).asset_value("out")

    return _run


def frame():
    return pd.DataFrame({"s": ["a", None], "n": [1.5, None], "m": [None, 2.0], "d": [Decimal("1.10"), None]})


def test_fill_gives_text_blanks_and_numbers_zero(clean):
    out = clean(frame(), null_handling="fill")
    assert out["s"].tolist() == ["a", ""]
    assert out["n"].tolist() == [1.5, 0]
    assert out["d"].tolist() == [Decimal("1.10"), 0]


def test_fill_touches_only_the_listed_columns(clean):
    out = clean(frame(), null_handling="fill", columns=["s", "n"])
    assert out["s"].tolist() == ["a", ""]
    assert out["n"].tolist() == [1.5, 0]
    assert pd.isna(out["m"][0]) and pd.isna(out["d"][1])


@pytest.mark.parametrize("scope, text, number", [("text", "", None), ("numeric", None, 0)])
def test_fill_scope(clean, scope, text, number):
    out = clean(frame(), null_handling="fill", null_fill_scope=scope)
    assert (pd.isna(out["s"][1]) if text is None else out["s"][1] == text)
    assert (pd.isna(out["n"][1]) if number is None else out["n"][1] == number)


def test_a_fill_value_is_for_text_only(clean):
    out = clean(frame(), null_handling="fill", null_fill_value="unknown")
    assert out["s"][1] == "unknown" and pd.isna(out["n"][1])


@pytest.mark.parametrize("options, value, expected", [
    ({"collapse_whitespace": True}, " a \t\r\n b  c ", "a b c"),
    ({"collapse_whitespace": True, "trim_whitespace": False}, " a \t b ", " a b "),
    ({"remove_all_whitespace": True}, " a \n b ", "ab"),
    ({"remove_letters": True}, "Caf\u00e9 12-B", "12-"),
    ({"remove_digits": True}, "A1 B22", "A B"),
    ({"remove_punctuation": True}, "- abc_d.", "abcd"),
    ({"remove_digits": True, "collapse_whitespace": True}, "a 1 b", "a b"),
    ({"normalize_case": "title"}, "new york", "New York"),
])
def test_text_options(clean, options, value, expected):
    out = clean(pd.DataFrame({"s": [value, None], "n": [1, 2]}), **options)
    assert out["s"][0] == expected
    assert pd.isna(out["s"][1])
    assert out["n"].tolist() == [1, 2]


def test_drop_null_rows_and_columns(clean):
    df = pd.DataFrame({"a": ["x", None, ""], "b": [1.0, None, None], "c": [None, None, None]})
    out = clean(df, drop_null_rows=True, drop_null_columns=True)
    assert list(out.columns) == ["a", "b"]
    assert out["a"].tolist() == ["x", ""]
