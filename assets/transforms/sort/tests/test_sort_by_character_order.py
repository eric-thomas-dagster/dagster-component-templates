"""dictionary_order_style: by_character (punctuation < digit runs < letters, lower case first on ties)."""
import pandas as pd

from .test_sort_alteryx_order import _run, mod  # noqa: F401


def test_by_character_ranks_punctuation_digits_letters(mod):  # noqa: F811
    df = pd.DataFrame({"name": ["ab", "a1", "a-b", "A", "a", "a10", "a9", None]})
    out = _run(mod.SortComponent, df, by=["name"], dictionary_order=True, dictionary_order_style="by_character")
    assert out["name"].tolist()[:7] == ["a", "a-b", "a1", "a9", "a10", "ab", "A"]
    assert pd.isna(out["name"].iloc[-1])


def test_simple_style_is_the_default(mod):  # noqa: F811
    df = pd.DataFrame({"name": ["A", "a", "a-b", "a1"]})
    out = _run(mod.SortComponent, df, by=["name"], dictionary_order=True)
    # simple: 'A' and 'a' tie and keep input order; 'a' (shorter) before 'a-b' and 'a1'
    assert out["name"].tolist()[:2] == ["A", "a"]


def test_by_character_descending(mod):  # noqa: F811
    df = pd.DataFrame({"name": ["b", "B", "a2", "a10"]})
    out = _run(mod.SortComponent, df, by=["name"], ascending=False, dictionary_order=True, dictionary_order_style="by_character")
    assert out["name"].tolist() == ["B", "b", "a10", "a2"]
