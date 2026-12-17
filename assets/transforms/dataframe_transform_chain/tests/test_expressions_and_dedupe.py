"""Expression fallback (string concatenation, dict/list literals) and the dedupe / latest step."""
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


DF = pd.DataFrame({"first": ["Ada", "Alan"], "last": ["Lovelace", "Turing"], "status": ["A", "I"], "n": [1, 2],
                   "email": ["ada", "alan"]})


def _chain(mod, df, steps):
    main, _state = mod.run_chain(df, steps)
    return main


def test_string_concatenation_with_literals(mod):
    out = _chain(mod, DF, [{"type": "derived_column", "columns": {
        "full": "first + ' ' + last",
        "mail": "email + '@example.com'",
        "tag": "'id_' + n.astype('str')",
    }}])
    assert list(out["full"]) == ["Ada Lovelace", "Alan Turing"]
    assert list(out["mail"]) == ["ada@example.com", "alan@example.com"]
    assert list(out["tag"]) == ["id_1", "id_2"]


def test_dict_and_list_literals(mod):
    out = _chain(mod, DF, [
        {"type": "derived_column", "column": "label", "expression": "status.map({'A': 'Active', 'I': 'Inactive'})"},
        {"type": "filter", "condition": "status in ['A']"},
    ])
    assert list(out["label"]) == ["Active"]


def test_variables_in_fallback_and_plain_eval_unchanged(mod):
    out = _chain(mod, DF, [
        {"type": "row_count", "variable": "rows"},
        {"type": "derived_column", "columns": {"x": "n * 10 + @rows", "s": "first + '/' + last"}},
    ])
    assert list(out["x"]) == [12, 22] and list(out["s"]) == ["Ada/Lovelace", "Alan/Turing"]


@pytest.mark.parametrize("expr", ["first.__class__", "__import__('os')", "first.to_pickle('x.pkl')", "open('x')"])
def test_fallback_evaluator_refuses_unsafe_expressions(mod, expr):
    with pytest.raises((ValueError, NameError)):
        mod._safe_eval(DF, expr, {})


def test_dedupe_keeps_latest_per_key_in_original_order(mod):
    df = pd.DataFrame({"id": [1, 2, 1, 3, 2], "updated_at": ["2024-01-02", "2024-01-01", "2024-01-01", "2024-01-05", "2024-01-03"],
                       "v": ["a2", "b1", "a1", "c", "b3"]})
    out = _chain(mod, df, [{"type": "latest", "keys": ["id"], "order_by": "updated_at"}])
    assert list(out["v"]) == ["a2", "c", "b3"]
    first = _chain(mod, df, [{"type": "dedupe", "keys": "id", "order_by": "updated_at", "keep": "first"}])
    assert list(first["v"]) == ["b1", "a1", "c"]
    by_row = _chain(mod, df, [{"type": "dedupe", "keys": "id"}])  # no order_by: last row per key
    assert list(by_row["v"]) == ["a1", "c", "b3"]


def test_dedupe_validation(mod):
    with pytest.raises(ValueError, match="needs keys"):
        _chain(mod, DF, [{"type": "dedupe"}])
    with pytest.raises(KeyError):
        _chain(mod, DF, [{"type": "dedupe", "keys": "nope"}])
