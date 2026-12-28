"""data_cleansing only changes text: blank cells stay blank and numbers stay numbers."""
import importlib.util
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest

PATH = Path(__file__).parents[1] / "assets/transforms/data_cleansing/component.py"
spec = importlib.util.spec_from_file_location("data_cleansing_component", PATH)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def cleaned(**settings):
    @dg.asset
    def people():
        return pd.DataFrame({"name": pd.Series(["  ana LOPEZ ", None, "bo, chen"], dtype=object), "mixed": pd.Series([" a1 ", 5, None], dtype=object), "n": [1, 2, 3]})

    defs = module.DataCleansingComponent(asset_name="clean", upstream_asset_key="people", **settings).build_defs(None)
    return dg.materialize([people, *defs.assets]).output_for_node("clean")


@pytest.mark.parametrize("settings,name,mixed", [
    ({}, "ana LOPEZ", "a1"), ({"normalize_case": "title"}, "Ana Lopez", "A1"),
    ({"trim_whitespace": False, "normalize_case": "upper"}, "  ANA LOPEZ ", " A1 "), ({"remove_punctuation": True}, "ana LOPEZ", "a1"),
])
def test_blanks_and_numbers_are_left_alone(settings, name, mixed):
    df = cleaned(**settings)
    assert df["name"].iloc[0] == name and pd.isna(df["name"].iloc[1])
    assert df["mixed"].iloc[0] == mixed and df["mixed"].iloc[1] == 5 and pd.isna(df["mixed"].iloc[2])
    assert df["n"].tolist() == [1, 2, 3]
