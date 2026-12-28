"""The Alteryx Tile tool's methods on TileBinningComponent (equal_records, equal_sum,
smart_tile, unique_value, manual), with Group By, sorting and the sequence number.

Expected values are worked by hand from each method's rule (see `_alteryx_tile`)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, df, **kwargs):
    comp = mod.TileBinningComponent(asset_name="tiled", upstream_asset_key="src", **kwargs)
    asset_def = list(comp.build_defs(load_context=None).assets)[0]

    @dg.asset(name="src")
    def src():
        return df

    result = dg.materialize([src, asset_def])
    assert result.success
    return result.output_for_node("tiled")


def test_equal_records_input_order(mod):
    df = pd.DataFrame({"v": [5, 1, 4, 2, 3, 6, 7]})
    out = _run(mod, df, column="v", method="equal_records", n_bins=3)
    # i * 3 // 7 + 1 for i = 0..6
    assert out["Tile_Num"].tolist() == [1, 1, 1, 2, 2, 3, 3]
    assert out["Tile_SequenceNum"].tolist() == [1, 2, 3, 1, 2, 1, 2]
    assert out["v"].tolist() == [5, 1, 4, 2, 3, 6, 7]


def test_equal_records_sorted_numbers_descending_and_groups(mod):
    df = pd.DataFrame({"g": ["a", "b", "a", "b", "a", "b"], "v": [1, 10, 3, 30, 2, 20]})
    out = _run(mod, df, column="v", method="equal_records", n_bins=2, group_by=["g"], sort_column="v")
    assert out["g"].tolist() == ["a", "a", "a", "b", "b", "b"]
    assert out["v"].tolist() == [3, 2, 1, 30, 20, 10]
    assert out["Tile_Num"].tolist() == [1, 1, 2, 1, 1, 2]
    assert out["Tile_SequenceNum"].tolist() == [1, 2, 1, 1, 2, 1]


def test_equal_records_do_not_split(mod):
    df = pd.DataFrame({"k": ["x", "x", "y", "y", "y", "z"]})
    out = _run(mod, df, column="k", method="equal_records", n_bins=3, do_not_split_column="k")
    # plain: 1 1 2 2 3 3; the run of y starts in tile 2 and stays there
    assert out["Tile_Num"].tolist() == [1, 1, 2, 2, 2, 3]


def test_equal_sum(mod):
    df = pd.DataFrame({"v": [10, 10, 10, 50, 20]})
    out = _run(mod, df, column="v", method="equal_sum", n_bins=2)
    # total 100; sums before each row: 0, 10, 20, 30, 80 -> floor(2 * S / 100) + 1
    assert out["Tile_Num"].tolist() == [1, 1, 1, 1, 2]


def test_equal_sum_matches_equal_records_for_equal_values(mod):
    df = pd.DataFrame({"v": [1.0] * 7})
    a = _run(mod, df, column="v", method="equal_sum", n_bins=3)
    b = _run(mod, df, column="v", method="equal_records", n_bins=3)
    assert a["Tile_Num"].tolist() == b["Tile_Num"].tolist()


def test_smart_tile(mod):
    df = pd.DataFrame({"v": [0.0, 10.0, 20.0, 30.0, 40.0, None]})
    out = _run(mod, df, column="v", method="smart_tile")
    # mean 20, sample sd 15.81; z = -1.26, -0.63, 0, 0.63, 1.26 -> floor(z + 0.5)
    assert out["Tile_Num"].tolist()[:5] == [-1, -1, 0, 1, 1]
    assert pd.isna(out["Tile_Num"].iloc[5])


def test_unique_value_sorted_and_unsorted(mod):
    df = pd.DataFrame({"c": ["b", "a", "b", "c", "a"]})
    out = _run(mod, df, column="c", method="unique_value")
    assert out["c"].tolist() == ["a", "a", "b", "b", "c"]
    assert out["Tile_Num"].tolist() == [1, 1, 2, 2, 3]
    assert out["Tile_SequenceNum"].tolist() == [1, 2, 1, 2, 1]
    out2 = _run(mod, df, column="c", method="unique_value", unique_leave_unsorted=True)
    assert out2["c"].tolist() == ["b", "a", "b", "c", "a"]
    assert out2["Tile_Num"].tolist() == [1, 2, 1, 3, 2]


def test_manual_cutoffs(mod):
    df = pd.DataFrame({"v": [5, 10, 11, 25, None]})
    out = _run(mod, df, column="v", method="manual", bin_edges=[10, 20], sequence_column=None,
               tile_column="Tile")
    assert out["Tile"].tolist()[:4] == [1, 1, 2, 3]
    assert pd.isna(out["Tile"].iloc[4])
    assert "Tile_SequenceNum" not in out.columns


def test_old_methods_unchanged(mod):
    df = pd.DataFrame({"v": [1, 2, 3, 4]})
    out = _run(mod, df, column="v", method="equal_width", n_bins=2, labels=["lo", "hi"])
    assert out["v_bin"].astype(str).tolist() == ["lo", "lo", "hi", "hi"]
    assert "Tile_Num" not in out.columns
