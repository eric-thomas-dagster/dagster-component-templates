"""One Parquet file per value of a field (Alteryx 'Take File/Table Name From Field')."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module


def test_one_file_per_value_replace_name(tmp_path):
    mod = load_component_module()

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"name": ["jan", "feb", "jan"], "v": [1, 2, 3]})

    comp = mod.DataframeToParquetComponent(
        asset_name="out", upstream_asset_key="src", file_path=str(tmp_path / "x.parquet"), file_name_from_field="name",
    )
    assert dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()}).success
    jan = pd.read_parquet(tmp_path / "jan.parquet")
    assert jan["v"].tolist() == [1, 3] and "name" in jan.columns
    assert not (tmp_path / "x.parquet").exists()
