"""dataframe_to_parquet to an fsspec URL (HDFS via webhdfs:// in production) with one directory per
partition value ({row.<column>}), storage options from YAML and from env vars. A local fsspec
filesystem registered under a fake 'webhdfs'-like protocol stands in for the namenode and records
the storage options it was opened with."""
import dagster as dg
import fsspec
import pandas as pd
import pytest
from fsspec.implementations.memory import MemoryFileSystem

from .conftest import load_component_module


class FakeWebHdfs(MemoryFileSystem):
    protocol = "fakewebhdfs"
    store = {}
    pseudo_dirs = [""]
    opened_with = []

    def __init__(self, *args, **storage_options):
        FakeWebHdfs.opened_with.append(dict(storage_options))
        super().__init__()


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture(autouse=True)
def fake_hdfs():
    fsspec.register_implementation("fakewebhdfs", FakeWebHdfs, clobber=True)
    FakeWebHdfs.store.clear()
    FakeWebHdfs.pseudo_dirs[:] = [""]
    FakeWebHdfs.opened_with.clear()
    FakeWebHdfs.clear_instance_cache()
    yield


FRAME = pd.DataFrame({
    "id": [1, 2, 3, 4],
    "amount": [1.5, 2.5, 3.5, 4.5],
    "dt": ["2026-12-13", "2026-12-14", "2026-12-14", "2026-12-13"],
})


def _run(mod, **attrs):
    @dg.asset(name="orders")
    def orders():
        return FRAME

    sink = mod.DataframeToParquetComponent(asset_name="orders_hdfs", upstream_asset_key="orders", **attrs).build_defs(None).assets[0]
    result = dg.materialize([orders, sink])
    assert result.success
    return result.asset_materializations_for_node("orders_hdfs")[0].metadata


def _read(path):
    fs = FakeWebHdfs()
    with fs.open(path, "rb") as fh:
        return pd.read_parquet(fh)


def test_one_directory_per_partition_value_on_an_fsspec_url(mod, monkeypatch):
    monkeypatch.setenv("WEBHDFS_TOKEN", "tok-123")
    md = _run(
        mod,
        file_path="fakewebhdfs://nn:9870/warehouse/orders/dt={row.dt}/part-0.parquet",
        storage_options={"user": "etl"},
        storage_options_env_vars={"token": "WEBHDFS_TOKEN"},
        drop_routing_columns=True,
    )
    paths = md["file_paths"].value
    assert paths == [
        "fakewebhdfs://nn:9870/warehouse/orders/dt=2026-12-13/part-0.parquet",
        "fakewebhdfs://nn:9870/warehouse/orders/dt=2026-12-14/part-0.parquet",
    ]
    d13 = _read(paths[0])
    assert d13["id"].tolist() == [1, 4] and "dt" not in d13.columns
    assert _read(paths[1])["id"].tolist() == [2, 3]
    assert md["row_count"].value == 4
    assert {"user": "etl", "token": "tok-123"} in FakeWebHdfs.opened_with


def test_routing_columns_kept_by_default(mod):
    md = _run(mod, file_path="fakewebhdfs://nn/w/o/{row.dt}/p.parquet")
    assert "dt" in _read(md["file_paths"].value[0]).columns


def test_single_file_on_an_fsspec_url_does_not_touch_local_disk(mod, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    md = _run(mod, file_path="fakewebhdfs://nn/w/o/all.parquet")
    assert len(_read("fakewebhdfs://nn/w/o/all.parquet")) == 4
    assert "file_paths" not in md
    assert not list(tmp_path.iterdir())  # no stray local 'fakewebhdfs:' directory


def test_row_routing_with_a_partition_key_placeholder(mod, tmp_path):
    @dg.asset(name="orders", partitions_def=dg.DailyPartitionsDefinition(start_date="2026-12-01"))
    def orders():
        return FRAME

    sink = mod.DataframeToParquetComponent(
        asset_name="orders_hdfs", upstream_asset_key="orders",
        file_path=str(tmp_path / "{partition_key}" / "dt={row.dt}" / "p.parquet"),
        partition_type="daily", partition_start="2026-12-01",
    ).build_defs(None).assets[0]
    assert dg.materialize([orders, sink], partition_key="2026-12-10").success
    assert sorted(p.parent.name for p in (tmp_path / "2026-12-10").glob("*/p.parquet")) == ["dt=2026-12-13", "dt=2026-12-14"]


def test_missing_routing_column_or_env_var_fails(mod, monkeypatch):
    with pytest.raises(Exception, match="doesn't have"):
        _run(mod, file_path="fakewebhdfs://nn/w/{row.nope}/p.parquet")
    monkeypatch.delenv("NOPE_TOKEN", raising=False)
    with pytest.raises(Exception, match="NOPE_TOKEN"):
        _run(mod, file_path="fakewebhdfs://nn/w/p.parquet", storage_options_env_vars={"token": "NOPE_TOKEN"})


def test_run_id_is_filled_in_the_path_so_each_run_writes_its_own_file(mod, tmp_path):
    md1 = _run(mod, file_path=str(tmp_path / "sdc-{run_id}.parquet"))
    md2 = _run(mod, file_path=str(tmp_path / "sdc-{run_id}.parquet"))
    files = sorted(p.name for p in tmp_path.glob("*.parquet"))
    assert len(files) == 2 and "sdc-{run_id}.parquet" not in files
    assert md1["file_path"].value != md2["file_path"].value


def test_run_id_with_a_partition_key_and_row_routing(mod, tmp_path):
    @dg.asset(name="orders", partitions_def=dg.DailyPartitionsDefinition(start_date="2026-12-01"))
    def orders():
        return FRAME

    sink = mod.DataframeToParquetComponent(
        asset_name="orders_hdfs", upstream_asset_key="orders",
        file_path=str(tmp_path / "{partition_key}" / "dt={row.dt}" / "sdc-{run_id}.parquet"),
        partition_type="daily", partition_start="2026-12-01",
    ).build_defs(None).assets[0]
    result = dg.materialize([orders, sink], partition_key="2026-12-10")
    assert result.success
    names = {p.name for p in (tmp_path / "2026-12-10").glob("*/*.parquet")}
    assert names == {f"sdc-{result.run_id}.parquet"}
