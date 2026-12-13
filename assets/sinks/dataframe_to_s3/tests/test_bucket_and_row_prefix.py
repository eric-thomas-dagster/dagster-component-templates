"""Literal bucket and {row.<column>} per-row key prefixes (pandas writers faked)."""
import sys
import types

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def written(monkeypatch):
    monkeypatch.setitem(sys.modules, "s3fs", types.ModuleType("s3fs"))
    out = {}

    def _rec(self, path, *a, **k):
        out[str(path)] = self.reset_index(drop=True).copy()

    monkeypatch.setattr(pd.DataFrame, "to_csv", _rec)
    monkeypatch.setattr(pd.DataFrame, "to_json", _rec)
    return out


def _run(mod, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"id": [1, 2, 3], "region": ["eu", "us", "eu"]})

    comp = mod.DataframeToS3Component(asset_name="to_s3", upstream_asset_key="src", format="csv", **kw)
    res = dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    return res.asset_materializations_for_node("to_s3")[0].metadata


def test_literal_bucket_wins_over_env_var(mod, written, monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "env-bucket")
    _run(mod, key="out/all.csv", bucket="literal-bucket")
    assert list(written) == ["s3://literal-bucket/out/all.csv"]


def test_bucket_env_var_still_default(mod, written, monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "env-bucket")
    _run(mod, key="out/all.csv")
    assert list(written) == ["s3://env-bucket/out/all.csv"]


def test_row_placeholder_writes_one_object_per_value(mod, written):
    md = _run(mod, key="out/{row.region}/part.csv", bucket="b")
    assert sorted(written) == ["s3://b/out/eu/part.csv", "s3://b/out/us/part.csv"]
    assert written["s3://b/out/eu/part.csv"]["id"].tolist() == [1, 3]
    assert md["s3_paths"].value == ["s3://b/out/eu/part.csv", "s3://b/out/us/part.csv"]


def test_unknown_row_column_fails(mod, written):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"id": [1]})

    comp = mod.DataframeToS3Component(asset_name="to_s3", upstream_asset_key="src", format="csv", bucket="b",
                                      key="out/{row.nope}.csv")
    with pytest.raises(ValueError, match="row.nope"):
        dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})


# --- drop_routing_columns / compression / endpoint_url (0.10.228) ---

@pytest.fixture()
def calls(monkeypatch):
    monkeypatch.setitem(sys.modules, "s3fs", types.ModuleType("s3fs"))
    out = []

    def _rec(self, path, *a, **k):
        out.append((str(path), self.reset_index(drop=True).copy(), k))

    monkeypatch.setattr(pd.DataFrame, "to_csv", _rec)
    monkeypatch.setattr(pd.DataFrame, "to_json", _rec)
    monkeypatch.setattr(pd.DataFrame, "to_parquet", _rec)
    return out


def _run_fmt(mod, format="csv", **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"id": [1, 2, 3], "region": ["eu", "us", "eu"]})

    comp = mod.DataframeToS3Component(asset_name="to_s3", upstream_asset_key="src", format=format, **kw)
    res = dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success


def test_drop_routing_columns_removes_placeholder_column(mod, calls):
    _run_fmt(mod, key="out/{row.region}/part.csv", bucket="b", drop_routing_columns=True)
    assert [c[0] for c in calls] == ["s3://b/out/eu/part.csv", "s3://b/out/us/part.csv"]
    assert all(list(c[1].columns) == ["id"] for c in calls)


def test_routing_column_kept_by_default(mod, calls):
    _run_fmt(mod, key="out/{row.region}/part.csv", bucket="b")
    assert list(calls[0][1].columns) == ["id", "region"]


def test_compression_reaches_csv_json_and_parquet(mod, calls):
    _run_fmt(mod, key="a.csv.gz", bucket="b", compression="gzip")
    _run_fmt(mod, key="a.json.bz2", bucket="b", compression="bz2", format="json")
    _run_fmt(mod, key="a.parquet", bucket="b", compression="none", format="parquet")
    _run_fmt(mod, key="b.parquet", bucket="b", format="parquet")
    assert [c[2]["compression"] for c in calls] == ["gzip", "bz2", None, "snappy"]


def test_csv_default_uncompressed(mod, calls):
    _run_fmt(mod, key="a.csv", bucket="b")
    assert calls[0][2]["compression"] is None and calls[0][2]["storage_options"] is None


def test_endpoint_url_in_storage_options(mod, calls):
    _run_fmt(mod, key="a.csv", bucket="b", endpoint_url="http://localhost:9000", aws_region="us-east-1")
    assert calls[0][2]["storage_options"]["client_kwargs"] == {
        "region_name": "us-east-1", "endpoint_url": "http://localhost:9000"}
