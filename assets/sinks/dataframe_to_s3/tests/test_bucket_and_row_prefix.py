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
