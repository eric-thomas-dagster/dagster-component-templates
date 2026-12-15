"""blob_convert operation: from_bson (BSON bytes -> JSON text)."""
import base64
import importlib.util
import json
import pathlib

import dagster as dg
import pandas as pd
import pytest

bson = pytest.importorskip("bson")


def _mod():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("blob_convert_component", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_from_bson_decodes_bytes_and_base64():
    oid = bson.ObjectId("5e0123450000000000000000")
    raw = bson.encode({"_id": oid, "name": "pkg", "n": 3, "tags": ["a"]})

    @dg.asset(name="blobs")
    def _blobs():
        return pd.DataFrame({"b": [raw, base64.b64encode(raw).decode(), None]})

    comp = _mod().BlobConvertComponent(
        asset_name="decoded", upstream_asset_key="blobs", input_column="b",
        operation="from_bson", output_column="json",
    )
    result = dg.materialize([_blobs, comp.build_defs(None).assets[0]])
    assert result.success
    out = result.output_for_node("decoded")
    doc = json.loads(out.loc[0, "json"])
    assert doc == {"_id": {"$oid": "5e0123450000000000000000"}, "name": "pkg", "n": 3, "tags": ["a"]}
    assert out.loc[1, "json"] == out.loc[0, "json"]
    assert pd.isna(out.loc[2, "json"])
