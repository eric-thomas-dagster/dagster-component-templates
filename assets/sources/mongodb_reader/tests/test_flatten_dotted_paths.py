"""mongodb_reader `flatten`: Alteryx MongoDB Input dotted field names (AX18)."""
import dagster as dg
import pytest

from .conftest import install_fake_pymongo, load_component_module

DOC = {
    "_id": "a1",
    "Name": "pkg",
    "Address": {"City": "Oslo", "Geo": {"Lat": 1.5}},
    "Tags": ["x", "y"],
    "Revisions": [
        {"Rev": 1, "Applications": [{"FileName": "a.exe"}, {"FileName": "b.exe"}]},
        {"Rev": 2, "Applications": [{"FileName": "c.exe"}]},
    ],
}


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake(monkeypatch):
    monkeypatch.setenv("MONGODB_URI", "mongodb://inline.example:27017")
    return install_fake_pymongo(monkeypatch)


def _run(mod, fake, docs, **kw):
    fake.preseed = {("shop", "pkgs"): docs}
    asset = mod.MongodbReaderComponent(
        asset_name="pkgs", database="shop", collection="pkgs", **kw
    ).build_defs(None).assets[0]
    result = dg.materialize([asset])
    assert result.success
    return result.output_for_node("pkgs")


def test_default_keeps_nested_documents(mod, fake):
    df = _run(mod, fake, [DOC])
    assert list(df.columns) == ["_id", "Name", "Address", "Tags", "Revisions"]
    assert df.loc[0, "Address"] == {"City": "Oslo", "Geo": {"Lat": 1.5}}


def test_flatten_uses_dotted_names_and_zero_based_positions(mod, fake):
    other = {"_id": "b2", "Name": "solo", "Extra": True}
    df = _run(mod, fake, [DOC, other], flatten=True)
    assert list(df.columns) == [
        "_id", "Name", "Address.City", "Address.Geo.Lat", "Tags.0", "Tags.1",
        "Revisions.0.Rev", "Revisions.0.Applications.0.FileName",
        "Revisions.0.Applications.1.FileName", "Revisions.1.Rev",
        "Revisions.1.Applications.0.FileName", "Extra",
    ]
    row = df.iloc[0]
    assert row["Revisions.0.Applications.1.FileName"] == "b.exe"
    assert row["Revisions.1.Applications.0.FileName"] == "c.exe"
    assert row["Address.Geo.Lat"] == 1.5
    assert df.iloc[1]["Name"] == "solo"
    assert df.iloc[1]["Address.City"] is None or df.iloc[1].isna()["Address.City"]


def test_flatten_max_depth_keeps_deeper_values_whole(mod, fake):
    df = _run(mod, fake, [DOC], flatten=True, flatten_max_depth=1)
    assert df.loc[0, "Address.City"] == "Oslo"
    assert df.loc[0, "Address.Geo"] == {"Lat": 1.5}
    assert df.loc[0, "Revisions.0"]["Rev"] == 1


def test_flatten_stringifies_nested_objectid(mod):
    class ObjectId:  # stands in for bson.ObjectId (same type name)
        def __str__(self):
            return "5e0123450000000000000000"

    out = mod._flatten_document({"ref": {"id": ObjectId()}})
    assert out == {"ref.id": "5e0123450000000000000000"}
