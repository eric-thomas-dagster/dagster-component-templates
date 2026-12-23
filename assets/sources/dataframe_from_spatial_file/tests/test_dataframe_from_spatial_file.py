"""Shapefile (pyshp) and GeoJSON reader with reprojection to WGS84 from the .prj."""
import json
import zipfile

import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")
pytest.importorskip("pyproj")
shapefile = pytest.importorskip("shapefile")

from .conftest import load_component_module  # noqa: E402


@pytest.fixture
def mod():
    return load_component_module()


def _read(mod, path, **attrs):
    comp = mod.DataframeFromSpatialFileComponent(asset_name="shapes", file_path=str(path), **attrs)
    result = dg.materialize([comp.build_defs(None).assets[0]])
    assert result.success
    return result.output_for_node("shapes")


def _write_shapefile(base, prj=None):
    w = shapefile.Writer(str(base), shapeType=shapefile.POINT)
    w.field("NAME", "C")
    w.field("POP", "N")
    w.point(500000, 4500000)  # UTM 18N: about -75.0, 40.65
    w.record("a", 10)
    w.null()
    w.record("b", 20)
    w.close()
    if prj:
        from pyproj import CRS

        (base.parent / (base.name + ".prj")).write_text(CRS.from_user_input(prj).to_wkt(version="WKT1_ESRI"), encoding="utf-8")


def test_shapefile_reprojected_from_prj(mod, tmp_path):
    base = tmp_path / "pts"
    _write_shapefile(base, prj="EPSG:32618")
    out = _read(mod, f"{base}.shp")
    assert out["NAME"].tolist() == ["a", "b"]
    assert out["POP"].tolist() == [10, 20]
    from shapely import wkt

    p = wkt.loads(out["geometry"].iloc[0])
    assert p.x == pytest.approx(-75.0, abs=1e-6)
    assert p.y == pytest.approx(40.65, abs=0.01)
    assert pd.isna(out["geometry"].iloc[1])  # null shape


def test_shapefile_in_zip_as_geojson(mod, tmp_path):
    base = tmp_path / "pts"
    _write_shapefile(base, prj="EPSG:32618")
    zpath = tmp_path / "pts.zip"
    with zipfile.ZipFile(zpath, "w") as z:
        for ext in ("shp", "shx", "dbf", "prj"):
            z.write(f"{base}.{ext}", f"pts.{ext}")
    out = _read(mod, zpath, geometry_format="geojson", geometry_column="shape")
    g = json.loads(out["shape"].iloc[0])
    assert g["type"] == "Point" and g["coordinates"][0] == pytest.approx(-75.0, abs=1e-6)


def test_no_prj_uses_source_crs_or_leaves_coordinates(mod, tmp_path):
    base = tmp_path / "raw"
    _write_shapefile(base)
    assert _read(mod, f"{base}.shp")["geometry"].iloc[0] == "POINT (500000 4500000)"
    out = _read(mod, f"{base}.shp", source_crs="EPSG:32618")
    assert out["geometry"].iloc[0].startswith("POINT (-75")


def test_geojson_feature_collection(mod, tmp_path):
    path = tmp_path / "zones.geojson"
    path.write_text(json.dumps({
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"zone": "A"},
             "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 0]]]}},
            {"type": "Feature", "properties": {"zone": "B"}, "geometry": None},
        ],
    }), encoding="utf-8")
    out = _read(mod, path)
    assert out["zone"].tolist() == ["A", "B"]
    assert out["geometry"].iloc[0].startswith("POLYGON ((0 0")
    assert pd.isna(out["geometry"].iloc[1])


def test_missing_file_empty(mod, tmp_path):
    assert _read(mod, tmp_path / "nope.shp", if_missing="empty").empty
