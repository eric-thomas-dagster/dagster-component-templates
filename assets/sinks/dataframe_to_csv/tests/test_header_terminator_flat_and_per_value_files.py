"""Alteryx Output Data options: header off, line terminator, empty delimiter (flat text) and one file per value of
a field ("Take File/Table Name From Field")."""
import os

import dagster as dg
import pandas as pd

from .conftest import load_component_module

FRAME = pd.DataFrame({"city": ["Oslo", "Rome", "Oslo"], "n": [1, 2, 3]})


def _run(frame=FRAME, **kwargs):
    mod = load_component_module()

    @dg.asset(name="src")
    def src():
        return frame

    comp = mod.DataframeToCsvComponent(asset_name="out", upstream_asset_key="src", **kwargs)
    r = dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    return r


def test_header_off_and_crlf(tmp_path):
    f = tmp_path / "o.csv"
    _run(file_path=str(f), header=False, line_terminator="\r\n")
    assert f.read_bytes() == b"Oslo,1\r\nRome,2\r\nOslo,3\r\n"


def test_empty_delimiter_writes_values_as_is(tmp_path):
    f = tmp_path / "o.txt"
    frame = pd.DataFrame({"line": ['a,"b"', "  c  ", None]})
    _run(frame=frame, file_path=str(f), delimiter="", header=False, line_terminator="\n")
    assert f.read_bytes() == b'a,"b"\n  c  \n\n'


def test_one_file_per_value_modes(tmp_path):
    _run(file_path=str(tmp_path / "out.csv"), file_name_from_field="city", keep_file_name_field=False)
    assert pd.read_csv(tmp_path / "Oslo.csv")["n"].tolist() == [1, 3]
    assert list(pd.read_csv(tmp_path / "Rome.csv").columns) == ["n"]

    _run(file_path=str(tmp_path / "out.csv"), file_name_from_field="city", file_name_mode="prefix")
    assert list(pd.read_csv(tmp_path / "Romeout.csv").columns) == ["city", "n"]
    _run(file_path=str(tmp_path / "out.csv"), file_name_from_field="city", file_name_mode="suffix")
    assert os.path.exists(tmp_path / "outOslo.csv")

    frame = FRAME.assign(path=[str(tmp_path / "a" / "x.csv"), str(tmp_path / "b.csv"), str(tmp_path / "a" / "x.csv")])
    r = _run(frame=frame, file_path=str(tmp_path / "ignored.csv"), file_name_from_field="path", file_name_mode="full_path")
    assert len(pd.read_csv(tmp_path / "a" / "x.csv")) == 2
    md = r.asset_materializations_for_node("out")[0].metadata
    assert md["file_count"].value == 2 and md["dagster/row_count"].value == 3
