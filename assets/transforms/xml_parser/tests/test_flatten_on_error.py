"""flatten_on_error: keep (default, unchanged) / drop / fail for a document that is not XML or has
no record-delimiter element."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

GOOD = "<contacts><contact><name>A</name></contact><contact><name>B</name></contact></contacts>"
NO_DELIM = "<contacts><other>x</other></contacts>"


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, xmls, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"xml_data": xmls, "id": list(range(len(xmls)))})

    comp = mod.XmlParser(asset_name="parsed", xml_column="xml_data", upstream_asset_key="src",
                         streamsets_flatten=True, flatten_style="xml_flattener", **kw)
    res = dg.materialize([src, *comp.build_defs(load_context=None).assets],
                         resources={"io_manager": dg.InMemoryIOManager()})
    return res.output_for_node("parsed")


def test_default_is_keep(mod):
    assert mod.XmlParser.model_fields["flatten_on_error"].default == "keep"


def test_keep_unchanged_with_delimiter(mod):
    out = _run(mod, [GOOD, "not xml", NO_DELIM], flatten_record_delimiter="contact")
    assert out["id"].tolist() == [0, 0, 1, 2]
    assert out["contact.name"].tolist()[:2] == ["A", "B"]
    assert out.iloc[2:]["contact.name"].isna().all()


def test_drop_with_delimiter(mod):
    out = _run(mod, [GOOD, "not xml", NO_DELIM], flatten_record_delimiter="contact", flatten_on_error="drop")
    assert out["id"].tolist() == [0, 0]
    assert out["contact.name"].tolist() == ["A", "B"]


def test_drop_without_delimiter(mod):
    out = _run(mod, ["<a><b>1</b></a>", "not xml", "<a><b>2</b></a>"], flatten_on_error="drop")
    assert out["id"].tolist() == [0, 2]
    assert out["a.b"].tolist() == ["1", "2"]


def test_keep_without_delimiter(mod):
    out = _run(mod, ["<a><b>1</b></a>", "not xml"])
    assert out["id"].tolist() == [0, 1] and pd.isna(out.loc[1, "a.b"])


def test_fail_on_unparseable(mod):
    with pytest.raises(Exception, match=r"row 1 .*not parseable XML"):
        _run(mod, ["<a><b>1</b></a>", "not xml"], flatten_on_error="fail")


def test_fail_on_missing_delimiter(mod):
    with pytest.raises(Exception, match=r"row 1 .*no <contact> record-delimiter"):
        _run(mod, [GOOD, NO_DELIM], flatten_record_delimiter="contact", flatten_on_error="fail")


def test_fail_passes_when_all_good(mod):
    out = _run(mod, [GOOD], flatten_record_delimiter="contact", flatten_on_error="fail")
    assert len(out) == 2
