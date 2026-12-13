"""flatten_style: xml_flattener (StreamSets XML Flattener names), flatten_record_delimiter and
flatten_ignore_attributes. Expected names are the StreamSets documented examples."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

CONTACTS = ("<contacts><contact><name type='maiden'>NAME1</name><phone>(111)111-1111</phone><phone>(222)222-2222</phone></contact>"
            "<contact><name type='maiden'>NAME2</name><phone>(333)333-3333</phone><phone>(444)444-4444</phone></contact></contacts>")
ORDER = '<order id="7"><note>rush</note><items><item sku="A1">W</item><item sku="A2">G</item></items></order>'


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, xmls, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"xml_data": xmls, "id": list(range(len(xmls)))})

    comp = mod.XmlParser(asset_name="parsed", xml_column="xml_data", upstream_asset_key="src",
                         streamsets_flatten=True, **kw)
    res = dg.materialize([src, *comp.build_defs(load_context=None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    return res.output_for_node("parsed")


def _flat(row):
    return {k: v for k, v in row.items() if k not in ("xml_data", "id") and not (isinstance(v, float) and pd.isna(v))}


def test_root_prefix_and_repeated_only_indexing(mod):
    row = _run(mod, [ORDER], flatten_style="xml_flattener").iloc[0].to_dict()
    assert _flat(row) == {"order#id": "7", "order.note": "rush", "order.items.item(0)": "W",
                          "order.items.item(0)#sku": "A1", "order.items.item(1)": "G", "order.items.item(1)#sku": "A2"}


def test_document_without_delimiter(mod):
    one = _run(mod, [CONTACTS], flatten_style="xml_flattener").iloc[0].to_dict()
    assert one["contacts.contact(0).name#type"] == "maiden"
    assert one["contacts.contact(1).phone(0)"] == "(333)333-3333"
    assert "contacts.contact(0).phone(1)" in one


def test_record_delimiter_one_row_per_element(mod):
    out = _run(mod, [CONTACTS, "not xml"], flatten_style="xml_flattener", flatten_record_delimiter="contact")
    assert len(out) == 3 and out["id"].tolist() == [0, 0, 1]
    assert _flat(out.iloc[0].to_dict()) == {"contact.name": "NAME1", "contact.name#type": "maiden",
                                            "contact.phone(0)": "(111)111-1111", "contact.phone(1)": "(222)222-2222"}
    assert out.loc[1, "contact.phone(1)"] == "(444)444-4444"
    assert pd.isna(out.loc[2, "contact.name"])


def test_ignore_attributes(mod):
    out = _run(mod, [CONTACTS], flatten_style="xml_flattener", flatten_record_delimiter="contact",
               flatten_ignore_attributes=True)
    assert "contact.name#type" not in out.columns and out.loc[0, "contact.name"] == "NAME1"


def test_namespaces_dropped(mod):
    xml = '<o:order xmlns:o="urn:x"><o:note>n</o:note></o:order>'
    assert _run(mod, [xml], flatten_style="xml_flattener").loc[0, "order.note"] == "n"


def test_delimiter_with_default_indexed_style(mod):
    out = _run(mod, [CONTACTS], flatten_record_delimiter="contact")
    assert len(out) == 2 and out.loc[0, "name(0)#type"] == "maiden" and out.loc[1, "phone(1)"] == "(444)444-4444"


def test_default_style_unchanged(mod):
    row = _run(mod, [ORDER]).iloc[0].to_dict()
    assert row["#id"] == "7" and row["note(0)"] == "rush" and row["items(0).item(1)#sku"] == "A2"


def test_delimiter_needs_flatten(mod):
    comp = mod.XmlParser(asset_name="p", xml_column="x", upstream_asset_key="src", xpath_expressions={"a": "a"},
                         flatten_record_delimiter="contact")
    with pytest.raises(ValueError, match="streamsets_flatten"):
        comp.build_defs(load_context=None)
