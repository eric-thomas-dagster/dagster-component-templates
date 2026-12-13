"""streamsets_flatten: StreamSets flattened field names (tag(n), #attr) through dg.materialize."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

XML = ('<order id="7" status="paid"><customer>Jane</customer>'
       '<items><item sku="A1">Widget</item><item sku="A2">Gadget</item></items></order>')


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, xmls, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"xml_data": xmls})

    comp = mod.XmlParser(asset_name="parsed", xml_column="xml_data", upstream_asset_key="src", **kw)
    res = dg.materialize([src, *comp.build_defs(load_context=None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    return res.output_for_node("parsed")


def test_flatten_names(mod):
    out = _run(mod, [XML], streamsets_flatten=True)
    row = out.iloc[0].to_dict()
    assert row["#id"] == "7" and row["#status"] == "paid"
    assert row["customer(0)"] == "Jane"
    assert row["items(0).item(0)"] == "Widget"
    assert row["items(0).item(1)#sku"] == "A2"
    assert list(out.columns)[:2] == ["xml_data", "#id"]


def test_flatten_custom_delimiters_prefix_and_ragged_rows(mod):
    out = _run(mod, [XML, "<order><customer>Bo</customer></order>", "not xml"], streamsets_flatten=True,
               flatten_field_delimiter="/", flatten_attribute_delimiter="@", flatten_prefix="x_")
    assert out.loc[0, "x_items(0)/item(1)"] == "Gadget"
    assert out.loc[0, "x_items(0)/item(0)@sku"] == "A1"
    assert out.loc[1, "x_customer(0)"] == "Bo" and pd.isna(out.loc[1, "x_@id"])
    assert pd.isna(out.loc[2, "x_customer(0)"])


def test_flatten_off_by_default(mod):
    out = _run(mod, [XML], xpath_expressions={"c": "customer"})
    assert list(out.columns) == ["xml_data", "c"]
