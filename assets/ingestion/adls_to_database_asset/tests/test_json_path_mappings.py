"""json_path_mappings + collection_reference: ADF TabularTranslator semantics. Fake Azure blob client,
real SQLite."""
import json

import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module
from .test_adls_to_database_asset import _make_component
from .test_json_lines_and_sheet_name import _BytesBlobServiceClient, _run

DOC = {
    "customer": {"id": "C-001", "Contact": {"Email": "a@x.com"}},
    "orders": [
        {"sku": "A1", "qty": 2, "price": {"amount": 9.5}, "tags": ["new"]},
        {"sku": "B2", "qty": None, "price": {"amount": 3.0}},
    ],
}
MAPPINGS = [
    {"path": "$['customer']['id']", "column": "customer_id"},
    {"path": "$.customer.Contact.Email", "column": "email"},
    {"path": "['sku']", "column": "sku"},
    {"path": "qty", "column": "qty"},
    {"path": "price.amount", "column": "amount"},
    {"path": "['tags']", "column": "tags"},
]


@pytest.fixture()
def mod():
    return load_component_module()


def _rows(db):
    return pd.read_sql("select * from sales", create_engine(f"sqlite:///{db}"))


def test_collection_reference_gives_one_row_per_element_with_root_paths(mod, tmp_path, monkeypatch):
    db = tmp_path / "t.db"
    fake = _BytesBlobServiceClient({"c/o.json": json.dumps(DOC).encode()})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="o.json", file_format="json",
                         json_path_mappings=MAPPINGS, collection_reference="$['orders']"), fake, monkeypatch)
    df = _rows(db)
    assert list(df.columns) == ["customer_id", "email", "sku", "qty", "amount", "tags"]
    assert df["customer_id"].tolist() == ["C-001", "C-001"]
    assert df["email"].tolist() == ["a@x.com", "a@x.com"]
    assert df["sku"].tolist() == ["A1", "B2"]
    assert df["qty"].iloc[0] == 2 and pd.isna(df["qty"].iloc[1])
    assert df["amount"].tolist() == [9.5, 3.0]
    assert df["tags"].iloc[0] == '["new"]' and pd.isna(df["tags"].iloc[1])


def test_no_collection_reference_one_row_per_document_in_json_lines(mod, tmp_path, monkeypatch):
    db = tmp_path / "t.db"
    lines = "\n".join(json.dumps({"id": i, "Contact": {"Email": f"u{i}@x.com"}}) for i in (1, 2)) + "\n"
    fake = _BytesBlobServiceClient({"c/o.json": lines.encode()})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="o.json", file_format="json",
                         json_lines="auto",
                         json_path_mappings=[{"path": "$['id']", "column": "id"},
                                             {"path": "$['Contact']['Email']", "column": "email"}]),
         fake, monkeypatch)
    df = _rows(db)
    assert df.to_dict("records") == [{"id": 1, "email": "u1@x.com"}, {"id": 2, "email": "u2@x.com"}]


def test_read_as_text_and_helper_edge_cases(mod):
    rows = mod._json_path_rows([DOC], [{"path": "qty", "column": "q"}, {"path": "$.missing.x", "column": "m"}],
                               "$.orders", as_text=True)
    assert rows == [{"q": "2", "m": None}, {"q": None, "m": None}]
    # array missing -> no row; object -> one element; index paths
    assert mod._json_path_rows([{"a": 1}], [{"path": "x", "column": "x"}], "$.orders") == []
    assert mod._json_path_rows([{"o": {"x": 5}}], [{"path": "x", "column": "x"}], "$['o']") == [{"x": 5}]
    assert mod._json_path_rows([DOC], [{"path": "$.orders[1].sku", "column": "s"}]) == [{"s": "B2"}]
    assert mod._parse_json_path("$['a b'][0].c") == (True, ["a b", 0, "c"])
    with pytest.raises(ValueError, match="path"):
        mod._json_path_rows([DOC], [{"column": "x"}])


def test_json_paths_written_as_in_the_readme_survive_dagster_yaml_resolution(mod):
    """The README's YAML, loaded the way `dg` loads defs.yaml: Dagster renders every string attribute as a Jinja
    NativeTemplate (literal_eval), so "['sku']" used to arrive as the list ['sku'] and fail validation."""
    import yaml

    attrs = yaml.safe_load("""
asset_name: a
table_name: sales
connection_string_env_var: AZURE_STORAGE_CONNECTION_STRING
database_url_env_var: DATABASE_URL
file_format: json
json_path_mappings:
  - {path: "$['customer']['id']", column: customer_id}
  - {path: "$['customer']['Contact']['Email']", column: email}
  - {path: "['sku']", column: sku}
  - {path: "['qty']", column: qty}
collection_reference: "['orders']"
""")
    component = mod.ADLSToDatabaseAssetComponent.from_attributes_dict(attributes=attrs)
    assert [m["path"] for m in component.json_path_mappings][2:] == ["['sku']", "['qty']"]
    assert component.collection_reference == "['orders']"
    rows = mod._json_path_rows([DOC], component.json_path_mappings, component.collection_reference)
    assert [(r["customer_id"], r["sku"], r["qty"]) for r in rows] == [("C-001", "A1", 2), ("C-001", "B2", None)]
