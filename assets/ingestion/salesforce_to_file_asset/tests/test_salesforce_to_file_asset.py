"""Runs the asset with a recording fake salesforce_resource (the soql / bulk_query methods
SalesforceResource exposes) and a local sink path."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()

RECORDS = [
    {"attributes": {"type": "Contact"}, "Id": "003A", "Name": "Ada", "Account": {"attributes": {"type": "Account"}, "Name": "Acme"}, "Amount": 10.5},
    {"attributes": {"type": "Contact"}, "Id": "003B", "Name": "Bo, Jr", "Account": None, "Amount": None},
]


class FakeSalesforce:
    def __init__(self, records=RECORDS):
        self.records, self.calls = records, []

    def soql(self, query, include_deleted=False, **kw):
        self.calls.append(("soql", query, include_deleted))
        yield from self.records

    def bulk_query(self, query, include_deleted=False):
        self.calls.append(("bulk", query, include_deleted))
        return [{"Id": "003A", "Account.Name": "Acme"}]


def _run(tmp_path, sf=None, **attrs):
    sf = sf or FakeSalesforce()
    attrs.setdefault("asset_key", "landing/contacts")
    attrs.setdefault("soql_query", "SELECT Id, Name, Account.Name, Amount FROM Contact")
    attrs.setdefault("sink_path", str(tmp_path / "contacts.csv"))
    comp = mod.SalesforceToFileAssetComponent(**attrs)
    result = dg.materialize(comp.build_defs(context=None).assets, resources={"salesforce": sf}, raise_on_error=False)
    return result, sf


def test_writes_a_csv_with_dotted_relationship_columns(tmp_path):
    result, sf = _run(tmp_path, csv_line_terminator="lf")
    assert result.success
    text = (tmp_path / "contacts.csv").read_text(encoding="utf-8")
    assert text == 'Id,Name,Account.Name,Amount\n003A,Ada,Acme,10.5\n003B,"Bo, Jr",,\n'
    assert sf.calls == [("soql", "SELECT Id, Name, Account.Name, Amount FROM Contact", False)]


def test_delimiter_quote_null_header_and_crlf(tmp_path):
    result, _ = _run(tmp_path, csv_delimiter="|", csv_null_value="NULL", csv_header=False, csv_line_terminator="crlf",
                     columns=["Id", "Account.Name", "Missing"])
    assert result.success
    assert (tmp_path / "contacts.csv").read_bytes() == b"003A|Acme|NULL\r\n003B|NULL|NULL\r\n"


def test_include_deleted_and_bulk_mode(tmp_path):
    result, sf = _run(tmp_path, read_mode="bulk", include_deleted=True, sink_format="jsonl",
                      sink_path=str(tmp_path / "c.jsonl"))
    assert result.success
    assert sf.calls[0][0] == "bulk" and sf.calls[0][2] is True
    assert pd.read_json(tmp_path / "c.jsonl", lines=True).to_dict("records") == [{"Id": "003A", "Account.Name": "Acme"}]


def test_child_subquery_is_written_as_json_text(tmp_path):
    recs = [{"attributes": {}, "Id": "001", "Contacts": {"totalSize": 1, "done": True, "records": [{"attributes": {}, "LastName": "X"}]}}]
    result, _ = _run(tmp_path, sf=FakeSalesforce(recs), sink_format="json", sink_path=str(tmp_path / "a.json"))
    assert result.success
    assert pd.read_json(tmp_path / "a.json").iloc[0]["Contacts"] == '[{"LastName": "X"}]'


def test_column_mapping(tmp_path):
    result, _ = _run(tmp_path, column_mapping={"Account.Name": "AccountName"}, csv_line_terminator="lf")
    assert result.success
    assert (tmp_path / "contacts.csv").read_text(encoding="utf-8").splitlines()[0] == "Id,Name,AccountName,Amount"


def test_dry_run_needs_no_resource(tmp_path):
    comp = mod.SalesforceToFileAssetComponent(asset_key="a", soql_query="SELECT Id FROM Account", sink_path=str(tmp_path / "x.csv"), dry_run=True)
    assert dg.materialize(comp.build_defs(context=None).assets).success
    assert not (tmp_path / "x.csv").exists()



def test_partitioned_run(tmp_path):
    sf = FakeSalesforce()
    comp = mod.SalesforceToFileAssetComponent(
        asset_key="a", soql_query="SELECT Id FROM Contact WHERE LastModifiedDate >= {partition_start}",
        sink_path=str(tmp_path / "{partition_key}.csv"), partition_type="daily", partition_start="2026-12-01",
    )
    assert dg.materialize(comp.build_defs(context=None).assets, resources={"salesforce": sf}, partition_key="2026-12-02").success
    assert (tmp_path / "2026-12-02.csv").exists()
    assert "2026-12-02T00:00:00" in sf.calls[0][1]


def test_azure_storage_options_from_env_vars(monkeypatch):
    monkeypatch.setenv("T_ACCT", "acct")
    monkeypatch.setenv("T_KEY", "k")
    comp = mod.SalesforceToFileAssetComponent(asset_key="a", soql_query="q", sink_path="abfss://c@acct.dfs.core.windows.net/x.csv",
                                              azure_account_name_env_var="T_ACCT", azure_account_key_env_var="T_KEY")
    assert comp._storage_options(comp.sink_path) == {"account_name": "acct", "account_key": "k"}
    assert comp._storage_options("/local/x.csv") is None
