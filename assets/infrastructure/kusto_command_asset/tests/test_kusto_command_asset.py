"""KustoCommandAssetComponent runs one control command through azure-kusto-data's execute_mgmt
(faked here via sys.modules; the package is imported only when the asset runs)."""
import sys
import types
from datetime import timedelta

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


@pytest.fixture
def fake_kusto(monkeypatch):
    calls = {"mgmt": [], "kcsb": [], "options": {}, "closed": 0}

    class ClientRequestProperties:
        request_timeout_option_name = "servertimeout"

        def __init__(self):
            self.options = {}

        def set_option(self, name, value):
            self.options[name] = value
            calls["options"][name] = value

    class KustoConnectionStringBuilder:
        @staticmethod
        def with_aad_application_key_authentication(url, client_id, secret, tenant):
            calls["kcsb"].append(("app_key", url, client_id, tenant))
            return "kcsb"

        @staticmethod
        def with_az_cli_authentication(url):
            calls["kcsb"].append(("az_cli", url))
            return "kcsb"

    class _Col:
        def __init__(self, n):
            self.column_name = n

    class _Table:
        columns = [_Col("ExtentId"), _Col("RowCount")]
        rows = [["e-1", 120], ["e-2", 30]]

    class KustoClient:
        def __init__(self, kcsb):
            pass

        def execute_mgmt(self, database, command, properties=None):
            calls["mgmt"].append((database, command, properties))
            return types.SimpleNamespace(primary_results=[_Table()])

        def close(self):
            calls["closed"] += 1

    azure = types.ModuleType("azure")
    kusto = types.ModuleType("azure.kusto")
    data = types.ModuleType("azure.kusto.data")
    data.ClientRequestProperties = ClientRequestProperties
    data.KustoClient = KustoClient
    data.KustoConnectionStringBuilder = KustoConnectionStringBuilder
    azure.kusto = kusto
    kusto.data = data
    for name, m in {"azure": azure, "azure.kusto": kusto, "azure.kusto.data": data}.items():
        monkeypatch.setitem(sys.modules, name, m)
    return calls


def _comp(**kw):
    attrs = dict(
        asset_name="kql/daily_sales",
        cluster_url="https://c.eastus.kusto.windows.net",
        database="Sales",
        command=".set-or-append DailySales <| Sales | summarize total = sum(amount) by bin(ts, 1d)",
    )
    attrs.update(kw)
    return mod.KustoCommandAssetComponent(**attrs)


def test_runs_the_command_with_execute_mgmt_and_its_timeout(fake_kusto, monkeypatch):
    monkeypatch.setenv("KT", "tenant-1")
    monkeypatch.setenv("KC", "app-1")
    monkeypatch.setenv("KS", "secret")
    comp = _comp(command_timeout="00:20:00", tenant_id_env_var="KT", client_id_env_var="KC", client_secret_env_var="KS")
    assets = comp.build_defs(context=None).assets
    result = dg.materialize(list(assets), raise_on_error=True)
    assert result.success
    (database, command, props), = fake_kusto["mgmt"]
    assert database == "Sales" and command.startswith(".set-or-append DailySales")
    assert fake_kusto["options"] == {"servertimeout": timedelta(minutes=20)}
    assert fake_kusto["kcsb"] == [("app_key", "https://c.eastus.kusto.windows.net", "app-1", "tenant-1")]
    assert fake_kusto["closed"] == 1
    md = result.get_asset_materialization_events()[0].materialization.metadata
    assert md["result_row_count"].value == 2
    assert md["result_preview"].value[0] == {"ExtentId": "e-1", "RowCount": 120}


def test_no_timeout_sends_no_properties_and_az_cli_auth(fake_kusto):
    assert dg.materialize(list(_comp(command=".drop table Staging ifexists").build_defs(context=None).assets)).success
    assert fake_kusto["mgmt"][0][2] is None
    assert fake_kusto["kcsb"][0][0] == "az_cli"


def test_dry_run_sends_nothing(monkeypatch):
    # no fake module: a dry run must not import azure-kusto-data at all
    monkeypatch.setitem(sys.modules, "azure.kusto.data", None)
    result = dg.materialize(list(_comp(dry_run=True).build_defs(context=None).assets), raise_on_error=True)
    assert result.get_asset_materialization_events()[0].materialization.metadata["dry_run"].value is True


def test_partition_tokens_are_substituted(fake_kusto):
    comp = _comp(command=".drop extents <| .show table T extents where MinCreatedOn < datetime({partition_date})",
                 partition_type="daily", partition_start="2026-12-01")
    assets = list(comp.build_defs(context=None).assets)
    dg.materialize(assets, partition_key="2026-12-10", raise_on_error=True)
    assert "datetime(2026-12-10)" in fake_kusto["mgmt"][0][1]


@pytest.mark.parametrize("value,expected", [
    ("00:20:00", timedelta(minutes=20)), ("1.02:00:00", timedelta(days=1, hours=2)), ("90", timedelta(seconds=90)),
    (None, None),
])
def test_command_timeout_parsing(value, expected):
    assert mod._parse_command_timeout(value) == expected


def test_a_query_is_rejected():
    with pytest.raises(ValueError, match="control command"):
        _comp(command="Sales | take 10").build_defs(context=None)
    with pytest.raises(ValueError, match="command_timeout"):
        _comp(command_timeout="20 minutes").build_defs(context=None)
