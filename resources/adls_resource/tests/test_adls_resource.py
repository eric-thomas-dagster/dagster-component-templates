"""Committed tests for AdlsResource/AdlsResourceComponent -- the saved ADLS Gen2
connection resource other components' resource_key fields reference (e.g.
adls_ingestion's own resource_key field).

Mocks ONLY the azure (azure-storage-file-datalake/azure-core/azure-identity) layer
-- these packages aren't installed in this test environment, so a fake azure module
tree is injected (same established pattern as adls_ingestion's/adls_to_database_asset's
own tests), never the resource's own auth-selection logic.
"""
import sys
import types
from unittest.mock import MagicMock

import pytest

from .conftest import load_component_module


def _install_fake_azure_module(monkeypatch):
    if "azure" in sys.modules:
        azure_mod = sys.modules["azure"]
    else:
        azure_mod = types.ModuleType("azure")
        monkeypatch.setitem(sys.modules, "azure", azure_mod)

    if "azure.core" in sys.modules:
        core_mod = sys.modules["azure.core"]
    else:
        core_mod = types.ModuleType("azure.core")
        monkeypatch.setitem(sys.modules, "azure.core", core_mod)
        monkeypatch.setattr(azure_mod, "core", core_mod, raising=False)

    if "azure.core.credentials" in sys.modules:
        cred_mod = sys.modules["azure.core.credentials"]
    else:
        cred_mod = types.ModuleType("azure.core.credentials")
        cred_mod.AzureNamedKeyCredential = MagicMock(side_effect=lambda *a, **k: ("named_key", a, k))
        cred_mod.AzureSasCredential = MagicMock(side_effect=lambda *a, **k: ("sas", a, k))
        monkeypatch.setitem(sys.modules, "azure.core.credentials", cred_mod)
        monkeypatch.setattr(core_mod, "credentials", cred_mod, raising=False)

    if "azure.identity" in sys.modules:
        identity_mod = sys.modules["azure.identity"]
    else:
        identity_mod = types.ModuleType("azure.identity")
        identity_mod.ClientSecretCredential = MagicMock(side_effect=lambda **k: ("client_secret", k))
        identity_mod.DefaultAzureCredential = MagicMock(side_effect=lambda: "default_credential")
        monkeypatch.setitem(sys.modules, "azure.identity", identity_mod)
        monkeypatch.setattr(azure_mod, "identity", identity_mod, raising=False)

    if "azure.storage" in sys.modules:
        storage_mod = sys.modules["azure.storage"]
    else:
        storage_mod = types.ModuleType("azure.storage")
        monkeypatch.setitem(sys.modules, "azure.storage", storage_mod)
        monkeypatch.setattr(azure_mod, "storage", storage_mod, raising=False)

    fdl_mod = types.ModuleType("azure.storage.filedatalake")
    fake_client_cls = MagicMock()
    fake_client_cls.from_connection_string = MagicMock(return_value="client_from_conn_str")
    fake_client_cls.side_effect = lambda **k: ("client", k)
    fdl_mod.DataLakeServiceClient = fake_client_cls
    monkeypatch.setitem(sys.modules, "azure.storage.filedatalake", fdl_mod)
    monkeypatch.setattr(storage_mod, "filedatalake", fdl_mod, raising=False)

    return fdl_mod.DataLakeServiceClient


@pytest.fixture()
def mod():
    return load_component_module()


def test_connection_string_tried_first(mod, monkeypatch):
    fake_client = _install_fake_azure_module(monkeypatch)
    monkeypatch.setenv("ADLS_CONN_STR", "DefaultEndpointsProtocol=https;...")

    resource = mod.AdlsResource(connection_string_env_var="ADLS_CONN_STR", account_key_env_var="UNUSED")
    client = resource.get_client()

    fake_client.from_connection_string.assert_called_once_with("DefaultEndpointsProtocol=https;...")
    assert client == "client_from_conn_str"


def test_account_key_used_when_no_connection_string(mod, monkeypatch):
    _install_fake_azure_module(monkeypatch)
    monkeypatch.setenv("ADLS_KEY", "secret-key-value")

    resource = mod.AdlsResource(storage_account_name="mydatalake", account_key_env_var="ADLS_KEY")
    client = resource.get_client()

    _tag, kwargs = client
    assert kwargs["account_url"] == "https://mydatalake.dfs.core.windows.net"
    assert kwargs["credential"] == ("named_key", ("mydatalake", "secret-key-value"), {})


def test_sas_token_used_when_no_connection_string_or_account_key(mod, monkeypatch):
    _install_fake_azure_module(monkeypatch)
    monkeypatch.setenv("ADLS_SAS", "sv=2024&sig=abc")

    resource = mod.AdlsResource(storage_account_name="mydatalake", sas_token_env_var="ADLS_SAS")
    client = resource.get_client()

    _tag, kwargs = client
    assert kwargs["credential"] == ("sas", ("sv=2024&sig=abc",), {})


def test_service_principal_used_when_all_three_set(mod, monkeypatch):
    _install_fake_azure_module(monkeypatch)
    monkeypatch.setenv("ADLS_TENANT", "tenant-1")
    monkeypatch.setenv("ADLS_CLIENT_ID", "client-1")
    monkeypatch.setenv("ADLS_CLIENT_SECRET", "secret-1")

    resource = mod.AdlsResource(
        storage_account_name="mydatalake",
        tenant_id_env_var="ADLS_TENANT",
        client_id_env_var="ADLS_CLIENT_ID",
        client_secret_env_var="ADLS_CLIENT_SECRET",
    )
    client = resource.get_client()

    _tag, kwargs = client
    assert kwargs["credential"] == (
        "client_secret",
        {"tenant_id": "tenant-1", "client_id": "client-1", "client_secret": "secret-1"},
    )


def test_falls_back_to_default_azure_credential_when_nothing_set(mod, monkeypatch):
    _install_fake_azure_module(monkeypatch)

    resource = mod.AdlsResource(storage_account_name="mydatalake")
    client = resource.get_client()

    _tag, kwargs = client
    assert kwargs["credential"] == "default_credential"


def test_service_principal_falls_back_to_default_when_one_field_missing(mod, monkeypatch):
    _install_fake_azure_module(monkeypatch)
    monkeypatch.setenv("ADLS_TENANT", "tenant-1")
    monkeypatch.setenv("ADLS_CLIENT_ID", "client-1")
    # client_secret_env_var intentionally left unset

    resource = mod.AdlsResource(
        storage_account_name="mydatalake",
        tenant_id_env_var="ADLS_TENANT",
        client_id_env_var="ADLS_CLIENT_ID",
    )
    client = resource.get_client()

    _tag, kwargs = client
    assert kwargs["credential"] == "default_credential"


def test_missing_env_var_raises_clear_error(mod, monkeypatch):
    _install_fake_azure_module(monkeypatch)
    monkeypatch.delenv("ADLS_CONN_STR_UNSET", raising=False)

    resource = mod.AdlsResource(connection_string_env_var="ADLS_CONN_STR_UNSET")
    with pytest.raises(KeyError, match="ADLS_CONN_STR_UNSET"):
        resource.get_client()


def test_component_builds_resource_with_resource_key(mod, monkeypatch):
    import dagster as dg

    monkeypatch.setenv("ADLS_CONN_STR_2", "DefaultEndpointsProtocol=https;...")
    component = mod.AdlsResourceComponent(
        resource_key="my_adls",
        connection_string_env_var="ADLS_CONN_STR_2",
    )
    defs = component.build_defs(context=MagicMock())
    assert "my_adls" in defs.resources
    assert isinstance(defs.resources["my_adls"], mod.AdlsResource)


def test_component_default_resource_key(mod):
    component = mod.AdlsResourceComponent(storage_account_name="mydatalake")
    assert component.resource_key == "adls_resource"
