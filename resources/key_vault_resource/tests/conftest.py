"""Loads component.py directly via importlib so tests don't need the parent package installed.
`azure.identity / azure.keyvault.secrets` is replaced with an in-memory fake (see `fake_azure`) -- no real Key Vault calls."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("key_vault_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

from unittest.mock import MagicMock


@pytest.fixture()
def fake_azure(monkeypatch):
    """`fake_azure.clients` / `fake_azure.credentials` list every SecretClient / credential
    built; each is a MagicMock whose `.close` records calls."""
    state = types.SimpleNamespace(clients=[], credentials=[])

    def _cred(*a, **k):
        c = MagicMock(name="credential")
        state.credentials.append(c)
        return c

    def SecretClient(vault_url=None, credential=None):
        c = MagicMock(name="SecretClient")
        c.vault_url, c.credential = vault_url, credential
        c.get_secret.side_effect = lambda name, version=None: types.SimpleNamespace(value=f"v-{name}")
        c.list_properties_of_secrets.return_value = [types.SimpleNamespace(name="a"), types.SimpleNamespace(name="b")]
        state.clients.append(c)
        return c

    identity = types.ModuleType("azure.identity")
    identity.DefaultAzureCredential = _cred
    identity.ClientSecretCredential = _cred
    secrets = types.ModuleType("azure.keyvault.secrets")
    secrets.SecretClient = SecretClient
    monkeypatch.setitem(sys.modules, "azure.identity", identity)
    monkeypatch.setitem(sys.modules, "azure.keyvault.secrets", secrets)
    return state


@pytest.fixture()
def mod(fake_azure):
    return load_component_module()
