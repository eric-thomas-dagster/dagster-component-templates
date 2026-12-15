"""workspace_id_env_var / dataset_id_env_var are read at run time: definitions load with the
variables unset, a run with them set refreshes the right model, and a run without them fails
naming the variable."""
import sys
import types

import dagster as dg

from .conftest import load_component_module

mod = load_component_module()

WS = "9b5c1a2e-0d4f-4c3b-8a7e-1f2d3c4b5a60"
DS = "3e2d1c0b-5a49-4f8e-9d7c-6b5a4f3e2d1c"


class _Resp:
    def __init__(self, status_code, body=None, headers=None):
        self.status_code = status_code
        self._b = body or {}
        self.headers = headers or {}
        self.text = ""

    def json(self):
        return self._b

    def raise_for_status(self):
        pass


def _fake_azure(monkeypatch):
    class _Cred:
        def __init__(self, *a, **k):
            pass

        def get_token(self, scope):
            return types.SimpleNamespace(token="t")

    azure = types.ModuleType("azure")
    identity = types.ModuleType("azure.identity")
    identity.ClientSecretCredential = identity.DefaultAzureCredential = _Cred
    azure.identity = identity
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.identity", identity)


def _component(**kw):
    return mod.SemanticModelRefreshAssetComponent(
        asset_key="fabric/sales_model",
        workspace_id_env_var="TEST_FABRIC_WS",
        dataset_id_env_var="TEST_FABRIC_DS",
        poll_interval_seconds=0,
        **kw,
    )


def test_loads_with_the_env_vars_unset(monkeypatch):
    monkeypatch.delenv("TEST_FABRIC_WS", raising=False)
    monkeypatch.delenv("TEST_FABRIC_DS", raising=False)
    defs = _component().build_defs(context=None)
    assert len(defs.assets) == 1


def test_env_vars_reach_the_refresh_url(monkeypatch):
    import requests

    _fake_azure(monkeypatch)
    monkeypatch.setenv("TEST_FABRIC_WS", WS)
    monkeypatch.setenv("TEST_FABRIC_DS", DS)
    posted = []

    def _post(url, *a, **k):
        posted.append(url)
        return _Resp(202, headers={"Location": url + "/r-1"})

    monkeypatch.setattr(requests, "post", _post)
    monkeypatch.setattr(requests, "get", lambda *a, **k: _Resp(200, {"status": "Completed"}))
    assert dg.materialize([_component().build_defs(context=None).assets[0]]).success
    assert posted == [f"https://api.powerbi.com/v1.0/myorg/groups/{WS}/datasets/{DS}/refreshes"]


def test_literal_wins_over_env_var(monkeypatch):
    import requests

    _fake_azure(monkeypatch)
    monkeypatch.setenv("TEST_FABRIC_WS", "from-env")
    monkeypatch.setenv("TEST_FABRIC_DS", DS)
    posted = []
    monkeypatch.setattr(requests, "post", lambda url, *a, **k: posted.append(url) or _Resp(202, headers={"Location": url + "/r"}))
    monkeypatch.setattr(requests, "get", lambda *a, **k: _Resp(200, {"status": "Completed"}))
    assert dg.materialize([_component(workspace_id=WS).build_defs(context=None).assets[0]]).success
    assert posted[0].startswith(f"https://api.powerbi.com/v1.0/myorg/groups/{WS}/")


def test_a_run_with_an_unset_variable_fails_naming_it(monkeypatch):
    import requests

    monkeypatch.delenv("TEST_FABRIC_WS", raising=False)
    monkeypatch.setenv("TEST_FABRIC_DS", DS)
    monkeypatch.setattr(requests, "post", lambda *a, **k: (_ for _ in ()).throw(AssertionError("no request expected")))
    result = dg.materialize([_component().build_defs(context=None).assets[0]], raise_on_error=False)
    assert not result.success
    assert "TEST_FABRIC_WS" in str(result.all_events)


def test_dry_run_needs_no_ids(monkeypatch):
    monkeypatch.delenv("TEST_FABRIC_WS", raising=False)
    monkeypatch.delenv("TEST_FABRIC_DS", raising=False)
    assert dg.materialize([_component(dry_run=True).build_defs(context=None).assets[0]]).success
