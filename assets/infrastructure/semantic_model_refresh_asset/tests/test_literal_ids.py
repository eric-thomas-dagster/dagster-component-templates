"""workspace_id / dataset_id take the GUIDs themselves (Fabric's PBISemanticModelRefresh groupId /
datasetId): they reach the refresh URL unchanged, no env var involved."""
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


def test_literal_guids_reach_the_refresh_url(monkeypatch):
    import requests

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
    posted = []

    def _post(url, *a, **k):
        posted.append(url)
        return _Resp(202, headers={"Location": url + "/r-1"})

    monkeypatch.setattr(requests, "post", _post)
    monkeypatch.setattr(requests, "get", lambda *a, **k: _Resp(200, {"status": "Completed"}))
    comp = mod.SemanticModelRefreshAssetComponent(
        asset_key="fabric/sales_model", workspace_id=WS, dataset_id=DS, poll_interval_seconds=0
    )
    assert dg.materialize([comp.build_defs(context=None).assets[0]], raise_on_error=True).success
    assert posted == [f"https://api.powerbi.com/v1.0/myorg/groups/{WS}/datasets/{DS}/refreshes"]
