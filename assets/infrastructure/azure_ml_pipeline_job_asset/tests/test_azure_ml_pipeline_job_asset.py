"""Submit + poll with the HTTP POST and azure-identity / azure-ai-ml faked at their boundary.
These fakes encode the documented request shape; nothing here ran against a live workspace."""
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()

BASE = dict(asset_name="ml/score", subscription_id="sub", resource_group="rg", workspace_name="ws", experiment_name="nightly")


class _Resp:
    def __init__(self, status, body):
        self.status_code, self._b, self.text, self.content = status, body, str(body), b"x"

    def json(self):
        return self._b


@pytest.fixture
def fakes(monkeypatch):
    import requests

    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    posts, statuses = [], []

    class Cred:
        def __init__(self, *a, **k):
            self.args = a

        def get_token(self, scope):
            posts.append(("scope", scope))
            return types.SimpleNamespace(token="tok")

    identity = types.ModuleType("azure.identity")
    identity.ClientSecretCredential = identity.DefaultAzureCredential = Cred
    ml = types.ModuleType("azure.ai.ml")

    class MLClient:
        def __init__(self, cred, sub, rg, ws):
            assert (sub, rg, ws) == ("sub", "rg", "ws")
            self.jobs = types.SimpleNamespace(get=lambda run_id: types.SimpleNamespace(status=statuses.pop(0), studio_url="https://ml.azure.com/runs/" + run_id))

    ml.MLClient = MLClient
    for name, m in {"azure": types.ModuleType("azure"), "azure.identity": identity, "azure.ai": types.ModuleType("azure.ai"), "azure.ai.ml": ml}.items():
        monkeypatch.setitem(sys.modules, name, m)
    reply = {"resp": _Resp(200, {"Id": "run-1"})}

    def _post(url, json=None, headers=None, timeout=None):
        posts.append((url, json, headers))
        return reply["resp"]

    monkeypatch.setattr(requests, "post", _post)
    return types.SimpleNamespace(posts=posts, statuses=statuses, reply=reply)


def _run(**kw):
    comp = mod.AzureMLPipelineJobAssetComponent(**{**BASE, **kw})
    return dg.materialize(comp.build_defs(context=None).assets, raise_on_error=False)


def test_posts_to_the_studio_endpoint_and_waits_for_completed(fakes):
    fakes.statuses.extend(["Running", "Finalizing", "Completed"])
    url = "https://eastus.api.azureml.ms/pipelines/v1.0/x/PipelineRuns/PipelineSubmit/abc"
    result = _run(pipeline_rest_endpoint=url, parameters={"run_date": "2026-12-14"}, data_path_assignments={"in": {"DataStoreName": "ds"}})
    assert result.success
    (post,) = [p for p in fakes.posts if p[0] != "scope"]
    assert post[0] == url
    assert post[1] == {"ExperimentName": "nightly", "RunSource": "API", "ParameterAssignments": {"run_date": "2026-12-14"},
                       "DataPathAssignments": {"in": {"DataStoreName": "ds"}}}
    assert post[2] == {"Authorization": "Bearer tok"}
    assert ("scope", "https://management.azure.com/.default") in fakes.posts
    md = result.asset_materializations_for_node("ml__score")[0].metadata
    assert md["run_id"].value == "run-1" and md["status"].value == "Completed"


@pytest.mark.parametrize("final", ["Failed", "Canceled", "NotResponding"])
def test_a_run_that_does_not_complete_fails(fakes, final):
    fakes.statuses.extend(["Running", final])
    assert not _run(pipeline_rest_endpoint="https://x/submit").success


def test_submit_error_fails(fakes):
    fakes.reply["resp"] = _Resp(403, {"error": "denied"})
    assert not _run(pipeline_rest_endpoint="https://x/submit").success


def test_no_wait_returns_after_submit(fakes):
    assert _run(pipeline_rest_endpoint="https://x/submit", wait_for_completion=False).success
    assert fakes.statuses == []


def test_derived_urls():
    pp = mod.AzureMLPipelineJobAssetComponent(**BASE, region="eastus", published_pipeline_id="p1")
    assert pp.submit_url() == ("https://eastus.api.azureml.ms/pipelines/v1.0/subscriptions/sub/resourceGroups/rg/providers/"
                               "Microsoft.MachineLearningServices/workspaces/ws/PipelineRuns/PipelineSubmit/p1")
    ep = mod.AzureMLPipelineJobAssetComponent(**BASE, region="eastus", pipeline_endpoint_id="e1", pipeline_version="2")
    assert ep.submit_url().endswith("/PipelineRuns/PipelineEndpointSubmit/Id/e1?pipelineVersion=2")


def test_needs_an_endpoint_at_load():
    with pytest.raises(ValueError):
        mod.AzureMLPipelineJobAssetComponent(**BASE).build_defs(context=None)


def test_dry_run_sends_nothing(fakes):
    assert _run(pipeline_rest_endpoint="https://x/submit", dry_run=True).success
    assert fakes.posts == []
