"""CdnCachePurgeComponent against made-up answers in the shapes each CDN documents. No CDN is called."""
import json
from types import SimpleNamespace

import dagster as dg
import pytest
import requests

from .conftest import load_component_module

mod = load_component_module()
EDGERC = "[default]\nhost = akab-x.luna.akamaiapis.net\nclient_token = ct\nclient_secret = c2VjcmV0=\naccess_token = at\n"


@pytest.fixture
def cdn(monkeypatch):
    sent, answers = [], []

    def post(url, data, headers, timeout):
        sent.append((url, json.loads(data) if data else None, headers))
        status, body = answers.pop(0) if answers else (200, {})
        response = requests.Response()
        response.status_code, response._content = status, json.dumps(body).encode()
        return response

    monkeypatch.setattr(requests, "post", post)
    slept = []
    monkeypatch.setattr(mod.time, "sleep", slept.append)
    monkeypatch.setenv("TOKEN", "t0ken")
    return SimpleNamespace(sent=sent, answers=answers, slept=slept)


def make(**more):
    return mod.CdnCachePurgeComponent(**{"asset_name": "cleared", "provider": "fastly", "service_id": "svc", "api_token_env_var": "TOKEN", **more})


def run(frame=None, partition_key=None, raise_on_error=True, **more):
    @dg.asset
    def changed():
        return frame

    more = {**more, **({"upstream_asset_key": "changed"} if frame is not None else {})}
    assets = make(**more).build_defs(SimpleNamespace(path=".")).assets
    return dg.materialize([*([changed] if frame is not None else []), *assets], partition_key=partition_key, raise_on_error=raise_on_error)


def metadata(result):
    return {k: v.value for k, v in result.asset_materializations_for_node("cleared")[0].metadata.items()}


def test_fastly(cdn):
    cdn.answers += [(200, {"a": "id-a", "b": "id-b"}), (200, {"status": "ok", "id": "id-u"})]
    got = metadata(run(tags=["a", "b"], urls=["https://www.acme.com/p?x=1"], method="mark_stale"))
    assert [(u, b) for u, b, _ in cdn.sent] == [("https://api.fastly.com/service/svc/purge", {"surrogate_keys": ["a", "b"]}), ("https://api.fastly.com/purge/www.acme.com/p?x=1", None)]
    assert all(h["Fastly-Key"] == "t0ken" and h["Fastly-Soft-Purge"] == "1" for _, _, h in cdn.sent)
    assert (got["cdn/cleared"], got["cdn/requests"], got["cdn/request_ids"]) == (3, 2, "id-a, id-b, id-u")
    cdn.sent.clear()
    run(tags=[f"t{i}" for i in range(300)], environment="staging")
    assert [len(b["surrogate_keys"]) for _, b, _ in cdn.sent] == [256, 44]
    assert cdn.sent[0][2]["Fastly-Purge-Environment"] == "staging" and "Fastly-Soft-Purge" not in cdn.sent[0][2]
    cdn.sent.clear()
    run(everything=True)
    assert cdn.sent[0][:2] == ("https://api.fastly.com/service/svc/purge_all", None)


def test_cloudflare(cdn):
    cdn.answers += [(200, {"success": True, "errors": [], "messages": [], "result": {"id": "z"}})] * 5
    run(provider="cloudflare", urls=[f"https://a.com/{i}" for i in range(101)], tags=["t"], prefixes=["https://a.com/blog/"], hosts=["b.com"])
    assert {u for u, _, _ in cdn.sent} == {"https://api.cloudflare.com/client/v4/zones/svc/purge_cache"} and cdn.sent[0][2]["Authorization"] == "Bearer t0ken"
    assert [(k, len(v)) for _, b, _ in cdn.sent for k, v in b.items()] == [("files", 100), ("files", 1), ("tags", 1), ("prefixes", 1), ("hosts", 1)]
    assert cdn.sent[3][1] == {"prefixes": ["a.com/blog/"]}  # Cloudflare wants these without https://
    cdn.sent.clear()
    run(provider="cloudflare", everything=True, method="mark_stale")
    assert cdn.sent[0][0].endswith("/invalidate_cache") and cdn.sent[0][1] == {"purge_everything": True}
    cdn.answers.append((200, {"success": False, "errors": [{"code": 1016, "message": "some items refused"}]}))  # a 200 that isn't a yes
    with pytest.raises(dg.Failure, match="some items refused"):
        run(provider="cloudflare", tags=["t"])


def test_akamai(cdn, monkeypatch):
    monkeypatch.setenv("TOKEN", EDGERC)
    cdn.answers += [(201, {"httpStatus": 201, "detail": "Request accepted", "estimatedSeconds": 5, "purgeId": "p1", "supportId": "s"})] * 3
    got = metadata(run(provider="akamai", service_id=None, urls=[f"https://a.com/{i:0900}" for i in range(60)], cp_codes=[12345]))
    assert [u for u, _, _ in cdn.sent] == ["https://akab-x.luna.akamaiapis.net/ccu/v3/invalidate/url/production"] * 2 + ["https://akab-x.luna.akamaiapis.net/ccu/v3/invalidate/cpcode/production"]
    assert all(len(json.dumps(b)) < 50_000 for _, b, _ in cdn.sent) and cdn.sent[2][1] == {"objects": [12345]}
    assert cdn.slept == [5] and got["cdn/requests"] == 3 and "c2VjcmV0" not in str(cdn.sent)
    run(provider="akamai", tags=["a"], method="remove", environment="staging", wait=False)
    assert cdn.sent[-1][0].endswith("/ccu/v3/delete/tag/staging")
    monkeypatch.setenv("TOKEN", "host = x")
    with pytest.raises(ValueError, match="client_token, client_secret, access_token"):
        run(provider="akamai", tags=["a"])


def test_akamai_signature_matches_akamais_own_library():
    edgegrid = pytest.importorskip("akamai.edgegrid")
    ours, body = mod._EdgeGrid(EDGERC), b'{"objects": ["https://a.com/caf\xc3\xa9"]}'
    request = requests.Request("POST", f"https://{ours.host}/ccu/v3/invalidate/url/production", data=body).prepare()
    theirs = edgegrid.edgegrid.EdgeGridAuthHeaders("ct", "c2VjcmV0=", "at").make_auth_header(request, "20261228T00:00:00+0000", "n")
    assert ours.header("POST", "/ccu/v3/invalidate/url/production", body, "20261228T00:00:00+0000", "n") == theirs


def test_akamai_signature_stays_the_same():
    """Worked out once with Akamai's own library, for when that isn't installed."""
    header = mod._EdgeGrid(EDGERC).header("POST", "/ccu/v3/invalidate/url/production", b'{"objects": ["https://a.com/"]}', "20261228T00:00:00+0000", "n")
    assert header == "EG1-HMAC-SHA256 client_token=ct;access_token=at;timestamp=20261228T00:00:00+0000;nonce=n;signature=i+f3MjEKyaxwqgSvlxyb/PDgq0dMDpOm+ZbK0GXDmlw="


def test_cloudfront(cdn, monkeypatch):
    boto3 = pytest.importorskip("boto3")
    from botocore.stub import ANY, Stubber

    client = boto3.client("cloudfront", region_name="us-east-1", aws_access_key_id="a", aws_secret_access_key="b")
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client)

    def invalidation(i, status, paths):
        return {"Invalidation": {"Id": i, "Status": status, "CreateTime": 0, "InvalidationBatch": {"Paths": {"Quantity": len(paths), "Items": paths}, "CallerReference": "r"}}}

    batches = [["/a%20b/%C3%A9.html?x=1", "/", "#product:1"], ["/blog/*"]]
    with Stubber(client) as stub:
        for i, paths in enumerate(batches):
            stub.add_response("create_invalidation", invalidation(f"I{i}", "InProgress", paths), {"DistributionId": "svc", "InvalidationBatch": {"Paths": {"Quantity": len(paths), "Items": paths}, "CallerReference": ANY}})
        for i, status in ((0, "InProgress"), (0, "Completed"), (1, "Completed")):
            stub.add_response("get_invalidation", invalidation(f"I{i}", status, batches[i]), {"DistributionId": "svc", "Id": f"I{i}"})
        got = metadata(run(provider="cloudfront", api_token_env_var=None, urls=["https://www.acme.com/a b/é.html?x=1", "https://www.acme.com"], tags=["product:1"], prefixes=["www.acme.com/blog/"]))
        stub.assert_no_pending_responses()
        assert got["cdn/request_ids"] == "I0, I1"
        stub.add_response("create_invalidation", invalidation("I9", "InProgress", ["/*"]), {"DistributionId": "svc", "InvalidationBatch": {"Paths": {"Quantity": 1, "Items": ["/*"]}, "CallerReference": ANY}})
        stub.add_response("get_invalidation", invalidation("I9", "InProgress", ["/*"]))
        with pytest.raises(dg.Failure, match="wasn't done"):
            run(provider="cloudfront", api_token_env_var=None, everything=True, wait_timeout_minutes=-1)


def test_only_the_rows_that_changed(cdn):
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"id": [1.0, 1.0, 2.0, None], "name": ["a b", "a b", "c/d", "x"]})
    run(frame, url_template="https://a.com/{id}/{name}", tag_template="product-{id}")
    assert cdn.sent[0][1] == {"surrogate_keys": ["product-1", "product-2"]}
    assert [u for u, _, _ in cdn.sent[1:]] == ["https://api.fastly.com/purge/a.com/1/a%20b", "https://api.fastly.com/purge/a.com/2/c/d"]
    cdn.sent.clear()
    assert metadata(run(frame[:0], tag_template="product-{id}"))["cdn/cleared"] == 0 and not cdn.sent
    with pytest.raises(dg.Failure, match="max_items"):
        run(frame, tag_template="product-{id}", max_items=1)
    with pytest.raises(dg.Failure, match="Not there: sku"):
        run(frame, tag_template="product-{sku}")
    assert not cdn.sent


def test_partition_key_is_filled_in(cdn):
    run(tags=["day-{partition_key}"], partition_type="daily", partition_start="2026-01-01", partition_key="2026-01-02")
    assert cdn.sent[0][1] == {"surrogate_keys": ["day-2026-01-02"]}
    with pytest.raises(dg.Failure, match="partition_type"):
        run(tags=["day-{partition_key}"])


def test_tries_again_when_busy_but_not_when_refused(cdn):
    cdn.answers += [(429, {}), (503, {}), (200, {})]
    assert run(tags=["a"]).success and len(cdn.sent) == 3
    cdn.answers.append((403, {"msg": "Provided credentials are missing or invalid"}))
    with pytest.raises(dg.Failure, match="missing or invalid"):
        run(tags=["a"])
    assert len(cdn.sent) == 4


def test_pages_are_opened_afterwards(cdn, monkeypatch):
    def get(url, timeout):
        assert cdn.sent  # only after clearing
        response = requests.Response()
        response.status_code = 500 if "broken" in url else 200
        response.headers["X-Cache"] = "MISS"
        return response

    monkeypatch.setattr(requests, "get", get)
    (check,) = run(tags=["a"], check_urls=["https://a.com/"]).get_asset_check_evaluations()
    assert check.passed and check.metadata["pages"].value == {"https://a.com/": "200 X-Cache: MISS"}
    (check,) = run(tags=["a"], check_urls=["https://a.com/", "https://a.com/broken"]).get_asset_check_evaluations()
    assert not check.passed and "broken: 500" in check.metadata["problems"].value


@pytest.mark.parametrize("more", [
    {}, {"everything": True, "tags": ["a"]}, {"provider": "other", "tags": ["a"]}, {"prefixes": ["a.com/x"]}, {"provider": "akamai", "everything": True}, {"provider": "cloudfront", "hosts": ["a.com"]},
    {"provider": "cloudfront", "tags": ["a"], "method": "mark_stale"}, {"everything": True, "method": "mark_stale"}, {"provider": "cloudflare", "tags": ["a"], "environment": "staging"},
    {"urls": ["https://a.com/"], "environment": "staging"}, {"tags": ["a"], "service_id": None}, {"tags": ["a"], "api_token_env_var": None}, {"urls": ["/prices.json"]}, {"tag_template": "p-{id}"}, {"tags": ["a"], "upstream_asset_key": "x"},
])
def test_settings_that_cannot_work_are_refused_at_load(more):
    with pytest.raises(ValueError):
        make(**more).build_defs(SimpleNamespace(path="."))


def test_demo_mode_calls_nothing(cdn):
    assert metadata(run(tags=["a"], api_token_env_var=None, demo_mode=True, check_urls=["https://a.com/"]))["cdn/tags"] == "a"
    assert not cdn.sent


def test_as_a_job(cdn, monkeypatch):
    defs = make(asset_name=None, job_name="clear_site", schedule="0 5 * * *", job_tags={"team": "web"}, tags=["a"], check_urls=["https://a.com/"]).build_defs(SimpleNamespace(path="."))
    (job,), (schedule,) = defs.jobs, defs.schedules
    assert not defs.assets and job.tags["team"] == "web" and schedule.cron_schedule == "0 5 * * *" and schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    dg.Definitions.validate_loadable(defs)
    answer = requests.Response()
    answer.status_code = 200
    monkeypatch.setattr(requests, "get", lambda url, timeout: answer)
    result = job.execute_in_process()
    (output,) = [e for e in result.all_node_events if e.event_type_value == "STEP_OUTPUT"]
    assert cdn.sent[0][1] == {"surrogate_keys": ["a"]} and output.event_specific_data.metadata["cdn/cleared"].value == 1
    answer.status_code = 500  # with no asset check to show it, the run fails
    with pytest.raises(dg.Failure, match="not every page"):
        job.execute_in_process()
    assert not make(asset_name=None, job_name="clear_site", tags=["a"]).build_defs(SimpleNamespace(path=".")).schedules


@pytest.mark.parametrize("more", [
    {"job_name": "j"}, {"asset_name": None}, {"schedule": "0 5 * * *"}, {"asset_name": None, "job_name": "j", "deps": ["x"]}, {"asset_name": None, "job_name": "j", "partition_type": "daily"},
    {"asset_name": None, "job_name": "j", "upstream_asset_key": "x", "tag_template": "p-{id}"}, {"asset_name": None, "job_name": "j", "default_status": "ON"},
])
def test_an_asset_or_a_job_and_what_goes_with_each(more):
    with pytest.raises(ValueError, match="job|default_status"):
        make(**{"tags": ["a"], **more}).build_defs(SimpleNamespace(path="."))


@pytest.mark.parametrize("name", ["asset_name", "job_name"])
def test_it_loads_from_yaml(name, monkeypatch):
    import sys

    from dagster.components.testing import create_defs_folder_sandbox

    monkeypatch.setitem(sys.modules, mod.__name__, mod)
    monkeypatch.setattr(mod.CdnCachePurgeComponent, "__module__", mod.__name__)
    with create_defs_folder_sandbox() as sandbox:
        path = sandbox.scaffold_component(component_cls=mod.CdnCachePurgeComponent, defs_yaml_contents={
            "type": f"{mod.__name__}.CdnCachePurgeComponent", "attributes": {name: "cleared", "provider": "fastly", "service_id": "s", "api_token_env_var": "TOKEN", "tags": ["a"]}})
        with sandbox.load_component_and_build_defs(defs_path=path) as (_, defs):
            assert len(list(defs.assets or [])) == (name == "asset_name") and len(list(defs.jobs or [])) == (name == "job_name")
