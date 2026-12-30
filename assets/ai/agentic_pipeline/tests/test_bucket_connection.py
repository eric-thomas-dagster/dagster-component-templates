"""`bucket_resource_key`: everything a pipeline keeps in a bucket is opened with the project's connection. The bucket is a stand-in that
refuses whoever doesn't bring the right key."""
import importlib.util
import json
import sys
from pathlib import Path

import dagster as dg
import fsspec
import pytest
from fsspec.implementations.memory import MemoryFileSystem

from .conftest import tool_call

RESOURCES = Path(__file__).parents[4] / "resources"
SERVER = [{"name": "svc", "type": "stdio", "command": ["x"]}]


class LockedBucket(MemoryFileSystem):
    protocol = "s3"
    store, pseudo_dirs = {}, [""]
    cachable = False

    def __init__(self, key=None, secret=None, **kw):
        if (key, secret) != ("the-key", "the-secret"):
            raise PermissionError("Access Denied")
        super().__init__(**kw)

    @classmethod
    def _strip_protocol(cls, path):
        return super()._strip_protocol(path.removeprefix("s3://"))


@pytest.fixture
def bucket(monkeypatch):
    monkeypatch.setitem(sys.modules["fsspec.registry"]._registry, "s3", LockedBucket)
    LockedBucket.store.clear()
    monkeypatch.setenv("BUCKET_KEY", "the-key")
    monkeypatch.setenv("BUCKET_SECRET", "the-secret")
    return LockedBucket


def connection(folder, cls, **settings):
    spec = importlib.util.spec_from_file_location(f"res_{folder}", RESOURCES / folder / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return getattr(m, cls)(resource_key="store", **settings).build_defs(None)


def s3():
    return connection("s3_bucket_resource", "S3BucketResourceComponent", aws_access_key_id_env_var="BUCKET_KEY", aws_secret_access_key_env_var="BUCKET_SECRET")


def login(mod, defs):
    with dg.build_resources(defs.resources) as r:
        return mod._bucket_login(r.store)


@pytest.mark.parametrize("folder, cls, settings, protocol, options", [
    ("s3_bucket_resource", "S3BucketResourceComponent", {"aws_access_key_id_env_var": "K", "aws_secret_access_key_env_var": "S", "endpoint_url": "https://r2", "region_name": "auto"},
     "s3", {"key": "kk", "secret": "ss", "client_kwargs": {"endpoint_url": "https://r2", "region_name": "auto"}}),
    ("aws_s3_resource", "S3ResourceComponent", {"aws_access_key_id_env_var": "K", "aws_secret_access_key_env_var": "S", "addressing_style": "path"},
     "s3", {"key": "kk", "secret": "ss", "config_kwargs": {"s3": {"addressing_style": "path"}}}),
    ("minio_resource", "MinIOResourceComponent", {"endpoint": "minio:9000", "access_key_env_var": "K", "secret_key_env_var": "S"},
     "s3", {"key": "kk", "secret": "ss", "client_kwargs": {"endpoint_url": "http://minio:9000"}, "config_kwargs": {"s3": {"addressing_style": "path"}}}),
    ("gcs_object_resource", "GcsObjectResourceComponent", {"credentials_env_var": "K"}, "gs", {"token": "kk"}),
    ("adls_resource", "AdlsResourceComponent", {"storage_account_name": "lake", "account_key_env_var": "K"}, "abfs", {"account_name": "lake", "account_key": "kk"}),
    ("adls_resource", "AdlsResourceComponent", {"storage_account_name": "lake"}, "az", {"account_name": "lake", "anon": False}),
])
def test_what_each_connection_becomes(mod, monkeypatch, folder, cls, settings, protocol, options):
    monkeypatch.setenv("K", "kk")
    monkeypatch.setenv("S", "ss")
    got = login(mod, connection(folder, cls, **settings))
    assert protocol in got["protocols"]
    got["options"].get("client_kwargs", {}).pop("verify", None)
    assert {k: v for k, v in got["options"].items() if v != {}} == options


def test_google_key_and_own_connection_and_the_wrong_kind(mod):
    class Google:
        project, gcp_credentials = "p", '{"type": "service_account"}'

    class Own:
        def storage_options(self):
            return {"key": "x"}

    assert mod._bucket_login(Google())["options"] == {"project": "p", "token": {"type": "service_account"}}
    assert mod._bucket_login(Own()) == {"protocols": None, "options": {"key": "x"}}
    with pytest.raises(TypeError, match="not a connection to a bucket"):
        mod._bucket_login(object())


def test_a_variable_that_is_not_set_is_named(mod, monkeypatch):
    monkeypatch.delenv("BUCKET_KEY", raising=False)
    with pytest.raises(ValueError, match="BUCKET_KEY"):
        login(mod, s3())


def test_only_buckets_of_its_kind(mod):
    mod._BUCKET_LOGIN.set({"protocols": ("s3",), "options": {"key": "x"}})
    try:
        assert mod._bucket_options("s3://a/b") == {"key": "x"} and mod._bucket_options("gs://a/b") == {}
    finally:
        mod._BUCKET_LOGIN.set(None)


@pytest.fixture
def tools(mod, monkeypatch):
    done = []

    async def discover(log, servers):
        return [{"server": "svc", "name": "look", "description": "", "input_schema": {"type": "object", "properties": {}}}]

    async def call(**c):
        done.append(c["tool_name"])
        return {"raw": "ok", "value": {}, "kind": "text", "is_error": False, "content_parts": []}

    monkeypatch.setattr(mod, "_discover_mcp_tools_async", discover)
    monkeypatch.setattr(mod, "_call_mcp_tool_async", call)
    return done


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_finished_calls(mod, fake_litellm, bucket, tools, per_step_ops):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, outputs={"assets": ["agent"]}, per_step_ops=per_step_ops,
        steps=[{"id": "agent", "op": "tool_use_loop", "model": "gpt-5.4-mini", "mcp_servers": SERVER}],
        bucket_resource_key="store", finished_calls_dir="s3://calls/agents")
    defs = dg.Definitions.merge(comp.build_defs(None), s3())
    job, inst = defs.get_implicit_global_asset_job_def(), dg.DagsterInstance.ephemeral()
    fake_litellm.reply("", tool_calls=[tool_call("svc__look", {})])
    fake_litellm.reply(RuntimeError("the model is down"))
    first = job.execute_in_process(instance=inst, raise_on_error=False)
    assert not first.success and any("agentic_calls" in p for p in bucket.store)
    fake_litellm.reply("", tool_calls=[tool_call("finalize", {"answer": "done"})])
    tags = {"dagster/parent_run_id": first.run_id, "dagster/root_run_id": first.run_id, "dagster/is_resume_retry": "true"}
    assert job.execute_in_process(instance=inst, tags=tags).success
    assert tools == ["look"] and not bucket.store


@pytest.mark.parametrize("per_step_ops", [False, True])
def test_approvals_the_watchers_and_the_check(mod, fake_litellm, bucket, per_step_ops):
    comp = mod.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, outputs={"assets": ["ok"]}, per_step_ops=per_step_ops,
        steps=[{"id": "draft", "op": "llm_call", "model": "gpt-5.4-mini", "prompt_template": "{text}"},
               {"id": "ok", "op": "approve", "source": "draft", "approval_dir": "s3://calls/approvals", "mode": "park"}],
        bucket_resource_key="store")
    defs = dg.Definitions.merge(comp.build_defs(None), s3())
    job, inst = defs.get_implicit_global_asset_job_def(), dg.DagsterInstance.ephemeral()
    fake_litellm.reply("a draft")
    r = job.execute_in_process(instance=inst)
    assert r.success

    def check():
        mod._BUCKET_LOGIN.set(None)
        r = defs.get_job_def("p_pending_approvals_job").execute_in_process(instance=inst)
        return [c.metadata["pending_count"].value for c in r.get_asset_check_evaluations()]

    assert check() == [1]
    pending = [json.loads(v.getvalue()) for p, v in bucket.store.items() if "/pending/" in p]
    assert len(pending) == 1

    def look(name):
        mod._BUCKET_LOGIN.set(None)                                  # a daemon that did something else before
        with dg.build_sensor_context(instance=inst, definitions=defs, sensor_name=name, resources=defs.resources) as ctx:
            return defs.get_sensor_def(name).evaluate_tick(ctx)      # as the daemon does it

    assert not look("p_approval_resume_sensor").run_requests
    assert look("p_pending_approvals_sensor").run_requests
    key = next(p for p in bucket.store if "/pending/" in p).rsplit("/", 1)[-1]
    with fsspec.open(f"s3://calls/approvals/{key}", "w", encoding="utf-8", key="the-key", secret="the-secret") as f:
        json.dump({"approved": True, "approved_by": "me", "fingerprint": pending[0]["fingerprint"]}, f)
    request = look("p_approval_resume_sensor").run_requests[0]
    assert job.execute_in_process(instance=inst, tags=request.tags).success
    assert check() == [0] and not [p for p in bucket.store if "/pending/" in p]


def test_without_it_nothing_is_asked_for(mod):
    comp = mod.AgenticPipelineComponent(asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, outputs={"assets": ["a"]},
                                        steps=[{"id": "a", "op": "llm_call", "model": "gpt-5.4-mini", "prompt_template": "{text}"}])
    assert next(iter(comp.build_defs(None).assets)).required_resource_keys <= {"io_manager"}
