"""Agent memory and checkpoint can keep their data in a database, and sign in to their model, through a connection that is
set up once. Checkpoint's ledger is a real SQLite file; Mem0 and the models are replaced."""
import importlib.util
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent


def _module(name):
    path = next(ROOT.glob(f"*/**/{name}/component.py"))
    spec = importlib.util.spec_from_file_location(f"memory_{name}", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _connection(kind, cls, **attributes):
    """The real connection component's resource."""
    return getattr(_module(f"{kind}_resource"), cls)(resource_key="shared", **attributes).build_defs(None).resources["shared"]


def _remember(monkeypatch, resources, **attributes):
    """Run agent memory; returns the settings that Mem0 was given."""
    module, seen = _module("agent_memory_store"), []
    memory = SimpleNamespace(add=lambda messages, **kw: {"results": [1]})
    monkeypatch.setattr(module, "_build_memory_client", lambda config: seen.append(config) or memory)

    @dg.asset
    def chats():
        return pd.DataFrame({"user_id": ["a"], "role": ["user"], "content": ["hi"]})

    defs = module.AgentMemoryStoreComponent(asset_name="memory", upstream_asset_key="chats", **attributes).build_defs(None)
    result = dg.materialize([chats, *defs.assets], resources={"io_manager": dg.mem_io_manager, **resources}, raise_on_error=False)
    if not result.success:
        failure = next(e for e in result.all_events if e.is_step_failure).step_failure_data.error
        raise RuntimeError((failure.cause or failure).message)
    return seen[0]


def test_memory_signs_in_with_connections(monkeypatch):
    monkeypatch.setenv("PG_PW", "p@ss")
    pg = _module("postgres_resource").PostgresResource(host="h", database="d", username="u", password="p@ss")
    model = _module("litellm_resource").LiteLLMResource(api_key="k", api_base="http://proxy")
    config = _remember(
        monkeypatch, {"db": pg, "model": model}, vector_store_resource_key="db", llm_resource_key="model",
        embedding_resource_key="model", vector_store={"config": {"collection_name": "mine"}}, llm={"config": {"model": "m"}},
    )
    assert config["vector_store"] == {"provider": "pgvector", "config": {"collection_name": "mine", "connection_string": pg.connection_string}}
    assert config["llm"] == {"provider": "openai", "config": {"model": "m", "api_key": "k", "openai_base_url": "http://proxy"}}
    assert config["embedder"] == {"provider": "openai", "config": {"api_key": "k", "openai_base_url": "http://proxy"}}


def test_memory_without_a_connection_is_unchanged(monkeypatch):
    assert _remember(monkeypatch, {}, demo_mode=False) is None
    assert _remember(monkeypatch, {}, demo_mode=False, llm={"provider": "ollama"}) == {"llm": {"provider": "ollama"}}


def test_memory_stays_a_demo_when_asked_to(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(IndexError):  # Mem0 was never set up
        _remember(monkeypatch, {}, demo_mode=True, vector_store_resource_key="db")
    assert (tmp_path / "memory_agent_memory_demo.json").exists()


def test_memory_refuses_a_store_that_does_not_match(monkeypatch):
    pg = _module("postgres_resource").PostgresResource(host="h", database="d", username="u", password="p")
    with pytest.raises(RuntimeError, match="can't be used for the vector store 'qdrant'"):
        _remember(monkeypatch, {"db": pg}, vector_store_resource_key="db", vector_store={"provider": "qdrant"})


ARTIFACT = {"claims": ["Revenue was 10"], "numbers": [], "metric": "revenue"}


def _checkpoint(tmp_path, monkeypatch, **attributes):
    """Checkpoint with its ledger in the database of a connection, one entry in it, and a judge whose calls are recorded."""
    module, calls = _module("checkpoint"), []
    monkeypatch.setenv("LEDGER_DB", f"sqlite:///{(tmp_path / 'ledger.db').as_posix()}")
    db = _connection("sql_url", "SQLUrlResourceComponent", connection_url_env_var="LEDGER_DB")
    monkeypatch.setattr(module, "_verify_all", lambda artifact, **kw: calls.append(kw) or ({}, "sha"))
    defs = module.CheckpointComponent(
        asset_name="answer", upstream_asset_key="agent", gated_asset_key="agent", ledger_resource_key="db", gated_tool_patterns=["query"],
        judge_verifiers=[{"name": "sensible", "criterion": "is it?"}], gate_mode_overrides={"agent": "always_require_artifact"}, **attributes,
    ).build_defs(None)
    return module, defs, calls, db


def test_checkpoint_keeps_its_ledger_in_the_connection(tmp_path, monkeypatch):
    model = _module("litellm_resource").LiteLLMResource(api_key="k", api_base="http://proxy")
    module, defs, calls, db = _checkpoint(tmp_path, monkeypatch, llm_resource_key="model")

    @dg.asset
    def agent():
        return 1

    with dg.instance_for_test() as instance:
        resources = {"db": db, "model": model, "io_manager": dg.mem_io_manager}
        run = dg.materialize([agent], instance=instance, resources=resources).run_id
        url = os.environ["LEDGER_DB"]
        store = module._open_ledger(url)
        store.submit(ARTIFACT, run, {})
        gate = next(iter(defs.asset_checks))
        result = dg.materialize([agent, gate], selection=dg.AssetSelection.checks(gate), instance=instance, resources=resources)
        assert (tmp_path / "ledger.db").exists() and result.get_asset_check_evaluations()
        assert calls[0]["judge_verifiers"][0]["login"] == {"api_key": "k", "api_base": "http://proxy"} and "ledger.db" in calls[0]["ledger"]
        sensor = next(iter(defs.sensors))
        with dg.build_sensor_context(instance=instance, resources={"db": db}, definitions=dg.Definitions(assets=defs.assets, resources=resources)) as context:
            context._instance_ref = instance.get_ref()  # as the scheduler does: lets it ask for partitions it adds in the same tick
            tick = sensor.evaluate_tick(context)
        assert [r.run_key for r in tick.run_requests] == store.list_ids()


def test_the_judge_signs_in_with_the_connection(monkeypatch):
    module, seen = _module("checkpoint"), {}
    message = SimpleNamespace(content='{"score": 0.9, "reasoning": "fine"}')
    answer = SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=None)
    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(completion=lambda **kw: seen.update(kw) or answer))
    spec = {"name": "j", "criterion": "c", "model": "m", "login": {"api_key": "k", "api_base": "http://proxy"}}
    judge = next(f for f in vars(module).values() if callable(f) and {"spec", "ledger"} <= set(getattr(f, "__annotations__", {})))
    assert judge(ARTIFACT, spec)["passed"] and (seen["api_key"], seen["api_base"]) == ("k", "http://proxy")


def test_checkpoint_explains_what_it_needs():
    module = _module("checkpoint")
    settings = dict(asset_name="a", upstream_asset_key="agent", gated_asset_key="agent", gated_tool_patterns=["q"])
    with pytest.raises(ValueError, match="ledger_resource_key"):
        module.CheckpointComponent(**settings).build_defs(None)
    with pytest.raises(ValueError, match="can't use a connection"):
        module.CheckpointComponent(**settings, ledger_resource_key="db", mcp_server_resource_key="tools").build_defs(None)


def test_checkpoint_offers_only_databases_it_can_open():
    schema = json.loads((ROOT / "assets/ai/checkpoint/schema.json").read_text(encoding="utf-8"))["attributes"]
    for name in schema["ledger_resource_key"]["x-dagster-resource-type"]:
        module = next(p for p in ROOT.glob("resources/*/component.py") if f"class {name}Component(".lower() in p.read_text(encoding="utf-8").lower())
        text = module.read_text(encoding="utf-8")
        assert "def get_engine" in text or "def connection_string" in text, name
