"""What an agent remembers stays with the person it is about, and can be seen and deleted."""
import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import dagster as dg
import pytest

COMPONENT = Path(__file__).resolve().parents[1] / "component.py"


@pytest.fixture
def tools(mod, tmp_path):
    return lambda person="U1", source="slack/user", **k: mod.AgentMemoryTools(storage_uri=str(tmp_path / "memory"), person=person, source=source, **k)


def _facts(t):
    return [f["fact"] for f in t.call("recall")["facts"]]


def test_each_person_has_their_own(tools, tmp_path):
    tools("U1").call("remember", {"fact": "Is called  Ada"})
    tools("U2").call("remember", {"fact": "Is called Ben"})
    assert _facts(tools("U1")) == ["Is called Ada"] and _facts(tools("U2")) == ["Is called Ben"]
    assert (tmp_path / "memory/.gitignore").read_text(encoding="utf-8") == "*\n"
    # The same id from another place is somebody else.
    assert _facts(tools("U1", "teams/user")) == []
    # And one can't delete another's.
    ben = tools("U2").call("recall")["facts"][0]["id"]
    assert "no fact" in tools("U1").call("forget", {"fact_id": ben})["error"] and _facts(tools("U2"))


def test_no_tool_lets_the_model_name_a_person(tools):
    assert "bad arguments" in tools().call("recall", {"person": "U2"})["error"]
    assert "bad arguments" in tools().call("remember", {"fact": "x", "person": "U2"})["error"]


def test_nobody_known_means_nothing_kept(tools, tmp_path):
    t = tools(None)
    assert t.call("recall")["facts"] == [] and "doesn't say who" in t.call("recall")["note"]
    assert t.call("remember", {"fact": "Likes tea"})["kept"] is False and not (tmp_path / "memory").exists()


def test_a_fact_can_change_and_go(tools, tmp_path):
    t = tools()
    first = t.call("remember", {"fact": "Lives in Oslo"})
    assert t.call("remember", {"fact": "Lives in Rome", "replaces": first["id"]})["id"] == first["id"]
    t.call("remember", {"fact": "lives in rome"})  # said again: kept once
    assert _facts(t) == ["lives in rome"]
    assert "no fact" in t.call("remember", {"fact": "x", "replaces": "nope"})["error"]
    assert t.call("forget", {"fact_id": first["id"]})["forgotten"] and _facts(t) == []
    assert not list((tmp_path / "memory").glob("*.json"))


def test_limits(tools):
    t = tools(max_facts=2, max_fact_chars=20)
    assert "over 20" in t.call("remember", {"fact": "a" * 21})["error"] and "say what" in t.call("remember", {"fact": " "})["error"]
    a = t.call("remember", {"fact": "one"})
    t.call("remember", {"fact": "two"})
    assert "kept already" in t.call("remember", {"fact": "three"})["error"]
    assert t.call("remember", {"fact": "three", "replaces": a["id"]})["kept"] and len(_facts(t)) == 2
    assert "not allowed" in tools(allow=["recall"]).call("remember", {"fact": "x"})["error"]


@pytest.mark.parametrize("secret", ["Card 4111 1111 1111 1111", "Key sk-abcdefghijklmnop", "AKIAABCDEFGHIJKLMNOP", "Token ghp_abcdefghijklmnop"])
def test_no_secrets(tools, secret):
    assert "never kept" in tools().call("remember", {"fact": secret})["error"] and _facts(tools()) == []


def test_ordinary_numbers_are_fine(tools):
    assert tools().call("remember", {"fact": "Order 100234, phone +47 22 33 44 55, since 2024-05-01"})["kept"]


def test_old_facts_go(mod, tools, monkeypatch, tmp_path):
    tools().call("remember", {"fact": "Old"})
    now = mod.time.time()
    monkeypatch.setattr(mod.time, "time", lambda: now + 3 * 86400)
    tools("U2").call("remember", {"fact": "New"})
    assert _facts(tools(keep_days=2)) == [] and _facts(tools()) == ["Old"]
    store = mod.MemoryStore(str(tmp_path / "memory"), keep_days=2)
    assert store.drop_old() == 1 and _facts(tools()) == [] and len(store.people()) == 1


def test_many_at_once_lose_nothing(mod, tools):
    import threading
    ts = [threading.Thread(target=lambda i=i: tools().call("remember", {"fact": f"fact {i}"})) for i in range(12)]
    [t.start() for t in ts], [t.join() for t in ts]
    assert len(_facts(tools())) == 12


def test_another_kind_of_storage(mod):
    t = mod.AgentMemoryTools(storage_uri="memory://agent_memory_test", person="U1")
    kept = t.call("remember", {"fact": "Likes tea"})
    assert _facts(t) == ["Likes tea"] and t.store.people()[0]["person"] == "U1"
    assert t.call("forget", {"fact_id": kept["id"]})["forgotten"] and t.store.people() == []


def test_who_it_is(mod):
    tags = ["slack/user", "teams/user"]
    assert mod._who(["{tag.slack/user}", "T9"], tags, "me") == ("T9", "teams/user")
    assert mod._who(["{tag.slack/user}", None], tags, "me") == ("me", "person") and mod._who([" ", None], tags, None) == (None, "person")
    # What a tag holds is never read as a path.
    assert "/" not in mod.MemoryStore.key("../../etc/passwd", "slack/user")


def _defs(mod, tmp_path, **more):
    return mod.AgentMemoryToolsComponent(storage_uri=str(tmp_path / "memory"), asset_name="agent_memory", **more).build_defs(None)


def test_the_asset_counts_and_forgets_but_never_shows(mod, tools, tmp_path):
    tools("U1").call("remember", {"fact": "Is called Ada"})
    tools("U2").call("remember", {"fact": "Is called Ben"})
    asset = list(_defs(mod, tmp_path).assets)[0]
    done = dg.materialize([asset])
    shown = done.asset_materializations_for_node("agent_memory")[0].metadata
    assert shown["people"].value == 2 and shown["facts"].value == 2 and "Ada" not in str(shown)
    run = lambda who: dg.materialize([asset], run_config={"ops": {"agent_memory": {"config": {"forget_person": who}}}}, raise_on_error=False)
    assert run("U1").asset_materializations_for_node("agent_memory")[0].metadata["facts_deleted"].value == 1
    assert _facts(tools("U1")) == [] and _facts(tools("U2")) == ["Is called Ben"]
    assert not run("U1").success


def test_the_resource_knows_the_run(mod, tools, tmp_path):
    tools("U1").call("remember", {"fact": "Is called Ada"})
    seen = {}

    @dg.asset(required_resource_keys={"agent_memory_tools"})
    def ask(context):
        seen.update(context.resources.agent_memory_tools.call("recall"))

    dg.materialize([ask], resources=_defs(mod, tmp_path).resources, tags={"slack/user": "U1"})
    assert seen["facts"][0]["fact"] == "Is called Ada"


def test_settings_that_cannot_work(mod):
    with pytest.raises(ValueError, match="unknown tool"):
        mod.AgentMemoryToolsComponent(allow=["read_all"])
    with pytest.raises(ValueError, match="person_tags or person"):
        mod.AgentMemoryToolsComponent(person_tags=[])
    assert mod.AgentMemoryToolsComponent(person_tags="a, b").person_tags == ["a", "b"]


def _env(tmp_path, **more):
    return {**os.environ, "AGENT_MEMORY_SETTINGS": json.dumps({"storage_uri": str(tmp_path / "memory"), "person": None, "person_tags": ["slack/user"]}), **more}


def test_the_command_line(tools, tmp_path):
    kept = tools("U1").call("remember", {"fact": "Is called Ådne"})
    tools("U1").call("remember", {"fact": "Likes tea"})
    cli = lambda *a: json.loads(subprocess.run([sys.executable, str(COMPONENT), *a], env=_env(tmp_path), capture_output=True, text=True, encoding="utf-8", check=True).stdout)
    [person] = cli("people")
    assert person["person"] == "U1" and person["from"] == "slack/user" and person["facts"][0]["fact"] == "Is called Ådne"
    assert cli("forget", person["key"], kept["id"]) == {"deleted": 1} and cli("forget", person["key"]) == {"deleted": 1} and cli("people") == []


def test_the_real_server(tools, tmp_path):
    pytest.importorskip("mcp")
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    tools("U2").call("remember", {"fact": "Is called Ben"})

    async def go():
        server = StdioServerParameters(command=sys.executable, args=[str(COMPONENT)], env=_env(tmp_path, AGENT_MEMORY_TAG_0="U1"))
        async with stdio_client(server) as (r, w), ClientSession(r, w) as s:
            await s.initialize()
            names = [t.name for t in (await s.list_tools()).tools]
            await s.call_tool("remember", {"fact": "Is called Ada"})
            return names, (await s.call_tool("recall", {})).content[0].text

    names, text = asyncio.run(go())
    assert names == ["recall", "remember", "forget"] and "Ada" in text and "Ben" not in text
