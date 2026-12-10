"""Server spec construction, env_from resolution."""
import os
import pathlib
import re

import pytest  # noqa: F401

def test_gateway_command(mod):
    r = mod.DockerMcpGatewayComponent(servers=["duckduckgo", "fetch"], docker_command="docker").build_defs(None).resources["docker_mcp"]
    assert r.command == ["docker", "mcp", "gateway", "run", "--servers=duckduckgo,fetch"]


def test_instructions_and_extra_env(mod, monkeypatch):
    c = mod.DockerMcpGatewayComponent(instructions="be careful", env={"A": "1"}, env_from={"B": "SRC_B"})
    r = c.build_defs(None).resources['docker_mcp']
    assert r.instructions == "be careful"
    monkeypatch.setenv("SRC_B", "2")
    dumped = r.model_dump()
    if dumped["type"] == "stdio":
        assert dumped["env"]["A"] == "1" and dumped["env"]["B"] == "2"
    assert "env_from" not in dumped


def test_wrapper_block_matches_the_other_copies():
    here = pathlib.Path(__file__).resolve().parents[1] / "component.py"
    block = re.compile(r"# BEGIN mcp server wrapper.*?# END mcp server wrapper", re.S)
    mine = block.search(here.read_text(encoding="utf-8")).group(0)
    for other in here.parents[1].glob("*/component.py"):
        text = other.read_text(encoding="utf-8")
        if "# BEGIN mcp server wrapper" in text:
            assert block.search(text).group(0) == mine, f"wrapper block drifted in {other.parent.name}"
