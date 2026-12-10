"""Server spec construction, env_from resolution."""
import os
import pathlib
import re

import pytest  # noqa: F401

def test_prebuilt_postgres(mod):
    r = mod.McpToolboxServerComponent(npx_command="npx", prebuilt_toolset="data").build_defs(None).resources["db_toolbox"]
    assert r.command == ["npx", "-y", "@toolbox-sdk/server@latest", "--prebuilt=postgres/data", "--stdio"]


def test_tools_file_and_env_from(mod, monkeypatch):
    r = mod.McpToolboxServerComponent(tools_file="tools.yaml", npx_command="npx", env_from={"POSTGRES_PASSWORD": "PG_PW"}).build_defs(None).resources["db_toolbox"]
    assert "--tools-file=tools.yaml" in r.command and not any(a.startswith("--prebuilt") for a in r.command)
    monkeypatch.setenv("PG_PW", "s3cret")
    assert r.model_dump()["env"] == {"POSTGRES_PASSWORD": "s3cret"}


def test_instructions_and_extra_env(mod, monkeypatch):
    c = mod.McpToolboxServerComponent(instructions="be careful", env={"A": "1"}, env_from={"B": "SRC_B"})
    r = c.build_defs(None).resources['db_toolbox']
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
