"""Server spec construction, env_from resolution."""
import os
import pathlib
import re

import pytest  # noqa: F401

def test_read_only_env(mod):
    r = mod.AwsApiMcpServerComponent(uvx_command="uvx", profile="audit").build_defs(None).resources["aws_mcp"]
    assert r.command == ["uvx", "awslabs.aws-api-mcp-server@latest"]
    assert r.env == {"AWS_REGION": "us-east-1", "READ_OPERATIONS_ONLY": "true", "AWS_API_MCP_PROFILE_NAME": "audit"}


def test_instructions_and_extra_env(mod, monkeypatch):
    c = mod.AwsApiMcpServerComponent(instructions="be careful", env={"A": "1"}, env_from={"B": "SRC_B"})
    r = c.build_defs(None).resources['aws_mcp']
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
