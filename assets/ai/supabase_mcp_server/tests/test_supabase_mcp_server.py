"""Server spec construction, env_from resolution."""
import os
import pathlib
import re

import pytest  # noqa: F401

def test_read_only_project_scoped(mod, monkeypatch):
    r = mod.SupabaseMcpServerComponent(project_ref="ref1", features=["database", "docs"], npx_command="npx").build_defs(None).resources["supabase_mcp"]
    assert r.command == ["npx", "-y", "@supabase/mcp-server-supabase@latest", "--project-ref=ref1", "--read-only", "--features=database,docs"]
    monkeypatch.setenv("SUPABASE_ACCESS_TOKEN", "sbp_x")
    assert r.model_dump()["env"]["SUPABASE_ACCESS_TOKEN"] == "sbp_x"


def test_validation(mod):
    with pytest.raises(Exception, match="unknown features"):
        mod.SupabaseMcpServerComponent(features=["root"])
    with pytest.raises(Exception, match="account"):
        mod.SupabaseMcpServerComponent(project_ref="r", features=["account"])


def test_instructions_and_extra_env(mod, monkeypatch):
    c = mod.SupabaseMcpServerComponent(instructions="be careful", env={"A": "1"}, env_from={"B": "SRC_B"})
    r = c.build_defs(None).resources['supabase_mcp']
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
