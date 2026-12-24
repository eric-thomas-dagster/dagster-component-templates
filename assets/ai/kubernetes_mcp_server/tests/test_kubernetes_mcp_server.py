"""Server spec construction, env_from resolution."""
import json
import os
import pathlib
import re

import pytest  # noqa: F401


def settings(resource):
    """What the settings file the server is started with says."""
    lines = pathlib.Path(resource.command[resource.command.index("--config") + 1]).read_text(encoding="utf-8").splitlines()
    return {k: json.loads(v) for k, v in (line.split(" = ", 1) for line in lines)}


def test_read_only_default(mod):
    r = mod.KubernetesMcpServerComponent(npx_command="npx").build_defs(None).resources["kubernetes_mcp"]
    assert r.command[:4] == ["npx", "-y", "kubernetes-mcp-server@latest", "--config"]
    assert settings(r) == {"read_only": True}
    r = mod.KubernetesMcpServerComponent(npx_command="npx", read_only=False, disable_destructive=True, kubeconfig="/k").build_defs(None).resources["kubernetes_mcp"]
    assert settings(r) == {"disable_destructive": True, "kubeconfig": os.path.abspath("/k")}
    r = mod.KubernetesMcpServerComponent(npx_command="npx", read_only=False, extra_args="--x").build_defs(None).resources["kubernetes_mcp"]
    assert r.command == ["npx", "-y", "kubernetes-mcp-server@latest", "--x"]


def test_settings_file_is_rewritten_when_changed_or_gone(mod):
    make = lambda: mod.KubernetesMcpServerComponent(toolsets="core, helm", kubeconfig='/a "b"').build_defs(None).resources["kubernetes_mcp"]  # noqa: E731
    first = make()
    pathlib.Path(first.command[4]).write_text("read_only = false", encoding="utf-8")
    assert make().command == first.command and settings(first)["read_only"] is True
    os.unlink(first.command[4])
    make()
    assert settings(first)["toolsets"] == ["core", "helm"] and settings(first)["kubeconfig"].endswith('"b"')


def test_instructions_and_extra_env(mod, monkeypatch):
    c = mod.KubernetesMcpServerComponent(instructions="be careful", env={"A": "1"}, env_from={"B": "SRC_B"})
    r = c.build_defs(None).resources['kubernetes_mcp']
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
