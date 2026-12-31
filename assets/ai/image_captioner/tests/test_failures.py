"""A picture that can't be described is left empty and counted; when none can, the step says why instead of passing."""
import dagster as dg
import pandas as pd
import pytest
import sys
import types

from .conftest import load_component_module


def _run(monkeypatch, tmp_path, answer):
    asked = []

    def completion(**kw):
        asked.append(kw["messages"][0]["content"][1]["image_url"]["url"])
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=types.SimpleNamespace(content=answer(len(asked))))])
    fake = types.ModuleType("litellm")
    fake.completion = completion
    monkeypatch.setitem(sys.modules, "litellm", fake)
    for n in ("a.jpg", "b.JPEG", "c.png"):
        (tmp_path / n).write_bytes(b"x")

    @dg.asset
    def src():
        return pd.DataFrame({"img": [str(tmp_path / n) for n in ("a.jpg", "b.JPEG", "c.png")]})
    step = load_component_module().ImageCaptionerComponent(asset_name="out", upstream_asset_key="src", image_path_column="img")
    return dg.materialize([src, step.build_defs(None).assets[0]], resources={"io_manager": dg.InMemoryIOManager()}), asked


def _refuse_from(n):
    def answer(i):
        if i >= n:
            raise RuntimeError("402 your credits are used up")
        return "a mug"
    return answer


def test_a_jpg_is_sent_as_a_type_every_model_takes(monkeypatch, tmp_path):
    _, asked = _run(monkeypatch, tmp_path, lambda i: "a mug")
    assert [a.split(";")[0] for a in asked] == ["data:image/jpeg", "data:image/jpeg", "data:image/png"]


def test_some_failures_are_counted(monkeypatch, tmp_path):
    res, _ = _run(monkeypatch, tmp_path, _refuse_from(2))
    assert res.output_for_node("out")["caption"].fillna("").tolist() == ["a mug", "", ""]
    assert res.asset_materializations_for_node("out")[0].metadata["images_failed"].value == 2


def test_nothing_described_stops_the_step(monkeypatch, tmp_path):
    with pytest.raises(RuntimeError, match="No image could be described.*credits are used up"):
        _run(monkeypatch, tmp_path, _refuse_from(1))
