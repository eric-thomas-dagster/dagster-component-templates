"""Pictures made and edited with Gemini, against a fake google-genai client built on the real google.genai.types."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

genai = pytest.importorskip("google.genai")
import dagster as dg  # noqa: E402

PATH = Path(__file__).resolve().parents[1] / "assets" / "ai" / "gemini_image_generation" / "component.py"
spec = importlib.util.spec_from_file_location("gemini_image_generation_under_test", PATH)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

JPEG = b"\xff\xd8\xffphoto"


@pytest.fixture
def calls(monkeypatch):
    made = []

    def generate(**kw):
        made.append(kw)
        if "refuse" in kw["contents"][0]:
            return SimpleNamespace(candidates=[])
        part = SimpleNamespace(inline_data=SimpleNamespace(data=b"\x89PNG made"))
        return SimpleNamespace(candidates=[SimpleNamespace(content=SimpleNamespace(parts=[part]))])

    monkeypatch.setattr(genai, "Client", lambda **kw: SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
    monkeypatch.setenv("GEMINI_API_KEY", "x")
    return made


def run(rows, tmp_path, ok=True, **kw):
    @dg.asset
    def photos():
        return pd.DataFrame(rows)

    settings = {"asset_name": "pictures", "upstream_asset_key": "photos", "prompt_template": "{do}", "input_image_column": "file",
                "output_dir": str(tmp_path / "out"), "output_filename_template": "{name}.png", "rate_limit_delay": 0, "max_retries": 0, **kw}
    result = dg.materialize([photos, *mod.GeminiImageGenerationComponent(**settings).build_defs(None).assets], raise_on_error=False)
    assert result.success is ok
    return result.output_for_node("pictures") if ok else result


def test_edits_each_photo_in_the_shape_asked_for(calls, tmp_path):
    (tmp_path / "a.png").write_bytes(JPEG)
    out = run([{"file": str(tmp_path / "a.png"), "do": "On a beach", "name": 'mug: "red"'},
               {"file": str(tmp_path / "gone.png"), "do": "On a beach", "name": "gone"}], tmp_path, aspect_ratio="4:3")
    # A photo that isn't there is not paid for, and not made up.
    assert len(calls) == 1 and "source image not found" in out["generated_image_path_error"][1] and pd.isna(out["generated_image_path"][1])
    assert Path(out["generated_image_path"][0]).read_bytes() == b"\x89PNG made" and Path(out["generated_image_path"][0]).name == "mug_ _red_.png"
    assert calls[0]["contents"][1].inline_data.mime_type == "image/jpeg"
    assert calls[0]["config"].image_config.aspect_ratio == "4:3" and calls[0]["model"] == "gemini-nano-banana-2.1"


def test_made_pictures_are_kept(calls, tmp_path):
    rows = [{"do": "A red mug", "name": "mug"}]
    run(rows, tmp_path, input_image_column=None, skip_existing=True)
    out = run(rows, tmp_path, input_image_column=None, skip_existing=True)
    assert len(calls) == 1 and Path(out["generated_image_path"][0]).is_file()
    run(rows, tmp_path, input_image_column=None)
    assert len(calls) == 2 and calls[0]["config"].image_config is None


def test_retired_models_are_replaced_and_no_picture_at_all_fails(calls, tmp_path):
    run([{"do": "A red mug", "name": "mug"}], tmp_path, input_image_column=None, image_model="gemini-2.5-flash-image-preview")
    assert calls[0]["model"] == "gemini-nano-banana-2.1"
    failed = run([{"do": "refuse", "name": "x"}], tmp_path, ok=False, input_image_column=None)
    assert "No picture could be made" in failed.failure_data_for_node("pictures").error.cause.message
