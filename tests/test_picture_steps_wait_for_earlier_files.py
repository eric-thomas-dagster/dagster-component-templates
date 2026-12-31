"""A step that pays for each thing it makes can wait for the one that brings back what was made before (`deps`)."""
import importlib.util
from pathlib import Path

import dagster as dg
import pytest

AI = Path(__file__).parent.parent / "assets" / "ai"


@pytest.mark.parametrize("name", ["gemini_image_generation", "veo_video_generation", "gemini_music_generation"])
def test_it_waits(name):
    spec = importlib.util.spec_from_file_location(name, AI / name / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    cls = next(c for n, c in vars(m).items() if n.endswith("Component") and isinstance(c, type) and c.__module__ == m.__name__)
    needs = {"asset_name": "made", "upstream_asset_key": "ideas", "output_dir": "out", "prompt_template": "{idea}"}
    for more, want in (({}, {"ideas"}), ({"deps": ["earlier"]}, {"ideas", "earlier"})):
        made = next(iter(cls(**needs, **more).build_defs(None).assets))
        assert {k.to_user_string() for k in made.asset_deps[dg.AssetKey("made")]} == want
