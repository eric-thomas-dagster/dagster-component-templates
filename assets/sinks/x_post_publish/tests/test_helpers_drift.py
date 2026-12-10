"""The social-post input helpers are inlined in x_post_publish and linkedin_post_publish; keep the copies identical."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _block(name):
    src = (ROOT / name / "component.py").read_text(encoding="utf-8")
    return src[src.index("# BEGIN social-post input helpers"):src.index("# END social-post input helpers")]


def test_inlined_helpers_identical():
    assert _block("x_post_publish") == _block("linkedin_post_publish")
