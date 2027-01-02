"""Google components open without a key, sign in when they run, and share one sign-in helper."""
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
BEGIN, END = "# BEGIN google sign-in", "# END google sign-in"
COMPONENTS = sorted(p for p in ROOT.glob("*/**/component.py") if BEGIN in p.read_text(encoding="utf-8"))
ASKS_GOOGLE_WHILE_OPENING = {"dataform_repository_resource"}


def _block(path):
    text = path.read_text(encoding="utf-8")
    return text[text.index(BEGIN):text.index(END)]


@pytest.fixture(autouse=True)
def not_signed_in(monkeypatch, tmp_path):
    """Never this computer's own Google sign-in."""
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("CLOUDSDK_CONFIG", str(tmp_path / "gcloud"))
    monkeypatch.setenv("NO_GCE_CHECK", "true")


@pytest.fixture
def helper():
    made = {}
    exec(_block(COMPONENTS[0]), made)
    return SimpleNamespace(key=made["_google_key"], sign_in=made["_google_credentials"])


class Step(SimpleNamespace):
    model_fields = {"project_id": None}

    def __init__(self, **settings):
        super().__init__(**{"credentials": None, "credentials_path": None, "project_id": None, **settings})


def test_copies_are_identical():
    assert len(COMPONENTS) >= 33
    assert {_block(p) for p in COMPONENTS} == {_block(COMPONENTS[0])}


def test_no_component_needs_the_key_to_open():
    left = [str(p.relative_to(ROOT)) for p in COMPONENTS if "or set GOOGLE_APPLICATION_CREDENTIALS.\")" in p.read_text(encoding="utf-8")]
    assert not left


@pytest.mark.parametrize("path", [p for p in COMPONENTS if p.parent.name not in ASKS_GOOGLE_WHILE_OPENING], ids=lambda p: p.parent.name)
def test_opens_without_a_key(path):
    spec = importlib.util.spec_from_file_location(f"google_{path.parent.name}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    doc = next(d for d in yaml.safe_load_all((path.parent / "example.yaml").read_text(encoding="utf-8")) if d and "attributes" in d)
    settings = {k: v for k, v in doc["attributes"].items() if k not in ("credentials", "credentials_path", "resource_key")}
    try:
        getattr(mod, doc["type"].rsplit(".", 1)[-1])(**settings).build_defs(None)
    except ImportError as e:  # a resource made from a package that isn't installed here
        pytest.skip(str(e))


def test_the_key_is_read_from_settings_or_file(helper, tmp_path, monkeypatch):
    assert helper.key(Step()) == {}
    assert helper.key(Step(credentials={"project_id": "a"})) == {"project_id": "a"}
    file = tmp_path / "key.json"
    file.write_text(json.dumps({"project_id": "b"}), encoding="utf-8")
    assert helper.key(Step(credentials_path=str(file))) == {"project_id": "b"}
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(file))
    assert helper.key(Step()) == {"project_id": "b"}
    assert helper.key(Step(credentials_path=str(tmp_path / "gone.json"))) == {}


def test_a_missing_key_file_is_named(helper):
    with pytest.raises(ValueError, match="gone.json"):
        helper.sign_in(Step(credentials_path="gone.json", project_id="p"), {})


def test_without_a_key_the_computer_signs_in(helper, monkeypatch):
    auth = pytest.importorskip("google.auth")
    asked = []
    monkeypatch.setattr(auth, "default", lambda **kw: asked.append(kw) or ("me", "my-project"))
    assert helper.sign_in(Step(project_id="p"), {}, ["scope"]) == "me"
    assert asked == [{"scopes": ["scope"]}]
    with pytest.raises(ValueError, match="my-project"):
        helper.sign_in(Step(), {})


def test_nobody_signed_in_says_what_to_do(helper, monkeypatch):
    auth = pytest.importorskip("google.auth")
    from google.auth.exceptions import DefaultCredentialsError

    def nobody(**_):
        raise DefaultCredentialsError("no")

    monkeypatch.setattr(auth, "default", nobody)
    with pytest.raises(ValueError, match="Not signed in to Google"):
        helper.sign_in(Step(project_id="p"), {})


def test_keys_that_gcloud_writes_work(helper, monkeypatch):
    auth = pytest.importorskip("google.auth")
    monkeypatch.setattr(auth, "load_credentials_from_dict", lambda key, **kw: (key["type"], None))
    assert helper.sign_in(Step(project_id="p"), {"type": "authorized_user"}) == "authorized_user"
