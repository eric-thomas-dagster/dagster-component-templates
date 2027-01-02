"""A project made with an older version of the library loads with this one: what was released stays accepted.

settings_history.json has every setting of every component since 0.10.226. Renaming one? Keep the old name as well (a field that is
still read, with "ui:hidden" in its json_schema_extra), and leave it out of schema.json so that nobody starts using it.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import settings_history  # noqa: E402

HISTORY = json.loads((ROOT / "settings_history.json").read_text(encoding="utf-8"))["components"]
NOW, REQUIRED = settings_history.now()
FOLDERS = {c["id"]: ROOT / c["path"] for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"] if (ROOT / c["path"]).is_dir()}


def test_every_component_that_was_released_is_still_there():
    assert sorted(set(HISTORY) - set(FOLDERS)) == [], "Projects that use these would stop loading. Deprecate one instead of removing it."


def test_every_setting_that_was_released_is_still_accepted():
    gone = [f"{c}.{s} (since {since or was.get('since') or 'the start'})" for c, was in HISTORY.items() for s, since in was["settings"].items() if s not in NOW.get(c, [])]
    assert gone == [], "Projects that use these would stop loading. Keep reading the old name."


def test_nothing_became_required():
    more = [f"{c}.{s}" for c, was in HISTORY.items() for s in REQUIRED.get(c) or [] if s not in was["required"]]
    assert more == [], "Projects made before these were asked for don't have them. Give them a default."


def test_every_setting_has_its_version():
    missing = [f"{c}.{s}" for c, settings in NOW.items() for s in settings if s not in (HISTORY.get(c) or {"settings": {}})["settings"]]
    assert missing == [], "Run `python tools/settings_history.py` and commit settings_history.json."


def test_new_settings_get_the_next_version_and_old_ones_stay():
    first = settings_history.added({}, {"a": ["x"], "b": ["y"]}, {"a": ["x"]}, "1.0.0")
    then = settings_history.added(first, {"a": ["z"], "c": ["q"]}, {"a": ["z"], "c": ["q"]}, "1.0.1")["components"]
    assert then["a"] == {"required": [], "settings": {"x": None, "z": "1.0.1"}}   # x is kept though it's gone; z isn't taken as having been required
    assert then["b"]["settings"] == {"y": None}
    assert then["c"] == {"since": "1.0.1", "required": ["q"], "settings": {"q": None}}
    again = settings_history.added({"since_the_start": "1.0.0", "components": then}, {"a": ["x", "z"]}, {"a": ["x"]}, "1.0.5")["components"]
    assert again["a"] == {"required": [], "settings": {"x": None, "z": "1.0.1"}}


def test_a_setting_counts_by_the_name_projects_write():
    read = settings_history.declared("""
class AThingComponent(Component):
    model_config = {}
    kinds: ClassVar[list] = []
    needed: str
    also: str = Field(..., description="x")
    plain: int = 3
    model_id: str = Field(alias="model")
    made: list = Field(default_factory=list)
    either: str = Field(validation_alias=AliasChoices("new", "old"))
""")
    assert read == {"needed": True, "also": True, "plain": False, "model": True, "made": False, "new": True}
