"""Components that resolve a rule (`group:shop`) against the assets around them, side by side in one project: they build each
other, and must neither go round in circles nor lose the assets in between."""
import importlib.util
import logging
import sys
import textwrap
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def project(tmp_path, monkeypatch):
    package = tmp_path / "neighbours_pkg"
    (package / "defs" / "orders").mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "defs" / "__init__.py").write_text("", encoding="utf-8")
    source = (ROOT / "sensors/event_automation/component.py").read_text(encoding="utf-8")
    (package / "automation.py").write_text(source, encoding="utf-8")
    (package / "defs" / "orders" / "assets.py").write_text(
        "import dagster as dg\n\n@dg.asset(group_name='shop')\ndef orders(): ...\n\n@dg.asset(group_name='shop')\ndef returns(): ...\n", encoding="utf-8")
    for name in ("a_first", "b_second", "z_third"):
        (package / "defs" / name).mkdir()
        (package / "defs" / name / "defs.yaml").write_text(textwrap.dedent(f"""\
            type: neighbours_pkg.automation.EventAutomationComponent
            attributes:
              name: {name}
              when:
                - {{type: asset_materialized, asset_keys: "group:shop"}}
              then:
                - {{type: webhook, url: "http://localhost/x"}}
            """), encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    yield package
    for name in [m for m in sys.modules if m.startswith("neighbours_pkg")]:
        del sys.modules[name]


def test_neighbours_see_every_asset_and_nothing_is_skipped(project, caplog):
    import neighbours_pkg.defs

    with caplog.at_level(logging.WARNING):
        defs = dg.components.load_defs(neighbours_pkg.defs, project_root=project.parent)
    assert "Skipping sibling" not in caplog.text
    watched = {s.name.split("__")[0]: {k.to_user_string() for k in s.asset_keys} if hasattr(s, "asset_keys") else None for s in defs.sensors}
    assert set(watched) == {"a_first", "b_second", "z_third"}
    for sensor in defs.sensors:
        seen = {k.to_user_string() for k in sensor._monitored_asset_keys} if hasattr(sensor, "_monitored_asset_keys") else None
        assert seen in (None, {"orders", "returns"}), sensor.name


def test_every_copy_of_the_block_is_identical():
    blocks = set()
    for path in [*ROOT.glob("sensors/*/component.py"), *ROOT.glob("asset_checks/*/component.py")]:
        text = path.read_text(encoding="utf-8")
        if "# BEGIN sibling defs" in text:
            blocks.add(text[text.index("# BEGIN sibling defs"):text.index("# END sibling defs")])
    assert len(blocks) == 1
