"""Sibling discovery must not build this component again from inside its own build.

`context.build_defs(parent)` included the sensor's own folder, recursed until RecursionError, and the
sensor then failed with "monitored_selection ... matched no assets". The helper builds each sibling
except its own folder; a broken sibling is skipped instead of hiding the others."""
import importlib.util
import pathlib

import dagster as dg


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("atjts_component", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Ctx:
    def __init__(self, path):
        self.path = path
        self.built = []

    def build_defs(self, p):
        p = pathlib.Path(p)
        self.built.append(p.name)
        if p.name == "broken":
            raise RuntimeError("boom")

        @dg.asset(name=f"{p.name}_asset")
        def _a():
            return 1

        return dg.Definitions(assets=[_a])


def test_builds_siblings_but_not_itself(tmp_path):
    mod = _load()
    for d in ("my_sensor", "pipeline", "broken", "_private"):
        (tmp_path / d).mkdir()
    (tmp_path / "defs.yaml").write_text("type: x\n", encoding="utf-8")
    ctx = _Ctx(tmp_path / "my_sensor")
    keys, defs = mod._discover_sibling_assets(ctx)
    assert "my_sensor" not in ctx.built and "_private" not in ctx.built and "defs.yaml" not in ctx.built
    assert keys == ["pipeline_asset"]
