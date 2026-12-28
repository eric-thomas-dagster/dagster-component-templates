"""`kinds`, `owners` and `asset_tags` reach the asset (they used to be accepted and ignored)."""
import importlib.util
import pathlib

import dagster as dg

_spec = importlib.util.spec_from_file_location("sql_to_db_catalog", pathlib.Path(__file__).resolve().parents[1] / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


def _spec_for(**attrs):
    c = mod.SQLToDatabaseAssetComponent(asset_name="a", source_url_env_var="S", destination_url_env_var="D",
                                        source_table="t", destination_table="u", **attrs)
    return next(iter(c.build_defs(None).get_assets_def(dg.AssetKey("a")).specs))


def test_kinds_owners_and_tags_are_set():
    s = _spec_for(kinds=["sqlserver", "ssis"], owners=["team:dw"], asset_tags={"tier": "gold"})
    assert (s.kinds, list(s.owners), s.tags["tier"]) == ({"sqlserver", "ssis"}, ["team:dw"], "gold")


def test_defaults_are_unchanged():
    s = _spec_for()
    assert (s.kinds, list(s.owners)) == ({"sql"}, [])
