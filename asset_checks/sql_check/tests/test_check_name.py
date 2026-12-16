"""check_name lets two sql_check instances sit on one asset; without it the name stays 'sql_check'."""
import dagster as dg

from .conftest import load_component_module

SqlCheckComponent = load_component_module().SqlCheckComponent


def _defs(**kw):
    comp = SqlCheckComponent(asset_key="orders", sql="select 1", connection_string_env_var="DB_URL", **kw)
    return comp.build_defs(None)


def _names(defs):
    return {k.name for c in defs.asset_checks for k in c.check_keys}


def test_default_name_unchanged():
    assert _names(_defs()) == {"sql_check"}


def test_two_named_checks_on_one_asset_load_together():
    a, b = _defs(check_name="no_nulls"), _defs(check_name="row_count")

    @dg.asset
    def orders():
        return 1

    defs = dg.Definitions(assets=[orders], asset_checks=[*a.asset_checks, *b.asset_checks])
    defs.resolve_asset_graph()  # raises on duplicate check keys
    assert _names(a) | _names(b) == {"no_nulls", "row_count"}
