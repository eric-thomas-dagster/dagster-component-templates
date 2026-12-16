"""`join_on` alias for `on` (a bare YAML `on:` key parses as boolean true)."""
import pytest
import yaml

from .conftest import load_component_module

mod = load_component_module()
BASE = "asset_name: j\nleft_asset_key: a\nright_asset_key: b\n"


def test_join_on_alias_sets_on():
    c = mod.DataframeJoin.resolve_from_yaml(BASE + "join_on: [id, x]\n")
    assert c.on == ["id", "x"]


def test_join_on_scalar():
    c = mod.DataframeJoin.resolve_from_yaml(BASE + "join_on: id\n")
    assert c.on == ["id"]


def test_quoted_on_unchanged():
    c = mod.DataframeJoin.resolve_from_yaml(BASE + "'on': id\n")
    assert c.on == ["id"] and c.join_on is None


def test_conflicting_on_and_join_on():
    with pytest.raises(Exception, match="join_on"):
        mod.DataframeJoin.resolve_from_yaml(BASE + "'on': id\njoin_on: other\n")


def test_bare_on_is_yaml_true():
    # documents why the alias exists
    assert True in yaml.safe_load("on: id")
