"""`table_modeling: external` / `view_modeling: external` only declare the table or view: nothing is polled or run."""
import importlib.util
import json
import pathlib

import pytest
from dagster import AssetKey

_spec = importlib.util.spec_from_file_location(
    "snowflake_workspace_component", pathlib.Path(__file__).resolve().parent.parent / "component.py"
)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


def _defs(tmp_path, **attrs):
    from dagster_snowflake import SnowflakeResource

    component = mod.SnowflakeWorkspaceComponent(
        workspace=SnowflakeResource(
            account="fake-account", user="fake-user", password="fake-password",
            warehouse="fake-wh", database="FAKE_DB", schema="FAKE_SCHEMA",
        ),
        import_tasks=False, import_snowpipes=False, import_dynamic_tables=False,
        import_tables=True, import_views=True, **attrs,
    )
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"tables": [
        {"TABLE_NAME": "ORDERS", "TABLE_TYPE": "BASE TABLE", "COMMENT": "Every order"},
        {"TABLE_NAME": "BIG_ORDERS", "TABLE_TYPE": "VIEW"},
    ]}), encoding="utf-8")
    return component.build_defs_from_state(None, state)


def _nodes(defs):
    return defs.resolve_asset_graph()


def test_external_tables_and_views_are_only_declared(tmp_path):
    graph = _nodes(_defs(tmp_path, table_modeling="external", view_modeling="external"))
    keys = graph.get_all_asset_keys()
    assert len(keys) == 2
    for key in keys:
        node = graph.get(key)
        assert node.is_external and not node.is_observable and not node.is_materializable


@pytest.mark.parametrize("override", [{"key": "warehouse/orders"}, {"key": "warehouse/orders", "deps": ["loader"]}])
def test_external_tables_take_the_same_overrides(tmp_path, override):
    graph = _nodes(_defs(tmp_path, table_modeling="external", assets_by_name={"ORDERS": override}))
    node = graph.get(AssetKey(["warehouse", "orders"]))
    assert node.is_external
    assert {k.to_user_string() for k in node.parent_keys} == set(override.get("deps", []))


def test_the_default_still_observes_tables(tmp_path):
    graph = _nodes(_defs(tmp_path))
    assert any(graph.get(k).is_observable for k in graph.get_all_asset_keys())
