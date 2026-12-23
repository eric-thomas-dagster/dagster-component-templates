"""Mistakes in a pipeline-mode step list fail when the definitions load (dg check defs), not mid-run."""
import dagster as dg
import pytest


def _build(mod, steps, **kw):
    return mod.WarehousePipelineComponent(asset_name="p", dialect="duckdb", database_url="duckdb:///:memory:", steps=steps, **kw)


def _load(mod, steps, **kw):
    return _build(mod, steps, **kw).build_defs(None)


@pytest.mark.parametrize("steps,variables,match", [
    ([{"name": "a", "op": "explode"}], None, "unknown op"),
    ([{"name": "a", "op": "wait", "seconds": 1}, {"name": "A", "op": "wait", "seconds": 1}], None, "unique"),
    ([{"name": "a", "op": "wait", "seconds": 1, "depends_on": "b"}, {"name": "b", "op": "wait", "seconds": 1}], None, "not an earlier step"),
    ([{"name": "a", "op": "set_variable", "variable": "nope", "value": 1}], {"v": 1}, "not declared"),
    ([{"name": "a", "op": "filter", "items": "@pipeline().parameters.x", "condition": "@greater(item(), 3"}], None, "expected"),
    ([{"name": "a", "op": "foreach", "items": "@createArray(1)", "steps": [{"name": "a2", "op": "wait", "seconds": "@{bad syntax"}]}], None, "unclosed"),
    ([{"id": "a", "source": {"kind": "table", "table": "x"}, "operations": [{"op": "no_such_op"}], "retry": 1}], None, "not supported"),
    ([{"id": "a", "source": {"kind": "table", "table": "x"}, "operations": [{"op": "filter", "predicate": "x > @{bad"}], "retry": 1}], None, "unclosed"),
    ([{"name": "a", "op": "lookup"}], None, "lookup needs"),
    ([{"name": "a", "op": "write", "input": "x"}], None, "write needs path"),
    ([{"name": "a", "op": "foreach", "items": "@createArray(1)"}], None, "needs steps"),
    ([{"name": "a", "op": "wait", "seconds": 1, "depends_on": {"x": "Done"}}], None, "Succeeded, Failed"),
])
def test_rejected_at_load(mod, steps, variables, match):
    with pytest.raises(ValueError, match=match):
        _load(mod, steps, variables=variables)


def test_nested_names_are_unique_pipeline_wide(mod):
    with pytest.raises(ValueError, match="unique"):
        _load(mod, [{"name": "x", "op": "wait", "seconds": 0},
                     {"name": "loop", "op": "foreach", "items": "@createArray(1)", "steps": [{"name": "x", "op": "wait", "seconds": 0}]}])


def test_write_needs_a_table_and_dry_run_is_refused(mod):
    with pytest.raises(ValueError, match="needs table"):
        _load(mod, [{"id": "r", "source": {"kind": "table", "table": "raw.x"}},
                    {"name": "w", "op": "write", "from": "r", "path": "y.parquet"}])
    with pytest.raises(ValueError, match="dry_run"):
        _load(mod, [{"name": "w", "op": "wait", "seconds": 0}], dry_run=True, parameters={"a": 1})


def test_parameter_types_become_run_config(mod):
    c = _build(mod, [{"name": "w", "op": "wait", "seconds": 0}],
               parameters={"n": {"type": "int", "default": 3}, "flag": False, "tags": ["a"], "cfg": {"type": "object", "default": {}}, "who": {"type": "string"}})
    asset = c.build_defs(None).assets[0]
    fields = asset.op.config_schema.config_type.fields
    assert set(fields) == {"n", "flag", "tags", "cfg", "who"}
    assert fields["who"].is_required and not fields["n"].is_required and fields["n"].default_value == 3


def test_write_asset_keys_become_extra_assets(mod):
    c = _build(mod, [{"id": "r", "source": {"kind": "table", "table": "raw.x"}},
                     {"name": "w", "op": "write", "from": "r", "table": "clean.y", "asset_key": "clean/y"}])
    asset = c.build_defs(None).assets[0]
    assert {k.to_user_string() for k in asset.keys} == {"p", "clean/y"}
