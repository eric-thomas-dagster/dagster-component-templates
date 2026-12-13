"""Mistakes in the step list fail when the component is built (dg check defs), not mid-run."""
import dagster as dg
import pytest
from pydantic import ValidationError


def _build(mod, steps, **kw):
    return mod.PandasPipelineEngineComponent(asset_name="p", steps=steps, **kw)


@pytest.mark.parametrize("steps,variables,match", [
    ([{"name": "a", "op": "explode"}], None, "unknown op"),
    ([{"name": "a", "op": "wait", "seconds": 1}, {"name": "A", "op": "wait", "seconds": 1}], None, "unique"),
    ([{"name": "a", "op": "wait", "seconds": 1, "depends_on": "b"}, {"name": "b", "op": "wait", "seconds": 1}], None, "not an earlier step"),
    ([{"name": "a", "op": "set_variable", "variable": "nope", "value": 1}], {"v": 1}, "not declared"),
    ([{"name": "a", "op": "filter", "items": "@pipeline().parameters.x", "condition": "@greater(item(), 3"}], None, "expected"),
    ([{"name": "a", "op": "foreach", "items": "@createArray(1)", "steps": [{"name": "a2", "op": "wait", "seconds": "@{bad syntax"}]}], None, "unclosed"),
    ([{"name": "a", "op": "filter_rows", "input": "x", "where": "amount >"}], None, "ends too early"),
    ([{"name": "a", "op": "aggregate", "input": "x", "aggregations": {"t": "lower(name)"}}], None, "must be one of"),
    ([{"name": "a", "op": "read"}], None, "needs path"),
    ([{"name": "a", "op": "foreach", "items": "@createArray(1)"}], None, "needs steps"),
    ([{"name": "a", "op": "wait", "seconds": 1, "depends_on": {"x": "Done"}}], None, "Succeeded, Failed"),
    ([{"name": "a", "op": "join", "input": "x", "right": "y"}], None, "join needs on"),
])
def test_rejected_at_load(mod, steps, variables, match):
    with pytest.raises(ValidationError, match=match):
        _build(mod, steps, variables=variables)


def test_nested_names_are_unique_pipeline_wide(mod):
    with pytest.raises(ValidationError, match="unique"):
        _build(mod, [{"name": "x", "op": "wait", "seconds": 0},
                     {"name": "loop", "op": "foreach", "items": "@createArray(1)", "steps": [{"name": "x", "op": "wait", "seconds": 0}]}])


def test_output_dataset_must_name_a_data_step(mod):
    with pytest.raises(ValidationError, match="output_dataset"):
        _build(mod, [{"name": "w", "op": "wait", "seconds": 0}], output_dataset="w")


def test_parameter_types_become_run_config(mod):
    c = _build(mod, [{"name": "w", "op": "wait", "seconds": 0}],
               parameters={"n": {"type": "int", "default": 3}, "flag": False, "tags": ["a"], "cfg": {"type": "object", "default": {}}, "who": {"type": "string"}})
    asset = c.build_defs(None).assets[0]
    fields = asset.op.config_schema.config_type.fields
    assert set(fields) == {"n", "flag", "tags", "cfg", "who"}
    assert fields["who"].is_required and not fields["n"].is_required and fields["n"].default_value == 3


def test_write_asset_keys_become_extra_assets(mod):
    c = _build(mod, [{"name": "r", "op": "read", "path": "x.csv", "asset_key": "raw/x"},
                     {"name": "w", "op": "write", "input": "r", "path": "y.parquet", "asset_key": "clean/y"}])
    asset = c.build_defs(None).assets[0]
    assert {k.to_user_string() for k in asset.keys} == {"p", "clean/y"}
    assert {d.to_user_string() for d in asset.asset_deps[dg.AssetKey("p")]} == {"raw/x"}   # a read's asset_key is lineage
