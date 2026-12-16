"""`dg check defs` validates a component's YAML attributes against the JSON schema of
`get_model_cls()` BEFORE pydantic runs. null_check / range_check / uniqueness_check
accept a flat `column: x` entry (their `_coerce_shapes` validators), and schema.json
documents that shape, but `columns` was still `required` in the generated JSON schema,
so a YAML entry like `{name, column: order_id, blocking: true}` failed `dg check defs`
with "is not valid under any of the given schemas". These tests validate against the
same schema dg uses (Draft 2020-12, `get_model_cls().model_json_schema()`)."""
import importlib.util
import pathlib

import pytest
from jsonschema import Draft202012Validator

_COMPONENT_PY = pathlib.Path(__file__).resolve().parent.parent / "component.py"
_spec = importlib.util.spec_from_file_location("edqc_flat_column_schema", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

EnhancedDataQualityChecks = _mod.EnhancedDataQualityChecks


def _errors(attributes):
    schema = EnhancedDataQualityChecks.get_model_cls().model_json_schema()
    return list(Draft202012Validator(schema).iter_errors(attributes))


BASE = {"data_source_type": "database", "database_resource_key": "snowflake_resource", "table_name": "ANALYTICS.RAW.ORDERS"}


@pytest.mark.parametrize(
    "key,entry",
    [
        ("uniqueness_check", {"name": "order_id_uniqueness", "column": "order_id", "blocking": True}),
        ("uniqueness_check", {"column": "order_id", "max_duplicates": 2}),
        ("null_check", {"name": "id_not_null", "column": "order_id"}),
        ("range_check", {"column": "amount", "min_value": 0, "max_value": 100}),
    ],
)
def test_flat_column_shorthand_passes_dg_json_schema(key, entry):
    assert _errors({**BASE, key: [entry]}) == []
    # ...and pydantic still loads it into the list form.
    EnhancedDataQualityChecks(**{**BASE, key: [entry]})


@pytest.mark.parametrize(
    "key,entry",
    [
        ("uniqueness_check", {"columns": [{"column": "order_id"}]}),
        ("uniqueness_check", {"columns": [{"columns": ["region", "amount"]}]}),
        ("null_check", {"columns": ["order_id", "customer_id"]}),
        ("range_check", {"columns": [{"column": "amount", "min_value": 0}]}),
    ],
)
def test_canonical_columns_shape_still_passes(key, entry):
    assert _errors({**BASE, key: [entry]}) == []


@pytest.mark.parametrize("key", ["uniqueness_check", "null_check", "range_check"])
def test_entry_with_neither_column_nor_columns_still_rejected(key):
    assert _errors({**BASE, key: [{"name": "x", "blocking": True}]})
