"""databricks_jobs_resource is deprecated in favour of databricks_resource: it still builds, with a DeprecationWarning."""
import json
import pathlib

import pytest

from .conftest import load_component_module


def test_build_defs_warns_and_still_registers_the_resource():
    mod = load_component_module()
    component = mod.DatabricksJobsResourceComponent(**{})
    with pytest.warns(DeprecationWarning, match="databricks_jobs_resource is deprecated: use databricks_resource"):
        defs = component.build_defs(context=None)
    assert component.resource_key in defs.resources


def test_schema_marks_it_deprecated():
    schema = json.loads((pathlib.Path(__file__).resolve().parents[1] / "schema.json").read_text(encoding="utf-8"))
    assert schema["description"].startswith("Deprecated: use `databricks_resource`.")
    assert schema["summary"].startswith("Deprecated: use `databricks_resource`.")
