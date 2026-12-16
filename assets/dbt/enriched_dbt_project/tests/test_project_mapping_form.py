"""`project:` accepts the mapping form ({project_dir, profiles_dir, ...}) exactly like
dagster-dbt's DbtProjectComponent, as well as the plain path string.

With dagster-dbt installed the field is DbtProjectComponent's own (inherited), so both forms
resolve through dagster-dbt's resolver. Without it the stub used to declare `project: str`, so a
mapping failed YAML validation with a pydantic error that hid the "install dagster-dbt" hint.
"""
import pytest

from .conftest import FIXTURE_PROJECT_DIR, load_component_module

_FX = FIXTURE_PROJECT_DIR.as_posix()
_MAPPING_YAML = f"project:\n  project_dir: '{_FX}'\n  profiles_dir: '{_FX}'\n  target: dev\n"
_STRING_YAML = f"project: '{_FX}'\n"


@pytest.mark.parametrize("yaml_text", [_STRING_YAML, _MAPPING_YAML], ids=["string", "mapping"])
def test_project_accepts_string_and_mapping(yaml_text):
    mod = load_component_module()
    component = mod.EnrichedDbtProjectComponent.resolve_from_yaml(yaml_text)
    assert component.project is not None


def test_stub_mapping_form_reaches_the_install_hint():
    mod = load_component_module()
    if getattr(mod, "_DAGSTER_DBT_IMPORT_ERROR", None) is None:
        pytest.skip("dagster-dbt installed: the real DbtProjectComponent field is used")
    component = mod.EnrichedDbtProjectComponent.resolve_from_yaml(_MAPPING_YAML)
    assert component.project["project_dir"] == _FX
    with pytest.raises(ImportError, match="requires dagster-dbt"):
        component.build_defs(None)
